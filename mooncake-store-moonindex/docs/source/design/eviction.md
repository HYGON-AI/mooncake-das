# MoonIndex 全局容量管理与整桶淘汰（GC）详细设计

本文是 [MoonIndex 整体架构设计](architecture.md) 的淘汰与垃圾回收（GC）子系统详细设计，以
[设计基线](baseline.md)、[服务发现与请求路由](routing.md)、[数据库表与事务设计](index-store.md)、
[写入路径详细设计](write-path.md) 和 [读路径详细设计](read-path.md) 为前置约束，
覆盖 GC Leader 选举、低利用率桶优先淘汰、按桶数高水位 LRU 淘汰、宕机孤儿桶接管、
`CLEANING` 桶索引与文件回收、DFS 与数据库双向集合对账，以及全量异常恢复协议。

## 1. 设计范围与系统边界

### 1.1 核心设计决策

1. **三张逻辑表无独立全局计数器（对齐 [index-store.md](index-store.md)）**：
   - 数据库严格只包含 `ObjectIndex`、`BucketMember`、`BucketState` 三张逻辑表（通过进程内 `IndexStoreAdapter` 适配 TiKV TxnKV 或 FDB），**不维护全局桶数计数器、全局桶号发号器或全局用量快照键**。
   - KV 分别存储 `server_epoch`（uint64）和 `bucket_id`（本地桶号，uint32），下文以 B 简写同时匹配这两列的桶，文件名为 `bucket_{server_epoch}_{bucket_id:06d}.data`。预创建桶由各 Server 本机共享池管理，**激活前不入库**。
   - `BucketState` 仅包含 `ACTIVE`、`SEALED`、`CLEANING` 三种状态，清理完成后直接删除记录，不保留第四种终态。
2. **低利用率桶优先淘汰（独立于高水位）**：
   - 沿用现有 `ImmutableBucketAllocator` 思路：在 `BucketState` 中增加 `allocated_bytes`（uint64，8 B；封桶时由 Lane 固化内存尾指针，孤儿桶由 GC 通过 `stat().st_blocks * 512` 估算，不可估算时记 `UINT64_MAX`）。
   - 每轮 GC 在常规高水位检查之前，无视高水位限速优先淘汰已过提交保护期且 `allocated_bytes / bucket_capacity < low_utilization_threshold`（默认 `5%`）的 `SEALED` 桶（每轮默认最多 `1` 个），回收因宕机/重启提前封桶或大对象切桶产生的半空桶。
3. **按桶数单高水位触发常规 LRU 淘汰**：
   - 集群内 `bucket_capacity` 和对齐粒度全局固定。
   - GC Leader 每轮直接扫描 `BucketState` 统计桶数：**仅当 `ACTIVE 桶数 + SEALED 桶数 > high_watermark_buckets` 时触发常规 LRU 淘汰**；未入库的预创建桶与 `CLEANING` 桶均不计入水位。不设置写入硬上限快照键，单独监控清理积压和 DFS 实际剩余空间。
   - 正常淘汰与低利用率淘汰均只选择**已过 30 秒统一占位期限 + 时钟偏差保护**的 `SEALED` 桶；若候选不足，继续等待，绝不淘汰 `ACTIVE` 桶。
4. **先按子批反向表 CAS 删索引，再 `unlink` 文件，最后删除 `BucketState`**：
   - 桶进入 `CLEANING` 后立即阻断新读取和迟到提交，并等待读保护与在途 I/O 宽限期结束；
   - 固定代际和桶号，按起始偏移分页扫描 `BucketMember(server_epoch, bucket_id, start_offset)`，按有界完整子批在事务内重查 `BucketState` 与 `ObjectIndex`、CAS 删除仍指向本桶的正向记录（含过期 `PENDING`）及已处理的反向行；
   - 确认 `BucketMember` 清空后，校验挂载健康再 `unlink` 桶文件，最后删除 `BucketState` 记录。
5. **单 GC Leader 调度 + 30 分钟双向集合对账**：
   - 复用现有 `EtcdLeaderCoordinator` 选出唯一 GC Leader，在独立低优先级后台线程池内并发清理，宕机切主后新 Leader 扫描 `BucketState` 幂等续做。
   - 每 30 分钟执行一次 DFS 与 `BucketState` 的双向集合对账（先扫 DFS 再扫 DB），结合 DFS 文件名中的 `server_epoch` 与 `ServiceDiscovery` 活跃成员列表自动排除在线 Server 的活跃预建池，防止误删未入库预建文件。

### 1.2 现有代码复用边界

| 能力 | 复用现有 `mooncake-store` 组件 | 说明 |
| --- | --- | --- |
| GC Leader 选举与租约监控 | `EtcdLeaderCoordinator`（`ha/leadership/backends/etcd/`） | 使用独立 etcd 选举目录 `/moonindex/{cluster}/gc_leader`，复用 Lease 续租与失主回调 |
| 活跃 Server 成员视图 | `ServiceDiscovery`（见 [routing.md](routing.md) §2.3、§4.3） | Server 端通过 Range + Watch 维护活跃 `server_epoch`（`STARTING` / `READY` / `DRAINING` 均视为存活） |
| 挂载点健康检查 | `CheckDfsMount`（`dfs_mount_health.h`） | 每次 `unlink`、孤儿桶 `stat` 与双向对账前实时检查 `/proc/mounts` 与 `/proc/storage` |
| DFS 根目录身份校验 | `ParseDfsRootIdentity` / `.mooncake_dfs_root_identity`（`dfs_root_identity.h`） | 双向对账前校验挂载目录仍属于当前集群与同一存储代际 |
| POSIX 文件操作 | `PosixFsAdapter` | 执行 `stat`、`unlink`、`readdir` |

---

## 2. 核心安全不变量

GC 与淘汰模块的所有状态跃迁、清理与对账逻辑必须严格满足以下 **7 条安全不变量**：

| 编号 | 不变量 | 含义与保障手段 |
| --- | --- | --- |
| **G1** | 唯一调度与脑裂安全 | 任一时刻至多 1 台 GC Leader 当选；所有状态跃迁与清理均经由 `IndexStoreAdapter` 事务条件校验（TiKV 需对 `BucketState` 事务内加锁复核，防 Snapshot Isolation 写偏序），即便发生短暂切主或脑裂也绝不破坏状态机或误删活跃数据。 |
| **G2** | 桶数统计唯一真值零漂移 | 不维护全局桶数计数器，每轮 GC 直接扫描 `BucketState` 汇总 `ACTIVE`/`SEALED`/`CLEANING` 桶数，异常退役、宕机与重放均不会造成计数漂移。 |
| **G3** | 只淘汰满提交保护期的 `SEALED` 桶 | 低利用率淘汰与常规 LRU 均仅选择 `state == SEALED` 且 `now_ms - state_changed_ms >= 30000 + clock_skew_grace_ms` 的桶，绝不淘汰 `ACTIVE` 桶（热度刷新不修改 `state_changed_ms`）。 |
| **G4** | 读保护与在途 I/O 宽限期优先 | 常规/低利用率进入 `CLEANING` 的桶，必须等待 `now_ms - state_changed_ms >= gc_retire_grace_period_ms` 后才开始物理回收（`gc_retire_grace_period_ms >= read_protection_window_ms + clock_skew_grace_ms`，且满足在途文件 I/O 安全条件）。 |
| **G5** | CAS 删索引绝不误伤新副本 | 清理 `CLEANING` 桶内 `ObjectIndex`（含 `COMMITTED` 与残留/过期 `PENDING`）时，在事务内重查 `BucketState == CLEANING` 与当前正向记录，仅当 正向记录的 `server_epoch` 和 `bucket_id` 分别匹配待清理桶 时删除；若已被新写入接管指向新桶，只删除已处理的 `BucketMember` 行。 |
| **G6** | 先删索引后删文件，终态移除记录 | 回收 `CLEANING` 桶严格遵循「按 `BucketMember` 分批 CAS 删正向记录与反向行 → `unlink` 桶文件 → 删除 `BucketState`」；保证文件被删前索引已清空，结果未知时重扫不跳过未确认子批，终态不留墓碑。 |
| **G7** | 挂载健康、活跃预建池排除与差异熔断 | `unlink` 与双向对账前必须校验 `CheckDfsMount == kPresent`（对账同时校验 `.mooncake_dfs_root_identity`）；对账遇 `D_dfs_only` 严禁删除 `server_epoch` 仍在线的活跃预建文件；单轮总差异超阈值立即熔断只告警不删。 |

---

## 3. 数据模型衔接与桶状态机

三张逻辑表的完整二进制编码与事务规则见 [index-store.md](index-store.md) §3。本节列出与 GC 强相关的核心字段与状态跃迁：

### 3.1 `BucketState`（37 B）与 `BucketMember` 关键字段

- **`BucketState`**：Key 分别存储 `server_epoch`（8 B）和 `bucket_id`（4 B）；Value 为 25 B：
  - `state`（`uint8`）：`ACTIVE`、`SEALED`、`CLEANING`；
  - `last_access_ms`（`uint64`）：初值为激活时间，仅合并成功 `Get` 命中的最大值（`Exist` 不更新）；
  - `state_changed_ms`（`uint64`）：进入当前状态的时间，**热度刷新不得修改该字段**；
  - `allocated_bytes`（`uint64`）：`ACTIVE` 期间不更新（初值 0）；正常切桶或优雅下线置 `SEALED` 时固化为 Lane 内存尾指针 `mem_tail`；孤儿 `ACTIVE` 桶由 GC 接管置 `SEALED` 时按 `stat().st_blocks * 512` 估算，无法估算时记 `UINT64_MAX`（未知，跳过低利用率走常规 LRU）。
- **`BucketMember`**：Key 依次为 `server_epoch`（8 B）、`bucket_id`（4 B）、`start_offset`（8 B），Value 为 `uint16 count` + 重复 `(uint16 length, bytes key)`；每个子批 1 行，在 `Begin` 时与 `ObjectIndex(PENDING)` 同事务写入。

### 3.2 桶完整生命周期状态机

```mermaid
stateDiagram-v2
    [*] --> ACTIVE : "预建池（不入库）弹出，首个 Begin 激活写入 BucketState"
    ACTIVE --> SEALED : "正常切桶 / 优雅下线（固化 mem_tail）/ GC 孤儿接管（st_blocks 估算或 UINT64_MAX）"
    ACTIVE --> CLEANING : "缺失桶复核或对账二次 stat ENOENT 紧急退役"
    SEALED --> CLEANING : "低利用率优先淘汰 / 高水位 LRU 淘汰 / 缺失桶复核或对账 ENOENT"
    CLEANING --> [*] : "满宽限期：先按 BucketMember CAS 删索引，再 unlink 文件，最后删除 BucketState"
```

---

## 4. GC Leader 选举与并发架构

### 4.1 选主、初始化与失主

1. **选举机制**：集群内全部 `READY` Server（≤ 20 台）复用 `EtcdLeaderCoordinator`，在独立 etcd 目录 `/moonindex/{cluster}/gc_leader` 上竞争唯一 Leader 锁（租约 TTL 默认 `15s`，每 `5s` 续租）。
2. **当选初始化（防误判孤儿桶）**：
   - 新当选 GC Leader 必须先确认本机 `ServiceDiscovery`（Range + Watch）已完成全量成员同步且快照有效，才允许启动孤儿桶接管与 30 分钟双向对账（防止刚启动成员表为空时误将全集群在线 `ACTIVE` 桶当孤儿封存，或误删在线 Server 的预建文件）。
3. **失主与优雅退出**：
   - `on_leadership_lost` 回调触发时立即置位 `is_leader_ = false`，停止发起新的退役事务、清理任务与对账；
   - 已在途的单批 CAS 清理事务与 `unlink` 因均针对 `CLEANING` 桶且具备条件校验与幂等性，自然收尾或提前中止，绝不破坏数据一致性；
   - Server 进入 `DRAINING` 优雅下线时主动调用 `ReleaseLeadership` 触发快速切主。
4. **兼任职责隔离**：GC Leader 继续处理前台读写 RPC，所有 GC 扫描、索引删除、文件删除与对账均运行在独立低优先级线程池与独立后台 DB 并发配额中，**绝不挤压 20 ms 读 / 100 ms 写均值与 P99/P99.9 尾延迟基线**。

### 4.2 GC Leader 内部并发架构

```mermaid
flowchart LR
    ETCD["etcd（选主 + 成员 Range/Watch）"] --> COORD["EtcdLeaderCoordinator（唯一 GC Leader）"]
    DISC["ServiceDiscovery 活跃 server_epoch 快照"] --> SCHED
    DISC --> RECON
    COORD -->|"is_leader == true"| SCHED["GC 周期调度器（每 5s）"]
    COORD -->|"is_leader == true"| RECON["双向集合对账器（每 30m）"]

    SCHED -->|"1. 扫 BucketState"| DB_SCAN["低优 DB 扫描配额"]
    SCHED -->|"2. 孤儿封存 / 低利用率 / 高水位 LRU 置 CLEANING"| DB_TX["低优 DB 写事务配额"]
    SCHED -->|"3. 投递满宽限期 CLEANING 桶"| Q_CLEAN["待清理桶去重队列（有界）"]

    Q_CLEAN --> W_IDX["索引清理线程池（按 BucketMember 分批 CAS 删 ObjectIndex）"]
    W_IDX --> DB_DEL["独立 DB 清理限速配额"]
    W_IDX -->|"BucketMember 清空后"| W_FS["文件删除线程池（CheckDfsMount + unlink + 删 BucketState）"]
    W_FS --> DFS["ParaStor DFS"]
    W_FS -->|"失败入队退避"| BACKOFF["delete_failure_backoff 退避队列"]
    BACKOFF -.到点重投.-> Q_CLEAN

    RECON -->|"先 readdir DFS，再扫 BucketState"| DFS
    RECON --> DB_SCAN
```

---

## 5. 周期扫描与淘汰策略

GC Leader 每隔 `eviction_check_interval_ms`（默认 `5000 ms`）执行 1 轮完整调度，按 **A → B → C → D** 顺序推进。

### 5.1 阶段 A：全桶扫描与宕机孤儿 `ACTIVE` 桶接管

1. **扫描 `BucketState`**：通过 `IndexStoreAdapter::Scan(BucketState, ...)` 分页读取全部桶状态记录，按 `ACTIVE`、`SEALED`、`CLEANING` 分类计数（每桶 37 B，即使 10 万桶也仅约 3.7 MB，扫描极快）。
2. **孤儿 `ACTIVE` 桶判定**：仅当 `ServiceDiscovery` 快照已就绪（且成员表非空，或空表持续超过 `orphan_adopt_grace_ms` 如 `30s` 且 etcd 可达确认非本地断连）时，检查每个 `ACTIVE` 桶 Key 中的 `server_epoch` 是否存在于活跃成员列表（`STARTING`、`READY`、`DRAINING` 的 `CreateRevision` 均视为活跃）：
   - 若 `server_epoch` 已不在活跃列表（原 Server 异常崩溃/OOM 或同地址已以新代际重启）：
     - 在 `CheckDfsMount == kPresent` 前提下对 `bucket_{server_epoch}_{bucket_id:06d}.data` 执行 `stat()`：
       - 返回 `ENOENT`：物理文件已丢失，直接原子条件更新 `ACTIVE -> CLEANING`（更新 `state_changed_ms = now_ms`）；
       - 返回 `0`：用 `estimated_bytes = min(bucket_capacity, st_blocks * 512)` 估算 `allocated_bytes`；
       - 报其他错误（如 `EIO`）或本机挂载不健康：记 `allocated_bytes = UINT64_MAX`（未知，跳过低利用率走常规 LRU）。
     - 执行原子条件事务（TiKV 锁定复核 `BucketState`）：校验 `state == ACTIVE`，更新为 `SEALED`，设置 `state_changed_ms = now_ms`、写入 `allocated_bytes`（`last_access_ms` 保留已有值与 `now_ms` 的较大值或维持当前值）。
   - *说明*：正常优雅下线（`DRAINING`）的 Server 会在注销前自行将自身 `ACTIVE` 桶置为 `SEALED` 并写入精确 `mem_tail`、自行清理本机未入库的预建池空文件；此处孤儿接管兜底非优雅崩溃场景。已下线 Server 遗留在 DFS 上未入库的预建空文件由 §7 双向对账自动回收。

### 5.2 阶段 B：低利用率桶优先淘汰（独立于高水位）

对齐现有 `MasterService::RunLowUtilizationDfsEviction()`，在每轮常规高水位检查之前执行，**不受高水位阈值限制**：

1. **前置背压检查**：若 `cleaning_count >= max_inflight_cleaning_buckets` 或 `delete_failure_backlog` 达上限，跳过本阶段。
2. **候选筛选**：从所有 `SEALED` 桶中筛选同时满足以下条件的桶：
   - `allocated_bytes != UINT64_MAX` 且 `bucket_capacity > 0`；
   - **满足提交保护期**：`now_ms - state_changed_ms >= submission_protection_ms`（按统一 30 秒占位期限 + 时钟偏差保护，默认 `30000 + clock_skew_grace_ms`，防止仍在有效期内的在途提交被提前中断，且避免刚切桶的桶被误判）；
   - `allocated_bytes / bucket_capacity < low_utilization_threshold`（默认 `0.05`，即 `< 5%`；设为 `0` 关闭；`allocated_bytes == 0` 的完全空封存桶自然命中）。
3. **排序与限速**：
   - 按 `(allocated_bytes / bucket_capacity 升序, last_access_ms 升序, state_changed_ms 升序, server_epoch 升序, bucket_id 升序)` 排序（优先淘汰最空且最冷的桶）；
   - 每轮最多退役 `low_utilization_evictions_per_tick`（默认 `1`）个，单轮最多尝试 `low_utilization_attempts_per_tick`（默认 `8`）次条件事务；
   - 原子条件事务：`state == SEALED` → `state = CLEANING`，更新 `state_changed_ms = now_ms`（保留 `last_access_ms` 与 `allocated_bytes`）；
   - 成功后在本轮内存视图中 `sealed_count--`、`cleaning_count++`，防止阶段 C 重复选中。

### 5.3 阶段 C：按桶数高水位触发常规 LRU 淘汰

对齐 [index-store.md](index-store.md) §4.4 与 [architecture.md](architecture.md) §5.1：

1. **触发条件（单高水位，不计未入库预建桶与 `CLEANING` 桶）**：

   $$\text{watermark\_buckets} = N_{\text{ACTIVE}} + N_{\text{SEALED}}$$

   - 仅当 `watermark_buckets > high_watermark_buckets` 时触发常规 LRU 淘汰；未超过则直接结束本阶段。
   - **不维护全局写入硬上限快照**：`CLEANING` 桶单独统计与监控，同时监控清理积压和 ParaStor 实际剩余空间（当物理空间真正吃紧时，预建桶或写盘的 `ENOSPC` 自动触发既有退避与告警）。
2. **候选筛选与排序**：
   - 仅选择 `state == SEALED` 且已过提交保护期（`now_ms - state_changed_ms >= submission_protection_ms`，即 `>= 30s + clock_skew_grace_ms`）的桶；
   - 按 `(last_access_ms 升序, state_changed_ms 升序, server_epoch 升序, bucket_id 升序)` 排序（最久未 `Get` 访问优先）；
   - **若合格 `SEALED` 候选不足**：继续等待（绝不淘汰 `ACTIVE` 桶，也不提前破坏未满 30 秒保护期的 `SEALED` 桶），并上报指标告警。
3. **逐桶退役与限速**：
   - 依次对队首冷桶执行原子条件事务：`state == SEALED` → `state = CLEANING`，写入 `state_changed_ms = now_ms`；
   - 停止条件（任一满足即停）：`watermark_buckets <= high_watermark_buckets`、达到单轮退役上限 `max_retire_per_tick`（默认 `16`）、或 `cleaning_count >= max_inflight_cleaning_buckets` / 删除失败积压满；
   - *并发冲突说明*：若退役事务与 `Heat Flusher` 或尾批 `Commit` 在 `BucketState` 上冲突，由事务串行化重试；一旦 `CLEANING` 落库，新 `Get`/`Exist` 立即未命中、迟到 `Commit` 返回 `BUCKET_NOT_FOUND` 并清理本地写 fd，`Heat Flusher` 自动跳过 `CLEANING` 桶。

---

## 6. `CLEANING` 桶回收执行流程

阶段 D 遍历本轮扫描到的全部 `CLEANING` 桶，按宽限期与安全条件投递至去重清理队列（代际和桶号均相同的桶同时至多有 1 个在途清理任务）。

### 6.1 宽限期判定与回收三步法

```mermaid
flowchart TD
    IN["扫描到 BucketState(B) == CLEANING"] --> GRACE{"满足读保护与在途 I/O 宽限期（now_ms - state_changed_ms >= gc_retire_grace_period_ms）？"}
    GRACE -->|"否（非物理文件已缺失）"| WAIT["等待下一轮扫描"]
    GRACE -->|"是（或已确认文件缺失）"| STEP1["Step 1：按代际和桶号分页扫描 BucketMember"]

    STEP1 --> EMPTY{"BucketMember 扫描为空？"}
    EMPTY -->|"否"| CAS["事务内处理有界完整子批：重查 BucketState==CLEANING，去重 key 后读 ObjectIndex，仅删代际和桶号都匹配 B 的正向记录（含 PENDING）并删已处理 BucketMember 行"]
    CAS --> UNK{"事务结果未知？"}
    UNK -->|"是"| RESCAN["从本批起点重新扫描，不跳过未确认子批"]
    RESCAN --> STEP1
    UNK -->|"否（成功）"| STEP1

    EMPTY -->|"是（反向与正向成员已清空）"| MNT{"Step 2：CheckDfsMount == kPresent？"}
    MNT -->|"否（挂载异常）"| FAIL["保留 CLEANING，入 delete_failure_backoff 指数退避并告警"]
    MNT -->|"是"| UNLINK["unlink(bucket_{server_epoch}_{bucket_id:06d}.data)"]
    UNLINK --> URES{"返回 OK 或 ENOENT？"}
    URES -->|"否（EIO / EACCES / ESTALE）"| FAIL
    URES -->|"是"| STEP3["Step 3：原子条件删除 BucketState(B)（校验 state == CLEANING）"]
    STEP3 --> DONE["回收完成"]
```

**关键实现细节**：

1. **提交期限届满 ≠ DFS I/O 已排空**：即使 `SEALED` 桶已等满 30 秒提交保护期才进入 `CLEANING`，仍可能有读请求在进入 `CLEANING` 前一瞬间拿到读位置（或极端慢写仍持有句柄），因此物理删桶仍必须由 `CLEANING` 后的读保护宽限期兜底——以 `state_changed_ms` 计时等待 `gc_retire_grace_period_ms`（默认 `60s`，满足 `>= read_protection_window_ms + clock_skew_grace_ms`）并满足在途 I/O 安全条件后才执行 `unlink`（仅对经健康挂载复核 `stat == ENOENT` 确认文件已物理消失的紧急退役桶，可跳过等待直接清理索引）。
2. **按完整子批分页 CAS 删除（G5、G6）**：
   - `BucketMember` 每行打包一个子批的 `keys[]`（最多 256 key），每次清理事务处理有界数量的完整子批（默认每事务最多展开 `gc_index_delete_batch_keys = 256` 个去重 key，或单事务按字节预算截断，适配 FDB 10 MB / 5s 硬限）；
   - 先对本批涉及的所有 key 去重（同一 key 超时重写可能出现在同桶多个子批中），在事务内**重查 `BucketState(B) == CLEANING`**（TiKV 适配器需加锁复核，防写偏序）并批查 `ObjectIndex(keys)`；
   - 仅当 正向记录的 `server_epoch` 和 `bucket_id` 与 B 的两列均一致 时删除该正向记录（同时覆盖 `COMMITTED` 与过期/残留 `PENDING`）；若已指向其他新桶 `B2` 则保留 `ObjectIndex` 不动；无论是否删除正向记录，同一事务内删除本批已处理的 `BucketMember` 行；
   - 若事务返回**结果未知**，严禁推进游标跳过，重新从当前 `start_offset` 扫描重试（全流程天然幂等）。
3. **宕机断点续做**：
   - 宕机在 Step 1 中途：新 Leader 扫描 `BucketState` 仍见 `CLEANING`，重扫剩余 `BucketMember` 续删；
   - 宕机在 Step 1 完成、Step 2 前：新 Leader 扫 `BucketMember` 为空，校验挂载后 `unlink`；
   - 宕机在 Step 2 完成、Step 3 前：新 Leader 扫 `BucketMember` 为空，重执行 `unlink` 得 `ENOENT`（视作成功），再删除 `BucketState`。
4. **待删积压与失败退避保护**：
   - `unlink` 或挂载检查失败时入 `delete_failure_backoff` 指数退避（`5s -> 10s -> ... -> 300s`，挂载恢复重置）；
   - 当 `cleaning_count >= max_inflight_cleaning_buckets`（默认 `max(gc_file_delete_concurrency * 2, 16)`）或失败积压达 `max_delete_failure_backlog`（默认 `32`）时，阶段 B/C 暂停将新 `SEALED` 桶置 `CLEANING`，防止 DFS 故障期间把健康缓存全数退役导致雪崩。

---

## 7. 双向集合对账（每 30 分钟）

预创建桶未入库，加上极端进程强杀、存储异常或运维误操作，仍可能产生无主孤儿文件或缺失物理文件的死桶记录。GC Leader 每 **30 分钟**执行一次低优先级双向集合对账（**不做“先比总数”跳过**，防 1 多 1 少互相抵消）。

### 7.1 对账流程与活跃预建池排除

```mermaid
flowchart TD
    START["每 30 分钟触发双向对账（仅 GC Leader）"] --> PRE{"前置校验：CheckDfsMount == kPresent、.mooncake_dfs_root_identity 匹配且 Discovery 已就绪？"}
    PRE -->|"否"| ABORT["立即中止对账并触发 P0 告警（绝不删文件或改库）"]
    PRE -->|"是"| S1["1. 先扫 DFS：readdir 严格白名单匹配 bucket_{server_epoch}_{bucket_id:06d}.data -> 集合 S_dfs"]
    S1 --> S2["2. 再扫 DB：全量扫描 BucketState（ACTIVE / SEALED / CLEANING）-> 集合 S_db，并读取活跃 server_epoch 集合 E_live"]
    S2 --> FLT["从 D_dfs_only = S_dfs - S_db 中剔除 server_epoch ∈ E_live 的在线预建/激活中文件 -> D_dfs_orphan"]
    FLT --> DIFF["计算 D_db_only = S_db - S_dfs，总异常差异 = |D_dfs_orphan| + |D_db_only|"]
    DIFF --> FUSE{"总异常差异 > max(50, ceil(0.05 * |S_db|))？"}
    FUSE -->|"是"| TRIP["触发对账熔断：只告警打点，本轮不执行任何删除或退役"]
    FUSE -->|"否"| ACT["按单轮限速（默认 32 个/轮）分别处置"]

    ACT --> DFSONLY["D_dfs_orphan（DFS 有、DB 无且 epoch 已离线）：延迟冷静期二次复核 -> 复核挂载健康 + epoch 仍离线 + 单点查 BucketState 仍无 -> unlink"]
    ACT --> DBONLY["D_db_only（DB 有、DFS 无）：跳过 CLEANING -> 健康挂载二次 stat == ENOENT"]
    DBONLY -->|"ACTIVE / SEALED"| TOCLEAN["原子条件置 CLEANING，复用标准 CAS 清理流程"]
```

### 7.2 为什么能安全排除未入库的活跃预建桶且无并发竞态

1. **利用 `server_epoch` 精确排除在线预建池**：
   - 每个桶文件名自带创建者的 `server_epoch`（etcd `CreateRevision`）。任何正在活跃预建池中（尚未入库）或正在激活的桶文件，其 `server_epoch` 必然属于当前 `ServiceDiscovery` 中存活的 `STARTING`/`READY`/`DRAINING` Server 集合 `E_live`。
   - 对账**严禁删除任何 `server_epoch ∈ E_live` 的 `D_dfs_only` 文件**；只有当创建者已经下线/重启（`server_epoch ∉ E_live`）且 DB 中无 `BucketState` 时，该文件才会被纳入 `D_dfs_orphan` 冷静期复核队列。
   - 若发生数据库回档或目录切换：通过 `.mooncake_dfs_root_identity` 校验 + 差异熔断（`max(50, ceil(5% * |S_db|))`）双重拦截，避免误删历史数据。
2. **先扫 DFS 再扫 DB 无并发竞态**：
   - **并发激活入库**：文件原本已存在 DFS（或刚创建且 `server_epoch ∈ E_live`）。若扫 DFS 前已建文件、扫 DB 时已激活，则两者均有；若扫 DFS 时未激活，因 `server_epoch ∈ E_live` 被直接排除；若扫 DFS 时未建文件、扫 DB 时已建并激活（落入 `D_db_only`），二次 `stat()` 会立即看到文件存在而跳过。
   - **并发清理删除**（`CLEANING` → 删索引 → `unlink` → 删 `BucketState`）：若 `unlink` 前扫到 DFS、随后 `BucketState` 被删，落入 `D_dfs_orphan` 后冷静期复核 + `unlink` 得 `ENOENT` 无害；若 `unlink` 后扫 DFS、DB 仍为 `CLEANING`，落入 `D_db_only` 直接跳过 `CLEANING`。

### 7.3 白名单、冷静期与二次复核细节

- **严格白名单**：仅处理文件名严格匹配 `^bucket_([0-9]+)_([0-9]{6,})\.data$` 的常规文件（`DT_REG`），绝不触碰 `.mooncake_dfs_root_identity`、探测文件或子目录。
- **`D_dfs_orphan`（DFS 有、DB 无且 `server_epoch ∉ E_live`）**：
  - 记录首次观测时间 `first_seen_at_ms`，等待冷静期 `reconcile_orphan_file_cooldown_ms`（默认 `30 分钟`，跨轮二次复核，免疫 ParaStor `mtime` 冻结）；
  - `unlink` 前再次确认：`is_leader_ == true`、`CheckDfsMount == kPresent`、`server_epoch ∉ E_live`、单点查 `BucketState(server_epoch, bucket_id)` 仍不存在；`unlink` 遇 `ENOENT` 视作已清理。
- **`D_db_only`（DB 有、DFS 无）**：
  - 跳过 `CLEANING`；对 `ACTIVE` / `SEALED` 在健康挂载下执行二次 `stat()` 复核，仅当两次均严格返回 `ENOENT` 时原子条件置为 `CLEANING`（复用 §6 标准 CAS 清理）；任何非 `ENOENT` 错误一律跳过并告警。

---

## 8. 异常失败场景与恢复设计

### 8.1 全量异常场景汇总矩阵

| 分类 | # | 异常场景 | 检测手段 | 处理与恢复动作 | 最终状态与不变量保障 |
| --- | --- | --- | --- | --- | --- |
| **选主与脑裂** | 1 | 无 GC Leader（etcd 不可达或切主空窗） | `EtcdLeaderCoordinator` 无主 | 暂停淘汰与清理；前台读写照常运行，待切主恢复后补扫追平 | 不中断前台，切主后自愈 |
| | 2 | GC Leader 宕机 / 优雅下线（`DRAINING`） | etcd Lease 过期 / `ReleaseLeadership` | 新 Leader 当选，先等 `ServiceDiscovery` 就绪再扫描 `BucketState` 幂等续做 | 守住 G1、G2，断点无状态续删 |
| | 3 | 僵尸 GC Leader（STW / 网络分区脑裂） | `on_leadership_lost` 回调 + 事务条件校验 | 回调置 `is_leader_ = false` 停调度；迟到事务因条件校验失败回滚或幂等 | 守住 G1，绝不破坏活跃桶 |
| | 4 | 新 Leader 启动时 `ServiceDiscovery` 未就绪（空成员表） | Discovery 就绪标志 / `orphan_adopt_grace_ms` | 推迟孤儿桶接管与双向对账直至全量同步完成 | 防止误封存在线 `ACTIVE` 桶或误删在线预建文件 |
| **孤儿桶接管** | 5 | 普通 Server 崩溃遗留未入库预建空文件 | `server_epoch ∉ E_live`（30m 双向对账） | 冷静期复核 + 单点查 `BucketState` 不存在 + 健康挂载下 `unlink` | 无主预建文件最终回收，不误删在线预建池 |
| | 6 | 普通 Server 崩溃遗留 `ACTIVE` 桶，缺精确 `mem_tail` | `server_epoch ∉ E_live` | 健康挂载下 `stat().st_blocks * 512` 估算 `allocated_bytes` 置 `SEALED`；`stat` 失败写 `UINT64_MAX` 跳过低利用率走 LRU | 守住 G3，不误杀有效热桶 |
| | 7 | 孤儿 `ACTIVE` 桶接管 `stat` 时已 `ENOENT` | `stat == ENOENT`（挂载健康） | 直接原子置 `CLEANING` 走标准 CAS 清理 | 避免缺失桶继续对读路径可见 |
| **水位与淘汰** | 8 | 刚封存的 `SEALED` 桶仍有 30s 内有效在途 `Commit` | `now_ms - state_changed_ms < 30s + clock_skew_grace_ms` | 低利用率与常规 LRU 均跳过，等待提交保护期满后再淘汰 | 守住 G3，不打断正常异步提交 |
| | 9 | 达到高水位但所有 `SEALED` 桶均未满 30s 保护期（或全为 `ACTIVE`） | 合格候选集为空 | 继续等待，**绝不淘汰 `ACTIVE` 桶**，上报候选不足高优告警与 DFS 剩余空间监控 | 守住 G3，提示检查水位与桶容量配置 |
| | 10 | 写速长期高于删速（`CLEANING` 积压或 DFS 空间告急） | 清理积压指标 + DFS 剩余空间监控 + `ENOSPC` | 限速背压保护健康缓存，写盘/预建遇 `ENOSPC` 进入失败退避与告警，待 GC 释放空间恢复 | 防止盲目退役雪崩 |
| | 11 | 退役事务与 `Heat Flusher` 或尾批 `Commit` 并发冲突 | OCC 冲突 / TiKV `BucketState` 锁冲突 | 事务串行化重试；GC 胜出置 `CLEANING` 后，迟到 `Commit` 返 `BUCKET_NOT_FOUND` 并清写 fd，`Heat Flusher` 跳过 | 守住 G1，热度绝不覆写状态或修改 `state_changed_ms` |
| | 12 | TiKV Snapshot Isolation 写偏序（`Begin`/`Commit` 与 `CLEANING` 并发） | `IndexStoreAdapter` 事务内锁并复核 `BucketState` | 适配器在写事务内对 `BucketState` 加锁复核，阻止清理完成后插入新成员 | 守住 G1、G5 |
| **索引与文件回收** | 13 | 超大 `CLEANING` 桶清理触发事务大小/超时上限 | 按完整子批分页（约 256 去重 key/批） | 严格低于 FDB 10 MB / 5s 硬限；超限自动缩减每批子批数重试 | 绝不触发大事务失败 |
| | 14 | 清理事务返回 `COMMIT_RESULT_UNKNOWN` | 适配器返回结果未知 | 不推进游标，从当前 `start_offset` 重扫重做（幂等） | 守住 G6，绝不漏删正向/反向索引 |
| | 15 | CAS 删 `ObjectIndex` 时同 key 已被新桶 `B2` 接管 | 正向记录的代际或桶号与 B1 不同 | 跳过删除 `ObjectIndex`，仅删除已处理的 `BucketMember` 行 | 守住 G5，零误删新对象 |
| | 16 | `CLEANING` 桶内残留未 Commit 的过期 `PENDING` 占位 | CAS 同时比对 `server_epoch` 和 `bucket_id`，不限对象状态 | 与 `COMMITTED` 一并 CAS 删除 | 防止死占位长期污染 `ObjectIndex` |
| | 17 | 回收 Step 1 / Step 2 / Step 3 中途 Leader 崩溃 | `BucketState` 仍为 `CLEANING` | 新 Leader 重扫剩余 `BucketMember` → `unlink`（忽略 `ENOENT`）→ 删除 `BucketState` | 守住 G6，完全幂等续删 |
| | 18 | GC 节点 ParaStor 挂载异常（`kMissing` / `kError`） | `CheckDfsMount` | 立即中止 `unlink`，桶保留 `CLEANING` 入退避队列并告警 | 守住 G7，绝不删 `BucketState` 留下孤儿文件 |
| | 19 | `unlink` 持续报错（`EIO` / `EACCES`） | POSIX errno | 入 `delete_failure_backoff` 指数退避；积压达上限暂停退役新 `SEALED` 桶 | 防止删不掉文件却清空健康缓存 |
| | 20 | 4,000 Client 长期持有已 `unlink` 桶的打开 fd | Client 按 `file_path`（代际）和 `shard_idx`（桶号）缓存 fd + LRU/空闲 TTL 自动关闭 | 及时关闭冷桶 fd，`Commit` 被拒 `BUCKET_NOT_FOUND` 立即清写 fd | 避免 ParaStor 物理块滞留 |
| **双向对账** | 21 | 挂载点被切换为新目录或误连其他集群 | `.mooncake_dfs_root_identity` 校验失败 | 立即中止对账并触发 P0 告警，不删任何文件或记录 | 守住 G7 |
| | 22 | 存储分区/批量丢失/元数据库回档导致差异飙升 | `|D_dfs_orphan| + |D_db_only| > max(50, ceil(5% * |S_db|))` | 触发对账熔断：只告警打点，本轮不执行任何删除或退役 | 守住 G7，防止灾难性误删 |
| | 23 | 对账扫描到在线 Server 尚未激活入库的预建桶文件 | `file.server_epoch ∈ E_live` | 直接剔除不纳入 `D_dfs_orphan` | 100% 保护活跃预建桶池 |
| | 24 | 对账与并发激活/删除桶竞态 | 先扫 DFS 再扫 DB + 冷静期 + 二次复核 | `CLEANING` 跳过，`D_db_only` 二次 `stat == ENOENT`，`D_dfs_orphan` 删前单点查 DB | 零并发误删 |

---

## 9. 关键配置参数、可观测性与测试验证

### 9.1 推荐默认配置参数

| 模块 | 参数名 | 推荐默认值 | 说明与硬约束 |
| --- | --- | --- | --- |
| 选主 | `gc_leader_lease_ttl_ms` / `renew_ms` | `15000 ms` / `5000 ms` | etcd 选主租约 TTL 与续租周期 |
| 选主 | `orphan_adopt_grace_ms` | `30000 ms` | 成员表全空保护窗，防 Discovery 异常误接管 |
| 扫描与水位 | `high_watermark_buckets` | 按集群配额与单桶容量配置（如 `floor(0.90 * quota / bucket_capacity)`） | `ACTIVE + SEALED > high_watermark_buckets` 触发常规 LRU 淘汰 |
| 扫描与水位 | `eviction_check_interval_ms` | `5000 ms` | GC Leader 周期扫描 `BucketState` 间隔 |
| 保护期 | `pending_ttl_ms` | `30000 ms`（30 秒） | 统一占位有效期（对齐代码库 `DEFAULT_PUT_START_DISCARD_TIMEOUT = 30` 与 [index-store.md](index-store.md)） |
| 保护期 | `clock_skew_grace_ms` | `3000 ms` | 跨节点时钟偏移保护窗 |
| 保护期 | `submission_protection_ms` | `>= pending_ttl_ms + clock_skew_grace_ms`（默认 `33000 ms`） | `SEALED` 桶进入低利用率/常规 LRU 淘汰前的最小封存提交保护期 |
| 保护期 | `gc_retire_grace_period_ms` | `60000 ms` | 进入 `CLEANING` 后至 `unlink` 前的读保护与在途 I/O 宽限期（物理删桶兜底），**硬约束**：`>= read_protection_window_ms + clock_skew_grace_ms` |
| 低利用率 | `low_utilization_threshold` | `0.05` | `allocated_bytes / bucket_capacity < 5%` 触发（`0` 关闭） |
| 低利用率 | `low_utilization_evictions_per_tick` / `attempts` | `1` / `8` | 每轮低利用率优先淘汰限速（独立于高水位） |
| 回收限速 | `max_retire_per_tick` | `16` | 单轮常规 LRU 最多置 `CLEANING` 的桶数 |
| 回收限速 | `max_inflight_cleaning_buckets` | `max(gc_file_delete_concurrency * 2, 16)` | 同时在途 `CLEANING` 桶上限（背压阀） |
| 回收限速 | `max_delete_failure_backlog` | `32` | 删除失败退避队列上限，超限暂停新退役 |
| 回收并发 | `gc_index_cleanup_concurrency` | `8` | 并发执行索引 CAS 清理的桶工作线程数 |
| 回收并发 | `gc_index_delete_batch_keys` | `256` | 单次清理事务展开的最大去重 key 数（按完整子批切分） |
| 回收并发 | `gc_file_delete_concurrency` | `8` | 并发执行 `unlink` + 删 `BucketState` 的工作线程数 |
| 双向对账 | `reconcile_interval_ms` | `1800000 ms`（30 分钟） | 双向集合对账周期 |
| 双向对账 | `reconcile_diff_circuit_breaker` | `max(50, ceil(0.05 * |S_db|))` | 差异熔断阈值，超限只告警不删 |
| 双向对账 | `reconcile_max_actions_per_round` | `32` | 单轮对账最多执行的清理/退役动作数 |
| 双向对账 | `reconcile_orphan_file_cooldown_ms` | `1800000 ms`（30 分钟） | 离线 `server_epoch` 无主文件首次观测后的冷静期 |

### 9.2 核心可观测性指标

统一使用 `moonindex_*` 前缀：

- **选主与扫描**：`moonindex_gc_is_leader`、`moonindex_gc_tick_duration_ms`、`moonindex_gc_bucket_scan_duration_ms`。
- **集群桶数与水位**：`moonindex_cluster_buckets{state=active|sealed|cleaning}`、`moonindex_cluster_high_watermark_buckets`、`moonindex_gc_orphan_buckets_adopted_total`、`moonindex_gc_insufficient_candidates_total`。
- **淘汰与回收**：`moonindex_gc_buckets_retired_total{reason=low_utilization|lru_watermark|physical_file_missing}`、`moonindex_gc_index_entries_deleted_total{outcome=deleted|skipped_superseded}`、`moonindex_gc_member_rows_deleted_total`、`moonindex_gc_buckets_reclaimed_total`、`moonindex_gc_delete_failures_total{stage=mount|unlink|db}`、`moonindex_gc_delete_failure_backlog`。
- **双向对账**：`moonindex_reconcile_duration_ms`、`moonindex_reconcile_diff_total{side=dfs_orphan|db_only}`、`moonindex_reconcile_skipped_live_precreated_total`、`moonindex_reconcile_circuit_breaker_tripped_total`、`moonindex_reconcile_actions_total{action=unlink_orphan|clean_missing}`。

### 9.3 故障注入与验证矩阵

1. **按桶数高水位 LRU 与提交保护期**：令 `ACTIVE + SEALED > high_watermark_buckets`，验证仅淘汰已过 30s + 时钟偏差保护期且 `last_access_ms` 最早的 `SEALED` 桶；验证 `Exist` 命中不推迟淘汰、未入库预建桶与 `CLEANING` 桶不计入高水位、候选不足时不淘汰 `ACTIVE` 桶。
2. **低利用率优先淘汰（独立于高水位）**：在低于高水位时构造 1 个写入 2% 即封存的 `SEALED` 桶，验证在 30s+ 保护期内不被淘汰，期满后每轮限速淘汰 1 个；构造 `allocated_bytes == UINT64_MAX` 的孤儿封存桶，验证跳过低利用率走常规 LRU。
3. **先按 `BucketMember` CAS 删索引后删文件（G5、G6）**：淘汰桶 `B1` 前将同 key 写入新桶 `B2` 并留存过期 `PENDING` 占位；验证满宽限期后先清空全部 `BucketMember(B1, *)` 与指向 `B1` 的 `ObjectIndex`（含 `PENDING`），`B2` 的正向记录完好，再 `unlink` 文件并删除 `BucketState(B1)`；注入清理事务 `COMMIT_RESULT_UNKNOWN`，验证重扫不跳过未确认子批。
4. **GC Leader 宕机断点续删**：分别在 Step 1（删一半子批）、Step 2（已 `unlink` 未删 `BucketState`）强杀 Leader，验证新 Leader 扫描 `CLEANING` 桶幂等续删完成。
5. **孤儿 `ACTIVE` 桶接管与 Discovery 空表保护**：模拟新 Leader 未完成 Discovery 同步不接管任何桶；同步完成后强杀某 Server，验证其 `ACTIVE` 桶按 `st_blocks * 512` 估算 `allocated_bytes` 后置 `SEALED`（文件缺失则直接置 `CLEANING`）。
6. **挂载异常与删除积压背压**：注入 `CheckDfsMount == kMissing` 或 `unlink` 返回 `EIO`，验证中止 `unlink`、不删 `BucketState`，且积压满后暂停退役健康 `SEALED` 桶。
7. **双向对账与在线预建池保护**：
   - 在线 Server 的预建池空文件（DB 无记录但 `server_epoch ∈ E_live`）验证 100% 跳过不删；
   - 放置离线 `server_epoch` 无主桶文件与无关文件 `notes.txt`，验证无关文件被白名单忽略、无主文件经冷静期二次复核且单点查 DB 不存在后被 `unlink`；
   - 手动删除 1 个 `SEALED` 桶文件，验证二次 `stat == ENOENT` 后置 `CLEANING` 并完成 CAS 清理；
   - 构造超过 `max(50, 5% * |S_db|)` 的差异或篡改 `.mooncake_dfs_root_identity`，验证触发熔断/中止只告警不删。
