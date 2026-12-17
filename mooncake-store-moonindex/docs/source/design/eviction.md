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
4. **先标记 `CLEANING` 并立即分发全集群，并行执行「立刻删元数据 + 延迟 30s 删桶文件」，双完成后删 `BucketState`**：
   - GC Leader 在 TiKV/FDB 中原子将目标桶置为 `CLEANING`（写入 `state_changed_ms = now_ms`，立即阻断全集群新读取与迟到提交），**无需干等宽限期**，当轮直接通过 Server 间定向 RPC 将回收任务均匀**分发给集群内所有健康 `READY` Server（含自身）并行执行**；
   - 被分配的 Worker Server 并行推进两件事：**① 立刻删元数据**（按 `(server_epoch, bucket_id)` 前缀分页扫描逐 key 空值表 `BucketMember(server_epoch, bucket_id, object_key)`，每事务取有界行数直接从 Key 提取 `object_key`，在事务内重查 `BucketState == CLEANING` 与 `ObjectIndex`，CAS 删除代际和桶号均匹配的正向记录（含过期 `PENDING`）及本批 `BucketMember` 行）与 **② 延迟 30s 删桶文件**（以 `state_changed_ms` 计时等待满 **30 秒**读保护宽限期后，校验挂载健康与 `BucketState == CLEANING` 再执行 `unlink` 保护在途读；仅对已确认物理缺失的桶跳过等待）；
   - **只有当「桶文件 `unlink` 成功（或 `ENOENT`）」且「同事务确认 `BucketMember` 为空」两者全部完成后，才原子删除 `BucketState` 记录**。
5. **单 GC Leader 调度分发 + 全 Server 执行 + 30 分钟双向集合对账**：
   - 复用现有 `EtcdLeaderCoordinator` 选出唯一 GC Leader 负责扫描选桶、状态跃迁、任务分发与故障重派；全部健康 `READY` Server 共同承担 DFS 文件删除与元数据清理，消除单机回收瓶颈；Worker 宕机或 GC Leader 切主后，未完成的 `CLEANING` 桶均由 Leader 重新分发幂等续做。
   - 每 30 分钟由 GC Leader 执行一次 DFS 与 `BucketState` 的双向集合对账（先扫 DFS 再扫 DB），结合 DFS 文件名中的 `server_epoch` 与 `ServiceDiscovery` 活跃成员列表自动排除在线 Server 的活跃预建池，防止误删未入库预建文件。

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
| **G4** | 物理删文件严格遵守 30s 读保护延迟 | 进入 `CLEANING` 后，元数据清理可立即启动，但物理文件 `unlink` 必须延迟等待 `now_ms - state_changed_ms >= gc_retire_grace_period_ms`（默认 **30s**，满足 `>= read_protection_window_ms + clock_skew_grace_ms`）后才执行，确保在途读安全完成。 |
| **G5** | CAS 删索引绝不误伤新副本 | 清理 `CLEANING` 桶内 `ObjectIndex`（含 `COMMITTED` 与残留/过期 `PENDING`）时，在事务内重查 `BucketState == CLEANING` 与当前正向记录，仅当正向记录的 `server_epoch` 和 `bucket_id` 分别匹配待清理桶时删除；若已被新写入接管指向新桶，只删除已处理的 `BucketMember` 行。 |
| **G6** | 双条件收尾删 `BucketState`，终态无孤儿 | 回收 `CLEANING` 桶严格遵循「GC Leader 置 `CLEANING` 并立即分发 → Worker 并行『立刻按 `BucketMember` 分批 CAS 删元数据』+『延迟满 30s 后校验挂载健康再 `unlink` 桶文件』→ **文件删除成功且同事务确认 `BucketMember` 为空后删除 `BucketState`**」；任一分支未完成前保留 `CLEANING` 支持跨节点断点续做，终态不留墓碑。 |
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
- **`BucketMember`**：采用**逐 key 空值**结构，Key 依次为 `server_epoch`（8 B）、`bucket_id`（4 B）、完整 `object_key`（变长），Value 为空（`0 B`）；每个实际分配到该桶的 key 对应 1 行，在 `Begin` 时与 `ObjectIndex(PENDING)` 同事务写入（同桶超时重写自动覆盖去重）。

### 3.2 桶完整生命周期状态机

```mermaid
stateDiagram-v2
    [*] --> ACTIVE : "预建池（不入库）弹出，首个 Begin 激活写入 BucketState"
    ACTIVE --> SEALED : "正常切桶 / 优雅下线（固化 mem_tail）/ GC 孤儿接管（st_blocks 估算或 UINT64_MAX）"
    ACTIVE --> CLEANING : "缺失桶复核或对账二次 stat ENOENT 紧急退役"
    SEALED --> CLEANING : "低利用率优先淘汰 / 高水位 LRU 淘汰 / 缺失桶复核或对账 ENOENT"
    CLEANING --> [*] : "立即分发至健康 Server：并行立即 CAS 删元数据 + 延迟 30s 后 unlink 文件，双完成后删 BucketState"
```

---

## 4. GC Leader 选举与分布式并行回收架构

### 4.1 选主、初始化、失主与全集群分工

1. **选举机制**：集群内全部 `READY` Server（≤ 20 台）复用 `EtcdLeaderCoordinator`，在独立 etcd 目录 `/moonindex/{cluster}/gc_leader` 上竞争唯一 Leader 锁（租约 TTL 默认 `15s`，每 `5s` 续租）。
2. **职责解耦（Leader 调度 + 全 Server 执行）**：
   - **GC Leader（1 台）**：负责周期扫描 `BucketState`、孤儿 `ACTIVE` 桶接管、低利用率/高水位 LRU 选桶置 `CLEANING`、维护全集群在途回收分发账本、Worker 失败退避与超时重派，以及每 30 分钟执行双向集合对账；
   - **全部健康 `READY` Server（含 Leader 自身，最多 20 台）**：接收 GC Leader 通过 Server 间定向 RPC（见 [routing.md](routing.md) §4.3）派发的 `ReclaimBucket` 任务，在各自独立的低优先级后台回收线程池与低优 DB 配额中并行执行「立刻删 key 元数据 + 延迟 30s 后删桶文件」，两者均完成后删除 `BucketState`，将 DFS 删除与 DB 清理吞吐线性扩展至全集群。
3. **当选初始化（防误判孤儿桶）**：
   - 新当选 GC Leader 必须先确认本机 `ServiceDiscovery`（Range + Watch）已完成全量成员同步且快照有效，才允许启动孤儿桶接管、任务分发与 30 分钟双向对账（防止刚启动成员表为空时误将全集群在线 `ACTIVE` 桶当孤儿封存，或误删在线 Server 的预建文件）。
4. **失主与优雅退出**：
   - `on_leadership_lost` 回调触发时立即置位 `is_leader_ = false`，停止发起新的退役事务、分发 RPC 与对账，并清空本地内存分发账本；
   - 各 Worker 上已在途的 `unlink` 与单批 CAS 清理事务因均针对 `CLEANING` 桶且具备条件校验与幂等性，自然收尾或安全退出，绝不破坏数据一致性；
   - Server 进入 `DRAINING` 优雅下线时主动调用 `ReleaseLeadership` 触发快速切主，同时拒绝接收新的 `ReclaimBucket` 派发。
5. **前后台资源隔离**：所有 Server（含 GC Leader）均继续处理前台读写 RPC，GC 调度、文件删除、索引清理与对账全部运行在独立低优先级线程池与独立后台 DB 并发配额中，**绝不挤压 20 ms 读 / 100 ms 写均值与 P99/P99.9 尾延迟基线**。

### 4.2 GC Leader 调度分发与 Worker 并发执行架构

```mermaid
flowchart LR
    ETCD["etcd（选主 + 成员 Range/Watch）"] --> COORD["EtcdLeaderCoordinator（唯一 GC Leader）"]
    DISC["ServiceDiscovery 活跃 READY 成员与 epoch 快照"] --> SCHED
    DISC --> RECON
    COORD -->|"is_leader == true"| SCHED["GC 周期调度器（每 5s）"]
    COORD -->|"is_leader == true"| RECON["双向集合对账器（每 30m）"]

    SCHED -->|"1. 扫 BucketState"| DB_SCAN["低优 DB 扫描配额"]
    SCHED -->|"2. 孤儿封存 / 低利用率 / 高水位 LRU 置 CLEANING"| DB_TX["低优 DB 写事务配额"]
    SCHED -->|"3. CLEANING 桶立即按负载分发"| DISP["任务分发器（inflight_reclaim_tasks + 退避队列）"]

    DISP -->|"定向 RPC ReclaimBucket（校验 epoch）"| W1["Server 1 后台回收池"]
    DISP -->|"定向 RPC ReclaimBucket（校验 epoch）"| W2["Server 2 后台回收池"]
    DISP -->|"定向 RPC ReclaimBucket（校验 epoch）"| WN["Server N 后台回收池"]

    W1 -->|"分支 A: 立刻 BucketMember CAS 删元数据"| DB_DEL["各 Server 独立低优 DB 清理配额"]
    W2 -->|"分支 A: 立刻 BucketMember CAS 删元数据"| DB_DEL
    WN -->|"分支 A: 立刻 BucketMember CAS 删元数据"| DB_DEL

    W1 -->|"分支 B: 延迟 30s 后 CheckDfsMount + unlink"| DFS["ParaStor DFS"]
    W2 -->|"分支 B: 延迟 30s 后 CheckDfsMount + unlink"| DFS
    WN -->|"分支 B: 延迟 30s 后 CheckDfsMount + unlink"| DFS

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

## 6. `CLEANING` 桶全集群分发与回收执行流程

阶段 D 遍历本轮扫描到的全部 `CLEANING` 桶，**无需干等 30s 读保护宽限期**，直接由 **GC Leader 均匀分发给集群内所有健康 `READY` Server（含自身）并行回收**（代际和桶号均相同的桶同时至多有 1 个在途回收任务）。

### 6.1 Server 间分发协议（`ReclaimBucket`）与调度规则

复用 [routing.md](routing.md) §4.3 的 Server 间定向调用机制（指定目标 `server_id` 与 `epoch`，禁止随机改投）：

```cpp
struct ReclaimBucketRequest {
    uint64_t target_epoch;          // 期望目标 Server 的注册代际，接收端核对防发错旧实例
    uint64_t server_epoch;          // 待回收桶的创建注册代际
    uint32_t bucket_id;             // 待回收桶的本地桶号（Worker 按统一规则拼接文件名）
    int64_t state_changed_ms;       // 进入 CLEANING 的时间戳（供接收端二次复核宽限期）
    bool skip_grace_period;         // 仅经健康挂载复核文件已 ENOENT 缺失的紧急退役桶置 true
};

struct ReclaimBucketResponse {
    ErrorCode status;               // OK（已受理或已完成）/ UNAVAILABLE_IN_CURRENT_STATUS（非 READY 或回收池满）/ INTERNAL_ERROR
    std::string detail;
};
```

**GC Leader 分发与容错规则**：
1. **单桶唯一在途**：GC Leader 内存维护 `inflight_reclaim_tasks[(server_epoch, bucket_id)] = (target_server, target_epoch, dispatched_at_ms)`，同一 `(server_epoch, bucket_id)` 同一时刻只派发给 1 台 Worker Server；
2. **负载均衡选目标**：从 `ServiceDiscovery` 中选取所有健康 `READY` Server（含自身；本机入选直接投递本地回收池免网络 RPC），优先选择当前在途任务数最少且未超过单机上限 `worker_reclaim_concurrency`（默认 `4`）的实例；
3. **完成回收、失败退避与宕机重派**：
   - Worker 异步执行完成后回报结果（或在下一轮 `BucketState` 扫描发现该 `(server_epoch, bucket_id)` 已消失即自然清账）；
   - 若 Worker 返回挂载异常、`unlink` 失败或池满，GC Leader 从在途表移除并将该桶写入 `delete_failure_backoff`（单机挂载异常时同时标记避开该故障 Worker，重派给其他健康 Server）；
   - 若目标 Worker 宕机/下线（`ServiceDiscovery` 消失或 `epoch` 变化）或任务超时超过 `reclaim_dispatch_timeout_ms`（默认 `180s`）仍见 `BucketState == CLEANING`，GC Leader 清理原在途记录并在下一轮重新分发给另一台健康 Server。

### 6.2 并行回收流程（标记 `CLEANING` → 立刻删元数据 + 延迟 30s 删文件 → 双完成后删 `BucketState`）

```mermaid
flowchart TD
    IN["GC Leader 扫描到 BucketState(B) == CLEANING"] --> DISP["立即选最少负载的健康 READY Server，定向派发 ReclaimBucket(server_epoch, bucket_id, state_changed_ms)"]
    DISP --> VERIFY["Worker 复核本机 READY、target_epoch 与 BucketState(B) == CLEANING"]

    VERIFY --> META["分支 A（立刻删 key 元数据）：按 (server_epoch, bucket_id) 前缀分页扫描 BucketMember（limit=256）"]
    META --> EMPTY{"BucketMember 扫描为空？"}
    EMPTY -->|"否"| CAS["事务内从 Key 提取 object_key：重查 BucketState==CLEANING，批读 ObjectIndex，仅删代际和桶号都匹配 B 的正向记录（含 PENDING）并删本批 BucketMember 行"]
    CAS --> UNK{"事务结果未知？"}
    UNK -->|"是"| RESCAN["从本批起点重新扫描，不跳过未确认行"]
    RESCAN --> META
    UNK -->|"否（成功）"| META
    EMPTY -->|"是"| META_OK["分支 A 完成（元数据已清空）"]

    VERIFY --> GRACE{"分支 B（延迟删桶文件）：已满 30s 读保护宽限期（now_ms - state_changed_ms >= 30s）或已确认缺失？"}
    GRACE -->|"否"| DELAY["入 Worker 延迟定时器/队列等待至 state_changed_ms + 30s"]
    DELAY --> MNT
    GRACE -->|"是"| MNT{"CheckDfsMount == kPresent 且 BucketState(B) == CLEANING？"}
    MNT -->|"否（挂载异常）"| FAIL["保留 CLEANING，回报 Leader 入退避队列或改派其他健康 Server（绝不删 BucketState）"]
    MNT -->|"是"| UNLINK["unlink(bucket_{server_epoch}_{bucket_id:06d}.data)"]
    UNLINK --> URES{"返回 OK 或 ENOENT？"}
    URES -->|"否（EIO / EACCES / ESTALE）"| FAIL
    URES -->|"是"| FILE_OK["分支 B 完成（桶文件已删除）"]

    META_OK --> JOIN{"分支 A 与分支 B 是否均已完成？"}
    FILE_OK --> JOIN
    JOIN -->|"是"| STEP4["最终事务：同事务复核 BucketState(B)==CLEANING 且 Scan(BucketMember, prefix, limit=1) 为空 -> 删除 BucketState(B)"]
    STEP4 --> DONE["回收完成"]
```

**关键实现细节与并发安全证明**：

1. **为什么要「先标记 `CLEANING`，再立刻删元数据，同时延迟 30s 删桶文件，最后双条件收尾删 `BucketState`」？**
   - **重叠等待窗口、提速回收**：桶一旦置为 `CLEANING`（Step 1），全集群所有新 `Get`/`Exist` 查 `BucketState` 均直接返回 `OBJECT_NOT_FOUND`、迟到 `Commit` 均被拒绝返回 `BUCKET_NOT_FOUND`、新 `Begin` 视原桶已退役直接分配新桶覆盖。已经在读的 Client 持有的是 `file_path`（代际）+ `shard_idx`（桶号）+ `offset`，**不依赖 `ObjectIndex`**，因此删元数据无需等待，可与 **30 秒** 读保护延迟（保护在途读）完全并行重叠！
   - **严格保护在途读（G4）**：物理文件 `unlink` 绝不会早于 `state_changed_ms + gc_retire_grace_period_ms`（默认 **30s**，满足 `>= read_protection_window_ms(25s) + clock_skew_grace_ms(3s)`）执行（仅对经健康挂载复核 `stat == ENOENT` 确认文件已物理消失的紧急退役桶，可跳过 30s 等待）。
   - **双条件收尾，零孤儿文件、零孤儿索引（G6）**：无论「分支 A 删元数据」先完成（等 30s 到点再删文件），还是「分支 B 满 30s 删文件」先完成（等元数据清完），在两者**全部完成之前，`BucketState(B)` 始终保留 `CLEANING` 不删**。若 `CheckDfsMount` 异常或 `unlink` 报错，绝不删除 `BucketState(B)`，确保后续重派能补删桶文件。
2. **按前缀分页 CAS 删除逐 key 反向表与正向索引（G5、G6）**：
   - `BucketMember` 为逐 key 空值行，按 `(server_epoch, bucket_id)` 前缀分页扫描，每事务固定读取 `limit = gc_index_delete_batch_keys`（默认 `256` 行，或按字节预算截断，严格低于 FDB 10 MB / 5s 硬限）；
   - 直接从扫描结果的 Key 中提取 `object_key`（同桶内天然无重复，无需解码 Value 或做批内去重），在事务内**重查 `BucketState(B) == CLEANING`**（TiKV 适配器需加锁复核，防写偏序）并批查 `ObjectIndex(keys)`；
   - 仅当正向记录的 `server_epoch` 和 `bucket_id` 与 B 的两列均一致时删除该正向记录（同时覆盖 `COMMITTED` 与过期/残留 `PENDING`）；若已指向其他新桶 `B2` 则保留 `ObjectIndex` 不动；无论是否删除正向记录，同一事务内删除本批已处理的 `BucketMember` 行；
   - 若事务返回**结果未知**，严禁推进游标跳过，重新从本批起点扫描重试（全流程天然幂等）。
3. **最终删 `BucketState` 的防并发空检**：
   - 仅当本机已确认 `unlink` 返回 `OK` 或 `ENOENT`，且**在同一事务内复核 `BucketState(B) == CLEANING` 与 `Scan(BucketMember, prefix, limit=1)` 为空**后，才执行 `Delete(BucketState(B))`。即使极端超时重派导致 2 台 Worker 短暂并行处理同一个 `CLEANING` 桶，也绝不会在文件尚未删除或 `BucketMember` 尚未清空前提前删掉 `BucketState(B)`；后完成者见 `BucketState(B)` 已不存在即幂等返回成功。
4. **Worker / Leader 任意节点宕机断点续做**：
   - **Worker 宕机在「元数据已删完、但 30s 延迟 `unlink` 尚未执行」**：`BucketState` 仍为 `CLEANING`，Leader 感知下线或超时后重派给另一台健康 Server，新 Worker 扫 `BucketMember` 为空、满 30s 后执行 `unlink` 再删 `BucketState`；
   - **Worker 宕机在「满 30s 已 `unlink`、但元数据尚未删完」**：重派后的新 Worker 复核已满 30s 后重跑 `unlink` 得 `ENOENT`（幂等视作已删），继续删完剩余 `BucketMember`/`ObjectIndex`，确认空后删 `BucketState`；
   - **GC Leader 宕机切主**：新 Leader 扫描 `BucketState` 仍能看到所有 `CLEANING` 桶并重新分发给全集群健康 Server，无缝续做。
5. **待删积压与失败退避保护**：
   - 回收失败时由 Leader 写入 `delete_failure_backoff` 指数退避（`5s -> 10s -> ... -> 300s`；单台 Worker 挂载异常时直接排除该 Worker 改派其他健康 Server）；
   - 当 `cleaning_count >= max_inflight_cleaning_buckets`（默认 `max(worker_reclaim_concurrency * active_servers, 32)`）或失败积压达 `max_delete_failure_backlog`（默认 `32`）时，阶段 B/C 暂停将新 `SEALED` 桶置 `CLEANING`，防止 DFS 故障期间把健康缓存全数退役导致雪崩。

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
   - **并发清理删除**（`CLEANING` → 并行删元数据 + 延迟 30s 后 `unlink` → 双完成后删 `BucketState`）：在等 30s 删文件期间 DFS 与 DB 均有该桶（零差异）；若 `unlink` 已完成而 `BucketState` 仍为 `CLEANING`，落入 `D_db_only` 直接跳过 `CLEANING`；若 `unlink` 前扫到 DFS、随后 `BucketState` 被删，落入 `D_dfs_orphan` 后经冷静期复核与 `unlink` 得 `ENOENT` 无害。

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
| **索引与文件回收** | 13 | 超大 `CLEANING` 桶清理触发事务大小/超时上限 | 按 `(server_epoch, bucket_id)` 前缀分页（`limit = 256` 行/批） | 严格低于 FDB 10 MB / 5s 硬限；超限自动缩减单批行数重试 | 绝不触发大事务失败 |
| | 14 | 清理事务返回 `COMMIT_RESULT_UNKNOWN` | 适配器返回结果未知 | 不推进游标，从本批起点重扫重做（幂等） | 守住 G6，绝不漏删正向/反向索引 |
| | 15 | CAS 删 `ObjectIndex` 时同 key 已被新桶 `B2` 接管 | 正向记录的代际或桶号与 B1 不同 | 跳过删除 `ObjectIndex`，仅删除已处理的 `BucketMember` 行 | 守住 G5，零误删新对象 |
| | 16 | `CLEANING` 桶内残留未 Commit 的过期 `PENDING` 占位 | CAS 同时比对 `server_epoch` 和 `bucket_id`，不限对象状态 | 与 `COMMITTED` 一并 CAS 删除 | 防止死占位长期污染 `ObjectIndex` |
| | 17 | Worker 回收中途宕机（元数据已删但 30s 延迟未到，或 `unlink` 后元数据未删完）或 GC Leader 切主 | Worker 下线/超时或 `BucketState` 仍为 `CLEANING` | GC Leader（或新 Leader）将 `CLEANING` 桶重新分发给另一台健康 Server：续删剩余 `BucketMember`/`ObjectIndex` 并等满 30s 后执行 `unlink`（已删遇 `ENOENT` 幂等跳过）→ 双条件满足后删 `BucketState` | 守住 G6，跨节点完全幂等续删 |
| | 18 | 某台 Worker Server 的 ParaStor 挂载异常（`kMissing` / `kError`） | `CheckDfsMount` | Worker 在延迟 30s 删文件分支立即中止并返回失败（**绝不删除 `BucketState`**），Leader 保留 `CLEANING`、排除该故障 Worker 并改派给其他健康 Server 补删文件（全集群异常时入退避并告警） | 守住 G6、G7，绝不留孤儿文件 |
| | 19 | `unlink` 持续报错（`EIO` / `EACCES`） | POSIX errno | Worker 保留 `CLEANING` 不删 `BucketState`，Leader 入 `delete_failure_backoff` 指数退避；积压达上限暂停退役新 `SEALED` 桶 | 防止删不掉文件却清空健康缓存 |
| | 20 | 极端超时重派导致 2 台 Worker 短暂并行回收同 1 个 `CLEANING` 桶 | 超时重派并发 | `unlink`（含 `ENOENT`）与 `BucketMember` CAS 均天然幂等；最终删除 `BucketState` 必须先确认 `unlink` 成功且同事务校验 `Scan(BucketMember, prefix, limit=1)` 为空，绝不提前删 `BucketState` | 守住 G5、G6，并发回收零误删 |
| | 21 | 4,000 Client 长期持有已 `unlink` 桶的打开 fd | Client 按 `file_path`（代际）和 `shard_idx`（桶号）缓存 fd + LRU/空闲 TTL 自动关闭 | 及时关闭冷桶 fd，`Commit` 被拒 `BUCKET_NOT_FOUND` 立即按代际和桶号清写 fd | 避免 ParaStor 物理块滞留 |
| **双向对账** | 22 | 挂载点被切换为新目录或误连其他集群 | `.mooncake_dfs_root_identity` 校验失败 | 立即中止对账并触发 P0 告警，不删任何文件或记录 | 守住 G7 |
| | 23 | 存储分区/批量丢失/元数据库回档导致差异飙升 | `|D_dfs_orphan| + |D_db_only| > max(50, ceil(5% * |S_db|))` | 触发对账熔断：只告警打点，本轮不执行任何删除或退役 | 守住 G7，防止灾难性误删 |
| | 24 | 对账扫描到在线 Server 尚未激活入库的预建桶文件 | `file.server_epoch ∈ E_live` | 直接剔除不纳入 `D_dfs_orphan` | 100% 保护活跃预建桶池 |
| | 25 | 对账与并发激活/删除桶竞态 | 先扫 DFS 再扫 DB + 冷静期 + 二次复核 | `CLEANING` 跳过（含已 `unlink` 正在删元数据的窗口），`D_db_only` 二次 `stat == ENOENT`，`D_dfs_orphan` 删前单点查 DB | 零并发误删 |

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
| 保护期 | `gc_retire_grace_period_ms` | `30000 ms`（30 秒） | 进入 `CLEANING` 后延迟执行物理 `unlink` 的读保护宽限期（保护在途读），**硬约束**：`>= read_protection_window_ms + clock_skew_grace_ms`（如 `25s + 3s`） |
| 低利用率 | `low_utilization_threshold` | `0.05` | `allocated_bytes / bucket_capacity < 5%` 触发（`0` 关闭） |
| 低利用率 | `low_utilization_evictions_per_tick` / `attempts` | `1` / `8` | 每轮低利用率优先淘汰限速（独立于高水位） |
| 回收限速 | `max_retire_per_tick` | `16` | 单轮常规 LRU 最多置 `CLEANING` 的桶数 |
| 回收限速 | `max_inflight_cleaning_buckets` | `max(worker_reclaim_concurrency * active_servers, 32)` | 全集群同时在途 `CLEANING` 桶上限（背压阀） |
| 回收限速 | `max_delete_failure_backlog` | `32` | 删除失败退避队列上限，超限暂停新退役 |
| 分发与并发 | `worker_reclaim_concurrency` | `4` | 单台健康 `READY` Server 同时并发回收的 `CLEANING` 桶上限（20 台集群总并发达 80 桶） |
| 分发与并发 | `reclaim_dispatch_timeout_ms` | `180000 ms`（3 分钟） | GC Leader 派发给 Worker 后的超时重派阈值 |
| 分发与并发 | `gc_index_delete_batch_keys` | `256` | 单次清理事务按 `(server_epoch, bucket_id)` 前缀扫描的最大 `BucketMember` 行数 |
| 双向对账 | `reconcile_interval_ms` | `1800000 ms`（30 分钟） | 双向集合对账周期 |
| 双向对账 | `reconcile_diff_circuit_breaker` | `max(50, ceil(0.05 * |S_db|))` | 差异熔断阈值，超限只告警不删 |
| 双向对账 | `reconcile_max_actions_per_round` | `32` | 单轮对账最多执行的清理/退役动作数 |
| 双向对账 | `reconcile_orphan_file_cooldown_ms` | `1800000 ms`（30 分钟） | 离线 `server_epoch` 无主文件首次观测后的冷静期 |

### 9.2 核心可观测性指标

统一使用 `moonindex_*` 前缀：

- **选主与扫描**：`moonindex_gc_is_leader`、`moonindex_gc_tick_duration_ms`、`moonindex_gc_bucket_scan_duration_ms`。
- **集群桶数与水位**：`moonindex_cluster_buckets{state=active|sealed|cleaning}`、`moonindex_cluster_high_watermark_buckets`、`moonindex_gc_orphan_buckets_adopted_total`、`moonindex_gc_insufficient_candidates_total`。
- **分发、淘汰与回收**：`moonindex_gc_buckets_retired_total{reason=low_utilization|lru_watermark|physical_file_missing}`、`moonindex_gc_reclaim_dispatched_total{target_server, result=ok|rejected|timeout}`、`moonindex_gc_worker_inflight_reclaims`、`moonindex_gc_index_entries_deleted_total{outcome=deleted|skipped_superseded}`、`moonindex_gc_member_rows_deleted_total`、`moonindex_gc_buckets_reclaimed_total`、`moonindex_gc_delete_failures_total{stage=mount|unlink|db}`、`moonindex_gc_delete_failure_backlog`。
- **双向对账**：`moonindex_reconcile_duration_ms`、`moonindex_reconcile_diff_total{side=dfs_orphan|db_only}`、`moonindex_reconcile_skipped_live_precreated_total`、`moonindex_reconcile_circuit_breaker_tripped_total`、`moonindex_reconcile_actions_total{action=unlink_orphan|clean_missing}`。

### 9.3 故障注入与验证矩阵

1. **按桶数高水位 LRU 与提交保护期**：令 `ACTIVE + SEALED > high_watermark_buckets`，验证仅淘汰已过 30s + 时钟偏差保护期且 `last_access_ms` 最早的 `SEALED` 桶；验证 `Exist` 命中不推迟淘汰、未入库预建桶与 `CLEANING` 桶不计入高水位、候选不足时不淘汰 `ACTIVE` 桶。
2. **低利用率优先淘汰（独立于高水位）**：在低于高水位时构造 1 个写入 2% 即封存的 `SEALED` 桶，验证在 30s+ 保护期内不被淘汰，期满后每轮限速淘汰 1 个；构造 `allocated_bytes == UINT64_MAX` 的孤儿封存桶，验证跳过低利用率走常规 LRU。
3. **全集群分发与「标记 `CLEANING` → 立刻删元数据 + 延迟 30s 删文件 → 双完成后删 `BucketState`」（G4、G5、G6）**：淘汰桶 `B1` 前将同 key 写入新桶 `B2` 并留存过期 `PENDING` 占位；验证 GC Leader 置 `CLEANING` 后**立即**将回收任务均匀分发至多台健康 Server，Worker 立即按 `(server_epoch, bucket_id)` 前缀分页扫描逐 key 空值 `BucketMember` 并 CAS 清空代际和桶号均匹配 `B1` 的 `ObjectIndex`（含 `PENDING`）且 `B2` 完好，同时物理文件在满 **30s** 读保护宽限期前绝不被 `unlink`（保护在途读），满 30s 后执行 `unlink` 并在双条件均满足时删除 `BucketState(B1)`；注入清理事务 `COMMIT_RESULT_UNKNOWN`，验证重扫不跳过未确认行。
4. **Worker 与 GC Leader 宕机断点续删 + 并发重派安全**：分别在「元数据已删完、30s 延迟删文件前」和「满 30s 已 `unlink`、元数据未删完」时强杀 Worker（及强杀 GC Leader），验证 Leader（或新 Leader）将 `CLEANING` 桶重派给另一台健康 Server 幂等续删完成；模拟 2 台 Worker 同时处理同一 `CLEANING` 桶，验证不会在文件未删或 `Scan(BucketMember, prefix, limit=1)` 未空前提前删除 `BucketState`。
5. **孤儿 `ACTIVE` 桶接管与 Discovery 空表保护**：模拟新 Leader 未完成 Discovery 同步不接管任何桶；同步完成后强杀某 Server，验证其 `ACTIVE` 桶按 `st_blocks * 512` 估算 `allocated_bytes` 后置 `SEALED`（文件缺失则直接置 `CLEANING` 并分发清理）。
6. **单机挂载异常改派与删除积压背压**：向某台 Worker 注入 `CheckDfsMount == kMissing` 或 `unlink` 返回 `EIO`，验证该 Worker 在延迟删文件分支中止且**保留 `CLEANING` 不删 `BucketState`**，Leader 改派给其他健康 Server 补删文件并完成回收；全集群挂载异常时验证退避并暂停退役健康 `SEALED` 桶。
7. **双向对账与在线预建池保护**：
   - 在线 Server 的预建池空文件（DB 无记录但 `server_epoch ∈ E_live`）验证 100% 跳过不删；
   - 放置离线 `server_epoch` 无主桶文件与无关文件 `notes.txt`，验证无关文件被白名单忽略、无主文件经冷静期二次复核且单点查 DB 不存在后被 `unlink`；
   - 手动删除 1 个 `SEALED` 桶文件，验证二次 `stat == ENOENT` 后置 `CLEANING` 并完成 CAS 清理；
   - 构造超过 `max(50, 5% * |S_db|)` 的差异或篡改 `.mooncake_dfs_root_identity`，验证触发熔断/中止只告警不删。
