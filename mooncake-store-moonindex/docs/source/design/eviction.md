# MoonIndex 单副本 · 全局容量管理与整桶淘汰（GC）详细设计

[返回文档目录](../../README.md)

[整体架构](architecture.md) · [设计基线](baseline.md) · [服务发现与路由](routing.md) · [内存索引与桶状态](index-store.md) · [写入路径](write-path.md) · [读路径](read-path.md)

本文定义单副本架构下的 GC Leader 选举、每 5 秒属主轻量封存桶摘要上报、每 30 秒精确全局 LRU 选桶与单点下发 `EvictBuckets`、单机 85%/95% 两档内存自保防线、属主一步逻辑失效与双路并行回收，以及基于 `{root}/epoch_{server_epoch}/bucket_{bucket_id:06d}.data` 的双层目录对账与故障恢复协议。

## 1. 设计范围与核心决策

### 1.1 五项核心设计决策

1. **彻底移除跨机淘汰共识**：单副本下任意桶只被唯一属主进程引用，取消两级退役 Bitmap、etcd 持久化批次任务、全员 ACK 汇总及 `exit/{UUID}` 驱逐指令；etcd 仅承担注册租约与 GC Leader 选主，常态零业务写。
2. **轻量属主摘要 + 精确全局 LRU**：百亿对象（约 30.5 万桶）均摊至 20 台后，每台仅持有约 1.53 万本机桶。各 Server 每 5 秒上报本机封存桶摘要（全群 **< 1.0 MB/s**，无需跨机取 `max` 合并）；GC Leader 每 30 秒从封存满 33 秒的桶中先淘汰低利用率桶，再按全局最老访问时间补足高水位差额，按属主单点下发 `EvictBuckets`。
3. **单机内存两档自保防线**：因无外部引用，单台 Server 内存（双口径取大值）触及 **85%（170 GB）** 时独立按本地 LRU 淘汰冷桶，触及 **95%（190 GB）** 时拒写新 `BatchPutStart` 防 OOM，即使 Leader 切主或上报断连仍独立自保。
4. **一步逻辑失效 + 双路并行回收**：属主在桶独占锁内将状态不可逆置为 `RETIRING` 并排空微秒级查表即完成全群逻辑失效；随后**路径 A（异步扫 `BucketArena` 释放内存）**与**路径 B（本机单调时钟等满 30 秒直接 `unlink`）**并行推进，删盘失败留本机 `CLEANING` 退避队列重试。
5. **双层目录对账与分开设防**：
   - **第一层（每 30 秒随 GC 周期）· 离线 `epoch_*` 顶层目录巡检**：低成本扫顶层目录并线性一致核对 etcd `epochs/`，确认离线 UUID 满本机单调时钟 30 秒后限速整批删除目录，**不套用 5% 文件数熔断**（支持单机崩溃 ~1.53 万文件与全群重启 ~30.5 万文件自动回收）；
   - **第二层（默认每 30 分钟，可配置）· 在线桶文件全量对账**：核对在线 `epoch_{uuid}/` 子目录与属主桶清单，100% 保护在线预建池，并保留 `max(50, ceil(5% × 在线桶数))` 差异熔断。

### 1.2 现有代码复用边界

| 能力 | Store 参考实现 | MoonIndex Server 实现要求 |
| --- | --- | --- |
| GC Leader 选举与租约监控 | `EtcdLeaderCoordinator` | 使用独立 etcd 目录 `/moonindex/{cluster}/gc_leader`（15 s TTL / 5 s 续租）与失主回调 |
| 属主发现与定向下发 | `ServiceDiscovery` | Range + Watch 跟踪 `servers/`，向在线属主定向发送 `EvictBuckets` |
| 离线代际判定 | `EtcdConnection` | 顶层目录扫描后线性一致读取 `epochs/`，保留全部在线 UUID（含两步注册刚占位的新进程） |
| 挂载点健康检查 | `CheckDfsMount`（`dfs_mount_health.h`） | 每次 `unlink`、缺失桶 `stat` 与双层对账前实时校验 `/proc/mounts` 与 `/proc/storage` |
| DFS 根目录身份校验 | `ParseDfsRootIdentity` / `.mooncake_dfs_root_identity` | 第一层离线目录清理与第二层在线全量对账前必须校验当前挂载仍属本集群与同存储代际 |
| POSIX 文件与目录操作 | `PosixFsAdapter` | 执行 `readdir`、`stat`/`lstat`、`unlink`、`rmdir` |

## 2. 核心安全不变量

GC 与淘汰子系统的所有状态跃迁、清理与对账逻辑必须严格满足以下 **7 条安全不变量**：

| 编号 | 不变量 | 含义与保障手段 |
| --- | --- | --- |
| **G1** | 唯一调度与任期校验 | 任一时刻至多 1 台 GC Leader 当选；`EvictBuckets` 与摘要上报均携带 `leader_term` 和 `target_epoch`，旧任期指令立即作废。 |
| **G2** | 本机桶表唯一真值 | Leader 仅维护可 5 秒重建的内存软状态；任意桶是否处于 `PRECREATED`/`ACTIVE`/`SEALED`/`RETIRING` 以属主本机 `local_buckets` 独占锁为准，绝不误淘汰活跃或预建桶。 |
| **G3** | 封存保护期候选资格 | 低利用率淘汰、全局 LRU 与单机 85% 自保 LRU 均仅选 `SEALED` 且封存满 33 秒（`SEALED ≥ 33 s`）的桶，覆盖 25 秒写窗口与 30 秒占位。 |
| **G4** | 排空后 30 秒删盘保护 | 属主置 `RETIRING` 并排空微秒级 `in_flight` 查表临界区后，按本机单调时钟等满 30 秒才 `unlink`，安全覆盖客户端 25 秒在途读窗口。 |
| **G5** | 保护同名新副本 | 路径 A 扫 `BucketArena` 逐条在 `key 条带锁` 内核对 `ObjectIndex[key] == 当前旧槽位指针` 才摘除，零误删退役后重写至新桶的同名 key。 |
| **G6** | 离线目录删除四重防线 | 第一层离线 `epoch_{uuid}/` 清理必须同时通过：挂载健康 + 根目录身份匹配 + 线性一致 `epochs/` 可信（非空且含 Leader 自身 UUID）+ Leader 本机单调时钟确认失租满 30 秒（叠加旧进程 12 秒提前自停）；切主不继承旧计时。 |
| **G7** | 在线对账预建排除与差异熔断 | 第二层在线桶全量对账严格排除属主在线预建池 `PRECREATED` 桶与正在回收的 `RETIRING`/`CLEANING` 桶；异常差异超过 `max(50, ceil(5% × 在线桶数))` 立即熔断只告警不删。 |

## 3. GC Leader 选举与全局 + 单机双层触发架构

### 3.1 选主、失主与资源隔离

1. **选举机制**：所有 `READY` Server（≤ 20 台）在 `/moonindex/{cluster}/gc_leader` 上竞争唯一 Leader 锁（租约 TTL 默认 `15 s`，每 `5 s` 续租）。
2. **职责边界**：
   - **GC Leader（1 台）**：接收各 Server 每 5 秒上报的本机封存桶摘要；每 30 秒执行精确全局 LRU 选桶并按属主单点下发 `EvictBuckets`；每 30 秒扫描顶层 `epoch_*` 目录回收离线目录；每 30 分钟执行在线桶全量对账。Leader 自身同样处理前台读写与本机桶回收。
   - **所有 `READY` Server（含 Leader）**：本地独占计热，每 5 秒上报本机摘要；接收 `EvictBuckets` 或由本地 85% 内存高水位触发，在本机闭环完成 `RETIRING`、异步清表与 30 秒延迟删盘。
3. **当选与失主**：新主当选后只需等待一个上报周期（5 秒）收齐各在线节点摘要即可启动全局选桶，无需从 etcd 恢复任何任务。失去领导权时立即停止选桶、下发与对账并清空内存软状态；注册租约仍有效时继续提供前台读写，已下发至各属主的退役任务由属主自行完成。`DRAINING` 优雅下线时主动调用 `ReleaseLeadership`。
4. **前后台隔离**：摘要上报、GC 选桶、异步清表、`unlink` 删盘与目录对账均运行在独立低优先级线程池中，绝不挤压 20 ms 读 / 100 ms 写均值及 P99/P99.9 基线。

### 3.2 全局 + 单机双层淘汰与双层对账架构

```mermaid
flowchart TD
    S1["Server 1 (约 1.53 万本机桶 · 5s 上报 ~184 KB)"] --> LDR
    S2["Server 2 (约 1.53 万本机桶 · 5s 上报 ~184 KB)"] --> LDR
    SN["Server N (5s 摘要上报 · 全群 < 1.0 MB/s)"] --> LDR

    LDR["GC Leader (内存软状态 ~150 MB · 零跨机 max 合并)"] -->|"每 30s 筛选 SEALED >= 33s (低利用率优先 + 全局 LRU)"| EV["按属主分组下发 EvictBuckets(term, target_epoch, ids[])"]
    SELF["单机内存双档自保 (85% 本地 LRU · 95% 拒写 Start)"] --> EXEC
    EV --> EXEC["属主本机闭环回收 Executor (置 RETIRING · 清表与 30s 删盘并行)"]

    LDR -->|"第一层: 每 30s 扫顶层 epoch_* 目录"| OFF["离线 UUID 确认失租满 30s -> 限速整批清理目录 (无 5% 熔断)"]
    LDR -->|"第二层: 每 30min 低频调度"| ONLINE["在线 epoch_*/ 全量核对 (护预建池 · 5% 差异熔断)"]
```

## 4. 轻量摘要上报、全局精确 LRU 与单机自保

### 4.1 每 5 秒本机封存桶摘要上报（`ReportBucketSummary`）

每个桶只有唯一属主进程计热，各 Server 每 5 秒（`summary_report_interval_ms = 5000`）向当前 GC Leader 发送本机完整摘要（Leader 本机走同一汇总接口）：

```cpp
struct SealedBucketSummary {
    uint32_t bucket_id;
    uint32_t last_hit_offset_s;  // 相对 report_time_s 的访问年龄秒数（或紧凑编码）
    uint32_t sealed_age_s;       // 距 sealed_at_s 的封存秒数，低位/高位复用低利用率标志
};  // 紧凑逻辑编码 12 B/桶；按 1.53 万桶/台计，每轮仅约 184 KB

struct ReportBucketSummaryRequest {
    uint64_t leader_term;
    std::string server_id;
    ServerEpoch server_epoch;
    uint64_t report_seq;         // 本代际单调递增轮次号
    uint64_t report_time_s;      // Unix 秒
    uint32_t active_buckets;     // 本机 ACTIVE 桶数
    uint32_t precreated_buckets; // 本机 PRECREATED 预建桶数（不计入水位）
    uint32_t cleaning_backlog;   // 本机 RETIRING/CLEANING 待删积压桶数
    std::vector<SealedBucketSummary> sealed_buckets;  // 仅含本机 SEALED 桶
};
```

- **带宽与内存极低**：20 台每 5 秒上报一次，Leader 总接收带宽 **< 1.0 MB/s**；全群 30.5 万桶摘要在 Leader 内存中仅占约 **150 MB**。
- **幂等与缺报容错**：Leader 校验 `leader_term`、`server_epoch` 与单调递增的 `report_seq`，原子替换该实例旧快照，丢弃乱序旧轮次；即使本机无封存桶也发送空报告。某台短暂漏报时沿用其上次摘要并告警；若该节点失租离线，Leader 直接将其从在线摘要池移除，其桶交由第一层离线目录清理回收，绝不阻塞其余 19 台淘汰。

### 4.2 每 30 秒精确全局 LRU 选桶与单点下发（`EvictBuckets`）

GC Leader 默认每 30 秒（`eviction_check_interval_ms = 30000`）执行一次全局选桶：

1. **汇总在线桶数**：汇总当前全部在线快照的 `active_buckets + sealed_buckets.size()` 得到全群计入水位的桶数 `total_count`（排除 `PRECREATED` 与 `CLEANING` 积压；同时单独监控待删积压与 DFS 物理剩余空间）。
2. **筛选合格候选**：仅选取 `SEALED` 且封存满 **33 秒**（`sealed_age_s >= 33`）的桶，跳过未满保护期及处于本轮在途冷却中的桶。
3. **优先退役低利用率桶**：先选出全部 `is_low_utilization == true` 的合格桶（独立于高水位，具体判定阈值待压测确认），并从 `total_count` 扣减对应数量。
4. **按差额精确 LRU 补足**：若扣除后仍满足 `remaining_count > high_watermark_buckets`，计算 `N = remaining_count - high_watermark_buckets`，对剩余全部合格 `SEALED` 桶按 `last_hit_sec` 升序精确取最冷 `N` 桶（相同访问时间依次按 `sealed_at_s`、`server_epoch`、`bucket_id` 决胜）；候选不足时仅退役全部合格桶并告警，绝不选择 `ACTIVE` 或未满 33 秒的桶。
5. **按属主单点下发**：将选中的桶按属主 `(server_id, server_epoch)` 分组并发调用 `EvictBuckets`：

```cpp
struct EvictBucketsRequest {
    uint64_t leader_term;
    ServerEpoch target_epoch;           // 强制核对接收端本代 UUID
    std::vector<uint32_t> bucket_ids;   // 仅含该属主本机桶号
};

struct EvictBucketsResponse {
    ErrorCode status;                   // OK、任期过期或代际不匹配
    uint32_t accepted_count;            // 已置 RETIRING 或已在回收的桶数
    uint32_t skipped_count;             // 非 SEALED / 刚被复核跳过等桶数
};
```

- **零 etcd 持久化任务**：若某台属主因网络抖动导致 `EvictBuckets` 超时或失败，未进入 `RETIRING` 的桶仍会出现在该属主下一轮 5 秒摘要中，下个 30 秒周期自动重新选出下发；已进入 `RETIRING` 的桶自动从摘要消失，天然幂等自愈。

### 4.3 单机内存两档自保防线

当热点偏斜导致单机内存冲高，或 GC Leader 正在切主暂停全局选桶期间，各 Server 依据 [内存索引设计](index-store.md) §4.3 的双口径内存 `effective_mem` 自主保护：

1. **高水位异步本地 LRU（默认 85% / 170 GB）**：后台自保线程按本机 `local_buckets` 中 `SEALED ≥ 33 s` 桶的 `last_hit_sec` 升序分批挑出冷桶，直接送入本机回收 Executor 置 `RETIRING`，直至 `effective_mem` 回落到低水位（建议默认 75% / 150 GB，可配置）。
2. **硬上限拒写保护（默认 95% / 190 GB）**：若瞬时写入洪峰快于后台清表速度，入口立即拒绝新的 `BatchPutStart`（返回 `NO_AVAILABLE_HANDLE`，既防 OOM 又避免误触发 Client `Exclude`），同时继续放行在途 `BatchPutEnd`、读查询与后台清表，回落后自动恢复。

## 5. 属主一步逻辑失效与双路并行回收

```mermaid
flowchart TD
    TRIG["1. 收到 Leader EvictBuckets(term, epoch, ids) 或本机 85% 自保触发"] --> CHK{"核验本代 UUID (Leader 路径并核验 term)"}
    CHK -->|"不匹配"| REJ["拒绝请求 (绝不误删他代桶)"]
    CHK -->|"通过"| LOCK["2. 独占本机桶锁 (不持任何 key 条带锁) · 复核 state == SEALED"]
    LOCK -->|"已非 SEALED 或不存在"| SKIP["幂等跳过"]
    LOCK -->|"确认 SEALED"| RET["不可逆置 state = RETIRING · 等待微秒级 in_flight 查表排空 · 释放桶锁"]
    RET --> PA["路径 A: 后台 Worker 顺序扫 BucketArena (仅拿单条 key 条带锁摘除匹配正向指针) -> 整块归还 Arena Slab"]
    RET --> PB["路径 B: 延迟队列自排空时刻按本机单调时钟等满 30s (不占清表线程)"]
    PB --> MNT{"到期复核 CheckDfsMount() == kPresent?"}
    MNT -->|"否"| CLQ["转入本机 CLEANING 退避队列 (5s ~ 300s 幂等重试)"]
    MNT -->|"是"| UNL["直接 unlink root/epoch_UUID/bucket_ID.data (并发上限 4)"]
    UNL -->|"成功或 ENOENT"| DONE["两路径均完成后销毁本机桶描述符"]
    UNL -->|"EIO / EACCES"| CLQ
```

- **一步逻辑失效**：本机桶锁内置 `RETIRING` 并排空微秒级 `in_flight` 查表后，全集群已不可能再发放该桶任何新位置，也禁止迟到 `BatchPutEnd` 发布；随后释放桶锁并立即记录 `retired_at = steady_clock::now()`，**无需任何跨机广播或全员 ACK**。
- **路径 A（无锁冲突清表）**：后台清表线程顺序遍历该桶 `BucketArena` 全部 Slab，逐条（或按条带分组）获取 `key 条带锁`（全程不持桶锁），仅当 `ObjectIndex[key]` 仍指向当前旧槽位指针时摘除；同名 key 在旧桶 `RETIRING` 后若已被重写至新桶，新记录 100% 保留。遍历完成后因条带锁内值拷贝保证零悬空指针，直接整块归还所有 Arena Slab 给内存池。
- **路径 B（30 秒延迟并行删盘）**：以 `retired_at + 30 s` 入延迟定时器队列（不占用工作线程与并发名额）。到期获取删盘名额（默认单机并发 `4`），复核挂载健康后直接 `unlink` `{root}/epoch_{local_epoch}/bucket_{bucket_id:06d}.data`，`ENOENT` 视作已删；报错转入本机 `CLEANING` 退避队列按 `5 s → 300 s` 指数退避重试。若属主在等待删盘或退避期间崩溃，残留文件由 GC Leader 第一层 30 秒离线目录巡检接管清理。

## 6. 双层目录对账

依托 `{root}/epoch_{server_epoch}/bucket_{bucket_id:06d}.data` 分层布局，对账拆分为**高频低成本的第一层离线目录回收**与**低频全量的第二层在线桶核对**，两层采用不同设防边界：

```mermaid
flowchart TD
    PRE["前置检查: CheckDfsMount == kPresent 且 .mooncake_dfs_root_identity 匹配"] -->|"失败"| ABORT["立即中止并触发 P0 告警 (绝不删文件)"]
    PRE -->|"通过"| L1["第一层 (每 30s 随 GC): 扫顶层 epoch_* 目录 + 线性一致读 etcd epochs/"]
    PRE -->|"通过"| L2["第二层 (每 30min 低频): 限速扫在线 epoch_*/ 子目录对比属主桶表"]

    L1 --> ECHK{"epochs/ 查询可信且含 Leader 自身 UUID?"}
    ECHK -->|"否"| ABORT
    ECHK -->|"是"| OFF["筛选 uuid 不在 E_live 的离线目录 (不套用 5% 熔断)"]
    OFF --> WAIT{"Leader 本机单调时钟首次确认失租满 30s?"}
    WAIT -->|"否"| KEEP1["记录 first_seen_offline, 下轮复查"]
    WAIT -->|"是"| RECHK["删除前复核任期、挂载、身份且点查 epochs/uuid 仍不存在"]
    RECHK -->|"通过"| DELDIR["限速并发删除白名单桶文件并 rmdir 离线目录"]

    L2 --> FLT["剔除属主 PRECREATED 预建池与 RETIRING/CLEANING 桶"]
    FLT --> FUSE{"异常差异总数 > max(50, ceil(5% * 在线总桶数))?"}
    FUSE -->|"是"| TRIP["触发在线对账熔断: 只告警不删不改"]
    FUSE -->|"否"| ACT["按单轮限速 (32 个/轮) 补删冷静期残留文件或通知属主置 RETIRING"]
```

### 6.1 严格命名白名单

- **顶层目录白名单**：仅处理规范目录名 `epoch_{server_epoch}`，其中 `server_epoch` 必须为小写带连字符 36 字符 UUID v4，经 `FormatServerEpoch` 重格式化后与原目录名逐字节相等；跳过任意非规范目录、普通文件、符号链接与探测文件。
- **桶文件白名单**：仅处理 `epoch_{server_epoch}/` 下的常规文件 `bucket_{bucket_id:06d}.data`（`bucket_id ∈ 1..INT32_MAX`，十进制至少六位，重格式化逐字节比对一致）。

### 6.2 第一层：每 30 秒离线 `epoch_*` 顶层目录巡检与整批回收

1. **毫秒级顶层扫描**：顶层仅含在线及刚离线实例的 `epoch_*` 目录（通常仅数十个条目），随 30 秒 GC 周期扫描开销极低。先扫顶层目录得到 `S_epochs`，**再**对 etcd `epochs/` 发起线性一致前缀 Range 得到 `E_live`（禁用陈旧读）。
2. **强可信检查**：若 `epochs/` 查询超时、失败、返回空集合或**不包含 Leader 自身 UUID**，立即中止本轮清理并触发 P0 告警（发现自身注册丢失则按租约失效退出），绝不因 etcd 异常把在线实例误判为离线。两步注册先占 `epochs/{uuid}` 的设计保证正在启动建桶的新进程必然落入 `E_live`。
3. **30 秒保护期与二次复核**：对 `uuid ∈ S_epochs − E_live` 的离线目录，在 Leader 内存中记录首次观测到失租的本机单调时钟 `first_seen_offline`（不依赖文件 `mtime`，切主后由新主重新起算 30 秒）。满 30 秒后（叠加旧进程 12 秒提前 3 秒自停，确保旧进程停发位置已超 33 秒，覆盖 25 秒读窗口），执行删除前再次复核 Leader 任期、挂载健康、根目录身份并线性一致点查 `epochs/{uuid}` 确认仍不存在。
4. **不套用 5% 文件数熔断，限速平滑回收**：单机崩溃即产生约 1.53 万个离线文件、全群冷重启则产生全部历史目录（可达 30.5 万文件），因此第一层**不套用 5% 文件数熔断**；由 Leader 离线清理线程池按可配置并发与限速（如每轮并发删盘上限 `worker_reclaim_concurrency` × 限流）逐目录删除白名单桶文件并在目录清空后 `rmdir` 移除离线目录，避免一次性打爆 ParaStor 元数据 IOPS。

### 6.3 第二层：每 30 分钟在线桶文件全量对账

针对仍在线的 `epoch_{uuid}/` 子目录，默认每 30 分钟（`online_reconcile_interval_ms = 1800000`，可配置）执行低优先级全量核对：

1. **采集与预建池保护**：先校验挂载健康与根目录身份，限速扫描各在线 `epoch_{uuid}/` 下的白名单桶文件，再拉取对应属主当前本机桶清单（包含 `PRECREATED` 共享预建池、`ACTIVE`、`SEALED`、`RETIRING` 与 `CLEANING`），**100% 剔除 `PRECREATED` 预建桶与正在回收的 `RETIRING`/`CLEANING` 桶**。
2. **两类异常与 5% 差异熔断**：
   - `D_online_orphan`（文件存在但属主桶表已无记录）：记录首次观测时刻，等待冷静期（默认 30 分钟）跨轮二次核对属主仍无该桶且挂载健康后，幂等补删残留文件；
   - `D_missing`（属主为 `ACTIVE`/`SEALED` 但扫描缺失文件）：在健康挂载下二次 `stat` 均确认 `ENOENT` 后，定向通知属主将该桶置 `RETIRING` 摘除悬空索引；
   - **差异熔断**：若 `|D_online_orphan| + |D_missing| > max(50, ceil(0.05 × 在线总桶数))`，立即触发熔断，**本轮只告警不执行任何删除或退役**；未熔断时按单轮限速（默认 32 个/轮）温和修复。

## 7. 异常失败场景与恢复矩阵

| 分类 | # | 异常场景 | 检测手段 | 处理与恢复动作 | 最终状态与不变量 |
| --- | --- | --- | --- | --- | --- |
| **选主与切主** | 1 | GC Leader 崩溃或 `DRAINING` 优雅切主 | etcd 选主租约过期 / `ReleaseLeadership` | 其余 Server 前台读写与 85%/95% 自保完全无感；新主 5 秒内收齐摘要恢复全局选桶，已下发退役由属主自行收尾，离线目录由新主重新计满 30 秒 | 守住 G1、G2、G6 |
| | 2 | 僵尸 GC Leader（网络分区 / STW） | `on_leadership_lost` 回调 + `leader_term` 校验 | 回调停调度清软状态；迟到 `EvictBuckets` 因 `term` 过时被属主拒收；注册租约满 12 秒自停退出 | 守住 G1 |
| **上报与自保** | 3 | 某台 Server 短暂漏报摘要或上报链路中断 | 摘要超时告警 | 只要注册租约有效，读写与单机 85%/95% 内存自保照常运行；Leader 暂沿用上次摘要，DFS 逼近硬上限时优先从健康节点淘汰冷桶并告警 | 故障隔离在单机 |
| | 4 | 热点偏斜 + Leader 切主暂停选桶 60 秒 | 单机双口径内存达 85% / 95% | 85% 自主触发本地 LRU 淘汰冷桶；95% 拒写 `BatchPutStart` 保进程不 OOM | 零 OOM，零依赖 Leader |
| | 5 | 候选不足（全是 `ACTIVE` 或封存未满 33 秒） | 候选数 < 超水位差额 | 仅退役全部合格桶并告警，下轮重算；绝不选 `ACTIVE` 或保护期内桶 | 守住 G3 |
| **本机双路回收** | 6 | `EvictBuckets` 下发 RPC 超时或丢包 | RPC 错误 | 无 etcd 遗留任务；未退役桶保留在下次 5 秒摘要中自动重选，已退役桶幂等消失 | 自愈收敛 |
| | 7 | 清表期间同名 key 在新桶重写 | `key 条带锁` 内指针比对 | 正向指针已指向新槽位，旧桶清表跳过摘除，仅释放旧 Arena Slab | 守住 G5，零误删新对象 |
| | 8 | 删盘前挂载异常或 `unlink` 返 `EIO`/`EACCES` | `CheckDfsMount` / `unlink` 报错 | 转入本机 `CLEANING` 退避队列（5 s～300 s）幂等重试并告警；属主若崩溃由离线目录清理兜底 | 守住 G4，防漏删 |
| | 9 | 属主收到过时 `target_epoch` 或针对 `ACTIVE` 桶的退役指令 | 代际与本机桶锁复核 | 拒绝或跳过并告警，绝不误删他代或活跃桶 | 守住 G1、G2 |
| **第一层离线清理** | 10 | 单机崩溃（~1.53 万文件）或全群重启（~30.5 万文件） | 30 秒顶层扫 `epoch_*` + 线性一致 `epochs/` | 失租满本机单调时钟 30 秒后二次点查确认离线，绕开 5% 熔断限速并发整批清空目录并 `rmdir` | 彻底回收崩溃/重启旧空间 |
| | 11 | 新进程启动建桶慢超过 30 秒 | 两步注册先占 `epochs/{uuid}` | 新进程 UUID 已在线存在于 `E_live`，顶层巡检 100% 识别为在线目录绝不误删 | 零启动竞态误删 |
| | 12 | etcd `epochs/` 查询失败、空集合或缺失 Leader 自身 UUID | 强可信检查 | 立即中止本轮离线清理并 P0 告警，绝不把查询失败当成全员离线 | 守住 G6 |
| **第二层在线对账** | 13 | 挂载切错目录或误连其他集群 | `.mooncake_dfs_root_identity` 校验失败 | 立即中止两层对账并 P0 告警，零删除、零改状态 | 守住 G6、G7 |
| | 14 | 扫描到在线属主尚未激活的预建桶文件 | 比对属主 `PRECREATED` 列表 | 100% 剔除不计入异常差异 | 守住 G7，保护预建池 |
| | 15 | 在线目录异常差异突增（存储抖动或误删） | 异常总数 > `max(50, 5% × 在线桶数)` | 触发在线对账熔断，只告警不删不退役 | 守住 G7 |

## 8. 关键配置参数、可观测性与故障注入验证

### 8.1 推荐默认配置参数

| 模块 | 参数名 | 推荐默认值 | 说明与硬约束 |
| --- | --- | --- | --- |
| 选主 | `gc_leader_lease_ttl_ms` / `renew_ms` | `15000 ms` / `5000 ms` | etcd 选主租约 TTL 与续租间隔 |
| 摘要与选桶 | `summary_report_interval_ms` | `5000 ms` | 各 Server 上报本机封存桶摘要周期 |
| 摘要与选桶 | `eviction_check_interval_ms` | `30000 ms` | Leader 全局 LRU 选桶与第一层离线顶层目录巡检周期 |
| 摘要与选桶 | `high_watermark_buckets` | 按配额配置（如 `floor(0.90 × 配额 / 4 GiB)`） | `ACTIVE + SEALED > high_watermark_buckets` 触发全局 LRU |
| 保护期 | `submission_protection_ms` | `33000 ms`（33 秒） | `SEALED` 桶入选淘汰的最小封存保护期（≥ 30 s + 3 s） |
| 保护期 | `gc_retire_grace_period_ms` | `30000 ms`（30 秒） | 属主置 `RETIRING` 排空后删盘等待期 |
| 保护期 | `offline_epoch_grace_period_ms` | `30000 ms`（30 秒） | Leader 首次确认失租后删除离线 `epoch_*` 目录前的保护期 |
| 单机自保 | `local_mem_evict_watermark` / `low` / `hard` | `85%` / `75%` / `95%` | 双口径内存触发异步自保、停止自保与拒写 `BatchPutStart` |
| 删盘并发 | `worker_reclaim_concurrency` | `4` | 单机/Leader 并行 `unlink` 限速并发度 |
| 退避重试 | `cleaning_retry_min_ms` / `max_ms` | `5000 ms` / `300000 ms` | 本机 `CLEANING` 删盘失败退避队列间隔 |
| 在线对账 | `online_reconcile_interval_ms` | `1800000 ms`（30 分钟） | 第二层在线桶全量对账周期（可配置） |
| 在线对账 | `online_reconcile_circuit_breaker` | `max(50, ceil(5% × 在线桶数))` | 超限仅告警不删（仅作用于第二层在线对账） |
| 在线对账 | `online_reconcile_max_actions_per_round` | `32` | 第二层单轮最多执行的补删/退役动作数 |
| 在线对账 | `online_reconcile_orphan_cooldown_ms` | `1800000 ms`（30 分钟） | 第二层在线残留文件首次观测后的冷静期 |

### 8.2 核心可观测性指标

统一使用 `moonindex_*` 前缀：

- **选主与上报**：`moonindex_gc_is_leader`、`moonindex_gc_tick_duration_ms`、`moonindex_gc_summary_report_bytes`、`moonindex_gc_summary_report_lag_s{server_id}`、`moonindex_gc_summary_missing_servers`。
- **桶水位与双层触发**：`moonindex_cluster_buckets{state=active|sealed|precreated|cleaning}`、`moonindex_gc_buckets_evicted_total{trigger=global_low_util|global_lru|local_mem_self|missing_file}`、`moonindex_gc_evict_rpc_total{target_server, result}`、`moonindex_local_mem_effective_bytes`、`moonindex_local_mem_self_evict_active`。
- **属主双路回收**：`moonindex_reclaim_arena_cleanup_duration_ms`、`moonindex_reclaim_index_entries_removed_total{outcome=deleted|skipped_superseded}`、`moonindex_reclaim_slab_reclaimed_bytes_total`、`moonindex_reclaim_unlink_failures_total{reason=mount|eio|eacces}`、`moonindex_reclaim_cleaning_backlog`。
- **双层对账**：`moonindex_offline_epoch_scan_duration_ms`、`moonindex_offline_epochs_cleaned_total`、`moonindex_offline_files_unlinked_total`、`moonindex_online_reconcile_duration_ms`、`moonindex_online_reconcile_diff_total{side=online_orphan|missing}`、`moonindex_online_reconcile_circuit_breaker_tripped_total`。

### 8.3 故障注入与验证矩阵

1. **轻量上报与精确全局 LRU（G2、G3）**：模拟 20 台各 1.53 万封存桶上报，验证 Leader 接收总带宽 < 1.0 MB/s；构造超水位差额 50 桶与 30 个低利用率桶，验证优先淘汰全部合格低利用率桶再按最老访问时间精确取 50 桶，绝不选 `ACTIVE` 或封存不足 33 秒的桶。
2. **一步失效与双路并行回收（G4、G5）**：对冷桶并发读与重写同名 key 的同时下发 `EvictBuckets`，验证微秒级关闭准入后路径 A 零误删新桶同名 key 且 Arena Slab 整块归还 RSS 回落，路径 B 最早于排空后第 30 秒才 `unlink`。
3. **单机内存两档自保**：注入 1.3× 偏斜写洪峰并强杀 GC Leader 暂停全局选桶 60 秒，验证偏斜节点达 85% 自主淘汰冷桶，进一步加速写入达 95% 拒写新 `BatchPutStart`（不误摘节点、不阻断 `BatchPutEnd` 与读），全程无 OOM。
4. **单机崩溃与全群冷重启（G6）**：强杀 1 台 Server（含 1.53 万桶）及全群 20 台同时重启换新 UUID，验证第一层 30 秒巡检不触发 5% 熔断，在确认失租满 30 秒后限速清空全部离线 `epoch_*` 目录并 `rmdir`，新代际零误删；同时注入 etcd 查询失败/空集合与慢启动建桶（> 40 秒），验证 100% 保护在线目录。
5. **切主不继承计时（G1、G6）**：在某离线目录观测满 20 秒时强杀 GC Leader，验证新主当选后 5 秒收齐摘要，且对该离线目录**重新计满 30 秒**后才开始删除。
6. **删盘故障与在线全量对账熔断（G7）**：注入挂载异常与 `EIO` 验证留在本机 `CLEANING` 退避队列重试；验证第二层对账 100% 跳过在线 `PRECREATED` 预建池；篡改 `.mooncake_dfs_root_identity` 或构造超 5% 在线差异，验证立即中止/熔断只告警不删。
