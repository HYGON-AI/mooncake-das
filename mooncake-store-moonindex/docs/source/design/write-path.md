# MoonIndex 写入路径详细设计

> **版本说明**　下文保留原写入协议供评审。涉及持久化、分配、去重、
> 发布和封桶的旧约定已由[数据库表与事务设计](index-store.md)取代。
> 现行 Begin 在同一事务写入正向 PENDING 和桶反向成员，600 秒后由
> 下次 Put 惰性覆盖。Commit 只发布匹配的占位。尾指针仅存于 Lane，
> 预建桶不入库。当前版本不再使用独立预留表、全局号段和按字节计费。

本文是 [MoonIndex 整体架构设计](architecture.md) 的写入子系统详细设计，以
[设计基线](baseline.md) 与 [服务发现与请求路由](routing.md) 为前置约束，
覆盖从 Mooncake Client 发起 `BatchPut`、MoonIndex Server 批量预留、Client 异步写
DFS（ParaStor）到无状态 Commit/Abort 发布的端到端流程、数据模型、并发控制与全量异常恢复协议。

## 1. 设计范围与系统边界

### 1.1 覆盖范围

本文聚焦 MoonIndex 自身端到端写入链路：

- **Mooncake Client（MoonIndex Write Client）**：复用本地 `ServerRouter` 选路、
  发起 `BeginBatchPut`、统一 Buffer 暂存、后台合并写 DFS、跨客户端可见性保障、
  CRC-32C 校验计算、无状态 `CommitBatchPut` / `AbortBatchPut` 与优雅退出排空。
- **MoonIndex Server（写入侧）**：`RpcDispatcher` 准入与队列隔离、Write Pool 与
  Allocation Lane 串行分配、服务端按事务上限与切桶边界切分子批（sub-batch）、
  单机共享预创建桶池管理、容量硬水位准入、DB 超时熔断、无状态 Commit/Abort 处理以及旧桶异步封存（Sealer）。
- **IndexStore（TiKV / FoundationDB）**：对象索引、预留记录、桶状态与尾指针的事务模型、
  无热点冲突键空间设计与故障语义。
- **DFS（ParaStor）与 etcd**：桶文件预创建与对齐写盘、基于 `(server_id, epoch)` 与
  `STARTING` / `READY` / `DRAINING` 的服务注册及存活围栏。

### 1.2 与现有 Mooncake Client 的衔接边界

MoonIndex 写入客户端复用现有 `mooncake-store` L4 桶模式已验证的数据面基础能力，
并与现有 L3 内存缓存保持严格解耦：

1. **统一 Buffer 复用**：复用 `ClientBufferAllocator`（`DfsBufferUsageKind::kWrite`）
   执行 4 KiB 及以上对齐的暂存分配与用量统计，支持 GPU/加速器 D2H 与 Host `memcpy` 拷贝。
2. **桶内数据布局与直写复用**：沿用 `BucketEntryLayout` 的 `[value bytes][zero padding]`
   对齐布局，不写 key 头；默认通过 `PosixFsAdapter` 的 `O_DIRECT` + `pwritev`（及已有区间合并能力）
   直写共享桶文件。
3. **L3 内存双写解耦**：当推理引擎（如 SGLang）同时启用 L3 内存缓存与 MoonIndex L4 时，
   MoonIndex 写入运行在独立异步通道上。MoonIndex 预留拒绝、截断、Buffer 分配失败或后台写盘超时
   **均不得阻塞或回滚 L3 内存副本发布**，也不得长时间占用推理引擎源显存/内存。
4. **读路径与 GC 协作边界**：本文明确写路径写入的索引结构与桶状态契约；读路径故障转移、
   热度聚合写回与 GC 冷桶淘汰算法在各自模块设计中展开。

### 1.3 与架构概要及路由设计的衔接与细化

- **选路与无状态提交衔接**（对齐 [architecture.md](architecture.md) §2.2 与 [routing.md](routing.md) §1.2、§3.3–§3.4）：
  - `BeginBatchPut` 使用 128 位随机 `batch_id` 低 64 位对健康候选数取模，进入单台 Server 的单条 Lane；
  - `CommitBatchPut` 与 `AbortBatchPut` 完全无状态，均复用读路径的均匀随机选路逻辑发往集群中**任一健康 Server**，
    失败可故障转移至其他健康 Server；旧桶封存由 IndexStore 预留记录与租约到期驱动。
- **单机共享预创建桶池**（已同步更新至 [architecture.md](architecture.md) §2.3）：
  - 每台 Server 稳态下仍维持 `N` 个激活桶（默认 `N = 2` 条 Lane）与 `2 × N` 个预创建桶（默认 4 个），
    但 4 个预创建桶由单机共享池统一管理（复用 `ImmutableBucketAllocator` 的后台补桶池与退避机制），
    避免某条突发流量 Lane 耗尽本地预建桶而其他 Lane 闲置。

---

## 2. 核心语义与安全不变量

MoonIndex 作为允许丢失重算的共享 KV Cache，以“绝不返回脏数据、绝不阻塞推理前台、异常可自愈收敛”为核心原则。
写入路径的所有协议与异常处理必须同时满足以下 **8 条安全不变量**：

| 编号 | 不变量 | 含义与保障手段 |
| --- | --- | --- |
| **I1** | 绝不暴露未发布或未落盘数据 | `obj:{key}` 处于 `RESERVED` 时读路径严格不命中；仅当 DFS 写入完成、满足跨客户端可见性（`O_DIRECT` 或 Buffered+`fdatasync`）且 Commit 事务成功后才置为 `PUBLISHED`。 |
| **I2** | 文件区间绝不重叠写串 | 同一桶内任意对齐区间 `[offset, offset + aligned_size)` 至多分配给一个 `sub_batch`。Reserve 事务超时不确定时，Lane 内存 `mem_tail` **绝不回退**，且 Reserve 事务校验 `new_tail > db_tail` 拦截迟到事务。 |
| **I3** | 单个 key 绝不跨桶 | 每个对象完整落入单个桶内；`aligned_size > bucket_capacity` 的对象直接拒绝，不切分跨桶。 |
| **I4** | 严格不可变与预留期双去重 | 已发布、桶仍可读且长度一致的 key 跳过（`ALREADY_EXISTS`），长度不一致报 `FAILED_CONTENT_CONFLICT`；未过期在途预留的 key 跳过（`IN_FLIGHT`，禁止重复分配第二份物理空间）；仅当不存在、旧桶已不可读、主动撤销或旧预留租约过期时才新分配。 |
| **I5** | 分配期前缀连续性 | 服务端在单 Lane 内按输入顺序分配并切分子批；去重跳过不破坏前缀连续；一旦遇到真正的分配错误，立即停止后续所有 key 分配（**只能前面成功后面失败，绝不能后面成功前面失败**）。 |
| **I6** | 子批写入全成全败 | 服务端返回的每个 `sub_batch` 是独立的异步写与 Commit/Abort 单元。单个 `sub_batch` 内任意 key/I/O run 写失败、刷盘失败或超期，该 `sub_batch` 整体放弃提交并撤销预留；不同 `sub_batch` 之间可独立成功或失败。 |
| **I7** | 已分配容量单调递增 | Reserve 事务一旦提交成功，分配区间立即计入 `allocated_bytes`；后续写盘失败、Abort 或租约过期仅释放 `obj:{key}` 占位，**不回退桶尾指针、不扣减已分配容量**，死空间随整桶 GC 回收。 |
| **I8** | 状态与代际围栏 | Reserve 事务强制校验 `bucket_state == ACTIVE` 且 `(owner_server_id, owner_epoch) == self`；Commit 事务强制校验 `bucket_state ∈ {ACTIVE, SEALING}`、`res.state == RESERVED`、`token` 匹配、未超租期且 `obj:{key}.sub_batch_id` 匹配，阻止僵尸 Server 或过期 Client 污染数据。 |

### 2.1 同 Key 冲突决策表

| Key 当前状态 | 请求场景 | 处理方式与约束 |
| --- | --- | --- |
| 不存在 | 任意合法写入 | 分配新物理位置，创建预留进入 `RESERVED` |
| `RESERVED`（未过期） | 不同 `batch_id`（同 key 并发写 / 批内重复） | 返回 `IN_FLIGHT` 直接跳过（无锁去重，不阻塞重试；若先写者最终失败，容忍短期 miss 由后续请求重填） |
| `RESERVED`（未过期） | 相同 `batch_id`（响应丢包等协议重放） | Client 约定 Reserve 不重试；服务端返回 `IN_FLIGHT`，禁止分配第二份空间或第二个 writer 重写 |
| `PUBLISHED`（旧桶可读） | 长度相同（`value_size` 一致） | 返回 `ALREADY_EXISTS` 跳过写盘（同长同内容由上层内容哈希 key 保证，前台不算内容哈希） |
| `PUBLISHED`（旧桶可读） | 长度不同（`value_size` 不一致） | 返回 `FAILED_CONTENT_CONFLICT`，拒绝写入并触发前缀截断与告警 |
| `PUBLISHED`（旧桶已退役） | 新写入 | 旧副本已不可读，分配新物理位置进入 `RESERVED` |
| `ABORTED`（含 A 租约超时） | 新写入（B 接管重写） | 为 B 分配新物理位置；A 残留写入的旧桶空间不复用，随整桶 GC 清理 |
| `ABORTED` / 已被 B 接管 | A 旧 I/O 恢复后迟到的 Commit | 拒绝提交（终态错误）；因物理空间永不复用，即使旧 I/O 恢复也不会覆盖 B 的新数据 |

> **补充说明**：
> - 上表中「租约超时」判定均叠加 `clock_skew_grace_ms` 宽限期（详见 §3.4）；主动 `Abort` 会直接条件删除 `obj:{key}` 占位，后续写入按「不存在」处理。
> - Client 收到 `ALREADY_EXISTS` 或 `IN_FLIGHT` 时，视作不打断前缀的去重跳过，仅对返回 `RESERVED` 的项执行统一 Buffer 拷贝与 DFS 写盘。

---

## 3. 数据模型与 IndexStore 设计（旧版）

> 当前三张表的字段和事务规则见[数据库表与事务设计](index-store.md)。
> 本节旧键空间仅用于对照，不作为建表依据。

IndexStore 对下封装 TiKV 与 FoundationDB（FDB）的 ACID 事务能力，对上暴露统一 KV 事务原语。
为满足 [设计基线](baseline.md) 中的百亿级 key 规模及高并发写吞吐（≤ 20 台 Server、4,000 个 Client），
键空间设计的核心原则是：**读写热点彻底解耦，绝不在高频提交路径竞争同一行。**

### 3.1 键空间（Keyspace）Schema

| 键前缀（Key） | 值结构（Value） | 写入方 | 读取方 | 设计要点 |
| --- | --- | --- | --- | --- |
| `bucket_state:{bucket_id}` | `bucket_id`, `state`, `owner_server_id`, `owner_epoch`, `lane_id`, `capacity`, `alignment`, `file_rel_path`, `created_at_ms`, `sealed_at_ms` | Precreator, Lane（仅切桶/激活）, Sealer, GC Leader | Reserve, Commit, Get, GC | **与尾指针拆分**！仅在极低频桶状态跃迁时修改，使高频 Commit / Get 读取桶状态时与 Reserve 的尾指针推进**零冲突**。`(owner_server_id, owner_epoch)` 直接复用 [routing.md](routing.md) §2.1 的 etcd 地址与 `CreateRevision`。 |
| `bucket_alloc:{bucket_id}` | `tail_offset`, `allocated_bytes`, `alloc_seq`, `updated_at_ms` | 仅所属 Lane 的 Reserve 事务 | Reserve, GC 扫描 | 严格单调递增：`new_tail > db_tail` 且 `new_alloc_seq > db_alloc_seq`。Commit 与 Get **绝不读写此键**。 |
| `bucket_atime:{bucket_id}` | `last_access_ms` | 各 Server 读路径定期写回（取 max）；建桶时初始化为 `created_at_ms` | GC 扫描 | 与写路径完全解耦，零冲突。 |
| `res:{sub_batch_id}` | `sub_batch_id`, `batch_id`, `bucket_id`, `allocator_server_id`, `allocator_epoch`, `reservation_token`, `state` (`RESERVED`/`COMMITTED`/`ABORTED`/`EXPIRED`), `lease_expire_at_ms`, `created_at_ms`, `items[{key, offset, object_size, aligned_size}]` | Reserve 创建；Commit / Abort / Sealer 更新终态 | Commit, Abort, Sealer | 权威预留记录，支撑无状态 Commit/Abort 校验与幂等重试；`allocator_server_id`/`allocator_epoch` 仅用于核对持久化记录，不要求与 Commit 接收实例相同（对齐 [routing.md](routing.md) §3.4）；终态记录可由后台异步 TTL/GC 定期清理。 |
| `res_by_bucket:{bucket_id}:{sub_batch_id}` | `lease_expire_at_ms` | Reserve 写入；Commit / Abort / Sealer **删除** | Sealer, GC 孤儿桶回收 | 桶级在途预留索引。替代热点 `inflight_count` 字段：Commit 只需删除自身子键，互不冲突；Sealer 前缀扫描为空即可安全封存。 |
| `obj:{key}` | `RESERVED`: `{state, sub_batch_id, bucket_id, offset, object_size, aligned_size, lease_expire_at_ms}`<br>`PUBLISHED`: `{state, bucket_id, offset, object_size, aligned_size, crc32c, published_at_ms}` | Reserve（置 `RESERVED`）, Commit（置 `PUBLISHED`）, Abort（条件删除）, GC（CAS 删除） | Reserve, Commit, Get, Exist, GC | 单键原子表达对象全部读写元数据，避免读路径二次联表。 |
| `meta:next_bucket_id` | `uint64` 单调递增计数器 | 各 Server 批量预取（每次原子 `+64`） | 各 Server | 分段批量取号，几乎零竞争，保证跨 Server 与重启后全局唯一。 |
| `meta:cluster_usage_snapshot` | `total_allocated_bytes`, `quota_bytes`, `high_watermark_ratio`, `hard_limit_ratio`, `hard_reject_write`, `snapshot_ts_ms`, `generation` | 仅 GC Leader 周期更新 | 各 Server 定时拉取 | 写路径只读内存缓存的快照 + 本机增量，绝不在 Reserve 事务中争抢全局单行计数器。 |

### 3.2 为什么拆分 `bucket_state`、`bucket_alloc` 与 `res_by_bucket`

在 FoundationDB（乐观并发控制 SSI）与 TiKV（MVCC 事务）中，若把桶状态、尾指针和在途计数放在同一行 `bucket:{bid}` 上：
- Lane 每次 Reserve 都会改写 `bucket:{bid}`；
- 同一时刻，该桶内先前批次的并发 Commit 既要读桶状态又要改 `inflight_count`，必然与 Reserve 产生严重写-写/读-写冲突（FDB `1020 not_committed` / TiKV `WriteConflict`），造成大量事务重试甚至饿死。

通过三键物理拆分：
1. **Reserve 事务**只写 `bucket_alloc:{bid}` + 各自独立的 `res:{sub_batch_id}` / `res_by_bucket:{bid}:{sub_batch_id}` / `obj:{key}`，仅在激活/切桶瞬间修改 `bucket_state:{bid}`；
2. **Commit / Abort 事务**只读 `bucket_state:{bid}`（不碰 `bucket_alloc:{bid}`），只删各自独立的 `res_by_bucket:{bid}:{sub_batch_id}`，与同桶正在进行的 Reserve 以及其他子批的 Commit **完全无行级冲突**；
3. **Sealer 封存检查**仅在桶已退出写入（进入 `SEALING`）后前缀扫描 `res_by_bucket:{bid}:*`，成本为 $O(\text{当前在途子批数})$，天然支持无状态 Commit 与跨节点故障接管。

### 3.3 全局 Bucket ID 与文件命名

- 每台 Server 启动及本地号段耗尽时，对 `meta:next_bucket_id` 执行一次小事务原子加 `64`（可配置），获取独占连续号段 `[base, base + 64)`。
- 桶数据文件命名为：`bucket_{bucket_id:012d}.data`（与现有 `ImmutableBucketAllocator` 命名风格兼容，位宽扩展至 12 位以容纳长期滚动创建）。
- Server 重启后直接申请新号段，不复用进程崩溃前未用完的内存号段，彻底消除文件命名冲突。

### 3.4 TiKV 与 FoundationDB 事务适配约束

| 维度 | 约束与应对设计 |
| --- | --- |
| **事务大小上限** | FDB 单事务硬上限 10 MB（推荐 < 1 MB），TiKV 大事务会放大延迟与锁内存。服务端按 `max_tx_keys`（默认 `256`）与 `max_tx_metadata_bytes`（默认 `256 KiB`）双上限切分 `sub_batch`，单事务写入键数严格有界。 |
| **事务超时上限** | FDB 单事务严格 5 秒硬超时。单次 Reserve/Commit/Abort 事务客户端超时设为 `<= 2000 ms`（可配置），避免触发长尾阻塞。 |
| **冲突重试边界** | - **Commit / Abort**：遇到可重试冲突（FDB `1020` / TiKV `WriteConflict`）时在服务端做有界退避重试（如 ≤ 3 次）。<br>- **Reserve**：若因多台 Server 并发抢写同一热点 `obj:{key}` 导致**明确冲突回滚**（非超时不确定），允许在 Lane 内对冲突事务执行有限重读重试（≤ 2 次，此时 `mem_tail` 未推进，不浪费空间），重读后落败方看到 `IN_FLIGHT` 自动跳过该 key；若返回**超时/不确定**（如 FDB `1021 commit_unknown_result` / TiKV RPC 超时），**绝不重试**，直接按 §7.1 执行 `mem_tail` 不回退策略并返回失败。 |
| **时钟源与偏移容错** | TiKV 可直接取 PD TSO 物理毫秒；FDB 节点依赖 NTP 同步时钟。设计上引入 `clock_skew_grace_ms`（默认 `3000 ms`）形成明确隔离带：Commit 严格在 `now < lease_expire_at_ms` 内受理，而租约过期接管与 Sealer 清理仅在 `now >= lease_expire_at_ms + clock_skew_grace_ms` 后触发；同时所有发布/封存的互斥由 IndexStore 事务内状态字段（`bucket_state`、`res.state`、`obj.sub_batch_id`）原子裁决，时钟偏移**绝不会破坏数据正确性**。 |

### 3.5 跨模块数据契约（供读路径与 GC 模块对齐）

1. **对读路径的契约**：
   - Get / Exist 读取 `obj:{key}` 时，仅当 `state == PUBLISHED` 且对应 `bucket_state:{bucket_id}.state ∈ {ACTIVE, SEALING, SEALED}` 才允许返回命中；
   - 仅 Get 命中时按桶聚合最近访问时间并定期取最大值写回。
     Exist 命中不更新 `bucket_atime`。
   - Get 需携带 `crc32c` 返回给 Client，Client 从 DFS 读取后校验，若校验失败视为读失败/未命中（不向引擎返回损坏数据）。
2. **对 GC 路径的契约**：
   - 常规 LRU 淘汰中，GC 仅允许对 `state == SEALED` 的桶发起退役（`SEALED -> RETIRING`），绝不退役 `CREATING` / `PRECREATED` / `ACTIVE` / `SEALING` 桶（孤儿桶需先经由 §7.4 状态跃迁收敛）；唯一例外是物理文件异常丢失紧急退役：当读路径触发缺失桶上报且 Server 在健康挂载点复核确认 `stat == ENOENT` 时，允许将 `ACTIVE`/`SEALING`/`SEALED` 桶直接置为 `RETIRING`（立即通过 I8 围栏原 Owner Lane 切桶并交由 GC 清理残留索引与预留，仍严禁触碰 `CREATING`/`PRECREATED` 桶，详见 [read-path.md](read-path.md) §5.3）；
   - GC 在清理 `RETIRING` 桶内 `obj:{key}` 时，**必须执行条件删除（CAS）**：仅当 `obj:{key}.bucket_id == retiring_bucket_id` 时才删除，防止误删已经被新写入接管并指向新桶的同名 key！
   - 终端状态的 `res:{sub_batch_id}`（`COMMITTED` / `ABORTED` / `EXPIRED`）在保留一段诊断/幂等窗口（如 10 分钟）后，由后台清理任务或随所在桶删除一并回收。

---

## 4. RPC 协议与状态机

### 4.1 选路与重试总览

路由层实现细节遵循 [routing.md](routing.md) §1.2 与 §3.1–§3.4，写路径各 RPC 的选路与重试约定如下：

| RPC 方法 | 调用时机 | 路由方式（`ServerRouter`） | 客户端重试策略 |
| --- | --- | --- | --- |
| `BeginBatchPut`（Reserve） | 前台热路径（源显存/内存仍被占用） | 生成 128 位随机 `batch_id`（大端序），取低 64 位 `uint64_be(batch_id[8:16]) % n` 选 1 台健康 `READY` Server | **绝不重试**（无论超时或节点故障立即失败返回，避免久占推理引擎内存/显存） |
| `CommitBatchPut` | 后台写盘并满足可见性之后（前台已返回、Buffer 已释放） | **完全无状态**，从健康 `READY` 候选中均匀随机选 1 台 Server | 遇网络/节点故障或可重试错误，从健康候选中切换其他 Server 重试至多 **3 次**；遇终态错误立即停止 |
| `AbortBatchPut` | 前台 Buffer 暂存失败后异步调用，或后台写盘失败/超期后调用 | **完全无状态**，从健康 `READY` 候选中均匀随机选 1 台 Server | 跨其他健康 Server 重试至多 **3 次**；全部失败由租约 TTL 兜底过期 |

> 注：读路径（Get/Exist）同样复用均匀随机选路，并允许一次故障转移（在读路径设计中细化）。

### 4.2 RPC 接口定义

#### 4.2.1 `BeginBatchPut`（批量预留）

```cpp
struct BeginBatchPutItem {
    std::string key;
    uint64_t value_size;       // 原始对象字节数，必须 > 0
};

struct BeginBatchPutRequest {
    std::array<uint8_t, 16> batch_id; // 128 位随机 Batch ID（大端序，对齐 routing.md §3.3）
    std::string client_id;
    std::vector<BeginBatchPutItem> items;
    uint32_t rpc_timeout_ms;          // 前台剩余超时预算，用于约束服务端等待
};

enum class KeyReserveStatus : uint8_t {
    RESERVED = 0,               // 已分配位置，Client 需写 DFS 并 Commit
    ALREADY_EXISTS = 1,         // 已发布、桶可读且长度一致，跳过写盘
    IN_FLIGHT = 2,              // 已有未过期预留（含异/同 batch_id 重入及批内重复），跳过写盘
    FAILED_NO_SPACE = 3,        // 触发容量硬水位或 DFS ENOSPC（前缀截断）
    FAILED_NO_BUCKET = 4,       // 预创建桶池耗尽超时（前缀截断）
    FAILED_OBJECT_TOO_LARGE = 5,// 对齐后大小超过单桶容量（前缀截断）
    FAILED_DB_TIMEOUT = 6,      // IndexStore 事务超时或已熔断（前缀截断）
    FAILED_SERVER_BUSY = 7,     // Write Pool 队列满 / Server 非 READY / 租约失活
    FAILED_INVALID_ARG = 8,     // 空 key 或 0 字节等非法参数
    FAILED_PREFIX_TRUNCATED = 9,// 因前方 key 分配失败而被级联截断
    FAILED_CONTENT_CONFLICT = 10// 同 key 已发布但 value_size 与已有对象不一致（前缀截断）
};

struct ReservedItemGrant {
    uint32_t input_index;      // 在请求 items 中的原始下标
    std::string key;
    uint64_t offset;           // 桶内对齐偏移
    uint64_t object_size;      // 原始大小
    uint64_t aligned_size;     // 按 bucket alignment 对齐后的占用大小
};

struct SubBatchGrant {
    std::string sub_batch_id;       // 全局唯一子批 ID（如 hex(batch_id) + "#" + seq）
    uint64_t bucket_id;
    std::string bucket_rel_path;    // 如 "bucket_000000000123.data"
    uint64_t alignment;             // 4096 或配置对齐值
    std::string allocator_server_id;// 分配者 IP:Port（核对共享预留记录，不限制 Commit 路由）
    int64_t allocator_epoch;        // 分配者 etcd CreateRevision
    uint64_t reservation_token;     // 随机 64-bit 预留凭据，防伪造与乱序提交
    int64_t lease_expire_at_ms;     // 服务端权威租约截止时间
    std::vector<ReservedItemGrant> items;
};

struct BeginBatchPutResponse {
    ErrorCode status;                         // OK（含全成功与前缀部分成功）或整体错误码
    std::vector<KeyReserveStatus> key_status; // 与请求 items 一一对应
    std::vector<SubBatchGrant> sub_batches;   // 按前缀顺序排列，每个子批归属单个桶
};
```

#### 4.2.2 `CommitBatchPut`（无状态批量发布）

```cpp
struct CommitItem {
    std::string key;
    uint64_t offset;
    uint64_t object_size;
    uint64_t aligned_size;
    uint32_t crc32c;           // 仅对 object_size 原始数据计算的 CRC-32C
};

struct CommitBatchPutRequest {
    std::string sub_batch_id;
    uint64_t bucket_id;
    std::string allocator_server_id;
    int64_t allocator_epoch;
    uint64_t reservation_token;
    std::vector<CommitItem> items;
};

enum class CommitStatus : uint8_t {
    OK = 0,
    ALREADY_COMMITTED = 1,     // 幂等成功（网络重试命中已提交记录）
    RESERVATION_EXPIRED = 2,   // 终态：租约已过期
    RESERVATION_ABORTED = 3,   // 终态：已被撤销或不存在
    BUCKET_NOT_WRITABLE = 4,   // 终态：桶已 SEALED / RETIRING / DELETED
    TOKEN_OR_RANGE_MISMATCH = 5,// 终态：凭据、分配者身份、key 集合或区间不匹配
    KEY_SUPERSEDED = 6,        // 终态：某个 key 已被后续预留接管
    RETRYABLE_ERROR = 7        // 可重试：DB 瞬时冲突/超时或当前 Server 过载/非 READY
};

struct CommitBatchPutResponse {
    CommitStatus status;
    std::string detail;
};
```

#### 4.2.3 `AbortBatchPut`（无状态预留撤销）

```cpp
struct AbortBatchPutRequest {
    std::string sub_batch_id;
    uint64_t bucket_id;
    std::string allocator_server_id;
    int64_t allocator_epoch;
    uint64_t reservation_token;
    std::string reason;        // 如 "buffer_alloc_timeout" / "dfs_write_io_error" / "deadline_expired"
};

struct AbortBatchPutResponse {
    ErrorCode status;          // OK / ALREADY_ABORTED / ALREADY_COMMITTED（终态不重试） / RETRYABLE_ERROR
};
```

### 4.3 桶生命周期状态机

```mermaid
stateDiagram-v2
    [*] --> CREATING : "1. 写 IndexStore CREATING（先写库后建文件）"
    CREATING --> PRECREATED : "2. DFS open + ftruncate 成功，更新 PRECREATED 入共享池"
    CREATING --> DELETED : "建文件失败或 Owner 宕机，清理残留文件与记录"
    PRECREATED --> ACTIVE : "Lane 切桶弹出，首个 Reserve 事务原子激活"
    PRECREATED --> DELETED : "Server 优雅退出 / 宕机，GC Leader 删除空桶"
    ACTIVE --> SEALING : "容量不足切桶 / Server 下线 / etcd 租约过期由 GC 接管"
    ACTIVE --> RETIRING : "异常：健康挂载复核物理文件 ENOENT 紧急退役（围栏切桶）"
    SEALING --> SEALED : "res_by_bucket:{bid}:* 清空（已提交/撤销/租约到期清理）"
    SEALING --> RETIRING : "异常：健康挂载复核物理文件 ENOENT 紧急退役"
    SEALED --> RETIRING : "GC Leader 达高水位选中冷桶退役 / 物理文件缺失复核"
    RETIRING --> DELETED : "读保护期结束，CAS 删 obj 索引 + unlink 桶文件"
    DELETED --> [*]
```

### 4.4 预留记录与对象状态机

```mermaid
stateDiagram-v2
    state "预留记录 res:{sub_batch_id}" as ResState {
        [*] --> R_RESERVED : "Reserve 事务成功"
        R_RESERVED --> R_COMMITTED : "Commit 事务成功（删 res_by_bucket）"
        R_RESERVED --> R_ABORTED : "Abort 事务成功（条件删 obj 占位 + 删 res_by_bucket）"
        R_RESERVED --> R_EXPIRED : "Sealer 扫描超期（删 res_by_bucket）"
        R_COMMITTED --> [*] : "延迟清理"
        R_ABORTED --> [*] : "延迟清理"
        R_EXPIRED --> [*] : "延迟清理"
    }
```

```mermaid
stateDiagram-v2
    state "对象索引 obj:{key}" as ObjState {
        [*] --> O_RESERVED : "Reserve 占位（不可读）"
        O_RESERVED --> O_PUBLISHED : "同 sub_batch Commit 成功（可读）"
        O_RESERVED --> [*] : "同 sub_batch Abort 条件删除"
        O_RESERVED --> O_RESERVED : "租约过期后被新 Reserve 接管"
        O_PUBLISHED --> O_RESERVED : "旧桶进入 RETIRING/DELETED 后被新 Reserve 覆盖"
        O_PUBLISHED --> [*] : "GC 退役旧桶时 CAS 删除（仅当 bucket_id 匹配）"
    }
```

---

## 5. 端到端正常写入路径

```mermaid
sequenceDiagram
    autonumber
    participant Engine as 推理引擎（SGLang）
    participant Client as Mooncake Client
    participant S1 as MoonIndex Server A（Begin）
    participant S2 as 随机健康 Server B（Commit）
    participant DB as IndexStore（TiKV / FDB）
    participant DFS as DFS（ParaStor 桶文件）

    Engine->>Client: BatchPut(keys, slices, timeout)
    Note over Client: 生成 128 位 batch_id，低 64 位取模选 Server A；不做前置准入，整批直发不拆批
    Client->>S1: BeginBatchPut(batch_id, items)

    rect rgb(235, 248, 242)
        Note over S1,DB: 进入 1 条 Allocation Lane 串行处理，按 max_tx_keys 与切桶边界切分为 SubBatch 0..k
        S1->>DB: Reserve Tx(SubBatch 0): 读 obj/bucket_state，校验 new_tail > db_tail，写 bucket_alloc + res + res_by_bucket + obj(RESERVED)
        DB-->>S1: Tx 0 Committed
        opt 跨桶切换（从单机共享预建池取新桶）
            S1->>DB: Reserve Tx(SubBatch 1): 旧桶 ACTIVE->SEALING，新桶 PRECREATED->ACTIVE，写新桶 alloc + res + obj
            DB-->>S1: Tx 1 Committed
        end
    end

    S1-->>Client: BeginBatchPutResponse(key_status, sub_batches[])

    rect rgb(237, 245, 255)
        Note over Client: 仅对 RESERVED 项按子批前缀顺序分配统一 Buffer（短超时）并拷贝 D2H/memcpy，入后台写队列
        Client-->>Engine: 返回「已接收」（调用方可复用源显存/内存）
    end

    par 每个 SubBatch 作为独立异步写单元并行执行
        Note over Client: 检查 deadline，合并同桶相邻对齐区间，在暂存 Host Buffer 上计算每对象 CRC-32C
        Client->>DFS: O_DIRECT pwritev（或 Buffered pwritev + fdatasync）
        DFS-->>Client: 全部区间写盘完成
        Note over Client: 立即释放统一 Buffer（不等待网络 Commit）
        Client->>S2: 无状态 CommitBatchPut(sub_batch_id, token, items_with_crc)
        S2->>DB: Commit Tx: 校验 res/token/lease + bucket_state(ACTIVE/SEALING) + obj 归属；置 obj=PUBLISHED，置 res=COMMITTED，删 res_by_bucket
        DB-->>S2: Tx Committed
        S2-->>Client: CommitBatchPutResponse(OK)
    end
    Note over DB,DFS: 发布事务成功后，其他 Client 立即可命中读取并校验 CRC-32C
```

### 5.1 阶段一：Client 发起 Reserve

1. **轻量参数检查**：仅校验 Client 未处于关闭状态、请求非空、每个对象 `value_size > 0`；**不做前置统一 Buffer 准入拦截**，保持先向 Server 确认去重并预留位置的流程，避免 `ALREADY_EXISTS` / `IN_FLIGHT` 对象白占 Buffer 与 D2H 拷贝带宽。
2. **选路与请求发送**：Client 不做切批，为整批生成 128 位随机 `batch_id`（大端序），通过 `ServerRouter` 取低 64 位对健康 `READY` 候选数组取模（`candidates[low64 % n]`，候选为空时直接返回 `NO_AVAILABLE_SERVER`），向选中的 Server 发送 `BeginBatchPut`。
3. **不重试原则**：若 `BeginBatchPut` 遇到连接失败、Server 故障、非 `READY` 拒绝或 RPC 超时，**立即返回失败，绝不重试**，以严格保护前台推理延迟和源显存周转。

### 5.2 阶段二：Server Allocation Lane 串行分配、服务端切片与切桶

1. **派发与准入**：
   - `RpcDispatcher` 首先核对 `MembershipManager` 提供的本机状态：仅 `READY` 实例接收新的业务 RPC（`STARTING` / `DRAINING` / 租约续约失活立即拒绝返回 `FAILED_SERVER_BUSY`），随后将请求投递至 Write Pool 的 1 条目标 Allocation Lane（每个 `BeginBatchPut` 仅进入一条 Lane，绝不转发到其他 Server）。
   - Lane 串行执行前检查：
     1. 本机仍处于 `READY` 且 etcd Lease 续租有效；
     2. Lane/Server 未处于 DB 连续超时熔断态（§7.1）；
     3. 集群容量快照 + 本机增量未触发硬水位拒写（§6.2）。
2. **按序读取去重与切分子批**：
   - Lane 批量预读输入 keys 对应的 `obj:{key}`（以及已发布 key 引用的 `bucket_state:{old_bid}`），按 §2.1 决策表标记 `ALREADY_EXISTS` / `IN_FLIGHT` 跳过项、长度冲突项（`FAILED_CONTENT_CONFLICT`，立即触发前缀截断）与待分配项。
   - **全去重短路**：若整批全部 key 均命中 `ALREADY_EXISTS` 或 `IN_FLIGHT`（无任何待分配字节），直接跳过桶空间分配与 IndexStore 写事务，返回 `status = OK`、`sub_batches = []` 及逐项去重状态。
   - 批内首次出现的待分配 key 按输入顺序依次规划区间：
     - 校验 `aligned_size = AlignUp(value_size, alignment)` 且 `aligned_size <= bucket_capacity`（超限则立即触发前缀截断，返回 `FAILED_OBJECT_TOO_LARGE`）；
     - 校验 `effective_cluster_used + aligned_size <= hard_limit_bytes`（超限则立即触发前缀截断，返回 `FAILED_NO_SPACE`）；
     - 检查是否触发**当前子批收口条件**（任一满足即立即提交当前子批的 Reserve 事务）：
       1. 当前子批键数达到 `max_tx_keys`（默认 `256`）或元数据大小达到 `max_tx_metadata_bytes`（默认 `256 KiB`）；
       2. 当前激活桶剩余空间 `bucket_capacity - cur_offset < aligned_size`（**即将跨桶切桶**）；
       3. 到达输入末尾。
3. **单子批 Reserve 事务内容**：
   每个子批归属**单一桶 `bid`**，在 **1 个 ACID 事务**内原子完成：
   - 读取并校验 `bucket_state:{bid}`：
     - 常规写入：要求 `state == ACTIVE && owner_server_id == self.server_id && owner_epoch == self.epoch`；
     - 刚切入的新预建桶（首笔或前笔切桶超时后首笔）：允许 `state ∈ {PRECREATED, ACTIVE}` 且 `(owner_server_id, owner_epoch) == self`，并将 `state` 置为 `ACTIVE`；
     - 若本次伴随切桶且旧桶 `old_bid` 在内存中刚移出，且 `bucket_state:{old_bid}.state == ACTIVE` 且归属本实例，在同一事务内将 `bucket_state:{old_bid}` 置为 `SEALING`（同时入队本地后台 Sealer 兜底）。
   - 读取并校验 `bucket_alloc:{bid}`：强制校验 **`planned_tail > db_tail`** 且 **`planned_alloc_seq > db_alloc_seq`**，通过后写入新的 `tail_offset = planned_tail`、`allocated_bytes = planned_tail`、`alloc_seq = planned_alloc_seq`。
   - 事务内复核本子批各 `obj:{key}` 未被并发抢占（若已被抢占则按 §3.4 规则重读去重），写入 `obj:{key} = RESERVED(sub_batch_id, bid, offset, object_size, aligned_size, lease_expire_at_ms)`。
   - 写入 `res:{sub_batch_id}`（`state = RESERVED`，携带 `allocator_server_id`、`allocator_epoch`、随机 64-bit `reservation_token`、`lease_expire_at_ms = now + sub_batch_lease_ttl_ms`）与 `res_by_bucket:{bid}:{sub_batch_id}`。
   - 事务成功后，更新 Lane 内存 `mem_tail = planned_tail`、`mem_alloc_seq = planned_alloc_seq`、累加本机增量 `local_allocated_delta`、重置 `db_consecutive_timeouts = 0`，将本子批追加到返回列表 `sub_batches`；若后续仍有未处理 key，继续下一子批循环。
4. **切桶流程（复用单机共享预创建桶池）**：
   - 当激活桶放不下下一个对象时：先提交当前桶已积攒的子批（若有）；
   - 将旧激活桶移入本地 `pending_seal_buckets` 队列，从单机共享预创建桶池（目标数 `= 2 × num_lanes`，默认 4 个）弹出一个 `PRECREATED` 桶作为新激活桶，并唤醒后台补桶线程异步补充；
   - 稳态下切桶零等待、不执行任何同步文件 I/O。预建池极端耗尽时的有界等待与前缀截断见 §6.3。

### 5.3 阶段三：Client 暂存统一 Buffer 与前台返回

1. Client 收到 `BeginBatchPutResponse` 后，仅针对 `sub_batches` 中状态为 `RESERVED` 的项执行本地暂存。
2. 按 `sub_batches` 的**前缀顺序**逐个子批处理：
   - 计算该子批全部对齐后总字节数 `staged_bytes = sum(aligned_size)`（保证 `O_DIRECT` 所需的 4 KiB 起始地址与长度对齐）；
   - 调用 `unified_buffer_allocator_->allocate_aligned_wait(staged_bytes, alignment, DfsBufferUsageKind::kWrite, short_wait_budget)`，等待时间受严格短超时约束（`min(dfs_write_arena_wait_ms, remaining_fg_budget)`）；
   - 将每个对象的 `slices` 拷贝至对应的对齐区间（支持 GPU D2H / Host `memcpy`），尾部不足对齐边界的 padding 字节清零（`memset(0)`）；
   - 将封装好的 `AsyncSubBatchWriteTask` 投递至后台写线程池队列（包含 `sub_batch_grant`、暂存 `BufferHandle`、计算出的 `sub_batch_deadline`）。
3. 任意一个子批 `k` 在 Buffer 分配、数据拷贝或入队阶段失败时：
   - 立即停止暂存子批 `k` 及其后的所有子批（`k..m`），对 `k..m` 异步发起 `AbortBatchPut` 释放服务端预留；
   - 已成功入队的前缀子批 `0..k-1` 正常保留并异步推进；
   - 前台立即返回每 key 结果（前缀已接收项与去重跳过项返回成功，失败/截断后缀返回失败），推理引擎随即安全复用源缓冲区。

### 5.4 阶段四：Client 后台合并写 DFS 与可见性保障

每个 `AsyncSubBatchWriteTask` 仅涉及**单个桶文件**，由后台写线程池独立执行：

1. **入池超期短路**：执行 I/O 前先检查 `now >= sub_batch_deadline`；若已超期，直接跳过文件写盘，释放统一 Buffer，转入 `AbortBatchPut`。
2. **后台计算 CRC-32C**：在暂存的 Host Buffer 上为子批内每个对象计算 `crc32c`（仅覆盖 `object_size` 有效字节，不含对齐 padding），不占用前台推理线程 CPU。
3. **打开或复用桶句柄**：按 `bucket_id` 查找本地 fd 缓存；冷打开时默认使用 `O_RDWR | O_DIRECT | O_CLOEXEC`（并按需应用 ParaStor 写上下文 ioctl），若配置显式关闭 `direct_write_enabled` 则打开 Buffered fd。
4. **相邻区间合并与 `pwritev`**：
   - 将子批内按 `offset` 递增排列的对齐区间合并为连续写段（`run`）；同子批由单 Lane 连续分配，通常整批仅合并为 **1 次（或极少数）大块连续 I/O**；
   - 单次 syscall 严格遵守内核 `IOV_MAX = 1024` 切片上限，循环处理 `EINTR` 与合法短写直至整段写完；
   - **子批全成全败（I6）**：任一 `run` 发生写盘错误（`EIO` / `ENOSPC` / `ENOENT` / `ESTALE` / 非法短写），立即中止该子批剩余 `run`，判定整子批失败。
5. **跨客户端可见性落盘**：
   - `O_DIRECT` 模式下数据直接绕过本地 OS Page Cache 写入 ParaStor 客户端/后端存储，写完即满足跨客户端可见性；
   - 若退化为 Buffered I/O 模式，**必须在全部 `pwritev` 完成后对该桶 fd 执行 `fdatasync(fd)`**；若 `fdatasync` 失败或超时，判定整子批失败，严禁提交。
6. **二次超期检查与释放 Buffer**：
   - 写盘完成后再次检查 `now >= sub_batch_deadline`；若已超期，判定整子批失败（防止在临近租约过期边界发出 Commit）；
   - **无论写盘成功还是失败，在发起网络 Commit/Abort RPC 前立即释放统一 Buffer**，避免网络抖动拖慢暂存内存周转。

### 5.5 阶段五：无状态 Commit 发布与旧桶异步封存

#### 无状态 Commit 事务

Client 通过 `ServerRouter` 从健康 `READY` 候选中随机选 1 台 MoonIndex Server 发送 `CommitBatchPut`（失败跨机重试至多 3 次）。接收方在 Write Pool 中无需转发给原分配者，在 **1 个 IndexStore ACID 事务**内执行：

1. 读取 `res:{sub_batch_id}`：
   - 若 `state == COMMITTED` 且 `reservation_token` 匹配 → **幂等返回 `ALREADY_COMMITTED`（Client 视作成功）**；
   - 若不存在或 `state ∈ {ABORTED, EXPIRED}` → 返回终态错误；
   - 校验 `reservation_token`、`allocator_server_id`、`allocator_epoch`、key 数量及每个 `(key, offset, object_size, aligned_size)` 与预留记录完全一致；
   - 校验 `now < lease_expire_at_ms`（超期则返回 `RESERVATION_EXPIRED`）。
2. 读取 `bucket_state:{bucket_id}`：校验 `state ∈ {ACTIVE, SEALING}`（若已 `SEALED`/`RETIRING`/`DELETED` 则返回 `BUCKET_NOT_WRITABLE`）。
3. 批量读取本子批所有 `obj:{key}`：逐项校验 `obj.state == RESERVED && obj.sub_batch_id == sub_batch_id`（任一项已被覆盖/撤销则整事务回滚并返回 `KEY_SUPERSEDED`）。
4. 原子写入：
   - 将所有 `obj:{key}` 更新为 `PUBLISHED`（写入 `bucket_id`, `offset`, `object_size`, `aligned_size`, `crc32c`, `published_at_ms`）；
   - 将 `res:{sub_batch_id}.state` 更新为 `COMMITTED`；
   - **删除** `res_by_bucket:{bucket_id}:{sub_batch_id}`。
5. 事务提交成功，返回 `OK`。此时集群内任意 Client 均可通过读路径命中该批对象。

#### 无状态 Abort 事务

Client 从健康 `READY` 候选中随机选 1 台 Server 发送 `AbortBatchPut`（重试至多 3 次）。Server 在 1 个事务内执行：
1. 读取 `res:{sub_batch_id}`：若不存在或已 `ABORTED`/`EXPIRED`，返回 `OK`/`ALREADY_ABORTED`；若已 `COMMITTED`，返回 `ALREADY_COMMITTED`（不做修改）；校验 `reservation_token` 及分配者身份字段。
2. 批量读取 `obj:{key}`：对所有满足 `obj.state == RESERVED && obj.sub_batch_id == sub_batch_id` 的键执行**条件删除**（不误伤已被其他批次接管的 key）。
3. 将 `res:{sub_batch_id}.state` 置为 `ABORTED`，并**删除** `res_by_bucket:{bucket_id}:{sub_batch_id}`。

#### 旧桶异步封存（Sealer）

- **本地 Sealer（正常切桶）**：Owner Server 后台线程定期扫描本地 `pending_seal_buckets`：
  1. 若 `bucket_state:{bid}` 仍为 `ACTIVE`（例如切桶瞬间 Reserve 事务超时导致未写入 `SEALING`），先事务将其置为 `SEALING`；
  2. 前缀扫描 `res_by_bucket:{bid}:*`：
     - 若为空 → 原子事务确认前缀为空并将 `bucket_state:{bid}` 从 `SEALING` 推进为 `SEALED`（记录 `sealed_at_ms`），移出本地队列；
     - 若存在条目且 `now >= lease_expire_at_ms + clock_skew_grace_ms` → 批量事务将超期 `res:{sub_batch_id}` 置为 `EXPIRED` 并删除对应 `res_by_bucket:{bid}:{sub_batch_id}`（`obj:{key}` 保留给后续写入按过期规则惰性接管，避免扫描期间额外放大单事务键数）；
     - 若仍有未超期的在途条目 → 等待下个扫描周期（如 1s 后）重试。
- **GC Leader 兜底 Sealer（Server 宕机/孤儿桶）**：GC Leader 周期扫描全部桶状态，结合 Discovery 成员快照发现 `(owner_server_id, owner_epoch)` 在 etcd 已失活或代际已变更的桶时，直接接管同一套状态跃迁逻辑（详见 §7.4）。

---

## 6. 并发控制、资源隔离与容量准入

### 6.1 MoonIndex Server 写路径并发模型

```mermaid
flowchart LR
    RPC["RpcDispatcher / RPC I/O 线程（准入校验与分发）"] --> Q_R1["Lane 1 有界队列"]
    RPC --> Q_R2["Lane 2 有界队列"]
    RPC --> Q_CA["Commit / Abort 专属有界队列"]

    Q_R1 --> L1["Allocation Lane 1（串行分配 + 激活桶 1）"]
    Q_R2 --> L2["Allocation Lane 2（串行分配 + 激活桶 2）"]
    Q_CA --> CAW["无状态 Commit / Abort 工作池"]

    POOL["单机共享预创建桶池（目标 2×N = 4）"] -.切桶弹出.-> L1
    POOL -.切桶弹出.-> L2
    BG_CREATE["后台补桶线程（并发=2，带失败退避）"] --> POOL

    L1 -.切桶移交.-> SEALER["后台 Sealer（扫描 res_by_bucket 封存）"]
    L2 -.切桶移交.-> SEALER

    L1 --> DB_R["DB Reserve 并发配额"]
    L2 --> DB_R
    CAW --> DB_C["DB Commit / Abort 独立保底配额"]
    SEALER --> DB_C
```

关键隔离规则：

1. **Commit/Abort 独立配额**：给无状态 Commit/Abort 保留独立的线程池、有界队列和 IndexStore 并发信号量额度，防止突发 Reserve 流量占满 DB 连接导致已写完 DFS 的对象迟迟无法发布并最终超期作废。
2. **有界队列快速拒绝**：当 Lane 队列满或等待时间已超出 RPC 剩余超时预算时，入口直接返回 `FAILED_SERVER_BUSY`，不在 RPC I/O 线程等待空位（对齐 [routing.md](routing.md) §4.2）。
3. **单机锁序约束**：严格遵循 `lane_mutex` → `precreate_pool_mutex`（短暂获取弹出预建桶或等待）的锁序；**预创建大文件（`open`/`ftruncate`）与 IndexStore 网络事务绝不持有 `precreate_pool_mutex`**。

### 6.2 集群容量统计与硬水位准入

1. **统计口径（I7）**：
   $$\text{集群容量使用率} = \frac{\sum_{b \in \text{未回收桶}} b.\text{allocated\_bytes}}{\text{MoonIndex 容量配额}}$$
   - `PRECREATED` 空桶贡献 `0` 字节；`ACTIVE` 桶未分配尾部剩余空间不计入；
   - 一旦 Reserve 事务提交成功，分配区间立即计入 `allocated_bytes`；后续写盘失败、Abort 或租约过期**不扣减**该桶已分配字节，直到整桶进入 `DELETED`。
2. **近似准入避免全局单行热点**：
   - GC Leader 每轮全桶扫描后更新 `meta:cluster_usage_snapshot`（含 `total_allocated_bytes`、`quota_bytes`、`hard_limit_ratio` 如 `0.98~1.00`、`hard_reject_write`、快照版本与时间戳）；
   - 各 Server 定时拉取快照（如每 `1s`），结合自上次快照后本机新增的 `local_allocated_delta` 估算当前用量；
   - 当估算使用率达到硬水位（`>= hard_limit_ratio`）或 `hard_reject_write == true`，或本机 DFS 写/建桶观察到 `ENOSPC` 时，Reserve 立即拒绝新分配（按前缀截断返回 `FAILED_NO_SPACE`），同时 GC Leader 持续高优先级淘汰冷桶，待水位回落且快照更新后自动恢复写入。

### 6.3 单机共享预创建桶池与耗尽降级

复用现有 `ImmutableBucketAllocator` 的后台预创建桶池机制，并扩展为单机多 Lane 共享：

1. **稳态维护**：目标预建数 `ready_bucket_target = 2 × num_lanes`（默认 4 个），后台建桶并发度 `bucket_create_concurrency = 2`。
2. **先写库后建文件（零孤儿文件协议）**：
   - Step 1：从本地号段取 `bucket_id`，写 `bucket_state:{bid} = CREATING`（带 `owner_server_id`、`owner_epoch`、`created_at_ms`）与初始 `bucket_alloc:{bid} (tail=0)`、`bucket_atime:{bid}`；
   - Step 2：在 DFS 创建并 `ftruncate` 预分配 `bucket_{bid}.data`；
   - Step 3：更新 `bucket_state:{bid} = PRECREATED`，加入共享池并 `notify_all()` 唤醒等待切桶的 Lane。
   - 若 Step 2 失败：立即删除可能残留的半成品文件，将 `bucket_state:{bid}` 置为 `DELETED`（清理失败留给 GC Leader 兜底），递增 `bucket_creation_failure_sequence_`，记录 `last_bucket_creation_error_` 并进入指数退避窗口 `bucket_creation_retry_after_`。
3. **极端耗尽降级**：
   - Lane 切桶发现共享池为空时，首先检查是否处于失败退避期且 `in_flight_creations == 0`：若是，**立即返回错误**，绝不空等；
   - 否则触发后台补桶并在 `bucket_pool_cv_.wait_until(deadline)` 上做**有界等待**，等待上限取 `min(bucket_rollover_wait_ms, remaining_rpc_budget)`（建议默认 `bucket_rollover_wait_ms = 200 ms`，绝不让单次切桶久占前台）；
   - 一旦有新桶就绪立刻弹出继续分配；若等待期间后台建桶报错（`failure_sequence` 变化且无其他在途建桶）或等待超时仍无桶，立即退出等待并执行**前缀截断**：旧桶已提交的前缀子批正常返回成功，当前触发切桶的对象及后续所有 key 返回 `FAILED_NO_BUCKET`。

---

## 7. 异常失败场景与恢复设计

### 7.1 服务端 Reserve 事务超时不确定（`COMMIT_RESULT_UNKNOWN`）防写串机制

当 Reserve 写入 TiKV/FDB 返回不确定结果（RPC 超时、连接中断、FDB `1021 commit_unknown_result`）时，事务可能已提交也可能未提交。若 Lane 贸然回退内存尾指针，后续批次会被分配到相同 `[offset, offset + aligned_size)`，导致不同客户端覆盖写同一段文件区间（灾难性数据写串）。

```mermaid
flowchart TD
    START["Lane 规划子批区间 [mem_tail, planned_tail)"] --> TX["发起 IndexStore Reserve 事务（校验 new_tail > db_tail）"]
    TX --> RES{"事务返回结果"}

    RES -->|"明确 COMMIT 成功"| OK["更新 mem_tail = planned_tail、alloc_seq++、重置连续超时计数，继续下一子批"]

    RES -->|"明确 ABORT / OCC 冲突（确定未落库）"| CONFLICT{"热点 key 冲突且未超重试上限？"}
    CONFLICT -->|"是"| RETRY["mem_tail 不变：重读 obj 去重后重算区间重试"]
    CONFLICT -->|"否"| TRUNC_DEF["mem_tail 不变：前缀截断，后续 key 返回失败"]

    RES -->|"超时 / UNKNOWN（结果不确定）"| UNK["mem_tail = planned_tail（绝不回退），alloc_seq++，连续超时++，前缀截断返回 FAILED_DB_TIMEOUT"]

    UNK --> CB{"连续超时达到熔断阈值？"}
    CB -->|"是"| OPEN["写熔断器 OPEN：冷却期内直接拒写，防止空洞耗尽桶空间"]
    CB -->|"否"| DONE["不确定区间留作桶内空洞，随整桶 GC 回收"]
```

**为什么该策略在所有乱序与切桶场景下都严格安全？**

1. **防止偏移重叠（I2）**：
   - 无论超时的子批 `A` 最终有没有落库，Lane 的 `mem_tail` 都已跳过 `[old_tail, A.planned_tail)`，后续子批 `B` 从 `A.planned_tail` 之后分配，物理文件区间彻底不相交。
   - 若 `A` 实际提交成功但客户端收到超时（且客户端绝不重试 Reserve）：`A` 留下的 `obj:{key} (RESERVED)` 占位与 `res:{A}` 记录会在租约 TTL 到期后被清理/接管，其预留区间作为无害空洞随整桶 GC 回收。
2. **拦截迟到僵尸事务（`new_tail > db_tail`）**：
   - 若 `A` 的事务因网络延迟在 `B` 成功提交（`db_tail = B.planned_tail`）之后才到达 IndexStore，`A` 在事务内校验 `A.planned_tail > db_tail` 必然失败并被数据库原子回滚，既不会导致 `db_tail` 倒退，也不会凭空写入僵尸占位。
3. **跨桶切桶瞬间超时的状态收敛**：
   - 若超时的子批 `A` 正好是切入新桶 `B2` 的首笔事务（同时负责 `B1: ACTIVE -> SEALING` 与 `B2: PRECREATED -> ACTIVE`）：
     - Lane 内存同样不回退：保持 `active_bucket = B2`、`B2.mem_tail = A.planned_tail`，且 `B1` 已加入本地 `pending_seal_buckets`；
     - 下一子批 `B` 在 `B2` 上执行 Reserve 事务时，允许 `bucket_state:{B2}` 为 `PRECREATED` 或 `ACTIVE`（且 `(owner_server_id, owner_epoch) == self`）并统一置为 `ACTIVE`，同时 `B.planned_tail > db_tail`（无论 `db_tail` 是 `0` 还是 `A.planned_tail` 均成立）；
     - 后台 Sealer 扫描到 `B1` 时，若发现 `bucket_state:{B1}` 仍为 `ACTIVE` 会补发事务置为 `SEALING`，随后正常完成封存。
4. **连续超时熔断（防止空跳耗尽空间）**：
   - 当 IndexStore 发生持续抖动或不可达时，若持续推进 `mem_tail` 会迅速把整个激活桶空跳耗尽；
   - 因此配套 **DB 连续超时熔断器**：每条 Lane（及 Server 级汇总）统计连续超时次数，达到阈值（如单 Lane 连续 `3` 次或 Server 滑动窗口内超时率超阈）立即进入 `OPEN` 熔断态，在冷却期（如 `5s`）内直接返回 `FAILED_DB_TIMEOUT`（不推进 `mem_tail`），冷却后进入 `HALF_OPEN` 放行探测请求，探测成功恢复正常。

### 7.2 分配期前缀截断机制（I5）

考虑一次 `BatchPut` 包含 `[k0..k399]`，触发服务端切分子批与切桶：
- `SubBatch 0`：`[k0..k199]` 分配在 `Bucket 1`（其中若干 key 为 `ALREADY_EXISTS` / `IN_FLIGHT`），Reserve Tx 0 提交成功；
- `k200` 触发切桶进入 `Bucket 2`，`SubBatch 1`：`[k200..k399]` 在分配阶段遇到任一错误（预建桶池耗尽超时 / 容量达硬水位 / `k250` 超过单桶容量 / `k250` 长度冲突 / DB 事务超时）：
  - 若错误发生在 `SubBatch 1` 规划阶段（如 `k250` 超大、长度冲突或触达硬水位）：`[k200..k249]` 先作为缩容后的 `SubBatch 1` 提交 Reserve Tx 1；`k250` 标记对应错误码，`[k251..k399]` 全部标记 `FAILED_PREFIX_TRUNCATED` 并立即终止；
  - 若 `SubBatch 1` 提交 Reserve Tx 1 失败/超时，或切桶时无新桶可用：`SubBatch 0`（`[k0..k199]`）完整保留并返回成功，`[k200..k399]` 全部标记失败/截断；
  - **绝对禁止**跳过失败的 `k200` 去分配 `k201..k399`。

### 7.3 写入阶段子批 All-or-Nothing 与双层释放

1. **子批内任意失败即整体撤销**：
   - 单个 `SubBatch` 对应单个桶文件，包含若干连续或近邻区间。后台写盘时若任一 `pwritev` 报错、发生非预期短写、Buffered 模式 `fdatasync` 失败、或写完后超过 `sub_batch_deadline`，立即放弃提交该子批内**所有 key**，发起无状态 `AbortBatchPut`；
   - 同一原始 `BatchPut` 拆出的其他 `SubBatch` 互不影响，已写盘成功的其他子批照常 `CommitBatchPut`。
2. **双层释放防泄漏**：
   - **快路径（显式 Abort）**：前台 Buffer 分配/拷贝失败或后台写盘失败后，Client 异步向随机健康 Server 发送 `AbortBatchPut`（重试 ≤ 3 次），毫秒级释放 `obj:{key}` 占位（解除对其他 Client 写入同 key 的阻塞）并删除 `res_by_bucket:{bid}:{sub_batch_id}`（加速旧桶封存）；
   - **兜底路径（租约 TTL）**：若 Client 进程崩溃（`SIGKILL`/OOM）或全部 3 次 Abort RPC 失败，等待 `lease_expire_at_ms + clock_skew_grace_ms` 到期后：
     - 其他 Client 写入同 key 时可直接接管过期 `obj:{key}`；
     - 本地 Sealer 或 GC Leader 扫描到过期 `res_by_bucket:{bid}:{sub_batch_id}` 后标记 `EXPIRED` 并清理，绝不导致桶永远卡在 `SEALING`。

### 7.4 Server 宕机、重启、优雅退出与僵尸 Server 防护

1. **Server 身份与 etcd 存活租约（对齐 [routing.md](routing.md) §2.1–§2.2、§4.4）**：
   - 每台 Server 以固定 `IP:Port` 为 `server_id`，以注册键创建版本 `CreateRevision` 为本次代际 `epoch`，通过 `MembershipManager` 申请 Lease 并按 `STARTING -> READY -> DRAINING` 状态机维持注册。
2. **Server 异常宕机与同地址重启**：
   - 重启后的新进程拥有全新的 `epoch`（`CreateRevision`），**绝不尝试恢复或继续写入崩溃前的旧 `ACTIVE` 桶**（对齐 [routing.md](routing.md) §5 “Server 之间不接管旧桶”），直接初始化全新桶池，彻底规避尾指针状态歧义；
   - 客户端已拿到预留并写完 DFS 的在途子批，由于 `CommitBatchPut` **完全无状态**，随机发往集群任意健康 Server（含重启后的新代际实例）即可照常发布；
   - GC Leader 在周期扫描（或结合 Discovery 成员快照）发现某桶的 `(owner_server_id, owner_epoch)` 已不在当前活跃成员列表时，按桶状态接管：
     - `CREATING` / `PRECREATED`（空桶）→ 直接 `unlink` 桶文件（忽略 `ENOENT`），更新 `bucket_state = DELETED`；
     - `ACTIVE` → 原子更新 `bucket_state: ACTIVE -> SEALING`（切断原代际写入权），随即按 `SEALING` 流程处理；
     - `SEALING` → 扫描 `res_by_bucket:{bid}:*`，待全部在途子批 Commit/Abort 或超期清理后推进为 `SEALED`，进入常规冷桶 LRU 淘汰。
3. **僵尸 Server（网络分区 / STW 脑裂）防护**：
   - **主动侧**：`MembershipManager` 一旦无法确认本机 Lease 仍有效，或注册键被删除/代际变更，立即关闭新请求入口并停止新增分配（对齐 [routing.md](routing.md) §4.4）；
   - **被动围栏（I8）**：即便 Server 因长时间 GC/STW 未及时感知 etcd 租约失效，只要 GC Leader 已将 `bucket_state:{bid}` 置为 `SEALING`，僵尸 Server 发出的任何 Reserve 事务在 IndexStore 校验 `bucket_state == ACTIVE && (owner_server_id, owner_epoch) == self` 时都会被原子拦截；随后僵尸 Server 停止使用该桶并触发健康自检。
4. **Server 优雅退出（Rolling Upgrade）**：
   - 本机先停止接收新的业务 RPC，再向 etcd 发布 `DRAINING`（保持续租，移出 Client 候选数组）→ 处理完当前已接收的在途 RPC（毫秒级）→ 将自身所有 `ACTIVE` 桶在 IndexStore 置为 `SEALING` → 清理自身未使用的 `PRECREATED` 空桶（删文件 + 置 `DELETED`）→ 校验 `CreateRevision` 后注销并退出进程，无需等待客户端异步写盘完成（在途子批的 Commit 与旧桶封存自然由其他健康 Server 与 GC Leader 完成）。

### 7.5 Client 侧异常与优雅退出

1. **统一 Buffer 耗尽 / 拷贝失败 / 队列满**：
   - 前台按 `sub_batches` 顺序逐片申请对齐 Buffer，等待受严格短超时约束（如 `<= 50~200 ms`，且不超过前台剩余预算）；
   - 失败立即中止后续子批暂存，对未暂存成功的子批异步发送 `AbortBatchPut`，并向推理引擎返回明确的部分/全部失败结果。
2. **Client 进程崩溃**：
   - 若在 Reserve 之后、Commit 之前崩溃：已写到一半的 DFS 字节从未被发布（I1 成立），预留占位随租约 TTL 到期自动释放，桶封存由 Sealer 兜底完成。
3. **Client 优雅退出（`Drain`）**：
   - 置位 `shutting_down_` 拒绝新前台写入并唤醒全部 Buffer 等待者；
   - 对写队列中**尚未开始执行 DFS I/O 的任务**直接取消、释放 Buffer 并异步发 `AbortBatchPut`；
   - 对**正在执行 DFS `pwritev` 的在途任务**执行有界等待排空（如最多等待 `drain_timeout_ms`），确保 `BufferHandle` 与后台连接不被提前析构导致悬空指针。

### 7.6 DFS（ParaStor）文件写入异常

1. **打开失败 / `ENOENT` / `ESTALE`**：失效本地 `bucket_id` 的 fd 缓存；若重试打开仍报 `ENOENT`（例如桶已被异常删除），直接判定整子批失败并 Abort，不静默新建文件（防止凭空写入未被追踪的孤儿文件）。
2. **`O_DIRECT` 不支持或对齐非法**：`open(O_DIRECT)` 或 `DirectWriteAt` 返回 `EINVAL` / `EOPNOTSUPP` 时，**禁止静默降级为不带 `fdatasync` 的 Buffered 写**；直接判定子批失败并限流打印明确运维告警，提示在配置中显式关闭 `direct_write_enabled`（显式关闭后会启用 Buffered + `fdatasync` 路径）。
3. **短写与物理 I/O 错误**：`pwritev` 返回部分字节数时循环推进偏移与 iovec 继续写；返回 `0`、`EIO`、`ENOSPC` 等错误时立即中止当前子批全部剩余写段，整子批失败并 Abort。
4. **挂载点失活 / 慢盘卡死**：依托 `sub_batch_deadline` 及时止损——写前超期直接跳过 I/O，写后超期禁止 Commit 并立即 Abort；且后台线程池与前台推理线程物理隔离，慢盘仅导致后台写队列满与新写入快速失败，绝不拖垮推理前台。

### 7.7 全量异常场景汇总矩阵

| 分类 | # | 异常场景 | 检测手段 | 处理与恢复动作 | 最终状态与不变量保障 |
| --- | --- | --- | --- | --- | --- |
| **Client 前台** | 1 | 非法入参（空批、0 字节、单对象 > 桶容量） | Client / Server 参数校验 | 前台拦截或服务端前缀截断返回 `FAILED_INVALID_ARG` / `FAILED_OBJECT_TOO_LARGE` | 不分配空间，守住 I3、I5 |
| | 2 | 批内包含重复 key | Server 预读去重表 | 首次正常分配，批内后续重复位标记 `IN_FLIGHT` 跳过 | 避免单事务键冲突与重复占空间，守住 I4 |
| | 3 | 统一 Buffer 耗尽 / 分配超时 / 超上限 | `allocate_aligned_wait` 超时或返回空 | 立即停止该子批及后续子批暂存，异步发 `AbortBatchPut`，已入队前缀保留 | 前台快速返回，源显存释放，守住 I5 |
| | 4 | GPU D2H / Host `memcpy` 失败 | 拷贝接口返回错误 | 释放已申请 Buffer，中止该子批及后续子批暂存并异步 Abort | 不写脏数据，守住 I1、I5 |
| | 5 | 后台写队列满 / Client 正在关闭 | 有界队列入队失败 / `shutting_down_` | 立即释放 Buffer，异步发 `AbortBatchPut`，前台返回失败 | 不 OOM、不阻塞前台 |
| | 6 | Client 进程崩溃（`SIGKILL` / OOM） | 无显式通知 | 租约 TTL + `clock_skew_grace_ms` 到期后由新写接管占位、Sealer 清理并封存桶 | 半成品永不可读，守住 I1、I7 |
| **网络与 etcd** | 7 | etcd 瞬时不可达 / 服务列表略陈旧 / 空候选 | Client 轮询失败或 `candidates.empty()` | 轮询失败保留最近成功的快照，按本地健康状态选路。成功读取空列表则清空快照。无健康候选时返回 `NO_AVAILABLE_SERVER` | 写请求不等待 etcd |
| | 8 | `BeginBatchPut` 连接失败 / 超时 / 响应丢包 | RPC 错误或超时 | **前台绝不重试**，立即返回失败；若服务端已提交，预留随租约到期自动释放 | 保护前台延迟，守住 I2、I7 |
| | 9 | `CommitBatchPut` 失败 / 超时 / 响应丢包 | RPC 错误或 `RETRYABLE_ERROR` | 跨其他健康 Server 重试 ≤ 3 次；服务端凭 `ALREADY_COMMITTED` 幂等返回 | 无状态容错，不丢已写盘数据 |
| | 10 | `AbortBatchPut` 失败 / 超时 | RPC 错误 | 跨其他健康 Server 重试 ≤ 3 次；全失败由租约 TTL 兜底 | 占位与桶封存最终收敛 |
| | 11 | Client 与原 Reserve Server 网络分区 | Commit 无状态随机选其他健康节点 | Commit/Abort 天然绕开分区节点完成发布/撤销 | 无单点依赖 |
| **Server 与桶池** | 12 | 多 Server 并发抢写同一热点 key | Reserve 事务 OCC 冲突 | `mem_tail` 不推进，有界重读重试（≤ 2 次），落败方见 `IN_FLIGHT` 跳过 | 避免重复写 DFS 与空洞，守住 I4 |
| | 13 | 切桶时单机共享预建桶池耗尽 | `ready_bucket_ids_` 为空 | 退避期立刻失败；否则唤醒补桶并有界等待；仍无桶则前缀截断返回 `FAILED_NO_BUCKET` | 守住 I5，不阻塞前台 |
| | 14 | 后台预创建桶文件失败（DFS 故障/`ENOSPC`） | `open`/`ftruncate` 失败 | 清理残文件与 `CREATING` 记录，更新失败序号并进入指数退避 | 零孤儿文件，避免风暴重试 |
| | 15 | 集群容量触达硬水位（98%~100%） | 快照 + 本机增量超阈或 `hard_reject_write` | 立即拒写 / 前缀截断返回 `FAILED_NO_SPACE`，待 GC 淘汰回落后恢复 | 守住配额上限与 I5、I7 |
| | 16 | Server 进程宕机 / OOM / 同地址重启 | etcd 租约过期或 `CreateRevision` 变更 | 新代际不复用旧桶；在途子批靠无状态 Commit 完成；GC Leader 回收空桶并推动 `ACTIVE/SEALING -> SEALED` | 已写数据可发布、旧桶不泄漏 |
| | 17 | 僵尸 Server（STW / 与 etcd 断连脑裂） | `MembershipManager` 失活 + DB `bucket_state` 围栏 | 主动停止准入；即便发往 DB 也被 `bucket_state == ACTIVE` 与 `(server_id, epoch)` 拦截 | 彻底杜绝脑裂写串，守住 I2、I8 |
| | 18 | Server 优雅退出 / 滚动升级 | 停服信号（`READY -> DRAINING`） | 停接新 RPC → 发布 `DRAINING` → 置自身 `ACTIVE` 桶为 `SEALING` → 删空 `PRECREATED` 桶 → 注销退出 | 升级零停顿，在途 Commit 跨机完成 |
| | 19 | Reserve 流量洪峰挤压 Commit | 独立线程池与 DB 并发配额 | Commit/Abort 走独立保底配额，Reserve 队列满直接返回 `FAILED_SERVER_BUSY` | 防止已写盘子批饿死超期 |
| **IndexStore** | 20 | Reserve 事务明确失败 / 校验失败 | DB 返回明确 ABORT | `mem_tail` 不推进，按规则前缀截断返回错误 | 不产生无谓空洞，守住 I5 |
| | 21 | Reserve 事务超时 / `COMMIT_RESULT_UNKNOWN` | DB 超时或不确定码 | **`mem_tail` 不回退**（留空洞），直接前缀截断返回 `FAILED_DB_TIMEOUT`；`new_tail > db_tail` 拦截迟到事务 | 100% 防止区间重叠，守住 I2 |
| | 22 | DB 连续超时雪崩 | 连续超时计数达阈值 | 写熔断器 `OPEN`，冷却期直接拒写，半开探测恢复 | 防止空跳耗尽整桶空间 |
| | 23 | 超大 Batch 触及 FDB/TiKV 事务限制 | 服务端规划切片 | 按 `max_tx_keys`（256）与元数据字节上限切分为多子批串行预留 | 严格满足 FDB 10MB/5s 限制 |
| | 24 | Commit 时租约已过期 / 已被 Abort / 桶已封存 / key 已被 B 接管（A 旧 I/O 恢复后迟到 Commit） | Commit 事务原子校验失败 | 返回终态错误（`RESERVATION_EXPIRED`/`RESERVATION_ABORTED`/`KEY_SUPERSEDED`），Client 停止重试；且因物理区间不复用，A 迟到 I/O 绝不覆盖 B 数据 | 绝不覆盖新版本或发布脏数据，守住 I1、I2、I7、I8 |
| | 25 | `PUBLISHED` 同 key 写入不同长度（`value_size != existing.object_size`） | Reserve 预读/事务内长度比对 | 返回 `FAILED_CONTENT_CONFLICT`、打印高优告警并触发前缀截断，不覆盖已有索引 | 拦截上游 key 冲突或序列化异常，守住 I4、I5 |
| | 26 | 节点间时钟轻微偏移 | NTP 同步 + `clock_skew_grace_ms` | 接管与封存过期判定叠加宽限期；事务状态为最终权威 | 安全性不受时钟偏移影响 |
| **DFS 文件系统** | 27 | 桶文件 `open` 失败 / `ENOENT` / `ESTALE` | POSIX errno | 清理本地 fd 缓存；不可恢复时整子批失败并 Abort，不新建孤儿文件 | 守住 I1、I6 |
| | 28 | `O_DIRECT` 不支持或缓冲/偏移不对齐 | `EINVAL` / `EOPNOTSUPP` | 严禁静默降级为无刷盘 Buffered 写；整子批失败并告警 | 守住跨客户端可见性 I1 |
| | 29 | `pwritev` 报错（`EIO`/`ENOSPC`）或异常短写 | syscall 返回错误或 0 | 中止该子批剩余 run，释放 Buffer，整子批 Abort | 守住 I6（单子批全成全败） |
| | 30 | Buffered 模式 `fdatasync` 失败或超时 | `fdatasync` 非 0 | 禁止 Commit，释放 Buffer，整子批 Abort | 守住跨客户端可见性 I1 |
| | 31 | 写盘完成但超过 `sub_batch_deadline` | `steady_clock` 判定超期 | 禁止 Commit，释放 Buffer，整子批 Abort | 避免贴近租约边界引发竞态 |

---

## 8. 关键配置参数、可观测性与测试验证

### 8.1 推荐默认配置参数

| 模块 | 参数名 | 推荐默认值 | 说明与约束 |
| --- | --- | --- | --- |
| Server 通道 | `write_lanes_per_server` | `2` | 每台 Server 的分配通道数（可配置） |
| Server 桶池 | `ready_bucket_target` | `2 × write_lanes_per_server`（默认 `4`） | 单机共享预创建桶池目标容量 |
| Server 桶池 | `bucket_create_concurrency` | `2` | 后台并发预建桶线程数 |
| Server 桶池 | `bucket_rollover_wait_ms` | `200 ms` | 预建池耗尽时的最大等待预算（受 RPC 剩余预算截断） |
| 桶规格 | `bucket_capacity_bytes` | `64 GiB`（按集群规模可调，如 `256 MiB ~ 64 GiB`） | 单桶容量上限，同时为单对象对齐大小上限 |
| 桶规格 | `bucket_alignment_bytes` | `4096` | 对齐粒度（2 的幂，且 `>= 4 KiB` 以满足 `O_DIRECT`） |
| 事务切片 | `max_tx_keys_per_sub_batch` | `256` | 单子批 / 单次 Reserve 事务最大 key 数 |
| 事务切片 | `max_tx_metadata_bytes` | `256 KiB` | 单事务元数据负载上限（远低于 FDB 10 MB 硬限） |
| 租约与超时 | `sub_batch_write_deadline_ms` | 按子批字节动态缩放（沿用 `DfsBatchPutTimeoutMs`） | Client 后台写盘止损截止时间 |
| 租约与超时 | `reservation_lease_ttl_ms` | `>= max(30000, sub_batch_write_deadline_ms + 15000)` | **硬约束**：必须严格大于写盘 deadline 并留出 Commit 重试与时钟余量 |
| 租约与超时 | `clock_skew_grace_ms` | `3000 ms` | 过期接管与 Sealer 过期清理的时钟偏移保护窗 |
| DB 保护 | `index_tx_timeout_ms` | `2000 ms` | 单次 IndexStore 事务超时（低于 FDB 5s 上限） |
| DB 保护 | `db_timeout_circuit_breaker_threshold` | 连续 `3` 次超时 | 触发 Lane 写熔断，冷却期默认 `5000 ms` |
| 容量控制 | `capacity_hard_limit_ratio` | `0.98` | 写路径硬拒写水位（高于 GC 高水位如 `0.85~0.90`） |
| Client 写盘 | `direct_write_enabled` | `true` | 默认 `O_DIRECT`；置 `false` 时自动启用 Buffered + `fdatasync` |
| Client 重试 | `commit_abort_max_attempts` | `3` | 后台无状态 Commit/Abort 最大跨机尝试次数（Reserve 固定为 `1`，不重试） |

### 8.2 核心可观测性指标与基线验收

结合 [设计基线](baseline.md)（500 节点、4,000 Client、≤ 20 Server，正常运行时写 RPC 平均延迟上限 **≤ 100 ms**，写 RPC 延迟与 Client 异步写文件耗时分开统计），监控需独立采集以下指标：

- **前台与预留**：`moonindex_reserve_latency_us`（均值 / P50 / P99 / P99.9）、
  `moonindex_reserve_keys_total`（按 `outcome` 区分 `reserved`、
  `already_exists`、`in_flight`、`content_conflict`、`truncated`、`failed`）、
  `moonindex_reserve_sub_batches_per_req`、
  `moonindex_reserve_prefix_truncations_total{reason}`。
- **桶池与切桶**：`moonindex_bucket_rollover_total`、`moonindex_bucket_pool_ready_count`、`moonindex_bucket_pool_exhausted_total`、`moonindex_bucket_pool_wait_latency_us`、`moonindex_bucket_seal_duration_ms`。
- **DB 异常与熔断**：`moonindex_index_tx_latency_us{op=reserve|commit|abort|seal}`、`moonindex_index_tx_unknown_total`、`moonindex_index_hole_bytes_total`（因超时跳过产生的空洞字节）、`moonindex_write_circuit_breaker_open_total`。
- **Client 异步写与发布**：`moonindex_client_staging_wait_us`、
  `moonindex_client_dfs_write_latency_us`、
  `moonindex_client_merged_runs_per_sub_batch`、
  `moonindex_commit_latency_us`（均值 / P99 / P99.9）、
  `moonindex_commit_total{status}`、`moonindex_abort_total{reason}`、
  `moonindex_reservation_expired_total`。

### 8.3 故障注入与验证矩阵

在进入编码实现后，需在单测与 E2E 测试中配合 Failpoint 覆盖以下必测项：

1. **防写串压测（I2）**：向 Reserve 事务注入 `COMMIT_RESULT_UNKNOWN`（含 50% 实际已提交、50% 实际延迟到达的迟到事务），验证所有成功发布的 key 读回 CRC-32C 100% 一致，且 `db_tail` 单调不减、绝无区间重叠。
2. **切桶瞬间超时收敛**：在触发 `B1 -> B2` 切桶的 Reserve 事务上注入超时，验证后续批次能正常激活 `B2` 且 `B1` 最终封存为 `SEALED`。
3. **连续超时熔断**：注入连续 DB 超时，验证达到阈值后熔断器立刻打开，不再消耗桶空间，恢复后半开探测自愈。
4. **分配期前缀截断（I5）**：构造跨 2 个桶的 400-key 批次，在切桶时耗尽预建池、触发硬水位或注入 `FAILED_CONTENT_CONFLICT`，验证前桶前缀成功写入且可读，后桶全部失败，绝不出现“前败后成”空洞。
5. **子批写盘 All-or-Nothing（I6）**：在同一子批第 2 个 `pwritev` 注入 `EIO` 或 `fdatasync` 失败，验证该子批 0 个 key 被发布且全部占位被立即 Abort 释放；同批的另一健康子批正常发布。
6. **原 Server 宕机无状态 Commit**：在 `BeginBatchPut` 返回后、Client 写盘完成前强杀原 Server，验证 Client 自动将 `CommitBatchPut` 发往存活 Server 发布成功，且 GC Leader 接管并封存原 Server 遗留桶。
7. **僵尸 Server 脑裂围栏（I8）**：模拟 Server A 与 etcd 断连致 GC Leader 将其激活桶置为 `SEALING`，恢复其 DB 通路后发起 Reserve，验证 100% 被事务拦截。
8. **热点同 key 并发去重（I4）**：多 Client 并发向不同 Server 写入完全相同的 prefix key 列表，验证仅 1 份数据写入并发布，其余在 Reserve 阶段命中 `IN_FLIGHT` 或 `ALREADY_EXISTS`；同 key 不同长度返回 `FAILED_CONTENT_CONFLICT`。
9. **Client 崩溃与租约兜底**：在 Reserve 后强杀 Client，验证租约到期 + `clock_skew_grace_ms` 后，其他 Client 可重新写入同 key，A 迟到的 Commit 被拒绝且旧 I/O 绝不覆盖新数据，所在旧桶成功从 `SEALING` 跃迁为 `SEALED`。
10. **[基线性能验收](baseline.md)**。模拟多 Client 并发读写，分别验证
    `BeginBatchPut` 和 `CommitBatchPut` 的平均延迟 ≤ 100 ms，
    重点检查各方法的 P99 和 P99.9。Client 异步写文件耗时另计。
    单独报告故障和切主期间的均值、P99、P99.9、样本量和超时率。
