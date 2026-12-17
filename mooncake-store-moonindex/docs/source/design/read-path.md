# MoonIndex 读路径详细设计

本文是 [MoonIndex 整体架构设计](architecture.md) 的读取与桶热度写回子系统详细设计，以
[设计基线](baseline.md)、[服务发现与请求路由](routing.md)、[数据库表与事务设计](index-store.md)、
[写入路径详细设计](write-path.md) 和 [淘汰与 GC 详细设计](eviction.md) 为前置约束，
覆盖从 Mooncake Client 发起 `BatchGet` / `BatchExist`、MoonIndex Server
批查共享索引与读保护、Client 复用现有数据面直读 DFS（ParaStor）并校验、各 Server
定期写回桶热度，到异常缺失桶异步复核退役的端到端流程与全量异常处理。

## 1. 设计范围与系统边界

### 1.1 基线约束与设计目标

依据 [baseline.md](baseline.md)（500 推理节点、4,000 Mooncake Client、≤ 20 MoonIndex Server、
3 etcd 节点、3～6 索引库节点、百亿级 key）与 [architecture.md](architecture.md) §4：

- **低延迟元数据查询**：正常运行时，读 RPC 算术平均延迟 **≤ 20 ms**，验收同时重点检查各方法的 **P99 与 P99.9**、样本量及超时率；切主、Server 故障及恢复期间单独统计，允许适当放宽。
- **首版无缓存直查**：Server 读路径通过 `IndexStoreAdapter` 直接批查共享数据库（`ObjectIndex` 与 `BucketState`），仅在内存中缓存待写回的桶最近访问时间，消除跨节点元数据缓存一致性问题。
- **仅 Get 命中计热**：**只有成功的 `Get`（`BatchGetMeta`）命中才更新桶热度，`Exist`（`BatchExist`）命中不更新热度**；后台按桶写回 `BucketState.last_access_ms`，不修改 `state_changed_ms`。
- **读保护零写库开销**：`BatchGet` 读保护不向数据库写租约、不引入跨 Server 协调，通过纯时间窗口宽限期保障正常在途读不被整桶 GC 提前删文件。
- **对外接口完全兼容**：**无论读路径还是写路径，Mooncake Client 对外接口保持与现有 `mooncake-store` 兼容**，不破坏上层推理引擎（如 SGLang）的调用方式。

### 1.2 Client 复用边界与 MoonIndex 新增焦点

| 层次 | 复用现有 `mooncake-store` 能力（不重造） | MoonIndex 新增/改造部分（本文重点） |
| --- | --- | --- |
| **Client 对外 API** | 完整保持 `Get`、`BatchGet`、`BatchQuery`、`BatchQueryReadOnly`、`IsExist`、`BatchIsExist`、`BatchIsExistByReplicaType` 等签名与返回语义 | 内部适配 MoonIndex 读客户端，将 `BatchGetMetaResponse` 映射为现有 `QueryResult`（**保留 `file_path` 和 `shard_idx`**、`offset`、`object_size`、`aligned_size`、`object_checksum`、`lease_timeout`） |
| **Client 路由与 RPC** | 复用进程内 `ServerRouter` / `ConnectionManager`（30 秒轮询 etcd，见 [routing.md](routing.md)） | `BatchGetMeta` / `BatchExist` 均匀随机选路（**单次直发，不换 Server 重试**）；将原同步 `BatchInvalidateDfsBuckets` 改为**异步限流** `ReportMissingBuckets`（分别携带 `server_epoch` 和 `bucket_id`，同样不重试） |
| **Client DFS 数据面** | 完整复用 `DistributedStorageBackend::BatchRead`（`O_DIRECT` 优先 + `EFAULT` Buffered 回退、按对齐长度读取、同桶相邻区间合并、`AcquireInflightReadUntil` 在途准入与 `DfsBatchGetTimeoutMs` 超时保护）、`VerifyObjectChecksum`（CRC-32C）、`RealClient` 统一 Buffer/Prefetch 机制 | FD 缓存与打开按代际和桶号定位（配置 LRU + 空闲 TTL 自动关闭）；进入 DFS 读前预检 `read_protection_window_ms`；遇 `ENOENT`/`ESTALE` 失效本地 fd 并按保护期条件触发异步缺失桶上报 |
| **MoonIndex Server** | 复用 `CheckDfsMount`（`dfs_mount_health`）检测本机挂载健康 | `RpcDispatcher` 读准入与 Read Pool 隔离；批内去重 + 同 MVCC 快照 2 轮分片并发批查；分片双缓冲 `Get` 热度聚合与防复活周期写回 `BucketState.last_access_ms`；缺失桶后台去重复核并置 `CLEANING` |

---

## 2. 核心语义与安全不变量

读路径所有协议、缓存与异常分支必须严格满足以下 **7 条安全不变量**：

| 编号 | 不变量 | 含义与保障手段 |
| --- | --- | --- |
| **R1** | 未发布与已退役对象永不命中 | 仅当 `ObjectIndex.state == COMMITTED` 且**同一只读快照**中 `BucketState.state ∈ {ACTIVE, SEALED}` 时返回命中（`ErrorCode::OK`）；`PENDING` 占位、`CLEANING` 桶及已删除桶一律返回 `OBJECT_NOT_FOUND`。 |
| **R2** | 绝不返回损坏或截断数据 | `BatchGet` 读取 DFS 字节后必须通过 CRC-32C 校验才返回成功；短读、I/O 错误或校验不匹配严格 Fail-Closed，绝不向上层推理引擎暴露脏 KV Cache。 |
| **R3** | 桶不可变与完整文件身份防串读 | 桶文件 append-only 不可变且同一代际内的本地桶号永不复用。Client 同时核对 `file_path` 和 `shard_idx` 来定位文件和复用 fd，即便极端慢读越过 GC 宽限期，最坏仅遇 `ENOENT`/`ESTALE` 安全失败。 |
| **R4** | 逐 Key 独立返回且保持输入顺序 | `BatchGet` 与 `BatchExist` 按输入下标逐 key 独立返回结果；单个 key 未命中、单桶缺失或单对象 CRC 失败仅影响对应 key，不截断同批其他 key。 |
| **R5** | 纯时间窗口读保护不等式 | GC 进入 `CLEANING` 后的物理删桶宽限期严格满足 `gc_retire_grace_period_ms >= read_protection_window_ms + clock_skew_grace_ms`，且 Client 有效 DFS 读超时受剩余读保护窗口截断；读路径零 DB 写事务、零跨 Server 协调。 |
| **R6** | 仅 Get 计热、单调不倒退且不复活已删桶 | 仅成功的 `Get` 命中更新本机热度（`Exist` 不更新）；后台写回 `BucketState.last_access_ms = max(last_access_ms, local_access_ms)` 时跳过 `CLEANING` 与缺失记录，绝不重建已删除的桶，也绝不修改 `state_changed_ms`。 |
| **R7** | 缺失桶上报不得误伤健康桶 | 任何 Client 的缺失桶上报均不可直接修改数据库；必须由 Server 先调用 `CheckDfsMount` 验证自身挂载健康，再按代际和桶号构造文件名并独立复核 `stat == ENOENT`后才可将 `ACTIVE`/`SEALED` 桶置为 `CLEANING`。 |

### 2.1 对象与桶状态可读性判定矩阵

Server Read Pool 在同一只读快照中读取 `ObjectIndex` 与 `BucketState`，按以下规则确定每个 key 的查询结果：

| `ObjectIndex` 状态 | 关联 `BucketState` 状态 | `BatchGetMeta` 结果（`ErrorCode`） | `BatchExist` 结果 | 是否更新桶热度 |
| --- | --- | --- | --- | --- |
| 不存在 | — | `OBJECT_NOT_FOUND` | `false` | 否 |
| `PENDING` | 任意 | `OBJECT_NOT_FOUND`（I1/R1：未发布不可读） | `false` | 否 |
| `COMMITTED` | `ACTIVE` / `SEALED` | `OK`（返回 `file_path`、`shard_idx`、偏移、长度、CRC-32C 与读保护信息） | `true` | **仅 Get 命中更新，Exist 不更新** |
| `COMMITTED` | `CLEANING` / 记录缺失（已删除） | `OBJECT_NOT_FOUND`（桶已退役或已回收） | `false` | 否 |

---

## 3. 数据模型与 IndexStore 读访问设计

### 3.1 逻辑表复用与读侧访问特征

读路径严格通过 `IndexStoreAdapter` 访问 [index-store.md](index-store.md) 定义的 `ObjectIndex` 与 `BucketState` 两张逻辑表（不读 `BucketMember`）：

| 操作 | 访问逻辑表 | 事务类型 | 并发关系 |
| --- | --- | --- | --- |
| `BatchGetMeta` / `BatchExist` | 读 `ObjectIndex`、读 `BucketState` | 纯只读快照（TiKV Snapshot / FDB Read-Only Tx） | **零写冲突**。常规 Begin 不更新桶状态尾指针，读快照不受高频写入干扰。 |
| 桶热度周期写回（Heat Flusher） | 读/条件写 `BucketState.last_access_ms` | 独立低优先级小事务（64～128 桶/批） | 读改写当前行取 `max`，跳过 `CLEANING` 和缺失记录，**不修改 `state_changed_ms` 与 `allocated_bytes`**；若与状态变更或其他 Server 热度写回冲突，重读重试。 |
| 缺失桶复核退役（MissingBucketVerifier） | 读/条件写 `BucketState.state` | 极低频小事务（仅物理文件异常丢失时触发） | 仅对 `ACTIVE`/`SEALED` 桶原子置 `CLEANING`（更新 `state_changed_ms`）；未入库的预建桶不存在于 `BucketState`，天然不会被误触碰。 |

### 3.2 同 MVCC 快照 2 轮无缓存批查机制

严格遵循 [architecture.md](architecture.md) §2.2「首版直接批查数据库，Server 在读路径只缓存桶访问时间」：

1. **批内重复 Key 去重**：先构建唯一键集合 `unique_keys[0..U-1]` 与原下标映射，避免对重复 key 发出冗余 DB 读取。
2. **获取单一只读快照**：在 TiKV 上获取一次 `start_ts` 快照（或在 FDB 上复用同一只读事务 `read_version`），确保两轮批查看到严格一致的时间点视图。
3. **第 1 轮批查 `ObjectIndex`（分片并发）**：
   - 若 `U <= max_db_read_chunk_keys`（默认 `256`），直接发起 1 次 `BatchGet(ObjectIndex, unique_keys)`；
   - 若 `U > max_db_read_chunk_keys`，按 `256` key 切分多个只读分片，在 Read Pool DB 读并发配额约束下并发执行。
4. **第 2 轮批查去重后的 `BucketState`**：
   - 从第 1 轮命中 `state == COMMITTED` 的对象中按 `server_epoch` 和 `bucket_id` 两列去重（由于写入局部性，通常仅命中 **1～8 个桶**）；
   - 若无任何 `COMMITTED` 对象，直接跳过第 2 轮返回全 `OBJECT_NOT_FOUND`；
   - 否则在同一快照中发起 `BatchGet(BucketState, distinct_bids)`，按 §2.1 矩阵过滤可读性，并将结果按原输入顺序扇出填回响应数组；任一批查失败按请求失败处理，**绝不伪装成整批未命中**。

### 3.3 TiKV 与 FoundationDB 读事务适配约束

| 维度 | 约束与应对设计 |
| --- | --- |
| **FDB 5 秒读快照限制** | FDB 单只读事务 `read_version` 有效期严格 5 秒。单次读 RPC 的 DB 超时上限设为 `read_db_timeout_ms <= 1000 ms`（并受请求剩余 RPC 预算截断）。 |
| **单次读批大小硬上限** | 服务端设置硬上限 `max_read_batch_keys`（默认 `4096`），超限直返 `INVALID_PARAMS`（不重试）；正常大批量按 `256` key 并发分片。 |
| **分片失败原子处理** | 单次读请求中任一 DB 分片报错或超时，立即取消其余未完成分片，整次 RPC 返回 `INTERNAL_ERROR`，**绝不伪装成整批未命中**，Client 直接按失败返回（不换 Server 重试）。 |
| **热度写回并发约束** | 热度写回使用普通读写事务读改写 `BucketState`（跳过 `CLEANING` 与缺失记录、不改 `state_changed_ms`），冲突时重读重试（≤ 2 次），在 TiKV 与 FDB 上语义完全一致。 |

---

## 4. RPC 协议、读保护与 Client 兼容适配

### 4.1 路由与不重试策略总览

对齐 [routing.md](routing.md) §1.2 与 §3.2（Client 每 30 秒轮询 etcd 刷新成员快照）：

| RPC 方法 | 调用时机 | 路由方式（`ServerRouter`） | 客户端故障处理策略 |
| --- | --- | --- | --- |
| `BatchGetMeta` | `Get` / `BatchGet` / `BatchQuery` / `BatchQueryReadOnly` | 从健康 `READY` 候选中**均匀随机**选 1 台 Server，整批直发 | **绝不重试**（固定单次尝试）；遇连接故障、`UNAVAILABLE_IN_CURRENT_STATUS`（队列满或非 `READY`）、`INTERNAL_ERROR` 或超时直接返回失败；连接故障或非 `READY` 同步触发 `ConnectionManager` 本地临时排除该实例，供后续请求规避 |
| `BatchExist` | `IsExist` / `BatchIsExist` / `BatchIsExistByReplicaType` | 同上，均匀随机选 1 台健康 `READY` Server，整批直发 | 同上，**绝不重试** |
| `ReportMissingBuckets` | Client 在读保护期内直读 DFS 遇 `ENOENT` 时异步触发 | 后台队列按代际和桶号去重限流，随机选 1 台健康 `READY` Server 异步发送 | **Best-Effort，不重试**（不阻塞前台，单次异步发送，失败仅打点告警） |

### 4.2 RPC 接口定义

#### 4.2.1 `BatchGetMeta`（批量查询可读位置与读保护信息）

```cpp
struct BatchGetMetaRequest {
    std::string client_id;
    std::vector<std::string> keys;
    uint32_t rpc_timeout_ms;          // 调用方剩余超时预算，约束服务端排队与 DB 读超时
};

struct ReadObjectLocation {
    ErrorCode status;       // OK（COMMITTED 且桶 ACTIVE/SEALED）或 OBJECT_NOT_FOUND
    std::string file_path;  // 仅返回代际字符串，如 "10086"
    int32_t shard_idx;      // 本地桶号，1..INT32_MAX
    uint64_t offset;                  // 桶内对齐偏移
    uint64_t object_size;             // 原始有效字节数
    uint64_t aligned_size;            // 按集群固定对齐粒度向上取整后的字节数（供 O_DIRECT 读取）
    uint32_t crc32c;                  // Commit 时持久化的 CRC-32C 校验值
};

struct BatchGetMetaResponse {
    ErrorCode status;                       // OK / INVALID_PARAMS / UNAVAILABLE_IN_CURRENT_STATUS / INTERNAL_ERROR
    int64_t read_lease_deadline_ms;         // 服务端计算的读保护截止时间
    int64_t read_protection_window_ms;      // 相对保护窗口时长（Client 结合本地 steady_clock 计算截止点，规避主客时钟偏差）
    std::vector<ReadObjectLocation> items;  // 与请求 keys 严格一一对应
};
```

#### 4.2.2 `BatchExist`（批量存在性查询）

```cpp
struct BatchExistRequest {
    std::string client_id;
    std::vector<std::string> keys;
    uint32_t rpc_timeout_ms;
};

struct BatchExistResponse {
    ErrorCode status;                 // OK / INVALID_PARAMS / UNAVAILABLE_IN_CURRENT_STATUS / INTERNAL_ERROR
    // 按请求顺序返回。1 表示命中，0 表示未命中。Exist 不更新桶热度。
    std::vector<uint8_t> exists;
};
```

#### 4.2.3 `ReportMissingBuckets`（缺失桶异步复核上报）

```cpp
struct MissingBucketReport {
    uint64_t server_epoch;
    uint32_t bucket_id;
};

struct ReportMissingBucketsRequest {
    std::string client_id;
    std::vector<MissingBucketReport> buckets;
    std::string reason;                  // 如 "dfs_read_enoent_before_lease_deadline"
};

enum class MissingBucketVerifyStatus : uint8_t {
    MARKED_CLEANING = 0,              // Server 健康挂载复核确认 ENOENT，已将 ACTIVE/SEALED 置为 CLEANING
    ALREADY_CLEANING_OR_DELETED = 1,  // 桶已在 CLEANING 或已不在 BucketState 中
    STILL_EXISTS_ON_DFS = 2,          // Server 复核文件仍存在（疑似上报 Client 本地挂载异常）
    VERIFY_UNAVAILABLE = 3            // Server 自身挂载不健康或冷却期内跳过
};

struct ReportMissingBucketsResponse {
    ErrorCode status;
    std::vector<MissingBucketVerifyStatus> results;
};
```

### 4.3 纯时间窗口读保护协议（Grace Period）

```mermaid
sequenceDiagram
    autonumber
    participant Client as Mooncake Client
    participant Server as MoonIndex Server（任一）
    participant DB as IndexStoreAdapter -> TiKV / FDB
    participant GC as GC Leader
    participant DFS as ParaStor 桶文件 B

    Note over Client,Server: T0：Client 记录本地 steady_clock = t_start，发起 BatchGetMeta
    Client->>Server: BatchGetMeta(keys)
    Server->>DB: 只读快照查询 ObjectIndex + BucketState(B)
    DB-->>Server: ObjectIndex=COMMITTED，BucketState(B)=SEALED（T_query < T_clean）
    Server-->>Client: OK(file_path, shard_idx, offset, size, crc32c, read_protection_window_ms = W)

    Note over GC,DB: T_clean（>= T_query）：GC 选中冷桶 B，原子置 BucketState(B) = CLEANING 并立即分发给健康 Server
    GC->>DB: BucketState(B): SEALED -> CLEANING（更新 state_changed_ms）
    Note over DB: T_clean 之后，全集群所有新 Get/Exist 均不再命中 B

    par 在途读与立刻删元数据并行（在途读不依赖 ObjectIndex）
        rect rgb(237, 245, 255)
            Note over Client,DFS: 读保护窗口 W（默认 25s）内，Client 有效超时截断为 min(dfs_timeout, 剩余 W)
            Client->>DFS: 按代际和桶号匹配文件并合并对齐区间执行 O_DIRECT preadv(B)
            DFS-->>Client: 返回数据，CRC-32C 校验通过
        end
    and Worker 收到分发后立刻清理元数据
        GC->>DB: 1. 按 (server_epoch, bucket_id) 前缀分页扫描 BucketMember，CAS 删除代际和桶号均匹配 B 的 ObjectIndex（含 PENDING）与本批 BucketMember
    end

    Note over GC,DFS: 延迟等满 30s 宽限期 G（gc_retire_grace_period_ms = 30s >= W + clock_skew_grace_ms）后执行删文件
    GC->>DFS: 2. Worker 校验挂载与 CLEANING 后延迟 unlink(bucket_{server_epoch}_{bucket_id:06d}.data)
    GC->>DB: 3. 文件删除成功且同事务确认 Scan(BucketMember, prefix, limit=1) 为空后，删除 BucketState(B)
```

1. **查询早于退役**：无 `BucketState` 缓存 + 单快照直查确保 `T_query < T_clean`。
2. **30 秒延迟删文件覆盖所有正常在途读**：桶置 `CLEANING` 后 Worker 可立刻删除 `ObjectIndex`/`BucketMember`（不影响已拿到位置的在途读），而物理文件延迟到 `gc_retire_grace_period_ms` 满后才 `unlink`；要求 `gc_retire_grace_period_ms >= read_protection_window_ms + clock_skew_grace_ms`（默认 `W = 25s`、`clock_skew_grace = 3s`、`G = 30s`；调大 `BatchGet` 超时时须同步放大 `W` 与 `G`）；Client 将当次 DFS 读盘有效超时截断为 `min(dfs_batch_get_timeout_ms, remaining_read_protection_window_ms)`。
3. **极端长尾 Fail-Closed 兜底**：读前超过 `t_start + W` 直接跳过 I/O 返 `BATCH_GET_LEASE_EXPIRED`；已打开 fd 在 POSIX/ParaStor 下保留 inode 至 close，通过 CRC-32C 校验则有效；冷打开撞上已 `unlink` 文件遇 `ENOENT`/`ESTALE` 清 fd 缓存并单 key 返回未命中，因桶不可变且同一代际内桶号永不复用（R3），绝不串读。

### 4.4 现有 Mooncake Client 对外接口兼容映射

MoonIndex 副本的 `file_path` 只填创建桶的 `server_epoch` 十进制字符串，
`shard_idx` 只填本地 `bucket_id`。例如 `file_path = "10086"`、
`shard_idx = 1`，Client 打开时才生成 `bucket_10086_000001.data`。
缺失桶上报时分别传递解析后的代际和桶号，详见
[数据库表与事务设计](index-store.md) §2.2。

| 现有 `mooncake-store` Client API | MoonIndex 模式下的内部映射 |
| --- | --- |
| `BatchQuery(keys, ...)` / `BatchQueryReadOnly(keys, ...)` | 针对 DFS/MoonIndex 层调用 `BatchGetMeta`，将每个 `OK` 项封装为 `QueryResult`：`DistributedFSDescriptor{file_path, offset, object_size, aligned_size, shard_idx}`（**MoonIndex 路径须保留代际和本地桶号**，不可在 `DfsReplicaData` 转换时丢弃）、`object_checksum = crc32c`、`lease_timeout = t_start + read_protection_window_ms`；未命中项直接沿用 `ErrorCode::OBJECT_NOT_FOUND`。 |
| `Get(key, slices)` / `BatchGet(keys, slices)` | 先经 `BatchQuery` 获取 `QueryResult`，再复用现有 `BatchGet(keys, query_results, slices)` 数据面路径执行 DFS 读取与校验。 |
| `BatchGet(keys, query_results, batched_slices)` | 复用现有 `DistributedStorageBackend::BatchRead`、`VerifyObjectChecksum`、统一 Buffer 与 `RealClient` Prefetch/Session 逻辑；FD 缓存按代际和桶号索引，进入 DFS 读取前预检 `read_lease_deadline`，遇 `FILE_NOT_FOUND` 改为异步限流 `ReportMissingBuckets`。 |
| `IsExist(key)` / `BatchIsExist(keys, ...)` / `BatchIsExistByReplicaType(keys, ReplicaType::DFS)` | 针对 DFS/MoonIndex 层调用 `BatchExist`，逐 key 返回 `tl::expected<bool, ErrorCode>`，**不更新桶热度**，也不触发 DFS 文件 I/O。 |

---

## 5. 端到端正常读取、热度写回与缺失桶复核路径

### 5.1 `BatchGet` 与 `BatchExist` 端到端流程

```mermaid
sequenceDiagram
    autonumber
    participant Engine as 推理引擎（SGLang）
    participant Client as Mooncake Client
    participant S1 as MoonIndex Server（随机选中）
    participant DB as IndexStoreAdapter -> TiKV / FDB
    participant DFS as ParaStor 桶文件

    Engine->>Client: BatchGet(keys, target_slices)
    Note over Client: 记录 t_start，从 ServerRouter 均匀随机选 1 台健康 Server，整批直发
    Client->>S1: BatchGetMeta(keys, rpc_timeout_ms)

    alt 正常路径（Server 健康）
        Note over S1: RpcDispatcher 验 READY + Read Pool 队列入队，批内 key 去重
        S1->>DB: 同快照第 1 轮：按 256 key 分片并发批查 ObjectIndex
        DB-->>S1: 返回对象元数据
        S1->>DB: 同快照第 2 轮：批查去重后的 BucketState
        DB-->>S1: 返回桶状态
        Note over S1: 过滤 COMMITTED + ACTIVE/SEALED，仅 Get 命中更新分片热度表，按代际和桶号取最大时间
        S1-->>Client: BatchGetMetaResponse(items[], read_protection_window_ms)
        rect rgb(237, 245, 255)
            Note over Client,DFS: 复用现有 DistributedStorageBackend::BatchRead 数据面
            Note over Client: 预检 read_protection_window，执行在途读准入并按代际和桶号匹配文件并合并相邻对齐区间
            Client->>DFS: O_DIRECT preadv（EFAULT 自动回退 Buffered）读 aligned_size
            DFS-->>Client: 返回对象字节
            Note over Client: 逐对象 VerifyObjectChecksum(CRC-32C)；未命中/失败项按单 key 返回错误
        end
        Client-->>Engine: 按原输入顺序返回逐 key 结果
    else Server 连接失败 / BUSY / 非 READY / 超时 / DB 报错
        S1-->>Client: 返回失败或超时（连接故障/非 READY 触发 ConnectionManager 本地临时排除，供后续请求规避）
        Note over Client: 不换 Server 重试，当次读请求直接失败返回
        Client-->>Engine: 返回当次读失败（按 miss 重算）
    end

    Note over S1,DB: 后台周期（每 5s）：各 Server 双缓冲 swap 脏热度表，跳 CLEANING/缺失，按 max 写回 BucketState.last_access_ms（不改 state_changed_ms）
```

- **`BatchGet`**：Metadata 查询（单次直发、不换 Server 重试）+ 仅 `Get` 命中记录热度 + Client 数据面预检读保护、按代际和桶号合并直读并校验 CRC-32C。
- **`BatchExist`**：路由（同样不换 Server 重试）、批内去重与同快照 2 轮批查与 `BatchGetMeta` 一致；不读 DFS 文件，且 **`Exist` 命中不更新桶热度**（仅有存在性查询的桶不会延后淘汰，见 [architecture.md](architecture.md) §4）。

### 5.2 桶热度聚合与周期防复活写回

每台 Server 独立维护 `BucketHeatTracker` 与 `BucketHeatFlusher`：

1. **分片内存聚合（仅 `BatchGetMeta` 命中，零前台阻塞）**：
   - 按代际和桶号散列到 64 个分片，每桶保存 `max_access_ms`；
   - Read Pool 工作线程**仅在 `BatchGetMeta` 全部 DB 分片成功且确认命中后**，对按代际和桶号去重的桶（`ACTIVE`/`SEALED` 均记录）更新 `entry = max(entry, now_ms)`；失败请求与 `BatchExist` 均跳过。
2. **双缓冲周期换出**：
   - 后台 `BucketHeatFlusher` 每隔 `heat_flush_interval_ms`（默认 `5000 ms`）对各分片短锁 `swap` 换出脏表，Read Pool 立即写入新空表，互不阻塞。
3. **防复活条件取 Max 写回 `BucketState`**：
   - 使用独立低优先级后台 DB 配额，按 `heat_flush_batch_size`（默认 `64`～`128` 桶/事务）切分小事务；
   - 按代际和桶号在同一事务内批读 `BucketState`：
     1. 过滤掉不存在或 `state == CLEANING` 的桶（**R6：绝不重建已删除桶，绝不撤销退役**）；
     2. 仅对满足 `local_access_ms > bucket_state.last_access_ms` 的桶更新 `last_access_ms = local_access_ms`，**严禁修改 `state`、`state_changed_ms` 与 `allocated_bytes`**；
     3. 若遇 OCC 冲突（多 Server 同周期写回或与 `ACTIVE -> SEALED` / `SEALED -> CLEANING` 并发），重读重试（≤ 2 次）。
4. **写回失败降级**：失败批次经 `max` 合并回下一周期脏表（最多保留 `heat_flush_max_retry_cycles = 3` 个周期防积压），超龄或进程崩溃丢弃（最多丢失 1 周期增量热度，绝不影响前台读延迟）。

### 5.3 缺失桶异步限流上报与服务端健康挂载复核退役

```mermaid
flowchart TD
    READ["Client 直读桶文件 返回 ENOENT / ESTALE"] --> EVICT["按代际和桶号清理本地 fd 缓存，前台单 key 立即返回 FILE_NOT_FOUND"]
    EVICT --> CHK{"当前 steady_clock 仍在读保护窗口内？"}
    CHK -->|"否（已超读保护期，大概率正常 GC 淘汰）"| SKIP_C["不上报，仅记本地统计指标"]
    CHK -->|"是（保护期内异常缺失）"| DEDUP_C["Client 按代际和桶号冷却去重（30s）并入有界异步队列（满则丢弃）"]
    DEDUP_C --> RPC["异步发送 ReportMissingBuckets(buckets[]) 至随机健康 Server"]

    RPC --> DEDUP_S["Server 后台低优先级线程按代际和桶号单机冷却去重（10s）"]
    DEDUP_S --> MNT{"调用 CheckDfsMount 检查本机挂载健康？"}
    MNT -->|"挂载异常 / kMissing / kError"| ABORT_S["拒绝退役（返回 VERIFY_UNAVAILABLE）并打挂载告警"]
    MNT -->|"挂载健康 kPresent"| STAT{"Server 按代际和桶号构造路径并执行 stat()"}
    STAT -->|"文件存在（stat == 0）"| FALSE_ALARM["返回 STILL_EXISTS_ON_DFS 并告警（疑似 Client 本地挂载故障，不误伤健康桶）"]
    STAT -->|"其他 errno（非 ENOENT）"| ABORT_S
    STAT -->|"确认 ENOENT"| TX["IndexStore 原子条件更新 BucketState(server_epoch, bucket_id)"]
    TX --> STATE{"库中当前 BucketState"}
    STATE -->|"ACTIVE / SEALED"| CLEAN["原子置 CLEANING（更新 state_changed_ms），阻断读写并围栏切桶，交 GC 按 BucketMember CAS 清理"]
    STATE -->|"CLEANING / 记录不存在"| DONE_R["幂等返回 ALREADY_CLEANING_OR_DELETED（未入库预建桶天然不触碰）"]
```

---

## 6. Server 端并发隔离与资源保护

```mermaid
flowchart LR
    RPC["RPC I/O 线程（轻量校验 + 验本机 READY 状态）"] --> Q_READ["Read Pool 有界队列"]
    RPC --> Q_WRITE["Write Pool 队列（写路径独立隔离）"]
    RPC --> Q_ADMIN["低优先级后台队列（缺失桶复核）"]

    Q_READ --> RW["Read Pool 工作线程池（去重 + 同快照 2 轮分片批查）"]
    RW --> SEM_R["DB 读并发信号量（read_db_concurrency_limit）"]
    RW -.仅 Get 命中时更新.-> HEAT["分片桶热度表（64 分片，双缓冲）"]

    HEAT -.周期 swap.-> FLUSH["后台 Heat Flusher（写回 BucketState.last_access_ms）"]
    Q_ADMIN --> VERIFY["后台 MissingBucketVerifier（CheckDfsMount + stat）"]

    FLUSH --> SEM_BG["后台低优先级 DB 并发配额"]
    VERIFY --> SEM_BG

    SEM_R --> DB["IndexStoreAdapter -> TiKV / FDB"]
    SEM_BG --> DB
```

采用简洁确定性的三道过载防线（不引入复杂服务端读熔断状态机）：
1. **读写与后台物理隔离**：Read Pool、Write Pool 与后台任务（Heat Flusher / MissingBucketVerifier）拥有独立线程池、有界队列与 DB 并发配额。
2. **入口准入与排队超期丢弃**：仅 `READY` 受理新请求；非 `READY` 或队列满立即返回 `UNAVAILABLE_IN_CURRENT_STATUS`；出队时剩余 `rpc_timeout_ms` 耗尽直接放弃访问 DB。
3. **DB 读并发配额 + 单请求超时**：单次 DB 读受 `min(read_db_timeout_ms, remaining_rpc_budget)` 截断；当次 RPC 失败或超时由 Client 直接快速失败（不换 Server 重试），同时 `ConnectionManager` 本地临时排除故障/非 `READY` 实例，使后续请求自动绕过坏节点并彻底杜绝重试风暴。

---

## 7. 异常失败场景与恢复设计

### 7.1 关键异常与读保护竞态

- **元数据 RPC 绝不重试（固定单次尝试）**：无论遇连接失败、Server 宕机、`UNAVAILABLE_IN_CURRENT_STATUS`、`INTERNAL_ERROR`、`INVALID_PARAMS` 还是超时，当次 RPC 均立即返回失败（**不换 Server 重试**）；对连接故障或非 `READY` 拒绝，`ConnectionManager` 立即在本地临时排除该实例，避免后续新请求继续命中。
- **读保护边界竞态**：单快照直查保证查询与 `SEALED -> CLEANING` 原子二选一；读前超期直接跳过 DFS I/O 返回 `BATCH_GET_LEASE_EXPIRED` 且不上报缺失桶；已打开 fd 依赖 POSIX/ParaStor inode 保留语义与 CRC-32C 校验兜底；冷打开撞上已 `unlink` 文件返回 `FILE_NOT_FOUND`（单 key 失败，绝不串读）。
- **Client 数据面复用与 fd 回收**：沿用 `O_DIRECT` 遇 `EFAULT` 自动回退 Buffered、`AcquireInflightReadUntil` 在途限流与 `shared_ptr<BufferHandle>` 持有防超时 UAF、`VerifyObjectChecksum` 逐 key Fail-Closed；本地只读 fd 缓存按代际和桶号索引并配 LRU 上限（512）+ 空闲 TTL（120s）自动关闭，确保已 `unlink` 桶及时释放物理块。

### 7.2 全量异常场景汇总矩阵

| 分类 | # | 异常场景 | 检测手段 | 处理与恢复动作 | 最终状态与不变量保障 |
| --- | --- | --- | --- | --- | --- |
| **Client 路由与前台** | 1 | 非法入参（空批、空 key、超 `max_read_batch_keys`） | Client / Server 校验 | 立即返回 `INVALID_PARAMS`，不重试 | 防止异常大请求耗尽资源 |
| | 2 | 本地路由快照未就绪或无健康 `READY` Server（`n == 0`） | `ServerRouter` 候选为空 | 立即返回 `DFS_SERVICE_UNAVAILABLE`（不阻塞等 etcd） | 保护前台延迟 |
| | 3 | Client 轮询 etcd 失败 | `ServiceDiscovery` 30s 轮询 | 保留最近成功的成员快照，结合本地健康状态选路，下一轮再查 | 有健康候选时可继续读 |
| | 4 | 目标 Server 建连失败 / 连接断开 / 进程宕机 | `ConnectionManager` 网络错 | 本地临时排除该 `(server_id, epoch)` 供后续请求规避；**当次请求直接返回失败，不换 Server 重试** | 快速失败（按 miss 重算），后续请求绕开故障节点 |
| | 5 | Client 成员快照略陈旧，命中 `DRAINING` Server | Server 返回 `UNAVAILABLE_IN_CURRENT_STATUS` | 本地临时排除该实例供后续请求规避；**当次请求直接返回失败，不换 Server 重试** | 无需等下一轮 30s 轮询，后续请求立即绕开 |
| | 6 | 服务端响应长度与请求 `keys.size()` 不一致 | Client 协议校验 | 判定 `RPC_FAIL`，**直接返回失败，不换 Server 重试** | 防止下标错位越界 |
| | 7 | 读 RPC 超时或服务端返回错误 | RPC 超时 / 错误响应 | 立即返回失败（按 miss 重算），**不换 Server 重试** | 严守延迟预算，杜绝 4,000 Client 重试雪崩 |
| | 8 | Client 正在关闭（`shutting_down_`） | 状态标志 | 拒绝新读、丢弃未发缺失桶上报、排空在途读 | 无析构期悬空引用 |
| **Server Read Pool** | 9 | Read Pool 队列满 / 排队耗尽 RPC 剩余预算 | 入口队列深度 / 出队预算 | 立即返回 `UNAVAILABLE_IN_CURRENT_STATUS` 或超时，不访问 DB，Client 直接返回失败（不换 Server 重试） | 防止长尾积压 |
| | 10 | Server 本机 etcd Lease 失活 / 非 `READY` | `MembershipManager` | 拒绝新读 RPC，返回 `UNAVAILABLE_IN_CURRENT_STATUS` | 孤立节点不提供陈旧服务 |
| | 11 | 批内包含重复 key（`[k1, k2, k1]`） | Server 预去重映射表 | 重复 key 只查一次，**仅 Get 命中时计一次热度**，按原下标扇出返回 | 节省 DB IOPS，守住 R4 |
| | 12 | 写路径 Begin 洪峰冲击同台 Server | Read/Write 独立线程池与 DB 配额 | 读请求走独立 Read Pool 与 `read_db_concurrency_limit` | 保障 20 ms 均值与 P99/P99.9 |
| **IndexStore 读与热度** | 13 | 大批量读分片中某 1 分片 DB 超时或报错 | DB 返回错误 / 超 `read_db_timeout_ms` | 取消同请求剩余分片，整次 RPC 返回 `INTERNAL_ERROR`，**不伪装为未命中**，Client 直接返回失败（不换 Server 重试） | 不返回半残数据 |
| | 14 | FDB 只读快照临近 5s 限制 | `read_db_timeout_ms <= 1000 ms` 截断 | 超时即快速失败，远早于 FDB 5s 报错 | 兼容 FDB/TiKV |
| | 15 | 读到 `ObjectIndex` 为 `PENDING`（未发布） | 状态字段判定 | 严格返回 `OBJECT_NOT_FOUND`（Get 与 Exist 均不命中，不计热度） | 守住 I1 / R1 |
| | 16 | 读到 `COMMITTED`，但 `BucketState` 为 `CLEANING` 或缺失 | 同快照第 2 轮 `BucketState` 校验 | 严格返回 `OBJECT_NOT_FOUND`，不计热度 | 守住 R1，GC 退役立即生效 |
| | 17 | 多台 Server 并发写回同桶 `BucketState.last_access_ms` 冲突 | DB OCC 冲突 | 重读重试 ≤ 2 次，取 `max(last_access_ms, local_access_ms)` 且不改 `state_changed_ms` | 守住 R6，旧时间绝不覆盖新时间 |
| | 18 | 热度写回遭遇 DB 过载/超时或 Server 崩溃 | 写回失败 / 进程退出 | 失败批次合并回下一周期（最多 3 周期防积压）；崩溃丢 ≤ 1 周期热度 | 绝不阻塞前台读 |
| | 19 | 延迟热度写回撞上 `CLEANING` 或已删除桶 | 写回事务检查 `BucketState` | 发现 `CLEANING` 或缺失直接跳过 | 守住 R6，绝不重建已删桶或撤销退役 |
| **读保护与缺失桶复核** | 20 | 慢读进入 DFS I/O 前超过 `read_protection_window_ms` | Client 本地 `steady_clock` 预检 | 跳过 DFS I/O，返回 `BATCH_GET_LEASE_EXPIRED`，不上报缺失桶 | 守住 R5 |
| | 21 | 极端慢读冷打开撞上 GC 已 `unlink` 的桶文件 | `open` 返回 `ENOENT`/`ESTALE` | 按代际和桶号清理本地 fd 缓存，单 key 返回 `FILE_NOT_FOUND`（超保护期不上报） | 守住 R3、R4 |
| | 22 | 单 Client 节点挂载异常误报缺失桶 | Server `CheckDfsMount` 健康且 `stat == 0` | 返回 `STILL_EXISTS_ON_DFS` 并告警，**绝不修改 `BucketState`** | 守住 R7，零误伤健康桶 |
| | 23 | Server 自身挂载异常收到缺失桶上报 | `CheckDfsMount` 返回 `kMissing`/`kError` | 返回 `VERIFY_UNAVAILABLE` 并告警，拒绝退役 | 守住 R7 |
| | 24 | 物理桶文件确被误删（`ACTIVE` / `SEALED` 桶） | Server 挂载健康 + `stat == ENOENT` | 原子置 `CLEANING`（阻断新读写并围栏切桶），交 GC 按 `BucketMember` CAS 清理 | 坏桶快速隔离回收 |
| | 25 | 4,000 Client 同时命中缺失桶引发上报风暴 | Client 30s + Server 10s 按代际和桶号去重限流 | 绝大多数重复上报在本地/入口折叠丢弃 | 零风暴冲击 ParaStor 与 DB |
| **DFS 数据面（复用层）** | 26 | 相同 `bucket_id`（`shard_idx`）、不同 `server_epoch` 的桶共存 | 按代际和桶号区分 FD 缓存与上报 | 彻底区分不同注册代际的桶文件 | 守住 R3，绝不串桶 |
| | 27 | `O_DIRECT` 读遇 `EFAULT` 或不支持 | `DirectReadAt` 返回 `FILE_INVALID_BUFFER`/`NOT_SUPPORTED` | 自动回退 Buffered 句柄重读（复用 `DistributedStorageBackend`） | 兼容异构内存布局 |
| | 28 | `preadv` 返回 `EIO` 或异常短读 | POSIX 读结果校验 | 仅对应 key 返回 `FILE_READ_FAIL`，不影响同批其他 key | 守住 R2、R4 |
| | 29 | 读回数据 CRC-32C 校验不匹配 | `VerifyObjectChecksum` 失败 | 仅对应 key 返回 `CHECKSUM_MISMATCH` 并计数，绝不交付脏数据 | 守住 R2、R4 |
| | 30 | 慢盘导致 `BatchGet` 超时 / Client 长期持有已 `unlink` 桶 fd | 在途准入 + `shared_ptr<BufferHandle>` + fd LRU/TTL | 超时防 UAF；LRU（512）+ 空闲 TTL（120s）自动关冷桶 fd 释放空间 | 内存安全与空间及时回收 |

---

## 8. 关键配置参数、可观测性与测试验证

### 8.1 推荐默认配置参数

| 模块 | 参数名 | 推荐默认值 | 说明与硬约束 |
| --- | --- | --- | --- |
| 服务端查询 | `max_read_batch_keys` | `4096` | 单次 `BatchGetMeta` / `BatchExist` 最大 key 数 |
| 服务端查询 | `max_db_read_chunk_keys` | `256` | 单次 DB 批查分片大小，大批量并发分片 |
| 服务端查询 | `read_db_timeout_ms` | `1000 ms` | 单次读 RPC 的 DB 超时上限（远低于 FDB 5s，且受 RPC 剩余预算截断） |
| 服务端隔离 | `read_pool_threads` / `read_pool_queue_size` | 如 `32` 线程 / 队列 `2048` | 与 Write Pool 完全物理隔离 |
| 服务端隔离 | `read_db_concurrency_limit` | 如单机 `64`～`128` | 独立于写路径与后台任务 |
| 读保护（R5） | `read_protection_window_ms` | `25000 ms`（25 秒） | 返回给 Client 的相对读保护窗口；Client 实际超时受 `min(dfs_batch_get_timeout_ms, remaining_read_protection_window_ms)` 截断 |
| 读保护（R5） | `gc_retire_grace_period_ms` | `30000 ms`（30 秒） | 进入 `CLEANING` 后延迟执行物理 `unlink` 的读保护宽限期（与元数据清理并行重叠），**硬约束**：`>= read_protection_window_ms + clock_skew_grace_ms` |
| 读保护（R5） | `clock_skew_grace_ms` | `3000 ms` | 跨节点时钟偏移保护窗 |
| 桶热度写回 | `heat_tracker_shards` | `64` | 内存桶热度分片数（按代际和桶号分片） |
| 桶热度写回 | `heat_flush_interval_ms` | `5000 ms` | 各 Server 定期批量写回 `BucketState.last_access_ms` 周期 |
| 桶热度写回 | `heat_flush_batch_size` | `64`～`128` 桶/事务 | 每次热度写回小事务包含的最大桶数 |
| 桶热度写回 | `heat_flush_max_retry_cycles` | `3` | 写回失败脏数据最多跨周期保留次数 |
| 缺失桶复核 | `client_missing_bucket_cooldown_ms` / `server_` | `30000 ms` / `10000 ms` | Client / Server 按代际和桶号冷却去重间隔 |
| Client fd 缓存 | `client_read_fd_cache_max_entries` / `idle_ttl_ms` | `512` / `120000 ms` | 按代际和桶号缓存只读 fd，LRU + 空闲超时自动关闭（所有读 RPC 固定单次直发，无重试配置） |

### 8.2 核心可观测性指标

按 [baseline.md](baseline.md) 要求分开统计元数据 RPC、DB 访问、Client 直连 DFS I/O，以及正常运行与故障切换时段：

- **读 RPC 与路由**：`moonindex_read_rpc_latency_us{method=get_meta|exist, phase=normal|fault}`（正常时均值 ≤ 20 ms，记录 P95，重点检查 P99 和 P99.9）、`moonindex_read_rpc_total{method, status}`、`moonindex_client_server_excluded_total{reason}`、`moonindex_read_pool_queue_depth`。
- **IndexStore 读访问**：`moonindex_read_db_latency_us{stage=obj_batch|bucket_state_batch}`、`moonindex_read_db_chunks_per_req`、`moonindex_read_keys_total{method, outcome=hit|not_found}`。
- **桶热度写回**：`moonindex_heat_flush_latency_us`、`moonindex_heat_flush_buckets_total{outcome=updated|skipped_newer|skipped_cleaning_or_missing|failed}`、`moonindex_heat_dirty_buckets_gauge`、`moonindex_heat_dropped_buckets_total`。
- **缺失桶复核与 Client 数据面**：`moonindex_missing_bucket_reports_total{result}`、`moonindex_client_read_lease_expired_before_io_total`、`moonindex_client_read_fd_cache_size`（其余 DFS 读带宽、IOPS、合并 run 数与 CRC 错误复用现有 `dfs_metric`）。

### 8.3 故障注入与验证矩阵

1. **未发布与已退役隔离（R1）**：并发执行 Begin（不 Commit）与 `BatchGet`/`BatchExist`，验证 0% 命中；将桶置为 `CLEANING` 后立即查询，验证下一次读即 100% 返回 `OBJECT_NOT_FOUND`。
2. **纯时间窗口读保护与并发 GC（R3、R5）**：在 `BatchGetMeta` 返回后触发 GC 将冷桶置 `CLEANING` 并在宽限期内持续读取，验证 100% 读成功；注入超过宽限期的慢读，验证要么被读前 `steady_clock` 预检拦截，要么遇 `ENOENT` 安全失败，绝不返回脏数据。
3. **元数据 RPC 故障快速失败与本地摘除**：向选中的 Server 1 注入连接断开、`DRAINING`、队列满（`UNAVAILABLE_IN_CURRENT_STATUS`）或 DB 读超时，验证当次 RPC 立即返回失败且**不换 Server 2 重试**；同时对连接断开和 `DRAINING`，验证 `ConnectionManager` 本地临时排除 Server 1，后续新读请求自动路由至健康 Server 2。
4. **大批量分片读与部分 DB 失败**：发送 2,000 key（含 200 个批内重复 key）的 `BatchGet`/`BatchExist`，验证去重、分片并发查询及结果原序一致；对第 3 个 DB 分片注入超时，验证整次 RPC 返回 `INTERNAL_ERROR`（不伪装未命中），Client 直接返回失败且不换节点重试。
5. **仅 Get 计热、并发热度写回与防复活（R6）**：Server A 和 B 的 `Get` 分别在 `10:01` 和 `10:00` 命中桶 `B7`，B 的 `Exist` 在 `10:03` 命中同桶；先写回 A 再写回 B，验证 `BucketState(B7).last_access_ms` 仍为 `10:01` 且 `state_changed_ms` 未变；GC 删除桶 `B2` 后触发延迟写回，验证不会重建 `BucketState(B2)`。
6. **缺失桶误报与真实丢失复核（R7）**：模拟单 Client 报 `ENOENT` 但 Server 挂载健康且文件存在，验证返 `STILL_EXISTS_ON_DFS`、桶保持可读；模拟 Server 自身挂载不健康，验证拒绝退役；真实删除某 `ACTIVE` 桶文件后触发上报，验证 Server 复核将其置 `CLEANING` 且原 Owner Lane 自动弃用并切入新桶。
7. **同序号跨代际隔离与 CRC-32C 拦截（R2、R3、R4）**：验证不同 `server_epoch` 拥有相同 `bucket_id`（`shard_idx`）时 FD 缓存与缺失上报不串桶；篡改桶文件中 1 个对象的 1 字节，验证仅该对象返回 `CHECKSUM_MISMATCH`，同批其余健康对象返回 `OK`。
8. **Client 对外接口与 fd 回收验证**：通过现有 `Client::BatchQuery` / `BatchGet` / `BatchIsExist` 回归套验证零 API 破坏；模拟冷桶被 GC `unlink` 后验证 Client 空闲 fd 按 `client_read_fd_idle_ttl_ms` / LRU 自动关闭。
9. **20 ms 读延迟基线压测**：在模拟 4,000 Client 并发混合读写回填负载下，验证正常运行时读 RPC 算术平均延迟 ≤ 20 ms，重点检查写队列打满或热度写回抖动时的 P99 和 P99.9；按 RPC 方法分别报告均值、P99、P99.9、样本量和超时率，切主、Server 故障及恢复时段单独统计。
