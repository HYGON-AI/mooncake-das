# MoonIndex 读路径详细设计

本文是 [MoonIndex 整体架构设计](architecture.md) 的读取与桶热度写回子系统详细设计，以
[设计基线](baseline.md)、[服务发现与请求路由](routing.md)、[数据库表与事务设计](index-store.md)、
[写入路径详细设计](write-path.md) 和 [淘汰与 GC 详细设计](eviction.md) 为前置约束，
覆盖从 Mooncake Client 发起 `BatchGet` / `BatchIsExist`、MoonIndex Server
批查共享索引与读保护、Client 复用现有数据面直读 DFS（ParaStor）并校验、各 Server
定期写回桶热度，到异常缺失桶异步复核退役的端到端流程与全量异常处理。

## 1. 设计范围与系统边界

### 1.1 基线约束与设计目标

依据 [baseline.md](baseline.md)（500 推理节点、4,000 Mooncake Client、≤ 20 MoonIndex Server、
3 etcd 节点、3～6 索引库节点、百亿级 key）与 [architecture.md](architecture.md) §4：

- **低延迟元数据查询**：正常运行时，读 RPC 算术平均延迟 **≤ 20 ms**，验收同时重点检查各方法的 **P99 与 P99.9**、样本量及超时率；切主、Server 故障及恢复期间单独统计，允许适当放宽。
- **一次索引查询。** 每批仅通过 `IndexStoreAdapter` 批读 `ObjectIndex`。
  Server 不缓存对象或桶状态，只在内存中聚合待写回的最后访问时间。
- **仅 Get 命中计热。** 后台批量更新已有的 `BucketAccess` 行，Exist 不更新。
- **读保护零写库开销**：`BatchGet` 读保护不向数据库写租约、不引入跨 Server 协调，通过纯时间窗口宽限期保障正常在途读不被整桶 GC 提前删文件。
- **对外接口完全兼容**：**无论读路径还是写路径，Mooncake Client 对外接口保持与现有 `mooncake-store` 兼容**，不破坏上层推理引擎（如 SGLang）的调用方式。

### 1.2 Client 复用边界与 MoonIndex 新增焦点

| 层次 | 复用现有 `mooncake-store` 能力（不重造） | MoonIndex 新增/改造部分（本文重点） |
| --- | --- | --- |
| **Client 对外 API** | 完整保持 `Get`、`BatchGet`、`BatchQuery`、`BatchQueryReadOnly`、`IsExist`、`BatchIsExist`、`BatchIsExistByReplicaType` 等签名与返回语义 | 内部适配 MoonIndex 读客户端，将 `BatchGetReplicaListResponse` 映射为现有 `QueryResult`（**保留 `file_path` 和 `shard_idx`**、`offset`、`object_size`、`aligned_size`、`object_checksum`、`lease_timeout`） |
| **Client 路由与 RPC** | 复用进程内 `ServerRouter` / `ConnectionManager`（30 秒轮询 etcd，见 [routing.md](routing.md)） | `BatchGetReplicaList` / `BatchExistKey` 均匀随机选路（**单次直发，不换 Server 重试**）；沿用 `BatchInvalidateDfsBuckets` 名称，改为**异步限流**上报（分别携带 `server_epoch` 和 `bucket_id`，同样不重试） |
| **Client DFS 数据面** | 完整复用 `DistributedStorageBackend::BatchRead`（`O_DIRECT` 优先 + `EFAULT` Buffered 回退、按对齐长度读取、同桶相邻区间合并、`AcquireInflightReadUntil` 在途准入与 `DfsBatchGetTimeoutMs` 超时保护）、MoonIndex 的 `VerifyRead`（CRC32C）、`RealClient` 统一 Buffer/Prefetch 机制 | FD 缓存与打开按代际和桶号定位（配置 LRU + 空闲 TTL 自动关闭）；进入 DFS 读前预检 `read_protection_window_ms`；遇 `ENOENT`/`ESTALE` 失效本地 fd 并按保护期条件触发异步缺失桶上报 |
| MoonIndex Server | 参考 `CheckDfsMount` 的挂载检查逻辑 | 读池单轮批查、分片热度聚合、缺失桶复核 |

---

## 2. 核心语义与安全不变量

读路径所有协议、缓存与异常分支必须严格满足以下 **7 条安全不变量**：

| 编号 | 不变量 | 含义与保障手段 |
| --- | --- | --- |
| **R1** | 发布可见性 | 仅正向表中 COMMITTED 命中，包括清理中尚未删除的记录 |
| **R2** | 检查完整读取和可选校验值 | 短读和 I/O 错误始终失败。读端开启校验且对象带校验值时，CRC32C 不匹配也返回失败。 |
| **R3** | 桶不可变与完整文件身份防串读 | 桶文件 append-only 不可变且同一代际内的本地桶号永不复用。Client 同时核对 `file_path` 和 `shard_idx` 来定位文件和复用 fd，即便极端慢读越过 GC 宽限期，最坏仅遇 `ENOENT`/`ESTALE` 安全失败。 |
| **R4** | 逐 Key 独立返回且保持输入顺序 | `BatchGet` 与 `BatchIsExist` 按输入下标逐 key 独立返回结果；单个 key 未命中、单桶缺失或单对象 CRC 失败仅影响对应 key，不截断同批其他 key。 |
| **R5** | 在途读保护 | 索引清空后等待 30 秒，覆盖从查询开始的 25 秒读保护窗口 |
| **R6** | 仅 Get 计热 | 仅更新已有 BucketAccess 行，时间单调递增 |
| **R7** | 缺失桶上报不得误伤健康桶 | 任何 Client 的缺失桶上报均不可直接修改数据库；必须由 Server 先调用 `CheckDfsMount` 验证自身挂载健康，再按代际和桶号构造文件名并独立复核 `stat == ENOENT`后才可将 `ACTIVE`/`SEALED` 桶置为 `CLEANING`。 |

### 2.1 对象命中判定

| ObjectIndex | Get | Exist | 热度 |
| --- | --- | --- | --- |
| 缺失或 PENDING | `OBJECT_NOT_FOUND` | 0 | 不更新 |
| COMMITTED | `OK`，返回副本和读保护信息 | 1 | 仅 Get 命中时聚合 |

正常淘汰期间，桶进入 CLEANING 后，仍存在的 COMMITTED 记录继续命中。
删除该正向行后，新快照不再返回旧位置。读请求不检查原桶。
如果 Get 已取得位置，Client 可在保护期内直接读取 DFS。
Exist 只判断元数据，不发起文件 I/O。任一批查出错，整个 RPC 失败。

## 3. 数据模型与 IndexStore 读访问设计

### 3.1 各操作访问的逻辑表

| 操作 | 访问范围 | 事务边界 |
| --- | --- | --- |
| `BatchGetReplicaList` / `BatchExistKey` | 只读 ObjectIndex | 整批同一只读快照 |
| 热度写回 | 条件更新 BucketAccess | 后台独立小事务，冲突后重读 |
| 缺失桶复核退役 | 更新 BucketState，删除 BucketAccess | 独立条件事务 |

所有操作通过 [IndexStoreAdapter](index-store.md) 访问数据库。
前台查询不读桶反向表、状态表或访问时间表。缺失桶复核走独立的后台队列。

### 3.2 单轮批查与输入顺序

1. 建立唯一 key 集合与原下标映射，重复 key 只查一次。
2. 获取同一个只读快照（TiKV `start_ts` 或 FDB `read_version`）。
3. 按 `max_db_read_chunk_keys`（默认 256）将 key 分片，
   在读并发配额内并发执行 `BatchGet(ObjectIndex, keys)`。
   分片数可以大于 1，没有依赖对象结果的第二轮请求。
4. 按状态逐项判断并按原下标填回。全部分片成功后，才聚合命中的 Get 热度。
   同一桶必须同时匹配 `server_epoch` 和 `bucket_id`。

### 3.3 TiKV 与 FoundationDB 读事务适配约束

| 维度 | 约束与应对设计 |
| --- | --- |
| **FDB 5 秒读快照限制** | FDB 单只读事务 `read_version` 有效期严格 5 秒。单次读 RPC 的 DB 超时上限设为 `read_db_timeout_ms <= 1000 ms`（并受请求剩余 RPC 预算截断）。 |
| **单次读批大小硬上限** | 服务端设置硬上限 `max_read_batch_keys`（默认 `4096`），超限直返 `INVALID_PARAMS`（不重试）；正常大批量按 `256` key 并发分片。 |
| **分片失败原子处理** | 单次读请求中任一 DB 分片报错或超时，立即取消其余未完成分片，整次 RPC 返回 `INTERNAL_ERROR`，**绝不伪装成整批未命中**，Client 直接按失败返回（不换 Server 重试）。 |
| **热度写回** | 同事务读取并更新已有 BucketAccess 行，冲突重读重试最多 2 次 |

---

## 4. RPC 协议、读保护与 Client 兼容适配

### 4.1 路由与不重试策略总览

对齐 [routing.md](routing.md) §1.2 与 §3.2（Client 每 30 秒轮询 etcd 刷新成员快照）：

| RPC 方法 | 调用时机 | 路由方式（`ServerRouter`） | 客户端故障处理策略 |
| --- | --- | --- | --- |
| `BatchGetReplicaList` | `Get` / `BatchGet` / `BatchQuery` / `BatchQueryReadOnly` | 从本地 `READY` 候选中整批随机选路 | **绝不重试**（固定单次尝试）；遇连接故障、`UNAVAILABLE_IN_CURRENT_STATUS`（队列满或非 `READY`）、`INTERNAL_ERROR` 或超时直接返回失败；连接故障或非 `READY` 同步触发 `ConnectionManager` 本地临时排除该实例，供后续请求规避 |
| `BatchExistKey` | `IsExist` / `BatchIsExist` / `BatchIsExistByReplicaType` | 同上，从本地 `READY` 候选中整批随机选路 | 同上，**绝不重试** |
| `BatchInvalidateDfsBuckets` | Client 在读保护期内直读 DFS 遇 `ENOENT` 或 `ESTALE` 时异步触发 | 后台队列按代际和桶号去重限流，随机选取候选实例异步发送 | **Best-Effort，不重试**（不阻塞前台，单次异步发送，失败仅打点告警） |

### 4.2 RPC 接口定义

下文的 Get 指 `BatchGetReplicaList`，Exist 指 `BatchExistKey`。
下列结构使用 MoonIndex 自己的命名空间和编码。同名的原 Master RPC 结构保持原样。
响应中的 `ErrorCode` 指 [MoonIndex 的协议错误码](write-path.md)，由 Client 映射到原有接口。
每个命中项只返回一个 DFS 位置，
`object_checksum` 为可选 CRC32C，扩展为 64 位存入 Store 的 `QueryResult`。
读端沿用 `MOONCAKE_STORE_CHECKSUM`，默认关闭。设置为 `1` 且对象带校验值时
才计算并比对 CRC32C。未携带校验值时跳过比对，校验值为 0 时照常比对。
关闭校验或没有校验值时，长度检查无法检测等长的内容损坏。
`DfsMissingBucketReport` 同时标识创建代际和桶号。

#### 4.2.1 `BatchGetReplicaList`（批量查询可读位置与读保护信息）

```cpp
struct BatchGetReplicaListRequest {
    std::string client_id;
    std::vector<std::string> keys;
    uint32_t rpc_timeout_ms;          // 调用方剩余超时预算，约束服务端排队与 DB 读超时
};

struct GetReplicaListResponse {
    ErrorCode status;       // COMMITTED 返回 OK，否则 OBJECT_NOT_FOUND
    std::string file_path;  // 创建桶的 UUID v4 规范文本
    int32_t shard_idx;      // 本地桶号，1..INT32_MAX
    uint64_t offset;                  // 桶内对齐偏移
    uint64_t object_size;             // 原始有效字节数
    uint64_t aligned_size;            // 按集群固定对齐粒度向上取整后的字节数（供 O_DIRECT 读取）
    std::optional<uint32_t> object_checksum;  // 可能缺省
};

struct BatchGetReplicaListResponse {
    ErrorCode status;  // RPC 结果，与单项命中状态区分
    uint64_t read_lease_deadline_s;     // Unix 秒，绝对截止时间
    uint64_t read_protection_window_ms;  // 相对时长，用于本地单调时钟计时
    std::vector<GetReplicaListResponse> items;  // 与请求 keys 严格一一对应
};
```

#### 4.2.2 `BatchExistKey`（批量存在性查询）

```cpp
struct BatchExistKeyRequest {
    std::string client_id;
    std::vector<std::string> keys;
    uint32_t rpc_timeout_ms;
};

struct BatchExistKeyResponse {
    ErrorCode status;  // 整批查询结果，失败时不能据此判断 key 不存在
    // 按请求顺序返回。1 表示命中，0 表示未命中。Exist 不更新桶热度。
    std::vector<uint8_t> exists;
};
```

#### 4.2.3 `BatchInvalidateDfsBuckets`（缺失桶异步复核上报）

```cpp
struct DfsMissingBucketReport {
    ServerEpoch server_epoch;  // 16 字节 UUID
    uint32_t bucket_id;
};

struct BatchInvalidateDfsBucketsRequest {
    std::string client_id;
    std::vector<DfsMissingBucketReport> reports;
    std::string reason;  // 例如 "dfs_read_enoent_before_lease_deadline"
};

enum class MissingBucketVerifyStatus : uint8_t {
    MARKED_CLEANING = 0,  // 已复核文件缺失并进入 CLEANING
    ALREADY_CLEANING_OR_DELETED = 1,  // 桶已在 CLEANING 或已不在 BucketState 中
    STILL_EXISTS_ON_DFS = 2,  // Server 复核文件仍存在
    VERIFY_UNAVAILABLE = 3            // Server 自身挂载不健康或冷却期内跳过
};

struct BatchInvalidateDfsBucketsResponse {
    ErrorCode status;
    std::vector<MissingBucketVerifyStatus> results;
};
```

### 4.3 纯时间窗口读保护协议（Grace Period）

```mermaid
sequenceDiagram
    participant C as Mooncake Client
    participant S as Read Pool
    participant DB as IndexStore
    participant W as GC Worker
    participant F as DFS
    C->>C: 记录本地单调时间 t_start
    C->>S: BatchGetReplicaList
    S->>DB: 批查 ObjectIndex
    DB-->>S: COMMITTED 和位置
    S-->>C: 副本信息及保护窗口
    W->>DB: 分批清索引，复核反向表已空
    par 已取得位置的读取
        C->>F: 在查询开始后 25 秒窗口内读取
        F-->>C: 返回数据，Client 核对长度，按需验证 CRC
    and 删文件等待
        W->>W: 释放名额，从确认清空起等足 30 秒
    end
    W->>F: 重新取得执行名额，复核挂载和状态后删文件
    W->>DB: 复核状态与反向表为空，删除桶状态
```

- 每次查询使用新快照。正常清理中，能取到旧位置的快照先于该正向行的删除。
  整桶索引清空是最后一条旧位置失去可见性的上界。
- Client 从发出查询前记录的 `t_start` 开始计时，默认窗口 25 秒。
  排队、RPC 和 I/O 共用窗口。实际 I/O 预算取 DFS 超时与剩余窗口的较小值。
  到期不再用旧位置发起读，返回 `BATCH_GET_LEASE_EXPIRED`。
- Worker 确认反向前缀为空后才开始本机单调计时，默认等待 30 秒。
  重派后接手方重新确认并等足 30 秒。窗口配置须覆盖读保护期和安全余量。
  无需在查询事务中写读租约。

### 4.4 现有 Mooncake Client 对外接口兼容映射

MoonIndex 副本的 `file_path` 只填创建桶的 UUID 文本，`shard_idx` 只填本地桶号。
例如 `file_path = "550e8400-e29b-41d4-a716-446655440000"`、`shard_idx = 1`，
Client 打开时才生成 `bucket_550e8400-e29b-41d4-a716-446655440000_000001.data`。
即使创建者已下线，读路径也只根据数据库快照判断可读性，无需访问 etcd。
缺失桶上报时分别传递解析后的代际和桶号，详见
[数据库表与事务设计](index-store.md) §2.2。

| 现有 `mooncake-store` Client API | MoonIndex 模式下的内部映射 |
| --- | --- |
| `BatchQuery(keys, ...)` / `BatchQueryReadOnly(keys, ...)` | 针对 DFS/MoonIndex 层调用 `BatchGetReplicaList`，将每个 `OK` 项封装为 `QueryResult`：`DistributedFSDescriptor{file_path, offset, object_size, aligned_size, shard_idx}`（**MoonIndex 路径须保留代际和本地桶号**，不可在 `DfsReplicaData` 转换时丢弃）、`object_checksum`、`lease_timeout = t_start + read_protection_window_ms`；未命中项直接沿用 `ErrorCode::OBJECT_NOT_FOUND`。 |
| `Get(key, slices)` / `BatchGet(keys, slices)` | 先经 `BatchQuery` 获取 `QueryResult`，再复用现有 `BatchGet(keys, query_results, slices)` 数据面路径执行 DFS 读取与校验。 |
| `BatchGet`（已有查询结果） | 检查本地读保护窗口，直接读 DFS 并校验 |
| `IsExist(key)` / `BatchIsExist(keys, ...)` / `BatchIsExistByReplicaType(keys, ReplicaType::DFS)` | 针对 DFS/MoonIndex 层调用 `BatchExistKey`，逐 key 返回 `tl::expected<bool, ErrorCode>`，**不更新桶热度**，也不触发 DFS 文件 I/O。 |

**只读接口的兼容性待确认。** 原 Client 的 `BatchQueryReadOnly` 调用
`BatchGetReplicaListReadOnly`，返回的 `lease_timeout` 已到期。上表列出的是
MoonIndex 的拟议映射。只读查询能否用于后续读文件、是否计入桶热度，需要单独确认。

带查询结果的 `BatchGet` 复用 `DistributedStorageBackend::BatchRead`、
统一 Buffer 和 `RealClient` 的 Prefetch/Session。
MoonIndex 使用 `VerifyRead` 比对 CRC32C，原 Store 的 CRC64 校验流程保持不变。
文件句柄按代际和桶号索引。遇到 `FILE_NOT_FOUND` 时异步限流上报
`BatchInvalidateDfsBuckets`。

---

## 5. 端到端正常读取、热度写回与缺失桶复核路径

### 5.1 `BatchGet` 与 `BatchIsExist` 端到端流程

```mermaid
sequenceDiagram
    participant C as Mooncake Client
    participant S as MoonIndex Server
    participant DB as IndexStore
    participant F as ParaStor
    C->>S: 整批随机选路，BatchGetReplicaList 或 BatchExistKey
    S->>S: 读池去重并保存原下标
    S->>DB: 同一快照分片批查 ObjectIndex
    DB-->>S: 返回正向记录
    alt 读取失败
        S-->>C: 整次 RPC 返回错误，不重发
    else Exist
        S-->>C: 按原序返回 1 或 0
    else Get
        S->>S: 仅聚合 COMMITTED 命中桶
        S-->>C: 逐项返回位置或未命中
        C->>F: 检查保护窗口，合并同桶相邻区间
        F-->>C: 核对长度，按需验证 CRC
    end
    Note over S,DB: 后台每 5 秒批量更新已有 BucketAccess 行
```

Client 暂时排除已判定不可达的实例，供后续请求规避。
当次请求不改投。Get 按代际和桶号合并区间，Exist 不触发热度更新。

### 5.2 桶热度聚合与周期写回

每台 Server 独立维护 `BucketHeatTracker` 与 `BucketHeatFlusher`。

1. **本地聚合。** `BucketHeatTracker::UpdateAccess` 按代际与桶号散列到 64 个分片。
   同一桶只保留 `max(local_access_s, now_s)`，与对象数无关。
2. **交换双缓冲。** 默认每 5 秒短暂加锁，换出有更新的表。
   读线程继续写入新表。后台以独立配额按每批 64～128 个桶处理。
3. **条件写回。** 每笔事务只访问 `BucketAccess`。仅当行存在，
   且本地值更大时更新 `last_access_s`。冲突后重读，最多重试 2 次。
   退役事务已删除的行直接跳过，禁止插入。无需访问 `BucketState`。
4. **写回失败。** 按最大值并回下一周期，最多保留 3 个周期。
   超龄或进程退出可能丢失未写回的访问时间，不阻塞前台请求。

### 5.3 缺失桶异步限流上报与服务端健康挂载复核退役

```mermaid
flowchart TD
    READ["Client 读文件遇到 ENOENT 或 ESTALE"]
    READ --> EVICT["按代际和桶号清理 fd，单项返回 FILE_NOT_FOUND"]
    EVICT --> CHK{"当前 steady_clock 仍在读保护窗口内？"}
    CHK -->|"否（已超读保护期，大概率正常 GC 淘汰）"| SKIP_C["不上报，仅记本地统计指标"]
    CHK -->|"是（保护期内异常缺失）"| DEDUP_C["Client 按代际和桶号冷却去重（30s）并入有界异步队列（满则丢弃）"]
    DEDUP_C --> RPC["异步发送 BatchInvalidateDfsBuckets(reports) 至随机选择的候选实例"]

    RPC --> DEDUP_S["Server 后台低优先级线程按代际和桶号单机冷却去重（10s）"]
    DEDUP_S --> MNT{"调用 CheckDfsMount 检查本机挂载健康？"}
    MNT -->|"kMissing / kError"| ABORT_S["挂载告警，返回 VERIFY_UNAVAILABLE"]
    MNT -->|"挂载健康 kPresent"| STAT{"Server 按代际和桶号构造路径并执行 stat()"}
    STAT -->|"文件存在"| FALSE_ALARM["返回 STILL_EXISTS_ON_DFS 并告警"]
    STAT -->|"其他 errno（非 ENOENT）"| ABORT_S
    STAT -->|"确认 ENOENT"| TX["按代际和桶号开启退役事务"]
    TX --> STATE{"库中当前 BucketState"}
    STATE -->|"ACTIVE / SEALED"| CLEAN["置 CLEANING 并删除访问时间，优先清索引"]
    STATE -->|"CLEANING 或不存在"| DONE_R["返回 ALREADY_CLEANING_OR_DELETED"]
```

---

## 6. Server 端并发隔离与资源保护

```mermaid
flowchart LR
    RPC["RPC I/O 线程（轻量校验 + 验 READY 与本地租约）"] --> Q_READ["Read Pool 有界队列"]
    RPC --> Q_WRITE["Write Pool 队列（写路径独立隔离）"]
    RPC --> Q_ADMIN["低优先级后台队列（缺失桶复核）"]

    Q_READ --> RW["Read Pool 批内去重、单轮批查 ObjectIndex"]
    RW --> SEM_R["DB 读并发信号量（read_db_concurrency_limit）"]
    RW -.仅 Get 命中时更新.-> HEAT["分片桶热度表（64 分片，双缓冲）"]

    HEAT -.周期换出.-> FLUSH["后台更新 BucketAccess.last_access_s"]
    Q_ADMIN --> VERIFY["后台 MissingBucketVerifier（CheckDfsMount + stat）"]

    FLUSH --> SEM_BG["后台低优先级 DB 并发配额"]
    VERIFY --> SEM_BG

    SEM_R --> DB["IndexStoreAdapter -> TiKV / FDB"]
    SEM_BG --> DB
```

采用简洁确定性的三道过载防线（不引入复杂服务端读熔断状态机）：
1. **读写与后台物理隔离**：Read Pool、Write Pool 与后台任务（Heat Flusher / MissingBucketVerifier）拥有独立线程池、有界队列与 DB 并发配额。
2. **入口准入与排队超期丢弃**：入口和出队时检查注册租约安全截止点，仅租约有效的 `READY` 实例受理新请求；非 `READY` 或队列满立即返回 `UNAVAILABLE_IN_CURRENT_STATUS`；出队时剩余 `rpc_timeout_ms` 耗尽直接放弃访问 DB。
3. **DB 读并发配额 + 单请求超时**：单次 DB 读受 `min(read_db_timeout_ms, remaining_rpc_budget)` 截断；当次 RPC 失败或超时由 Client 直接快速失败（不换 Server 重试），同时 `ConnectionManager` 本地临时排除故障/非 `READY` 实例，使后续请求自动绕过坏节点并彻底杜绝重试风暴。

---

## 7. 异常失败场景与恢复设计

### 7.1 关键异常与读保护竞态

- **元数据 RPC 绝不重试（固定单次尝试）**：无论遇连接失败、Server 宕机、`UNAVAILABLE_IN_CURRENT_STATUS`、`INTERNAL_ERROR`、`INVALID_PARAMS` 还是超时，当次 RPC 均立即返回失败（**不换 Server 重试**）；对连接故障或非 `READY` 拒绝，`ConnectionManager` 立即在本地临时排除该实例，避免后续新请求继续命中。
- **读保护边界。** 在清理期间查到的旧位置同样受保护。
  发起 I/O 前超期则停止读取。遇 `ENOENT` 或 `ESTALE` 失效本地 fd，
  仅在保护窗口内上报缺失桶。
- **Client 数据面复用与 fd 回收**：沿用 `O_DIRECT` 遇 `EFAULT` 自动回退 Buffered、`AcquireInflightReadUntil` 在途限流与 `shared_ptr<BufferHandle>` 持有防超时 UAF、开启校验时由 `VerifyRead` 逐 key 校验；本地只读 fd 缓存按代际和桶号索引并配 LRU 上限（512）+ 空闲 TTL（120s）自动关闭，确保已 `unlink` 桶及时释放物理块。

### 7.2 全量异常场景汇总矩阵

| 分类 | # | 异常场景 | 检测手段 | 处理与恢复动作 | 最终状态与不变量保障 |
| --- | --- | --- | --- | --- | --- |
| **Client 路由与前台** | 1 | 非法入参（空批、空 key、超 `max_read_batch_keys`） | Client / Server 校验 | 立即返回 `INVALID_PARAMS`，不重试 | 防止异常大请求耗尽资源 |
| | 2 | 本地路由快照未就绪或无可选 `READY` Server（`n == 0`） | `ServerRouter` 候选为空 | 立即返回 `DFS_SERVICE_UNAVAILABLE`（不阻塞等 etcd） | 保护前台延迟 |
| | 3 | Client 轮询 etcd 失败 | `ServiceDiscovery` 30s 轮询 | 保留最近成功的成员快照，结合本地连接状态选路，下一轮再查 | 有候选实例时可继续读 |
| | 4 | 目标 Server 建连失败 / 连接断开 / 进程宕机 | `ConnectionManager` 网络错 | 本地临时排除该 `(server_id, epoch)` 供后续请求规避；**当次请求直接返回失败，不换 Server 重试** | 快速失败（按 miss 重算），后续请求绕开故障节点 |
| | 5 | Client 成员快照略陈旧，命中 `DRAINING` Server | Server 返回 `UNAVAILABLE_IN_CURRENT_STATUS` | 本地临时排除该实例供后续请求规避；**当次请求直接返回失败，不换 Server 重试** | 无需等下一轮 30s 轮询，后续请求立即绕开 |
| | 6 | 服务端响应长度与请求 `keys.size()` 不一致 | Client 协议校验 | 判定 `RPC_FAIL`，**直接返回失败，不换 Server 重试** | 防止下标错位越界 |
| | 7 | 读 RPC 超时或服务端返回错误 | RPC 超时 / 错误响应 | 立即返回失败（按 miss 重算），**不换 Server 重试** | 严守延迟预算，杜绝 4,000 Client 重试雪崩 |
| | 8 | Client 正在关闭（`shutting_down_`） | 状态标志 | 拒绝新读、丢弃未发缺失桶上报、排空在途读 | 无析构期悬空引用 |
| **Server Read Pool** | 9 | Read Pool 队列满 / 排队耗尽 RPC 剩余预算 | 入口队列深度 / 出队预算 | 立即返回 `UNAVAILABLE_IN_CURRENT_STATUS` 或超时，不访问 DB，Client 直接返回失败（不换 Server 重试） | 防止长尾积压 |
| | 10 | 注册失效或超过本地安全期限 | 入口与出队时检查本机租约 | 拒绝新读并按[路由设计](routing.md) §4.4 退出 | Client 当次失败，L4 不可用时回退重算 |
| | 11 | 批内包含重复 key（`[k1, k2, k1]`） | Server 预去重映射表 | 重复 key 只查一次，**仅 Get 命中时计一次热度**，按原下标扇出返回 | 节省 DB IOPS，守住 R4 |
| | 12 | 写路径 `BatchPutStart` 洪峰冲击同台 Server | Read/Write 独立线程池与 DB 配额 | 读请求走独立 Read Pool 与 `read_db_concurrency_limit` | 保障 20 ms 均值与 P99/P99.9 |
| **IndexStore 读与热度** | 13 | 大批量读分片中某 1 分片 DB 超时或报错 | DB 返回错误 / 超 `read_db_timeout_ms` | 取消同请求剩余分片，整次 RPC 返回 `INTERNAL_ERROR`，**不伪装为未命中**，Client 直接返回失败（不换 Server 重试） | 不返回半残数据 |
| | 14 | FDB 只读快照临近 5s 限制 | `read_db_timeout_ms <= 1000 ms` 截断 | 超时即快速失败，远早于 FDB 5s 报错 | 兼容 FDB/TiKV |
| | 15 | 读到 `ObjectIndex` 为 `PENDING`（未发布） | 状态字段判定 | 严格返回 `OBJECT_NOT_FOUND`（Get 与 Exist 均不命中，不计热度） | 守住 I1 / R1 |
| | 16 | 清理中的已发布对象 | 查正向表 | 删除前命中，删除后未命中 | R1 |
| | 17 | 多机写同桶热度 | 事务冲突 | 重读取较大值，最多重试 2 次 | R6 |
| | 18 | 写回过载或崩溃 | 超时或退出 | 失败最多保留 3 个周期，崩溃丢未写回值 | 前台不阻塞 |
| | 19 | 退役后迟到写回 | BucketAccess 缺失 | 跳过，不补建 | R6 |
| **读保护与缺失桶复核** | 20 | 慢读进入 DFS I/O 前超过 `read_protection_window_ms` | Client 本地 `steady_clock` 预检 | 跳过 DFS I/O，返回 `BATCH_GET_LEASE_EXPIRED`，不上报缺失桶 | 守住 R5 |
| | 21 | 极端慢读冷打开撞上 GC 已 `unlink` 的桶文件 | `open` 返回 `ENOENT`/`ESTALE` | 按代际和桶号清理本地 fd 缓存，单 key 返回 `FILE_NOT_FOUND`（超保护期不上报） | 守住 R3、R4 |
| | 22 | 单 Client 节点挂载异常误报缺失桶 | Server `CheckDfsMount` 健康且 `stat == 0` | 返回 `STILL_EXISTS_ON_DFS` 并告警，**绝不修改 `BucketState`** | 守住 R7，零误伤健康桶 |
| | 23 | Server 自身挂载异常收到缺失桶上报 | `CheckDfsMount` 返回 `kMissing`/`kError` | 返回 `VERIFY_UNAVAILABLE` 并告警，拒绝退役 | 守住 R7 |
| | 24 | 文件缺失 | 挂载健康且确认 ENOENT | 原子退役并删除访问时间，优先清索引 | R7 |
| | 25 | 4,000 Client 同时命中缺失桶引发上报风暴 | Client 30s + Server 10s 按代际和桶号去重限流 | 绝大多数重复上报在本地/入口折叠丢弃 | 零风暴冲击 ParaStor 与 DB |
| **DFS 数据面（复用层）** | 26 | 相同 `bucket_id`（`shard_idx`）、不同 `server_epoch` 的桶共存 | 按代际和桶号区分 FD 缓存与上报 | 彻底区分不同注册代际的桶文件 | 守住 R3，绝不串桶 |
| | 27 | `O_DIRECT` 读遇 `EFAULT` 或不支持 | `DirectReadAt` 返回 `FILE_INVALID_BUFFER`/`NOT_SUPPORTED` | 自动回退 Buffered 句柄重读（复用 `DistributedStorageBackend`） | 兼容异构内存布局 |
| | 28 | `preadv` 返回 `EIO` 或异常短读 | POSIX 读结果校验 | 仅对应 key 返回 `FILE_READ_FAIL`，不影响同批其他 key | 守住 R2、R4 |
| | 29 | 读回数据 CRC32C 校验不匹配 | `VerifyRead` 失败 | 仅对应 key 返回 `CHECKSUM_MISMATCH` 并计数，绝不交付脏数据 | 守住 R2、R4 |
| | 30 | 慢盘导致 `BatchGet` 超时 / Client 长期持有已 `unlink` 桶 fd | 在途准入 + `shared_ptr<BufferHandle>` + fd LRU/TTL | 超时防 UAF；LRU（512）+ 空闲 TTL（120s）自动关冷桶 fd 释放空间 | 内存安全与空间及时回收 |

---

## 8. 关键配置参数、可观测性与测试验证

### 8.1 推荐默认配置参数

| 模块 | 参数名 | 推荐默认值 | 说明与硬约束 |
| --- | --- | --- | --- |
| 服务端查询 | `max_read_batch_keys` | `4096` | 单次 `BatchGetReplicaList` / `BatchExistKey` 最大 key 数 |
| 服务端查询 | `max_db_read_chunk_keys` | `256` | 单次 DB 批查分片大小，大批量并发分片 |
| 服务端查询 | `read_db_timeout_ms` | `1000 ms` | 单次读 RPC 的 DB 超时上限（远低于 FDB 5s，且受 RPC 剩余预算截断） |
| 服务端隔离 | `read_pool_threads` / `read_pool_queue_size` | 如 `32` 线程 / 队列 `2048` | 与 Write Pool 完全物理隔离 |
| 服务端隔离 | `read_db_concurrency_limit` | 如单机 `64`～`128` | 独立于写路径与后台任务 |
| 读保护（R5） | `read_protection_window_ms` | `25000 ms`（25 秒） | 返回给 Client 的相对读保护窗口；Client 实际超时受 `min(dfs_batch_get_timeout_ms, remaining_read_protection_window_ms)` 截断 |
| 读保护（R5） | `gc_retire_grace_period_ms` | 30000 | 索引清空后到删文件的最短等待 |
| 读保护（R5） | `clock_skew_grace_ms` | 3000 | 配置校验的安全余量 |
| 桶热度写回 | `heat_tracker_shards` | `64` | 内存桶热度分片数（按代际和桶号分片） |
| 桶热度写回 | `heat_flush_interval_ms` | 5000 ms | 批量写回 BucketAccess |
| 桶热度写回 | `heat_flush_batch_size` | `64`～`128` 桶/事务 | 每次热度写回小事务包含的最大桶数 |
| 桶热度写回 | `heat_flush_max_retry_cycles` | `3` | 写回失败脏数据最多跨周期保留次数 |
| 缺失桶复核 | `client_missing_bucket_cooldown_ms` / `server_` | `30000 ms` / `10000 ms` | Client / Server 按代际和桶号冷却去重间隔 |
| Client fd 缓存 | `client_read_fd_cache_max_entries` / `idle_ttl_ms` | `512` / `120000 ms` | 按代际和桶号缓存只读 fd，LRU + 空闲超时自动关闭（所有读 RPC 固定单次直发，无重试配置） |

### 8.2 核心可观测性指标

按 [baseline.md](baseline.md) 要求分开统计元数据 RPC、DB 访问、Client 直连 DFS I/O，以及正常运行与故障切换时段：

- **读 RPC 与路由**：`moonindex_read_rpc_latency_us{method=batch_get_replica_list|batch_exist_key, phase=normal|fault}`（正常时均值 ≤ 20 ms，记录 P95，重点检查 P99 和 P99.9）、`moonindex_read_rpc_total{method, status}`、`moonindex_client_server_excluded_total{reason}`、`moonindex_read_pool_queue_depth`。
- **索引读取**：`moonindex_read_db_latency_us{stage=obj_batch}`、
  `moonindex_read_db_chunks_per_req`、`moonindex_read_keys_total`。
- **桶热度写回**。统计 `moonindex_heat_flush_latency_us`、
  `moonindex_heat_dirty_buckets_gauge`、`moonindex_heat_dropped_buckets_total`。
  `moonindex_heat_flush_buckets_total` 的 `outcome` 区分
  `updated`、`skipped_newer`、`skipped_missing` 和 `failed`。
- **缺失桶复核与 Client 数据面**：`moonindex_missing_bucket_reports_total{result}`、`moonindex_client_read_lease_expired_before_io_total`、`moonindex_client_read_fd_cache_size`（其余 DFS 读带宽、IOPS、合并 run 数与 CRC 错误复用现有 `dfs_metric`）。

### 8.3 故障注入与验证矩阵

1. **发布可见性（R1）**。缺失、PENDING 均不命中。进入 CLEANING 后，
   COMMITTED 清理前仍命中，删除后新查询未命中。确认只有一轮正向表批查。
2. **并发 GC（R3、R5）**。模拟清理耗时 10 秒，最后一项删除前读取位置，
   验证最早第 40 秒删文件。重派后从接手方重新确认索引清空开始计时。
3. **元数据 RPC 故障快速失败与本地摘除**：向选中的 Server 1 注入连接断开、`DRAINING`、队列满（`UNAVAILABLE_IN_CURRENT_STATUS`）或 DB 读超时，验证当次 RPC 立即返回失败且**不换 Server 2 重试**；同时对连接断开和 `DRAINING`，验证 `ConnectionManager` 本地临时排除 Server 1，后续新读请求自动路由至健康 Server 2。
4. **大批量分片读与部分 DB 失败**：发送 2,000 key（含 200 个批内重复 key）的 `BatchGet`/`BatchIsExist`，验证去重、分片并发查询及结果原序一致；对第 3 个 DB 分片注入超时，验证整次 RPC 返回 `INTERNAL_ERROR`（不伪装未命中），Client 直接返回失败且不换节点重试。
5. **热度（R6）**。同桶跨实例乱序写回取最大值。Exist 不更新，
   退役后迟到写回不能重建访问时间行。
6. **缺失文件（R7）**。模拟单机挂载错误、文件仍在与确认缺失。
   只有复核通过时才更新状态并删除访问时间，同一事务完成。
7. **同序号跨代际隔离与 CRC32C 拦截（R2、R3、R4）**：验证不同 `server_epoch` 拥有相同 `bucket_id`（`shard_idx`）时 FD 缓存与缺失上报不串桶；读写两端开启校验，篡改桶文件中 1 个对象的 1 字节，验证仅该对象返回 `CHECKSUM_MISMATCH`，同批其余健康对象返回 `OK`。
8. **Client 对外接口与 fd 回收验证**：通过现有 `Client::BatchQuery` / `BatchGet` / `BatchIsExist` 回归套验证零 API 破坏；模拟冷桶被 GC `unlink` 后验证 Client 空闲 fd 按 `client_read_fd_idle_ttl_ms` / LRU 自动关闭。
9. **20 ms 读延迟基线压测**：在模拟 4,000 Client 并发混合读写回填负载下，验证正常运行时读 RPC 算术平均延迟 ≤ 20 ms，重点检查写队列打满或热度写回抖动时的 P99 和 P99.9；按 RPC 方法分别报告均值、P99、P99.9、样本量和超时率，切主、Server 故障及恢复时段单独统计。
