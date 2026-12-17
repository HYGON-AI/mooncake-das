# MoonIndex 读路径详细设计

> **版本说明**　本文沿用同快照两轮批查和 Get 计热。下文的旧键名、
> 状态枚举及文件定位规则以[数据库表与事务设计](index-store.md)为准。
> 仅 COMMITTED 且桶为 ACTIVE 或 SEALED 时命中。桶进入 CLEANING 后
> 拒绝读取。热度并入桶状态，文件身份使用完整的 `file_path`。

本文是 [MoonIndex 整体架构设计](architecture.md) 的读取与桶热度写回子系统详细设计，以
[设计基线](baseline.md)、[服务发现与请求路由](routing.md) 和 [写入路径详细设计](write-path.md)
为前置约束，覆盖从 Mooncake Client 发起 `BatchGet` / `BatchExist`、MoonIndex Server
批查共享索引与读保护、Client 复用现有数据面直读 DFS（ParaStor）并校验、各 Server
定期写回桶热度，到异常缺失桶异步复核退役的端到端流程与全量异常处理。

## 1. 设计范围与系统边界

### 1.1 基线约束与设计目标

依据 [baseline.md](baseline.md)（500 推理节点、4,000 Mooncake Client、≤ 20 MoonIndex Server、
3 etcd 节点、3～6 索引库节点、百亿级 key）与 [architecture.md](architecture.md) §4：

- **低延迟元数据查询**：正常运行时，读 RPC 算术平均延迟 **≤ 20 ms**；切主、Server 故障及恢复期间单独统计，允许适当放宽。
- **首版无缓存直查**：Server 读路径直接批查共享 IndexStore，仅在内存中缓存待写回的桶最近访问时间（`bucket_atime`），消除跨节点元数据缓存一致性问题。
- **读保护零写库开销**：`BatchGet` 读保护不向 IndexStore 写租约、不引入跨 Server 协调，通过纯时间窗口宽限期保障正常在途读不被整桶 GC 提前删文件。
- **对外接口完全兼容**：**无论读路径还是写路径，Mooncake Client 对外接口保持与现有 `mooncake-store` 兼容**，不破坏上层推理引擎（如 SGLang）的调用方式。

### 1.2 Client 复用边界与 MoonIndex 新增焦点

本文遵循“现有 Client 已验证逻辑尽量复用，重点详述 MoonIndex 新增机制”的原则，划分如下：

| 层次 | 复用现有 `mooncake-store` 能力（不重造） | MoonIndex 新增/改造部分（本文重点） |
| --- | --- | --- |
| **Client 对外 API** | 完整保持 `Get`、`BatchGet`、`BatchQuery`、`BatchQueryReadOnly`、`IsExist`、`BatchIsExist`、`BatchIsExistByReplicaType` 等签名与返回语义 | 内部将 DFS/L4 元数据通道适配至 MoonIndex 读客户端，将 `BatchGetMetaResponse` 映射为现有 `QueryResult`（含 `DistributedFSDescriptor`、`object_checksum`、`lease_timeout`） |
| **Client 路由与 RPC** | 复用进程内 `ServerRouter` / `ConnectionManager`（见 [routing.md](routing.md)） | `BatchGetMeta` / `BatchExist` 均匀随机选路与**至多 1 次故障转移**；将原同步 `BatchInvalidateDfsBuckets` 改为**异步限流** `ReportMissingBuckets` |
| **Client DFS 数据面** | 完整复用 `DistributedStorageBackend::BatchRead`（`O_DIRECT` 优先 + `EFAULT` Buffered 回退、按对齐长度读取、同桶相邻区间合并、`AcquireInflightReadUntil` 在途准入与 `DfsBatchGetTimeoutMs` 超时保护）、`VerifyObjectChecksum`（CRC-32C）、`RealClient` 统一 Buffer/Prefetch 机制 | 在进入 DFS 读前增加 `read_lease_deadline_ms` 读保护期预检；遇 `ENOENT`/`ESTALE` 失效本地 fd 并按保护期条件触发异步缺失桶上报 |
| **MoonIndex Server** | 复用 `CheckDfsMount`（`dfs_mount_health`）检测本机挂载健康 | `RpcDispatcher` 读准入与 Read Pool 隔离；批内去重 + 同 MVCC 快照 2 轮分片并发批查；分片双缓冲 `bucket_atime` 聚合与防复活周期写回；缺失桶后台去重复核与紧急退役 |

---

## 2. 核心语义与安全不变量

读路径所有协议、缓存与异常分支必须严格满足以下 **7 条安全不变量**：

| 编号 | 不变量 | 含义与保障手段 |
| --- | --- | --- |
| **R1** | 未发布与已退役对象永不命中 | 仅当 `obj:{key}.state == PUBLISHED` 且**同一只读快照**中 `bucket_state:{bid}.state ∈ {ACTIVE, SEALING, SEALED}` 时返回命中；`RESERVED` 占位及 `RETIRING`/`DELETED`/`CREATING`/`PRECREATED` 桶一律返回 `NOT_FOUND`。 |
| **R2** | 绝不返回损坏或截断数据 | `BatchGet` 读取 DFS 字节后必须通过 CRC-32C 校验才返回成功；短读、I/O 错误或校验不匹配严格 Fail-Closed，绝不向上层推理引擎暴露脏 KV Cache。 |
| **R3** | 桶不可变防跨对象串读 | 桶文件 append-only 不可变且 `bucket_id` 永不复用（见 [write-path.md](write-path.md) I2、§3.3）；即便极端慢读越过 GC 宽限期，最坏仅遭遇 `ENOENT`/`ESTALE` 安全失败，绝不可能读到其他新对象的覆写内容。 |
| **R4** | 逐 Key 独立返回且保持输入顺序 | `BatchGet` 与 `BatchExist` 按输入下标逐 key 独立返回结果；单个 key 未命中、单桶缺失或单对象 CRC 失败仅影响对应 key，不截断同批其他 key（前缀截断策略由上层推理引擎按需决定）。 |
| **R5** | 纯时间窗口读保护不等式 | GC 物理删桶宽限期严格满足 `gc_retire_grace_period_ms >= read_protection_window_ms + clock_skew_grace_ms`，且 `read_protection_window_ms > dfs_batch_get_max_timeout_ms`；确保正常在途读在桶文件被 `unlink` 前安全完成，且读路径零 DB 写事务、零跨 Server 协调。 |
| **R6** | 桶热度单调不倒退且不复活僵尸键 | 多台 Server 写回 `bucket_atime:{bid}` 时严格取 `max(db_atime, local_atime)`，并在写回事务内校验 `bucket_state`——自动跳过 `RETIRING`/`DELETED` 或缺失桶，绝不复活已被 GC 清理的 `bucket_atime` 键。 |
| **R7** | 缺失桶上报不得误伤健康桶 | 任何 Client 的缺失桶上报均不可直接修改 IndexStore；必须由 Server 先调用 `CheckDfsMount` 验证自身挂载点健康，再对桶路径执行 `stat == ENOENT` 独立复核后才可将可读桶置为 `RETIRING`，且严禁触碰 `CREATING`/`PRECREATED` 桶。 |

### 2.1 对象与桶状态可读性判定矩阵

Server Read Pool 在同一 MVCC 只读快照中读取 `obj:{key}` 与 `bucket_state:{bid}`，按以下规则确定每个 key 的查询结果：

| `obj:{key}` 状态 | 关联 `bucket_state:{bid}` 状态 | `BatchGetMeta` 结果 | `BatchExist` 结果 | 是否更新桶热度 |
| --- | --- | --- | --- | --- |
| 不存在 | — | `NOT_FOUND` | `false` | 否 |
| `RESERVED` | 任意 | `NOT_FOUND`（I1/R1：未发布不可读） | `false` | 否 |
| `PUBLISHED` | `ACTIVE` / `SEALING` / `SEALED` | `HIT`（返回桶位置、CRC-32C 与读保护截止时间） | `true` | 仅 Get 命中更新，Exist 不更新 |
| `PUBLISHED` | `RETIRING` / `DELETED` / 记录缺失 | `NOT_FOUND`（桶已退役，索引待 GC 清理） | `false` | 否 |
| `PUBLISHED` | `CREATING` / `PRECREATED`（异常状态） | `NOT_FOUND`（记异常告警） | `false` | 否 |

---

## 3. 数据模型与 IndexStore 读访问设计

### 3.1 键空间复用与读侧访问特征

当前读路径使用[对象正向表和桶状态表](index-store.md)。下表保留原方案的访问关系供对照。

| 操作 | 访问键集 | 事务类型 | 与写路径冲突关系 |
| --- | --- | --- | --- |
| `BatchGetMeta` / `BatchExist` | 读 `obj:{key}`、读 `bucket_state:{bid}` | 纯只读快照（TiKV Snapshot / FDB Read-Only Tx） | **零冲突**。绝不读写 `bucket_alloc:{bid}` 与 `res:*`，不受高频 Reserve 尾指针更新干扰。 |
| 桶热度周期写回（Heat Flusher） | 读 `bucket_state:{bid}`、读/条件写 `bucket_atime:{bid}` | 独立低优先级小事务（64～128 桶/批） | **零写路径冲突**。`bucket_atime` 与 `bucket_alloc`/`bucket_state` 物理分离；仅当多台 Server 同周期写回同一热桶时可能出现轻量 OCC 冲突，按事务重试收敛。 |
| 缺失桶复核退役（MissingBucketVerifier） | 读/条件写 `bucket_state:{bid}` | 极低频小事务（仅物理文件异常丢失时触发） | 若丢失桶恰为 `ACTIVE`，状态置 `RETIRING` 后通过写入不变量 I8 自动围栏原 Owner Lane 切桶。 |

### 3.2 同 MVCC 快照 2 轮无缓存批查机制

严格遵循 [architecture.md](architecture.md) §2.2「首版直接批查数据库，Server 在读路径只缓存桶访问时间」：

1. **批内重复 Key 去重**：Server 收到 `keys[0..M-1]` 后，先构建去重后的唯一键集合 `unique_keys[0..U-1]` 与原下标映射，避免对重复 key 发出冗余 DB 读取。
2. **获取单一只读快照**：在 TiKV 上获取一次 `start_ts` 快照（或在 FDB 上复用同一只读事务 `read_version`），确保后续两轮查询看到严格一致的时间点视图。
3. **第 1 轮批查 `obj:{key}`（分片并发）**：
   - 若 `U <= max_db_read_chunk_keys`（默认 `256`），直接发起 1 次 `BatchGet`；
   - 若 `U > max_db_read_chunk_keys`，在同一次请求内按 `max_db_read_chunk_keys` 切分为多个只读分片，在 Read Pool DB 读并发配额约束下**并发**执行批查，将大批量请求的 DB 延迟压平为约 1 个分片 RTT。
4. **第 2 轮批查去重后的 `bucket_state:{bid}`**：
   - 从第 1 轮命中 `state == PUBLISHED` 的对象中提取去重后的 `bucket_id` 集合（由于写入具备批次局部性，一次 256～1024 key 的查询通常仅命中 **1～8 个桶**）；
   - 若无任何 `PUBLISHED` 对象，直接跳过第 2 轮，立即返回全 `NOT_FOUND`；
   - 否则在同一只读快照中发起 1 次小规模 `BatchGet(bucket_state:{distinct_bids})`（400 Gb/s 网络下耗时通常 < 1 ms），按 §2.1 矩阵过滤可读性，并将结果按原输入顺序扇出填回响应数组。
5. **为何选择同快照 2 轮直查而非本地缓存 `bucket_state`**：
   - **零缓存失效窗口**：GC 将桶置为 `RETIRING` 的瞬间，全集群所有 Server 下一次查询立即不再命中该桶，无需把缓存 TTL 叠加进 GC 宽限期，也不存在刚建新桶回源击穿问题；
   - **满足 20 ms 延迟基线**：在 3～6 节点数据库与 400 Gb/s 网络下，第 1 轮批查（约 2～5 ms）+ 第 2 轮极小批查（约 0.5～1 ms）+ 序列化/网络往返，总体稳态均值可控制在数毫秒级，为 20 ms 验收线留出充足余量。

### 3.3 TiKV 与 FoundationDB 读事务适配约束

| 维度 | 约束与应对设计 |
| --- | --- |
| **FDB 5 秒读快照限制** | FDB 单只读事务 `read_version` 有效期严格为 5 秒。服务端对单次读 RPC 设置严格超时上限 `read_db_timeout_ms`（默认 `1000 ms`，且受请求剩余 RPC 预算截断），远低于 5 秒硬限。 |
| **单次读批大小硬上限** | 为避免单请求占用过多 Read Pool 内存与 DB 带宽，服务端设置硬上限 `max_read_batch_keys`（默认 `4096`），超限直接返回 `INVALID_PARAMS`（不触发重试）；正常大批量（如 512～4096 key）由服务端按 `max_db_read_chunk_keys`（默认 `256`）切分并发批查。 |
| **分片一致性与失败处理** | 单次 `BatchGetMeta` / `BatchExist` 中若**任一 DB 分片**查询失败或超时，服务端不返回半残结果，整次 RPC 返回 `RETRYABLE_ERROR`，由 Client 干净切换另一台健康 Server 重试 1 次。 |
| **TiKV / FDB 热度写回统一语义** | 热度写回统一采用「事务内批读 `bucket_state` + `bucket_atime`，过滤不可读桶并仅对 `local_atime > db_atime` 执行写回」的小事务模型，在 TiKV 与 FDB 两种后端上保持完全一致的防复活语义与零后端特化分歧。 |

---

## 4. RPC 协议、读保护与 Client 兼容适配

### 4.1 路由与重试策略总览

对齐 [routing.md](routing.md) §1.2 与 §3.2，读路径各 RPC 选路与重试约定如下：

| RPC 方法 | 调用时机 | 路由方式（`ServerRouter`） | 客户端重试策略 |
| --- | --- | --- | --- |
| `BatchGetMeta` | `Get` / `BatchGet` / `BatchQuery` / `BatchQueryReadOnly` 元数据查询阶段 | 从本地健康 `READY` 候选中**均匀随机**选 1 台 Server，整批直发不拆批 | 遇连接故障、`SERVER_BUSY`、非 `READY`（`DRAINING`/`STARTING`）或 `RETRYABLE_ERROR` 且剩余预算充足时，换另一台健康 Server **故障转移重试至多 1 次**（最多尝试 2 次） |
| `BatchExist` | `IsExist` / `BatchIsExist` / `BatchIsExistByReplicaType` | 同上，均匀随机选 1 台健康 `READY` Server，整批直发 | 同上，**故障转移重试至多 1 次** |
| `ReportMissingBuckets` | Client 在读保护期内直读 DFS 遇 `ENOENT` 时异步触发 | 后台队列去重限流，随机选 1 台健康 `READY` Server 异步发送 | **Best-Effort（不阻塞前台，不重试或最多换节点试 1 次）**，失败仅打点告警 |

### 4.2 RPC 接口定义

#### 4.2.1 `BatchGetMeta`（批量查询可读位置与读保护信息）

```cpp
struct BatchGetMetaRequest {
    std::string client_id;
    std::vector<std::string> keys;
    uint32_t rpc_timeout_ms;          // 调用方剩余超时预算，约束服务端排队与 DB 读超时
};

enum class ReadKeyStatus : uint8_t {
    HIT = 0,                          // 对象已发布且桶可读
    NOT_FOUND = 1                     // 不存在、未发布（RESERVED）或所在桶已不可读
};

struct ReadObjectLocation {
    ReadKeyStatus status;
    uint64_t bucket_id;               // 仅 status == HIT 时有效
    std::string bucket_rel_path;      // 如 "bucket_000000000123.data"
    uint64_t offset;                  // 桶内对齐偏移
    uint64_t object_size;             // 原始有效字节数
    uint64_t aligned_size;            // 对齐占用字节数（供 O_DIRECT 整块读取）
    uint32_t crc32c;                  // 写入 Commit 时持久化的 CRC-32C 校验值
};

struct BatchGetMetaResponse {
    ErrorCode status;                       // OK / INVALID_PARAMS / SERVER_BUSY / SERVER_NOT_READY / RETRYABLE_ERROR
    int64_t read_lease_deadline_ms;         // 本批命中的读保护截止时间戳（服务端时间 + read_protection_window_ms）
    int64_t read_protection_window_ms;      // 相对保护窗口时长（便于 Client 结合本地 steady_clock 计算截止点，规避主客时钟偏差）
    std::vector<ReadObjectLocation> items;  // 与请求 keys 严格一一对应
};
```

> **时钟安全细节**：`BatchGetMetaResponse` 同时返回 `read_protection_window_ms` 相对时长，Client 侧以 `local_deadline = query_started_steady + read_protection_window_ms` 计算本地单调时钟截止点，完全免疫 Client 与 Server 之间的墙钟偏移（NTP 漂移或跳变）。

#### 4.2.2 `BatchExist`（批量存在性查询）

```cpp
struct BatchExistRequest {
    std::string client_id;
    std::vector<std::string> keys;
    uint32_t rpc_timeout_ms;
};

struct BatchExistResponse {
    ErrorCode status;                 // OK / INVALID_PARAMS / SERVER_BUSY / SERVER_NOT_READY / RETRYABLE_ERROR
    // 按请求顺序返回。1 表示命中，0 表示未命中。Exist 不更新桶热度。
    std::vector<uint8_t> exists;
};
```

#### 4.2.3 `ReportMissingBuckets`（缺失桶异步复核上报）

```cpp
struct ReportMissingBucketsRequest {
    std::string client_id;
    std::vector<uint64_t> bucket_ids; // Client 读保护期内遇 ENOENT 的去重桶列表
    std::string reason;               // 如 "dfs_read_enoent_before_lease_deadline"
};

enum class MissingBucketVerifyStatus : uint8_t {
    RETIRED = 0,                      // Server 健康挂载复核确认 ENOENT，已推进为 RETIRING
    ALREADY_RETIRING_OR_DELETED = 1,  // 桶已在退役或已删除
    STILL_EXISTS_ON_DFS = 2,          // Server 复核文件仍存在（疑似上报 Client 本地挂载异常）
    SKIPPED_NON_READABLE_STATE = 3,   // 桶处于 CREATING/PRECREATED，禁止退役
    VERIFY_UNAVAILABLE = 4            // Server 自身挂载不健康或冷却期内跳过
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
    participant DB as IndexStore
    participant GC as GC Leader
    participant DFS as ParaStor 桶文件 B

    Note over Client,Server: T0：Client 记录本地 steady_clock = t_start，发起 BatchGetMeta
    Client->>Server: BatchGetMeta(keys)
    Server->>DB: 只读快照查询 obj + bucket_state(B)
    DB-->>Server: obj=PUBLISHED，B=SEALED（此时 T_query < T_retire）
    Server-->>Client: HIT(B, offset, size, crc32c, read_protection_window_ms = W)

    Note over GC,DB: T_retire（>= T_query）：GC 选中冷桶 B，原子置 bucket_state(B) = RETIRING
    GC->>DB: bucket_state(B): SEALED -> RETIRING（记录 retiring_at_ms）
    Note over DB: T_retire 之后，全集群所有新 Get/Exist 均不再命中 B

    rect rgb(237, 245, 255)
        Note over Client,DFS: 读保护窗口 W 内（dfs_batch_get_max_timeout < W <= G - clock_skew_grace）
        Client->>DFS: 合并对齐区间执行 O_DIRECT preadv(B)
        DFS-->>Client: 返回数据，CRC-32C 校验通过
    end

    Note over GC,DFS: 等待宽限期 G（gc_retire_grace_period_ms >= W + clock_skew_grace_ms）结束后
    GC->>DFS: unlink(bucket_B.data)
    GC->>DB: CAS 删除 obj:{key}（仅当 bucket_id == B）并置 B = DELETED
```

**为什么纯时间窗口读保护既高效又严格安全？**

1. **查询时刻早于退役时刻的严格约束**：由于 Server 读路径无 `bucket_state` 缓存且采用单快照直查，只要 `BatchGetMeta` 判定 `B` 可读，必然满足 `T_query < T_retire`。
2. **宽限期覆盖所有正常在途读**：要求部署配置满足 `gc_retire_grace_period_ms >= read_protection_window_ms + clock_skew_grace_ms`（如默认 `W = 30s`、`clock_skew_grace = 3s`、`G = 60s`；若集群调大单次 `BatchGet` 超时上限，须同步放大 `W` 与 `G`）；同时 Client 将当次 DFS 读盘的有效超时截断为 `min(dfs_batch_get_timeout_ms, remaining_read_protection_window_ms)`，确保正常在途读在文件被 `unlink` 前安全结束。
3. **极端长尾下的 Fail-Closed 安全兜底**：即使个别 Client 因本机极端暂停（如长时间抢占）越过宽限期 `G` 后才去冷打开桶文件：
   - 若读前检查 `steady_clock >= t_start + read_protection_window_ms`：Client 直接跳过 DFS I/O 返回超时/租约过期，不发起无意义读盘；
   - 若已打开 fd（POSIX 语义保留 inode 直至 close）：继续读出完整数据且通过 CRC-32C 校验则数据 100% 合法；
   - 若未打开 fd 且文件已被 GC `unlink`：触发 `ENOENT`/`ESTALE`，Client 清理 fd 缓存并返回未命中，因桶不可变且 `bucket_id` 永不复用（R3），绝不会读到其他 key 的数据。

### 4.4 现有 Mooncake Client 对外接口兼容映射

为满足“Client 对外接口尽量不动”的全局约束，MoonIndex 读客户端在 `Client` 内部无缝承接现有 L4 路径：

| 现有 `mooncake-store` Client API | MoonIndex 模式下的内部映射 |
| --- | --- |
| `BatchQuery(keys, ...)` / `BatchQueryReadOnly(keys, ...)` | 针对 DFS/MoonIndex 层调用 `BatchGetMeta`，将每个 `HIT` 封装为 `QueryResult`：`DistributedFSDescriptor{offset, object_size, aligned_size, bucket_id}`、`object_checksum = crc32c`、`lease_timeout = t_start + read_protection_window_ms`；`NOT_FOUND` 映射为 `ErrorCode::OBJECT_NOT_FOUND`。 |
| `Get(key, slices)` / `BatchGet(keys, slices)` | 先经上述 `BatchQuery` 获取 `QueryResult`，再直接复用现有 `BatchGet(keys, query_results, slices)` 数据面路径执行 DFS 读取与校验。 |
| `BatchGet(keys, query_results, batched_slices)` | 完全复用现有 `DistributedStorageBackend::BatchRead`、`VerifyObjectChecksum`、统一 Buffer 与 `RealClient` Prefetch/Session 逻辑；仅在进入 DFS 读取前检查 `read_lease_deadline`（若已超期跳过 I/O）并将 `FILE_NOT_FOUND` 缺失桶上报替换为异步限流 `ReportMissingBuckets`。 |
| `IsExist(key)` / `BatchIsExist(keys, ...)` / `BatchIsExistByReplicaType(keys, ReplicaType::DFS)` | 针对 DFS/MoonIndex 层调用 `BatchExist`，逐 key 返回 `tl::expected<bool, ErrorCode>`，不更新桶热度，也不触发 DFS 文件 I/O。 |

> **L3 + MoonIndex L4 混合读衔接**：当上层配置优先读 L3 内存、未命中回源 L4 时，L3 命中不访问 MoonIndex；仅对 L3 未命中或显式指定 DFS 读的 key 发起 MoonIndex `BatchGetMeta` / `BatchExist`。MoonIndex 读失败或超时仅使对应 key 视为缓存未命中，由推理引擎回源重算，不影响 L3 正常服务。

---

## 5. 端到端正常读取、热度写回与缺失桶复核路径

### 5.1 `BatchGet` 与 `BatchExist` 端到端流程

```mermaid
sequenceDiagram
    autonumber
    participant Engine as 推理引擎（SGLang）
    participant Client as Mooncake Client
    participant S1 as MoonIndex Server 1（随机选中）
    participant S2 as MoonIndex Server 2（故障转移备选）
    participant DB as IndexStore（TiKV / FDB）
    participant DFS as ParaStor 桶文件

    Engine->>Client: BatchGet(keys, target_slices)
    Note over Client: 记录 t_start，从 ServerRouter 均匀随机选 Server 1，整批直发
    Client->>S1: BatchGetMeta(keys, rpc_timeout_ms)

    alt 正常路径（Server 1 健康）
        Note over S1: RpcDispatcher 验 READY + Read Pool 队列入队，批内 key 去重
        S1->>DB: 同 MVCC 快照第 1 轮：按 256 key 分片并发批查 obj:{key}
        DB-->>S1: 返回对象元数据
        S1->>DB: 同 MVCC 快照第 2 轮：批查去重后的 bucket_state:{bid}
        DB-->>S1: 返回桶状态
        Note over S1: 过滤 PUBLISHED + 可读桶，无锁更新分片桶热度表 bucket_id -> max(ts)
        S1-->>Client: BatchGetMetaResponse(items[], read_protection_window_ms)
    else Server 1 连接失败 / BUSY / 非 READY / DB 可重试错误
        S1-->>Client: 失败（或连接断开，ConnectionManager 临时摘除 S1）
        Note over Client: 剩余预算充足时切换另一健康 Server 2 重试 1 次（最多 2 次尝试）
        Client->>S2: BatchGetMeta(keys, remaining_timeout_ms)
        S2->>DB: 同快照 2 轮批查
        DB-->>S2: 返回结果
        S2-->>Client: BatchGetMetaResponse(items[], read_protection_window_ms)
    end

    rect rgb(237, 245, 255)
        Note over Client,DFS: 复用现有 DistributedStorageBackend::BatchRead 数据面
        Note over Client: 预检 read_protection_window，执行在途读准入并合并同桶相邻对齐区间
        Client->>DFS: O_DIRECT preadv（EFAULT 自动回退 Buffered）读 aligned_size
        DFS-->>Client: 返回对象字节
        Note over Client: 逐对象 VerifyObjectChecksum(CRC-32C)；未命中/失败项按单 key 返回错误
    end
    Client-->>Engine: 按原输入顺序返回逐 key 结果

    Note over S1,DB: 后台周期（如每 5s）：各 Server 双缓冲 swap 脏热度表，校验 bucket_state 后按 max 写回 bucket_atime
```

**`BatchGet` 关键步骤说明**：

1. **Client 元数据查询**：沿用现有 `Client` 接口入口，记录本地单调时钟 `t_start`，从 `ServerRouter` 均匀随机选中 1 台健康 `READY` Server，整批发送 `BatchGetMeta`（允许在连接失败、`SERVER_BUSY`、非 `READY` 或 `RETRYABLE_ERROR` 时换另一台健康 Server 重试至多 1 次）。
2. **Server 批查与热度记录**：`RpcDispatcher` 校验本机状态为 `READY` 并投递 Read Pool 有界队列；工作线程完成批内 key 去重、同一 MVCC 只读快照两轮批查（第 1 轮分片并发查 `obj:{key}`，第 2 轮查去重 `bucket_state:{bid}`）；对全部确认命中的桶立即更新本地分片热度表（不等待 Client 读文件结果），按原输入顺序返回响应。
3. **Client 数据面直读与校验（复用现有实现）**：
   - 仅对 `status == HIT` 的 key 组装 `DfsReadRequest`；若 `steady_clock` 已超过 `t_start + read_protection_window_ms`，直接跳过 DFS I/O 返回 `BATCH_GET_LEASE_EXPIRED`；
   - 通过现有 `DistributedStorageBackend::BatchRead` 执行在途读准入（`batch_get_max_inflight_batches` / `batch_get_max_inflight_bytes`）、按桶打开/复用 `O_DIRECT` 只读 fd（不支持或遇 `EFAULT` 自动回退 Buffered 句柄）、按对齐大小 `aligned_size` 合并同桶相邻区间并发 `preadv`（遵守 `IOV_MAX = 1024`）；
   - 读回后逐 key 执行 `VerifyObjectChecksum`（仅覆盖 `object_size` 有效载荷，不含尾部对齐 padding），校验通过返回 `OK`，校验失败返回 `CHECKSUM_MISMATCH`；
   - 按原输入下标返回全部结果（`NOT_FOUND`、DFS 读错、CRC 失败均仅作用于对应 key）。

**`BatchExist` 关键步骤说明**：

- 路由、故障转移、Server 端批内去重与同快照 2 轮批查逻辑与 `BatchGetMeta` 完全一致；
- 响应仅返回每 key 的存在性布尔数组，Client **不打开或读取任何 DFS 文件**；
- **`Exist` 命中不更新桶热度**。仅有存在性查询的桶不会因此延后淘汰，
  详见[整体架构设计](architecture.md) §4。

### 5.2 桶热度聚合与周期防复活写回

每台 MoonIndex Server 独立维护本机的桶热度聚合器（`BucketHeatTracker`）与后台写回线程（`BucketHeatFlusher`）：

1. **分片内存聚合（零前台阻塞）**：
   - 内部采用固定分片（如 64 分片，按 `bucket_id % 64` 哈希）存储 `unordered_map<uint64_t, int64_t>`（`bucket_id -> max_access_ms`）；
   - Read Pool 工作线程仅在 `BatchGetMeta` 确认命中后，对涉及的去重 `bucket_id`（`ACTIVE`/`SEALING`/`SEALED` 均记录）更新 `entry = max(entry, now_ms)`，锁竞争极低且永不触发 I/O。
2. **双缓冲周期换出**：
   - 后台 `BucketHeatFlusher` 每隔 `heat_flush_interval_ms`（默认 `5000 ms`）对各分片执行一次极短锁内的 `swap`，将本周期脏表整体换出，Read Pool 立即写入新空表，互不阻塞。
3. **防复活条件取 Max 事务写回**：
   - 使用独立于 Read Pool / Write Pool 的**低优先级后台 DB 配额**，将脏表按 `heat_flush_batch_size`（默认 `64`～`128` 桶/事务）切分为小事务依次写回；
   - 单事务内执行：
     1. 批量读取 `bucket_state:{bids}` 与 `bucket_atime:{bids}`；
     2. 过滤掉 `bucket_state` 不存在或 `state ∈ {RETIRING, DELETED}` 的桶（**R6：彻底杜绝复活已被 GC 清理的僵尸 `bucket_atime` 键**）；
     3. 仅对满足 `local_atime > db_atime`（或 `bucket_atime` 缺失但桶可读）的桶写入 `bucket_atime:{bid} = local_atime`（若库中已被其他 Server 更新为更新的时间，跳过写入以节省 DB 写放大）；
     4. 若发生 OCC 冲突（多台 Server 同毫秒写回同一热桶），执行有界退避重试（≤ 2 次）。
4. **写回失败的弹性降级**：
   - 若某批次写回因 DB 超时或过载失败，将该批次的 `(bucket_id, local_atime)` 通过 `max` 重新合并回下一周期脏表；
   - 设置脏表保护上限（仅保留不超过 `heat_flush_max_retry_cycles = 3` 个周期内的活跃记录；全集群总桶数本身有限，内存有界），超过重试上限或 Server 进程崩溃直接丢弃过期热度，绝不积压 OOM 或影响前台读延迟。

### 5.3 缺失桶异步限流上报与服务端健康挂载复核退役

```mermaid
flowchart TD
    READ["Client 直读 DFS 桶 B 返回 ENOENT / ESTALE"] --> EVICT["清理本地 bucket_id=B 的 fd 缓存，前台单 key 立即返回 FILE_NOT_FOUND"]
    EVICT --> CHK{"当前 steady_clock 仍在读保护窗口内？"}
    CHK -->|"否（已超读保护期，大概率正常 GC 淘汰）"| SKIP_C["不上报，仅记本地统计指标"]
    CHK -->|"是（保护期内异常缺失）"| DEDUP_C["Client 按 bucket_id 冷却去重（30s）并入有界异步队列（满则丢弃）"]
    DEDUP_C --> RPC["异步发送 ReportMissingBuckets 至随机健康 Server"]

    RPC --> DEDUP_S["Server 后台低优先级线程按 bucket_id 单机冷却去重（10s）"]
    DEDUP_S --> MNT{"调用 CheckDfsMount 检查本机挂载健康？"}
    MNT -->|"挂载异常 / kMissing / kError"| ABORT_S["拒绝退役（返回 VERIFY_UNAVAILABLE）并打挂载告警"]
    MNT -->|"挂载健康 kPresent"| STAT{"Server 对桶路径执行 stat()"}
    STAT -->|"文件存在（stat == 0）"| FALSE_ALARM["返回 STILL_EXISTS_ON_DFS 并告警（疑似 Client 本地挂载故障，不误伤健康桶）"]
    STAT -->|"其他 errno（非 ENOENT）"| ABORT_S
    STAT -->|"确认 ENOENT"| TX["IndexStore 原子条件更新 bucket_state(B)"]
    TX --> STATE{"库中当前 bucket_state(B)"}
    STATE -->|"ACTIVE / SEALING / SEALED"| RETIRE["原子置 RETIRING（记 PHYSICAL_FILE_MISSING），阻断读写并围栏切桶，交 GC 清理"]
    STATE -->|"RETIRING / DELETED"| DONE_R["幂等返回 ALREADY_RETIRING_OR_DELETED"]
    STATE -->|"CREATING / PRECREATED"| NO_TOUCH["严禁触碰，返回 SKIPPED_NON_READABLE_STATE"]
```

**关键联动说明（与写路径、GC 的闭环）**：
- 若异常丢失物理文件的是某台 Server 的 **`ACTIVE` 桶**：复核事务将其 `bucket_state` 置为 `RETIRING` 后，原 Owner Server 的下一次 `Reserve` 事务因校验 `bucket_state == ACTIVE` 失败（[write-path.md](write-path.md) I8），立即识别该激活桶已失效并放弃继续追加，从预建池切入新激活桶；所有在途 `Commit` 也会因 `bucket_state ∉ {ACTIVE, SEALING}` 被终态拦截；GC Leader 随后清理该 `RETIRING` 桶的 `obj:{key}`（CAS 删除）与残留 `res_by_bucket:{bid}:*` 并置为 `DELETED`。
- 4,000 个 Client 即使同时撞上同一个缺失桶，经过 **Client 侧冷却去重 + Server 侧单机冷却去重** 两道阀门，实际落到 ParaStor `stat()` 与 IndexStore 的操作仅有极少数次，彻底消除上报风暴。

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

    HEAT -.周期 swap.-> FLUSH["后台 Heat Flusher（防复活取 Max 写回）"]
    Q_ADMIN --> VERIFY["后台 MissingBucketVerifier（CheckDfsMount + stat）"]

    FLUSH --> SEM_BG["后台低优先级 DB 并发配额"]
    VERIFY --> SEM_BG

    SEM_R --> DB["IndexStore（TiKV / FDB）"]
    SEM_BG --> DB
```

**简洁确定性的过载保护原则（不做复杂的服务端读熔断）**：

1. **读写物理隔离**：Read Pool、Write Pool 与后台任务（Heat Flusher / MissingBucketVerifier）拥有各自独立的线程池、有界队列和 IndexStore 并发信号量，确保写路径 Reserve 洪峰、热度写回或缺失桶复核**绝不挤压前台读延迟**；反之读流量暴涨也**绝不饿死写路径的 Commit 发布**。
2. **三道轻量过载防线（无服务端读熔断状态机）**：
   - **入口准入与有界队列**：`RpcDispatcher` 仅在 `MembershipManager` 处于 `READY` 时受理新读请求（`DRAINING`/`STARTING` 立即拒绝）；Read Pool 队列满时在 I/O 线程直接返回 `SERVER_BUSY`，绝不排队堆积；
   - **排队超期丢弃**：工作线程从队列取出请求时，先核对剩余 `rpc_timeout_ms` 预算，若已耗尽直接快速返回超时，不再发起无意义的 DB 访问；
   - **DB 读并发配额 + 单请求超时**：每个 Read Pool 工作线程访问 IndexStore 前受 `read_db_concurrency_limit` 约束，单次 DB 读受 `min(read_db_timeout_ms, remaining_rpc_budget)` 严格截断；配合 Client 侧**至多 1 次故障转移**，既能平滑绕过单台故障/过载 Server，又不会引发全集群无限重试风暴。

---

## 7. 异常失败场景与恢复设计

### 7.1 元数据 RPC 故障转移边界与防风暴约束

1. **允许触发 1 次故障转移的场景**（且必须满足 `remaining_rpc_budget > min_failover_budget_ms`）：
   - TCP 连接断开、建连失败、对端进程崩溃（同时通知 `ConnectionManager` 临时将该 `(server_id, epoch)` 移出本地健康候选，对齐 [routing.md](routing.md) §3.1）；
   - 对端返回 `SERVER_NOT_READY`（Server 已切入 `DRAINING` 而 Client 快照尚未收敛）或 `SERVER_BUSY`（该节点 Read Pool 队列满）；
   - 对端返回 `RETRYABLE_ERROR`（单次 DB 读瞬时超时或网络抖动）。
2. **禁止故障转移的场景**：
   - `INVALID_PARAMS`（空批、空 key、超过 `max_read_batch_keys` 硬上限）；
   - Client 正在优雅关停（`shutting_down_`）；
   - 前台预算已耗尽，或集群中已无其他健康候选节点（`n == 0` 立即返回 `NO_AVAILABLE_SERVER`；`n == 1` 时仅对 `RETRYABLE_ERROR` 允许本机重试 1 次，对连接失败/`DRAINING` 立即失败）。
3. **严格封顶 2 次尝试（防放大风暴）**：即便全集群 DB 发生全局抖动，4,000 个 Client 最多产生 2× 尝试即快速失败返回未命中，由推理引擎回源重算，绝不陷入死循环拖垮恢复中的数据库。

### 7.2 大批量读分片部分失败与不完整响应

- 服务端对超大请求按 `max_db_read_chunk_keys`（默认 `256`）切分并发批查时，若某 1 个分片报错或超时：
  - 立即取消同请求其余未完成分片，整次 `BatchGetMeta` / `BatchExist` 返回 `RETRYABLE_ERROR`；
  - 严禁返回长度短缺或半残结果（同时 Client 侧防御性校验 `response.items.size() == request.keys.size()`，不一致视作 `RPC_FAIL` 并触发 1 次故障转移）。
- **热度更新顺序约束**：仅对 `BatchGetMeta`，在全部 DB 分片成功返回后、
  应答 `OK` 前，将命中的 `bucket_id` 写入本地分片热度表。
  失败请求和 `BatchExist` 均跳过此步骤。

### 7.3 读保护边界与 GC 并发退役竞态

| 竞态场景 | 实际发生时序 | 系统行为与安全性证明 |
| --- | --- | --- |
| **场景 A：查询恰好撞上 `SEALED -> RETIRING`** | GC 将桶 `B` 置为 `RETIRING` 与某次 `BatchGetMeta` 并发 | 同 MVCC 快照保证原子二选一：若快照早于退役，返回 `HIT` 且 `B` 受完整 `gc_retire_grace_period_ms` 保护；若快照晚于退役，返回 `NOT_FOUND` 且不计热度。 |
| **场景 B：慢读超过 `read_protection_window_ms`** | Client 在进入 DFS 读前耗时过长（例如排队等待在途读配额或进程卡顿） | Client 读前检查 `steady_clock >= t_start + read_protection_window_ms` 直接短路返回 `BATCH_GET_LEASE_EXPIRED`，不上报缺失桶。 |
| **场景 C：已打开 fd 但跨过宽限期 GC `unlink`** | Client 在宽限期内完成 `open`，慢盘导致 `preadv` 跨过 `unlink` 时刻 | POSIX / ParaStor 语义保留已打开文件 inode 至最后一个 fd 关闭；若完整读回且 CRC-32C 通过，数据真实有效；若返回 `ESTALE`/`EIO`，Fail-Closed 返回单 key 失败。 |
| **场景 D：冷打开跨过宽限期撞上已删文件** | Client 读前检查勉强通过，但 `open` 时文件刚好已被 GC `unlink` | 触发 `ENOENT`，Client 清理本地 fd 缓存并按单 key 返回 `FILE_NOT_FOUND`；若此时已超过读保护截止时间不上报缺失桶，即便略早误报也会在 Server 端幂等命中 `ALREADY_RETIRING_OR_DELETED`。 |
| **场景 E：同 key 在旧桶退役后已被新写入新桶** | Client 持有旧 `QueryResult` 指向旧桶 `B1`，同时新写者将同 key 写入 `B2` | 因物理文件与 `bucket_id` 完全独立，旧读不会读到 `B2` 也不破坏 `B2`；若 `B1` 尚在宽限期内读到同内容校验通过则成功，若 `B1` 已删则返回 `FILE_NOT_FOUND`（前台不自动二次重查，保 P99）。 |

### 7.4 缺失桶异常与挂载点分裂防护

1. **单 Client 节点挂载故障（脑裂误报）**：某个推理节点 ParaStor 客户端掉挂载返回 `ENOENT`，上报 `ReportMissingBuckets` 后，Server 自身挂载健康且 `stat(bucket_path) == 0`，直接返回 `STILL_EXISTS_ON_DFS` 并记异常节点告警，**健康桶毫发无损**。
2. **Server 自身挂载异常**：Server 调用现有 `CheckDfsMount`（实时检查 `/proc/mounts` 与 `/proc/storage`，无缓存）发现 `kMissing` 或 `kError` 时，直接返回 `VERIFY_UNAVAILABLE`，严禁在自身挂载不健康时凭 `ENOENT` 退役集群桶。
3. **物理文件确被误删（含 `ACTIVE` 桶）**：Server 挂载健康且 `stat == ENOENT`，条件事务将 `ACTIVE`/`SEALING`/`SEALED` 推进为 `RETIRING`，阻断后续全部读写并围栏原 Owner Lane 弃用该坏桶；绝不误删尚未完成的 `CREATING`/`PRECREATED` 桶。
4. **4,000 Client 上报风暴**：Client 侧按 `bucket_id` 做 30s 冷却去重 + 有界异步队列（满即丢弃）；Server 侧再做 10s 按 `bucket_id` 去重与低优先级后台池限流，确保无论多少 Client 同时报错都不会冲击 Read Pool、ParaStor 元数据或 IndexStore。

### 7.5 桶热度写回异常与边界场景

1. **DB 繁忙/写回超时**：失败批次通过 `max` 合并回下一周期脏表；单桶最多重试 `3` 个周期，超龄丢弃防内存泄漏；后台写回走独立低优先级配额，绝不影响前台 Read/Write。
2. **迟到旧时间覆盖新时间**：写回事务内先读库中 `bucket_atime:{bid}`，仅当 `local_atime > db_atime` 时覆盖写入（R6），确保较早访问绝不覆盖其他 Server 刚写回的新时间。
3. **Server 崩溃丢失未写回热度**：最多丢失 1 个刷新周期（默认 ≤ 5s）的本地增量热度，在整桶 LRU 淘汰场景下属于可接受的有界热度滞后（见 [architecture.md](architecture.md) §6）。
4. **已淘汰桶防复活**：写回事务内同时检查 `bucket_state:{bid}`，若桶已 `RETIRING`/`DELETED` 或不存在则直接跳过，杜绝写回复活僵尸 `bucket_atime` 键。

### 7.6 Client 复用数据面的典型读盘异常衔接

以下异常直接沿用现有 `mooncake-store` Client 已验证的防护机制，仅明确与 MoonIndex 的衔接点：

- **本地 fd 缓存失效与泄漏防护**：遇 `ENOENT` / `ESTALE` 立即从本地缓存移除该 `bucket_id` 的只读/直读 fd；同时后台定期或按 LRU 上限淘汰冷桶 fd 缓存（避免长期运行后 4,000 个 Client 持续持有大量已被 GC `unlink` 桶的打开 fd，导致 ParaStor 物理空间无法及时释放！）。
  - **关键运维提醒**：POSIX 下只要任意 Client 仍持有已 `unlink` 桶的打开 fd，底层文件系统块在 fd 关闭前不会真正释放！因此 MoonIndex Client 的本地只读 fd 缓存必须具备**固定容量 LRU 上限**（如单 Client 最多缓存 `256`～`512` 个桶 fd）+ **空闲超时关闭（如 `60s`～`120s` 无访问自动 close）**，替代旧版依赖 Master `CleanupStaleBucketFds` 心跳快照的清理方式！
- **`O_DIRECT` 遇 `EFAULT` / 不支持**：沿用 `DistributedStorageBackend::ReadTaskAt` 自动回退 Buffered 句柄读取，不因加速器映射页限制误报读失败。
- **慢盘超时与内存安全（防 UAF）**：沿用现有 `DistributedStorageBackend::AcquireInflightReadUntil` 在途读限流 + 统一 Buffer 暂存机制——`BatchGet` 触发超时返回上层时，底层的 `BufferHandle` 由分离的 I/O 线程通过 `shared_ptr` 持续持有直至内核 `preadv` 真正返回，严禁提前释放或覆盖调用方缓冲区。
- **CRC-32C 校验失败**：沿用 `VerifyObjectChecksum` 逐 key 报错 `CHECKSUM_MISMATCH` 并打点计数，绝不向推理引擎交付损坏数据。
- **Client 优雅退出**：停止接受新读请求，等待有界在途读排空，放弃待发送的异步缺失桶上报队列，再释放连接与后端资源。

### 7.7 全量异常场景汇总矩阵

| 分类 | # | 异常场景 | 检测手段 | 处理与恢复动作 | 最终状态与不变量保障 |
| --- | --- | --- | --- | --- | --- |
| **Client 路由与前台** | 1 | 非法入参（空批、空 key、超 `max_read_batch_keys`） | Client / Server 参数校验 | 立即返回 `INVALID_PARAMS`，**不触发故障转移** | 防止恶意/异常大请求耗尽资源 |
| | 2 | 本地路由快照未就绪或无健康 `READY` Server（`n == 0`） | `ServerRouter` 快照为空 | 立即返回 `NO_AVAILABLE_SERVER`（不阻塞等 etcd） | 保护前台延迟，推理引擎按 miss 重算 |
| | 3 | Client 轮询 etcd 失败 | `ServiceDiscovery` | 保留最近成功的成员快照，结合本地健康状态选路，下一轮再查 | 有健康候选时可继续读 |
| | 4 | 目标 Server 建连失败 / 连接断开 / 进程宕机 | `ConnectionManager` 返回网络错 | 临时摘除该 `(server_id, epoch)`，选另一台健康 Server **故障转移重试 1 次** | 平滑容忍单点宕机 |
| | 5 | Client 成员快照略陈旧，命中正在 `DRAINING` 的 Server | Server 返回 `SERVER_NOT_READY` | 本地排除该实例，换另一台健康 Server **重试 1 次** | 无需等待下一轮查询 |
| | 6 | 服务端返回响应长度与请求 `keys.size()` 不一致 | Client 协议防御性校验 | 判定 `RPC_FAIL` 并触发 1 次故障转移 | 防止下标错位越界 |
| | 7 | 两次尝试均失败或前台超时预算耗尽 | 重试计数 = 2 或超时 | 立即返回失败（按缓存未命中处理），绝不循环重试 | 杜绝 4,000 Client 重试雪崩 |
| | 8 | Client 正在关闭（`shutting_down_`） | 状态标志检查 | 拒绝新读请求、丢弃未发缺失桶上报、排空在途读 | 无析构期悬空引用 |
| **Server Read Pool** | 9 | Read Pool 队列满 / 排队耗尽 RPC 剩余预算 | 入口队列深度 / 出队预算检查 | 立即返回 `SERVER_BUSY` 或超时，不访问 DB，由 Client 切另一节点重试 1 次 | 防止长尾积压拖垮单机 |
| | 10 | Server 本机 etcd Lease 失活 / `MembershipManager` 非 `READY` | 入口状态检查 | 拒绝新读 RPC，返回 `SERVER_NOT_READY` | 孤立节点不提供陈旧服务 |
| | 11 | 批内包含重复 key（`[k1, k2, k1]`） | Server 预去重映射表 | 重复 key 只查一次，仅 Get 命中时计一次热度，结果按原下标扇出返回 | 节省 DB IOPS，守住 R4 |
| | 12 | 写路径 Reserve 洪峰冲击同台 Server | Read/Write 独立线程池与 DB 并发配额 | 读请求走独立 Read Pool 与 `read_db_concurrency_limit`，不受写队列挤压 | 保障 20 ms 读延迟基线 |
| **IndexStore 读与热度** | 13 | 大批量读分片中某 1 个分片 DB 超时或报错 | DB 读返回错误 / 超 `read_db_timeout_ms` | 取消同请求剩余分片，整次 RPC 返回 `RETRYABLE_ERROR`，由 Client 切节点重试 1 次 | 不返回半残数据 |
| | 14 | FDB 只读快照临近 5s 限制 | `read_db_timeout_ms <= 1000 ms` 截断 | 超时即快速失败，远早于 FDB 5s 报错 | 兼容 FDB 与 TiKV 事务限制 |
| | 15 | 读到 `obj:{key}` 为 `RESERVED`（在途未发布） | 状态字段判定 | 严格返回 `NOT_FOUND`（Get 与 Exist 均不命中，不更新热度） | 守住 I1 / R1 |
| | 16 | 读到 `obj:{key}` 为 `PUBLISHED`，但 `bucket_state` 为 `RETIRING`/`DELETED` | 同快照第 2 轮 `bucket_state` 校验 | 严格返回 `NOT_FOUND`，不更新热度 | 守住 R1，GC 退役立即生效 |
| | 17 | 多台 Server 并发写回同一热桶 `bucket_atime` 冲突 | DB OCC 冲突 | 有界重试（≤ 2 次），事务内取 `max(db_atime, local_atime)` | 守住 R6，旧时间绝不覆盖新时间 |
| | 18 | 热度写回遭遇 DB 过载/超时或 Server 崩溃 | 写回事务失败 / 进程退出 | 失败批次合并回下一周期（最多保留 3 周期防 OOM）；进程崩溃丢 ≤ 1 周期热度 | 绝不阻塞前台读，有界滞后可接受 |
| | 19 | 延迟热度写回撞上已被 GC 清理的桶 | 写回事务内检查 `bucket_state` | 发现 `RETIRING`/`DELETED` 或缺失直接跳过写入 | 守住 R6，绝不复活僵尸 `bucket_atime` |
| **读保护与缺失桶复核** | 20 | 慢读在进入 DFS I/O 前超过 `read_protection_window_ms` | Client 本地 `steady_clock` 预检 | 跳过 DFS I/O，直接返回 `BATCH_GET_LEASE_EXPIRED`，不上报缺失桶 | 避免读即将/已被删文件，守住 R5 |
| | 21 | 极端慢读冷打开撞上 GC 已 `unlink` 的桶文件 | `open` 返回 `ENOENT` / `ESTALE` | 清理本地 fd 缓存，单 key 返回 `FILE_NOT_FOUND`（因已超保护期不上报） | 守住 R3、R4，绝不读串脏数据 |
| | 22 | 单 Client 节点 ParaStor 挂载异常误报缺失桶 | Server `CheckDfsMount` 健康且 `stat == 0` | 返回 `STILL_EXISTS_ON_DFS` 并记告警，**绝不修改 `bucket_state`** | 守住 R7，零误伤健康桶 |
| | 23 | Server 自身 ParaStor 挂载异常收到缺失桶上报 | `CheckDfsMount` 返回 `kMissing`/`kError` | 返回 `VERIFY_UNAVAILABLE` 并告警，拒绝退役 | 守住 R7，防挂载故障扩散 |
| | 24 | 物理桶文件确被误删（含 `ACTIVE` / `SEALING` / `SEALED` 桶） | Server 挂载健康 + `stat == ENOENT` | 原子置 `RETIRING`（立即阻断新读写并围栏原 Owner Lane 切桶），绝不碰 `CREATING`/`PRECREATED` | 坏桶快速收敛隔离并交 GC 清理 |
| | 25 | 4,000 Client 同时命中同一缺失桶引发上报风暴 | Client 30s 冷却 + 有界队列；Server 10s 去重 + 低优池 | 绝大多数重复上报在本地/入口被折叠丢弃 | 零风暴冲击 ParaStor 与 DB |
| **DFS 数据面（复用层）** | 26 | `O_DIRECT` 读遇 `EFAULT`（如加速器映射页不兼容）或不支持 | `DirectReadAt` 返回 `FILE_INVALID_BUFFER` / `NOT_SUPPORTED` | 自动回退至 Buffered 句柄重读（复用 `DistributedStorageBackend`） | 兼容异构内存布局 |
| | 27 | `preadv` 返回 `EIO` 或异常短读（返回 0 / 字节不足） | POSIX 读结果校验 | 仅对应 key 返回 `FILE_READ_FAIL`，不影响同批其他健康 key | 守住 R2、R4 |
| | 28 | 读回数据 CRC-32C 校验不匹配（静默损坏/位翻转） | `VerifyObjectChecksum` 失败 | 仅对应 key 返回 `CHECKSUM_MISMATCH` 并记录错误指标，绝不交付脏数据 | 守住 R2、R4 |
| | 29 | ParaStor 慢盘导致 `BatchGet` 超时 | `DfsBatchGetTimeoutMs` / `AcquireInflightReadUntil` | 前台快速返回超时，后台分离线程通过 `shared_ptr<BufferHandle>` 持有暂存 Buffer 至 `preadv` 结束 | 防止释放后内核写入引发 UAF/内存踩踏 |
| | 30 | Client 长期缓存已淘汰桶的打开 fd 导致 DFS 空间延迟释放 | 本地 fd 缓存容量上限（LRU）+ 空闲 TTL 自动关闭 | 定期/按容量关闭冷桶 fd，确保已被 `unlink` 的桶文件及时释放物理块 | 解决无 Master 心跳下的 fd 回收问题 |

---

## 8. 关键配置参数、可观测性与测试验证

### 8.1 推荐默认配置参数

| 模块 | 参数名 | 推荐默认值 | 说明与硬约束 |
| --- | --- | --- | --- |
| 服务端查询 | `max_read_batch_keys` | `4096` | 单次 `BatchGetMeta` / `BatchExist` 允许的最大 key 数 |
| 服务端查询 | `max_db_read_chunk_keys` | `256` | 单次 IndexStore 批查分片大小，大批量自动并发分片 |
| 服务端查询 | `read_db_timeout_ms` | `1000 ms` | 单次读 RPC 的 DB 超时上限（须远低于 FDB 5s 限制，且受 RPC 剩余预算截断） |
| 服务端隔离 | `read_pool_threads` / `read_pool_queue_size` | 按核数配置（如 `32` 线程 / 队列 `2048`） | 与 Write Pool 完全物理隔离 |
| 服务端隔离 | `read_db_concurrency_limit` | 按 DB 节点数配置（如单机 `64`～`128`） | 独立于写路径与后台任务，防止读洪峰压垮 DB |
| 读保护（R5） | `read_protection_window_ms` | `30000 ms` | 返回给 Client 的相对读保护窗口；Client 实际 DFS 读超时受 `min(dfs_batch_get_timeout_ms, remaining_read_protection_window_ms)` 截断；若集群调大 `BatchGet` 超时须同步放大本值与宽限期 |
| 读保护（R5） | `gc_retire_grace_period_ms` | `60000 ms` | GC `RETIRING -> unlink` 延迟删除宽限期，**硬约束**：`>= read_protection_window_ms + clock_skew_grace_ms` |
| 读保护（R5） | `clock_skew_grace_ms` | `3000 ms` | 与写路径共用时钟偏移容错窗 |
| 桶热度写回 | `heat_tracker_shards` | `64` | 内存桶热度分片数，消除 Read Pool 锁竞争 |
| 桶热度写回 | `heat_flush_interval_ms` | `5000 ms` | 各 Server 定期批量写回 `bucket_atime` 周期 |
| 桶热度写回 | `heat_flush_batch_size` | `64`～`128` 桶/事务 | 每次写回小事务包含的最大桶数 |
| 桶热度写回 | `heat_flush_max_retry_cycles` | `3` | 写回失败脏数据最多跨周期保留次数，超龄丢弃防积压 |
| 缺失桶复核 | `client_missing_bucket_cooldown_ms` | `30000 ms` | Client 单桶缺失上报冷却间隔 |
| 缺失桶复核 | `server_missing_bucket_cooldown_ms` | `10000 ms` | Server 单桶缺失复核冷却间隔 |
| Client 路由 | `read_rpc_max_attempts` | `2`（首试 + 最多 1 次故障转移） | `BatchGetMeta` / `BatchExist` 统一上限 |
| Client fd 缓存 | `client_read_fd_cache_max_entries` | `512` | 单 Client 缓存的桶只读 fd 上限（LRU 淘汰） |
| Client fd 缓存 | `client_read_fd_idle_ttl_ms` | `120000 ms` | 超过空闲时长自动关闭只读 fd，确保已 `unlink` 桶释放底层空间 |

### 8.2 核心可观测性指标

指标命名统一使用 `moonindex_*` 前缀，并按 [baseline.md](baseline.md) 要求分开统计元数据 RPC、DB 访问、Client 直连 DFS I/O，以及正常运行与故障切换时段：

- **读 RPC 与路由**：`moonindex_read_rpc_latency_us{method=get_meta|exist, phase=normal|failover}`（正常时均值 ≤ 20 ms，记录 P95，重点检查 P99 和 P99.9）、`moonindex_read_rpc_total{method, status}`、`moonindex_read_rpc_failover_total{reason}`、`moonindex_read_pool_queue_depth`。
- **IndexStore 读访问**：`moonindex_read_db_latency_us{stage=obj_batch|bucket_state_batch}`、`moonindex_read_db_chunks_per_req`、`moonindex_read_keys_total{method, outcome=hit|not_found}`。
- **桶热度写回**：`moonindex_heat_flush_latency_us`、`moonindex_heat_flush_buckets_total{outcome=updated|skipped_newer|skipped_retired|failed}`、`moonindex_heat_dirty_buckets_gauge`、`moonindex_heat_dropped_buckets_total`。
- **缺失桶复核与 Client 数据面**：`moonindex_missing_bucket_reports_total{result}`、`moonindex_client_read_lease_expired_before_io_total`、`moonindex_client_read_fd_cache_size`（其余 DFS 读带宽、IOPS、合并 run 数与 CRC 错误复用现有 `dfs_metric`）。

### 8.3 故障注入与测试验证矩阵

在编码阶段需结合 Failpoint 覆盖以下必测项：

1. **未发布与已退役隔离（R1）**：并发执行 `BeginBatchPut`（不 Commit）与 `BatchGet`/`BatchExist`，验证 0% 命中；将桶状态改为 `RETIRING` 后立即查询，验证下一次读即 100% 返回 `NOT_FOUND`。
2. **纯时间窗口读保护与并发 GC（R3、R5）**：在 `BatchGetMeta` 返回后触发 GC 将冷桶置 `RETIRING` 并在宽限期内持续读取，验证 100% 读成功；注入超过宽限期的慢读，验证要么被读前 `steady_clock` 预检拦截，要么遇 `ENOENT` 安全失败，绝不返回脏数据。
3. **元数据 RPC 故障转移 1 次**：向选中的 Server 1 注入连接断开、`DRAINING`、`SERVER_BUSY` 或 DB 读超时，验证 Client 自动切换至健康 Server 2 重试 1 次成功；两台均注入故障时验证最多尝试 2 次即快速失败，无重试风暴。
4. **大批量分片读与部分 DB 失败**：发送 2,000 key（含 200 个批内重复 key）的 `BatchGet`/`BatchExist`，验证去重、分片并发查询及结果原序一致；对第 3 个 DB 分片注入超时，验证整次 RPC 返回 `RETRYABLE_ERROR` 并成功故障转移。
5. **同桶多 Server 并发热度写回与防复活（R6）**：Server A 和 B 的 Get 分别在
   `10:01` 和 `10:00` 命中桶 `B7`。B 的 Exist 在 `10:03` 命中同桶。
   先写回 A，再写回 B，验证 `bucket_atime:B7` 仍为 `10:01`。
   GC 删除桶 `B2` 后触发延迟写回，验证不会重建 `bucket_atime:B2`。
6. **缺失桶误报与真实丢失复核（R7）**：模拟单 Client 返回 `ENOENT` 但 Server 挂载健康且文件存在，验证返回 `STILL_EXISTS_ON_DFS`、桶保持可读；模拟 Server 自身挂载不健康，验证拒绝退役；真实删除某 `ACTIVE` 桶文件后触发上报，验证 Server 复核将其置 `RETIRING` 且原 Owner Lane 自动弃用并切入新桶。
7. **CRC-32C 静默损坏拦截（R2、R4）**：篡改桶文件中 1 个对象的 1 字节，验证 `BatchGet` 中该对象返回 `CHECKSUM_MISMATCH`，同批其余健康对象正常返回 `OK`。
8. **Client 对外接口与 fd 回收验证**：通过现有 `Client::BatchQuery` / `BatchGet` / `BatchIsExist` 回归套验证零 API 破坏；模拟冷桶被 GC `unlink` 后验证 Client 空闲 fd 按 `client_read_fd_idle_ttl_ms` / LRU 自动关闭释放空间。
9. **20 ms 读延迟基线压测**：在模拟 4,000 Client 并发混合读写回填负载下，验证正常运行时读 RPC 算术平均延迟 ≤ 20 ms，重点检查写队列打满或热度写回抖动时的 P99 和 P99.9。
   按 RPC 方法分别报告均值、P99、P99.9、样本量和超时率，
   切主、Server 故障及恢复时段单独统计。
