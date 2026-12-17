# MoonIndex 写入路径详细设计

本文是 [MoonIndex 整体架构设计](architecture.md) 的写入子系统详细设计，以
[设计基线](baseline.md)、[服务发现与请求路由](routing.md)、[数据库表与事务设计](index-store.md)
和 [淘汰与 GC 详细设计](eviction.md) 为前置约束，覆盖从 Mooncake Client 发起 `BatchPut`、
MoonIndex Server 批量占位、Client 异步写 DFS（ParaStor）到无状态 `CommitBatchPut`（逐项 COMMIT 或 ABORT）的端到端流程、
并发控制与全量异常恢复协议。

## 1. 设计范围与系统边界

### 1.1 覆盖范围

本文聚焦 MoonIndex 自身端到端写入链路：

- **Mooncake Client（MoonIndex Write Client）**：复用本地 `ServerRouter` 均匀随机选路（30 秒周期轮询 etcd）、
  发起 `BeginBatchPut`（不传 `batch_id`）、统一 Buffer 暂存、按代际和本地桶号缓存写 fd 并后台合并写 DFS、
  跨客户端可见性保障、CRC-32C 校验计算、无状态 `CommitBatchPut`（`COMMIT` 发布 / `ABORT` 条件删除 `PENDING`）与优雅退出排空。
- **MoonIndex Server（写入侧）**：`RpcDispatcher` 准入与队列隔离、Write Pool 与
  Allocation Lane 串行分配，Server 进程内的 IndexStore 按事务预算和桶边界切分并串行执行，
  单机共享预创建桶池（不入库）管理、DB 超时熔断、无状态 `CommitBatchPut` 处理以及切桶即时封存（固化 `allocated_bytes`）。
- **IndexStore 与 IndexStoreAdapter（TiKV TxnKV / FDB）**：严格操作 `ObjectIndex`、`BucketMember`、`BucketState` 三张逻辑表，由适配层负责物理前缀/Subspace 映射、TiKV 桶状态事务锁定与冲突转换（详见 [index-store.md](index-store.md)）。
- **DFS（ParaStor）与 etcd**：本地排他预建桶文件与对齐写盘、基于 `(server_id, server_epoch)` 与
  `STARTING` / `READY` / `DRAINING` 的服务注册及存活围栏。

### 1.2 与现有 Mooncake Client 的衔接边界

MoonIndex 写入客户端保持与现有 `mooncake-store` Client 对外接口兼容，复用已验证的数据面基础能力，并与 L3 内存缓存严格解耦：

1. **统一 Buffer 复用**：复用 `ClientBufferAllocator`（`DfsBufferUsageKind::kWrite`）执行 4 KiB 及以上对齐的暂存分配与用量统计，支持 GPU/加速器 D2H 与 Host `memcpy` 拷贝。
2. **桶内数据布局与直写复用**：沿用 `BucketEntryLayout` 的 `[value bytes][zero padding]` 对齐布局，不写 key 头；默认通过 `PosixFsAdapter` 的 `O_DIRECT` + `pwritev`（及已有区间合并能力）直写共享桶文件。
3. **文件定位**。Begin 返回的 `file_path` 只含创建桶的 `server_epoch`
   UUID 文本，`shard_idx` 只含本地 `bucket_id`。Client 同时核对
   这两个字段来复用 FD、合并 I/O 和比较副本。文件名在打开时生成，
   详见 [index-store.md](index-store.md) §2。
4. **L3 内存双写解耦**：当推理引擎（如 SGLang）同时启用 L3 内存缓存与 MoonIndex L4 时，MoonIndex 写入运行在独立异步通道上。MoonIndex 分配拒绝、截断、Buffer 分配失败或后台写盘超时**均不得阻塞或回滚 L3 内存副本发布**，也不得长时间占用推理引擎源显存/内存。

---

## 2. 核心语义与安全不变量

MoonIndex 作为允许丢失重算的共享 KV Cache，以“绝不返回脏数据、绝不阻塞推理前台、异常可自愈收敛”为核心原则。写入路径的所有协议与异常处理必须同时满足以下 **8 条安全不变量**：

| 编号 | 不变量 | 含义与保障手段 |
| --- | --- | --- |
| **I1** | 绝不暴露未发布或未落盘数据 | `ObjectIndex` 处于 `PENDING` 时读路径严格不命中；仅当 DFS 写入完成、满足跨客户端可见性（`O_DIRECT` 或 Buffered+`fdatasync`）且 Commit 事务成功后才置为 `COMMITTED`。 |
| **I2** | 文件区间绝不重叠写串 | 同一桶内任意对齐区间 `[offset, offset + aligned_size)` 至多分配给一个子批。单 Lane 内存 `mem_tail` 严格单调递增，Begin 事务结果未知时 `mem_tail` **绝不回退**；Server 重启/宕机使用新 UUID 换新桶，彻底避免物理区间重叠。 |
| **I3** | 单个 key 绝不跨桶 | 每个对象完整落入单个桶内；`aligned_size > bucket_capacity` 或单 key 触发后端单记录上限的对象直接拒绝，不切分跨桶或截断 key。 |
| **I4** | 占位与排重 | 保留可读的 COMMITTED 项。有效占位保护 30 秒，满 30 秒可换新位置，不再额外等待时钟偏差。 |
| **I5** | 分配期前缀连续性 | 服务端在单 Lane 内按输入顺序分配，IndexStore 按事务预算切分；去重跳过不破坏前缀连续；一旦遇到真正的分配错误，立即停止后续所有 key 分配（**只能前面成功后面失败，绝不能后面成功前面失败**）。 |
| **I6** | 整批路由，逐项处理 | 同一批只发一次 Begin，汇总写盘结果后至多发一次 Commit。Server 内部串行分事务，发布条件不满足的 key 跳过并按成功处理。 |
| **I7** | 桶内已分配区间永不复用 | 桶为 Append-Only，尾指针 `mem_tail` 严格单调递增；后续写盘失败、`ABORT` 删除或 30s 占位超时**绝不回退 `mem_tail`、不复用死空间**，残留空间随整桶 GC 回收。 |
| **I8** | 状态与位置校验 | Begin 只向本代际 ACTIVE 桶追加。Commit 仅发布在 ACTIVE 或 SEALED 桶上、位置和长度匹配且未满 30 秒的 PENDING 项。事务内复核桶状态和正向记录。 |

### 2.1 同 Key 冲突决策表

| `ObjectIndex` 当前状态 | 请求场景 | 处理方式与约束 |
| --- | --- | --- |
| 不存在，或 COMMITTED 的原桶已确认退役（`CLEANING` / 缺失） | 任意合法写入 | 分配新物理位置 `(server_epoch, bucket_id, offset)`，写 `PENDING`（记录 `put_start_time_ms = now_ms`）与 `BucketMember`，返回 `OK` |
| `PENDING` 未满 30 秒 | 并发 Begin | 只判断占位时间，返回 `REPLICA_IS_NOT_READY`，跳过该 key |
| `PENDING` 已满 30 秒 | 新 Begin | 分配新位置，在同一事务中覆盖正向占位并写入对应的反向成员，旧区间不复用 |
| `COMMITTED`（原桶 `ACTIVE` / `SEALED`） | 任意合法写入 | 直接返回 `OBJECT_ALREADY_EXISTS` 跳过写盘（同 key 同内容及长度由上层保证） |
| 占位缺失、已过期、已被覆盖或原桶已退役 | 迟到 Commit | 跳过该项并按成功处理，其他项继续。禁止修改新位置 |

Begin 对仍存在的 PENDING 只判断占位时间。即使原桶已经进入 CLEANING
或已删除，也不提前覆盖占位。若 GC 或 ABORT 已删除正向记录，后续 Begin
按缺失处理。原桶退役后，迟到的 Commit 仍须跳过对应项。

> **补充说明**：Client 收到 `OBJECT_ALREADY_EXISTS` 或 `REPLICA_IS_NOT_READY` 时，视作不打断前缀的去重跳过，仅对返回 `OK`（已获分配）的项执行统一 Buffer 拷贝与 DFS 写盘。

---

## 3. 数据模型衔接与跨模块契约

写入路径严格使用 [index-store.md](index-store.md) 定义的 **3 张逻辑表**（经 `IndexStoreAdapter` 接入 TiKV TxnKV 或 FDB），无独立预留表、无全局桶号发号器、无全局容量快照键：

### 3.1 三张逻辑表在写路径中的职责

| 逻辑表 | Key | 写路径写入内容 | 写路径并发约束 |
| --- | --- | --- | --- |
| `ObjectIndex` | 完整 `ObjectKey` | Begin 写 `PENDING`（45 B：`state`, `server_epoch`, `bucket_id`, `offset`, `object_size`, `put_start_time_ms`）；Commit 改为 `COMMITTED`（41 B：CRC-32C 替换 `put_start_time_ms`）；`CommitBatchPut(ABORT)` 条件删除匹配的 `PENDING`（数据库无 `ABORTED` 状态） | 同 key 并发 Begin 须先读后写，冲突方明确回滚后重读重规划 |
| `BucketMember` | `server_epoch` (16 B)、`bucket_id` (4 B)、完整 `ObjectKey` | Begin 为本子批实际新分配/覆盖的每个 key 写入 1 行空值（Value = `0 B`）；`CommitBatchPut` **均不读写此表** | 不同 key 写不同行，同桶超时重写同一 key 自动覆盖去重；跳过项不写入 |
| `BucketState` | `server_epoch` (16 B)、`bucket_id` (4 B) | 新桶激活写 `ACTIVE`（`last_access_ms = state_changed_ms = now_ms`，`allocated_bytes = 0`）；切桶/优雅下线直接置 `SEALED`（更新 `state_changed_ms = now_ms`，固化 `allocated_bytes = mem_tail`） | 常规同桶 Begin/Commit 不改写此行；**TiKV（Snapshot Isolation）须在事务内锁定复核 `BucketState`** 防止与 GC `SEALED -> CLEANING` 产生写偏序 |

### 3.2 代际、本地桶号与预创建桶

- **身份**：本机启动生成 UUID v4，按[注册流程](routing.md) §2.2 将地址和
  UUID 原子注册。`server_epoch` 为注册成功的 UUID。`bucket_id` 由 Lane 和
  预建线程共享原子计数器，范围 `1..INT32_MAX`，耗尽停止取号。两字段独立编码。
- **文件**：单目录下使用 `bucket_{server_epoch}_{bucket_id:06d}.data`。
  例如 `bucket_550e8400-e29b-41d4-a716-446655440000_000001.data`。
  排他预建，激活前不写 `BucketState`，同名冲突处理见 §6.2。
- **单桶与单记录限制**：`bucket_capacity` 与 `alignment` 全群固定；因 `BucketMember` 为逐 key 空值（`0 B`），不再受后端单 Value 100,000 B 上限约束，子批受桶边界、256 对象上限、256 KiB 事务预算及后端单 Key 上限（如 FDB 单物理 Key ≤ 10,000 B，含前缀及 20 B 桶标识开销）约束，预计超限前先拆子批，单对象仍超限返回 `INVALID_PARAMS`。

### 3.3 跨模块数据契约（供读路径与 GC 对齐）

1. **对读路径的契约（对齐 [read-path.md](read-path.md)）**：
   - `Get` / `Exist` 仅当 `ObjectIndex.state == COMMITTED` 且 `BucketState.state ∈ {ACTIVE, SEALED}` 时返回命中；`PENDING` 与 `CLEANING`/缺失桶一律返回未命中。
   - **仅成功的 `Get` 命中更新桶热度，`Exist` 不更新**；热度写回不得修改 `BucketState.state_changed_ms`。
   - `Get` 返回 `file_path`（UUID 文本）、`shard_idx`（本地桶号）、偏移、长度、`crc32c` 与读保护信息。
2. **对 GC 路径的契约（对齐 [eviction.md](eviction.md)）**：
   - 切桶或优雅下线置 `SEALED` 时必须固化 `BucketState.allocated_bytes = mem_tail`（供低利用率优先淘汰使用）；
   - 低利用率与常规高水位 LRU 淘汰仅从已过 **30 秒 + 时钟偏差保护**（`now_ms - state_changed_ms >= 30000 + clock_skew_grace_ms`）的 `SEALED` 桶中选取，绝不淘汰 `ACTIVE` 桶；
   - 桶进入 `CLEANING` 后禁止新分配，跳过对应的迟到发布项；GC Leader 立即分发给全集群可用 `READY` Server 并行回收：**立刻按 `BucketMember` 分批 CAS 删除代际和桶号均匹配的 `ObjectIndex`（含过期 `PENDING`）及 `BucketMember`，同时延迟等满 30s 读保护宽限期后再 `unlink` 桶文件，两者均完成且确认成员清空后删除 `BucketState`**。

---

## 4. RPC 协议与状态机

### 4.1 选路与不重试策略总览

对齐 [routing.md](routing.md) §1.2、§3.2–§3.4：

| RPC 方法 | 调用时机 | 路由方式（`ServerRouter`，30s 轮询 etcd） | 客户端故障处理策略 |
| --- | --- | --- | --- |
| `BeginBatchPut` | 前台热路径（源显存/内存仍被占用） | 不传 `batch_id`，在本地 `READY` 候选中整批随机选路 | **绝不重试**（固定单次尝试；无论超时、连接失败、过载或非 `READY` 立即失败返回，避免久占推理引擎内存/显存；连接故障或非 `READY` 触发本地临时排除供后续请求规避） |
| `CommitBatchPut` | 汇总原批次中所有已分配项的写盘结果后 | 独立随机选路一次，同一次请求可跨桶 | 业务跳过按成功处理。RPC 超时或数据库结果未知时不重发，不补发 ABORT |

### 4.2 RPC 接口定义

所有状态码与错误码统一复用现有代码库 `mooncake::ErrorCode`（见 `mooncake-store/include/types.h`）与 `BucketEntryState`（`PENDING` / `COMMITTED`）。

#### 4.2.1 `BeginBatchPut`（批量占位）

```cpp
struct BeginBatchPutItem {
    std::string key;
    uint64_t value_size;       // 原始对象字节数，必须 > 0
};

struct BeginBatchPutRequest {
    std::string client_id;
    std::vector<BeginBatchPutItem> items;
    uint32_t rpc_timeout_ms;   // 前台剩余超时预算，约束服务端等待
};

// key_status 直接使用 mooncake::ErrorCode：
//   OK                            : 已分配位置并写入 PENDING，Client 需写 DFS 并 Commit
//   OBJECT_ALREADY_EXISTS         : 已发布（COMMITTED）且原桶可读，跳过写盘
//   REPLICA_IS_NOT_READY          : 已有未过 30s 的 PENDING（含批内重复），跳过写盘
//   NO_AVAILABLE_HANDLE           : DFS ENOSPC / 本地 bucket_id 耗尽 / 预建桶池耗尽超时（前缀截断）
//   INVALID_PARAMS                : 空 key、0 字节、单对象超桶容量或超后端单记录上限（前缀截断）
//   DFS_NETWORK_TIMEOUT           : IndexStore 事务超时或已熔断（前缀截断）
//   UNAVAILABLE_IN_CURRENT_STATUS : Write Pool 队列满 / Server 非 READY / 租约失活，或前缀级联截断

struct AllocatedItemGrant {
    uint32_t input_index;       // 原请求下标
    std::string file_path;      // 创建桶的 UUID 规范文本
    int32_t shard_idx;          // 本地桶号
    uint64_t offset;
    uint64_t object_size;
    uint64_t aligned_size;
    uint64_t put_start_time_ms; // Unix 毫秒时间戳
};

struct BeginBatchPutResponse {
    ErrorCode status;
    uint64_t alignment;
    std::vector<ErrorCode> key_status;  // 与输入一一对应
    std::vector<AllocatedItemGrant> grants;  // 仅含获得位置的项
};
```

#### 4.2.2 `CommitBatchPut`（无状态批量发布 / 条件删除 `PENDING`）

```cpp
enum class CommitAction : uint8_t {
    COMMIT = 0,
    ABORT = 1
};

struct CommitItem {
    std::string key;
    ServerEpoch server_epoch; // 原副本 file_path 解析为 16 字节 UUID
    uint32_t bucket_id;       // 原副本 shard_idx
    uint64_t offset;
    uint64_t object_size;
    CommitAction action;      // 本项写盘结果
    uint32_t crc32c;          // 仅 COMMIT 使用
};

struct CommitBatchPutRequest {
    std::vector<CommitItem> items;  // 可包含多个桶
};

struct RetiredBucket {
    ServerEpoch server_epoch;
    uint32_t bucket_id;
};

struct CommitBatchPutResponse {
    ErrorCode status;
    std::vector<RetiredBucket> retired_buckets; // 供清理本地写 fd
};
```

### 4.3 对象索引状态机（`ObjectIndex`）

> 图中占位覆盖时间以正文为准。满 30 秒即可覆盖，时钟偏差仅用于
> GC 封桶与读保护。Commit 跳过的项不发生状态转换。

```mermaid
stateDiagram-v2
    state "ObjectIndex" as ObjState {
        [*] --> PENDING : "Begin 事务写入（记录 put_start_time_ms，30s 有效，同时写 BucketMember）"
        PENDING --> COMMITTED : "30s 内同位置 CommitBatchPut(COMMIT) 成功（CRC 替换 put_start_time_ms，可读）"
        PENDING --> [*] : "CommitBatchPut(ABORT) 按 (server_epoch, bucket_id, offset) 条件删除（无 ABORTED 状态）"
        PENDING --> PENDING : "超过 30s + 时钟偏差后被新 Begin 分配新位置惰性覆盖"
        PENDING --> [*] : "GC 清理 CLEANING 桶时按 BucketMember CAS 删除"
        COMMITTED --> PENDING : "原桶已确认退役后被新 Begin 覆盖"
        COMMITTED --> [*] : "GC 清理 CLEANING 桶时按 BucketMember CAS 删除"
    }
```

---

## 5. 端到端正常写入路径

> 下图保留原时序示意。实际 RPC 边界以 §4.2 和 §5.5 为准。SubBatch
> 只存在于 Server 的数据库访问层。Client 可并行执行文件 I/O，
> 所有写盘结果汇总后整批发送一次 Commit，不能按事务或桶单独选路。

```mermaid
sequenceDiagram
    autonumber
    participant Engine as 推理引擎（SGLang）
    participant Client as Mooncake Client
    participant S1 as MoonIndex Server A（Begin）
    participant S2 as 随机选中的 Server B（Commit）
    participant DB as IndexStoreAdapter -> TiKV / FDB
    participant DFS as DFS（ParaStor 桶文件）

    Engine->>Client: BatchPut(keys, slices, timeout)
    Note over Client: 从 ServerRouter 均匀随机选 Server A；不传 batch_id，不做前置准入，整批直发不拆批
    Client->>S1: BeginBatchPut(items)

    rect rgb(235, 248, 242)
        Note over S1: 入口、Lane 出队、每次事务和新桶激活前检查本地租约
        Note over S1,DB: 单 Lane 串行分配，按事务上限与桶边界切分子批
        S1->>DB: Begin Tx(SubBatch 0): 锁定复核 BucketState(ACTIVE)，写 ObjectIndex(PENDING, put_start_time_ms) + 逐 key BucketMember(server_epoch, bucket_id, key) = ""
        DB-->>S1: Tx 0 Committed
        opt 跨桶切换（从单机共享预建池取新桶，预建桶未入库）
            S1->>DB: Begin Tx(SubBatch 1): 旧桶 ACTIVE->SEALED(固化 mem_tail)，新桶写 ACTIVE，写 ObjectIndex(PENDING) + 逐 key BucketMember
            DB-->>S1: Tx 1 Committed
        end
    end

    Note over S1: 发放前复核租约，失效时不返回位置并退出
    S1-->>Client: BeginBatchPutResponse（副本信息含 UUID 文本与桶号）

    rect rgb(237, 245, 255)
        Note over Client: 仅对 OK（已分配）项按子批前缀顺序分配统一 Buffer（短超时）并拷贝 D2H/memcpy，入后台写队列
        Client-->>Engine: 返回「已接收」（调用方可复用源显存/内存）
    end

    par 每个 SubBatch 作为独立异步写单元并行执行
        Note over Client: 检查 deadline（< 30s），合并同桶相邻对齐区间，在暂存 Host Buffer 上计算每对象 CRC-32C
        Client->>DFS: 按代际和桶号生成文件名，打开文件（严禁 O_CREAT）执行 O_DIRECT pwritev（或 Buffered + fdatasync）
        DFS-->>Client: 全部区间写盘完成
        Note over Client: 立即释放统一 Buffer（不等待网络 Commit）
        Client->>S2: 无状态 CommitBatchPut(COMMIT, server_epoch, bucket_id, items_with_crc)
        S2->>DB: Commit Tx: 锁定复核 BucketState(ACTIVE/SEALED)，批读 ObjectIndex 核对 30s 内 PENDING；更新为 COMMITTED
        DB-->>S2: Tx Committed
        S2-->>Client: CommitBatchPutResponse(OK)
    end
    Note over DB,DFS: 发布事务成功后，其他 Client 立即可命中读取并校验 CRC-32C
```

### 5.1 阶段一：Client 发起 Begin

1. **轻量参数检查**：校验 Client 未关闭、请求非空、每个对象 `value_size > 0`；**不做前置统一 Buffer 准入拦截**，避免 `OBJECT_ALREADY_EXISTS` / `REPLICA_IS_NOT_READY` 对象白占 Buffer 与 D2H 带宽。
2. **均匀随机选路与直发**：Client 不拆批，**不生成/传递 `batch_id`**，经 `ServerRouter` 在本地 `READY` 候选中整批随机选路（候选为空立即返回 `DFS_SERVICE_UNAVAILABLE`）发送 `BeginBatchPut`。
3. **绝不重试**：`BeginBatchPut` 遇到连接失败、Server 故障、非 `READY` 或超时**立即返回失败，绝不重试**，严守前台延迟与显存周转。

### 5.2 阶段二：Lane 规划空间，IndexStore 串行执行 Begin 事务

1. **派发与准入**：`RpcDispatcher` 仅允许注册租约有效的 `READY` 实例接收
   新请求。队列满或非 READY 返回 `UNAVAILABLE_IN_CURRENT_STATUS`。
   Lane 出队时检查本地租约和 DB 熔断器。每次事务（含冲突重试）、等待预建桶返回、
   激活新桶及发放位置前均检查本地安全截止点。失效按 §7.2 退出。
2. **去重与事务规划**。同一批只进入一条 Lane。事务切分由 Server 内的
   IndexStore 执行，不向 Client 暴露事务边界。
   - Lane 先去重，批内重复项标记为 `REPLICA_IS_NOT_READY`。批查
     `ObjectIndex` 后，仅对 COMMITTED 项按 UUID 和桶号去重并批查原桶状态。
     PENDING 项按 §2.1 判断，无需为其读取原桶状态。实际分配前仍须在
     事务内确认目标桶为本代际持有的 ACTIVE 桶。
   - 全部跳过时不推进 `mem_tail`，不写反向表，返回 OK 与空 `grants`。
   - 按输入顺序结合 Lane 内存 `mem_tail` 规划连续对齐区间：校验 `aligned_size <= bucket_capacity` 与单 key 编码未超后端单 Key 上限；满足以下任一条件时，IndexStore 先提交当前非空事务：
     1. 再加入下一个对象会超过 `256` 个对象或 `256 KiB` 事务预算（因 `BucketMember` 为逐 key 空值，不再受单 Value 100 KB 限制）；
     2. 当前激活桶剩余空间 `bucket_capacity - cur_offset < aligned_size`（即将切桶）；
     3. 到达输入末尾。
3. **每笔 Begin 事务的操作**：
   - **桶状态校验与切桶**：
     - 常规写入：事务内读取并锁定复核 `BucketState(server_epoch, bucket_id)`（TiKV 防 SI 写偏序），要求 `state == ACTIVE` 且 `server_epoch == self.epoch`；
     - 切入新桶时确认本代际有效且该桶由本 Lane 从预建池独占取出。
       `BucketState` 缺失才插入 ACTIVE，两个时间字段取当前时间，
       `allocated_bytes = 0`。仅在 §7.1 所述本 Lane 同一次切桶结果未知时可继续
       使用已激活的目标桶。其他首次激活若撞到历史记录，保留原记录并停止进程。
     - 同步封存旧桶：若 `BucketState(server_epoch, old_bucket_id).state == ACTIVE`，在同一事务内置为 `SEALED`，写入 `state_changed_ms = now_ms` 并**固化 `allocated_bytes = old_bucket.mem_tail`**（供低利用率优先淘汰使用；若切桶事务超时不确定，将旧桶的代际和桶号加入本地轻量 `pending_seal_buckets` 后台补置 `SEALED`）。
   - **写入正反向索引**：事务内复核本子批各 `ObjectIndex`（若并发被抢占则冲突回滚后重读重规划，≤ 2 次），统一记录 `put_start_time_ms = now_ms`，为本次实际新增/覆盖的每个 key 写入 `ObjectIndex(PENDING)` 与逐 key 空值 `BucketMember(server_epoch, bucket_id, object_key) = ""`。
   - 每次事务明确成功后推进 `mem_tail = planned_tail`，重置连续超时计数。
     按原下标将位置追加到同一个 `grants` 数组，继续处理剩余 key。
     发生截断时保留已确认的前缀。整批结束后统一复核租约并返回。
4. **共享预创建桶池切桶**：稳态下从单机共享预建池（目标 `2 × num_lanes`，默认 4 个）零等待弹出新桶并异步补桶；极端耗尽时的有界等待与前缀截断见 §6.2。

### 5.3 阶段三：Client 暂存统一 Buffer 与前台返回

1. Client 按 `input_index` 将 `grants` 对应到源数据，只暂存已分配项。
   无分配时直接结束，不发 Commit。申请对齐 Buffer 时，等待上限取
   `dfs_write_arena_wait_ms` 和前台剩余预算的较小值。
2. 按输入顺序执行 D2H 或 Host 拷贝，填零对齐部分。遇到暂存失败则停止
   后续暂存，保留已完成的前缀。将本次 BatchPut 作为一个后台任务入队，
   成功入队后返回各项接收结果，调用方可复用源缓冲区。
3. 未暂存成功或无法入队的项记录为放弃。已分配项的最终结果统一汇总，
   不在暂存失败时单独发 RPC。无法安排后台处理时让占位按 30 秒规则过期。

### 5.4 阶段四：Client 后台合并写 DFS 与可见性保障

一个 `AsyncBatchWriteTask` 维护原请求中每个已分配项的写盘结果。
按桶合并文件 I/O 只影响读写文件的方式，不产生额外的 Commit 请求。

1. **写盘预算**。从 Client 发起 Begin 前记录的本地单调时间开始计时，
   包含 RPC、暂存和排队耗时。默认 25 秒后停止启动新 I/O，未完成项标记放弃。
   Server 仍按数据库中的占位时间独立判断 30 秒期限。
2. **后台计算 CRC-32C**：在暂存 Host Buffer 上逐对象计算 `crc32c`（仅覆盖 `object_size` 有效字节，不含 padding）。
3. **按代际和桶号打开或复用写 fd**：
   - 从 `file_path` 解析代际，从 `shard_idx` 取得本地桶号。仅当两者都相同时
     才复用写 fd。冷打开时按 §3.2 构造文件名。配置 **LRU 容量上限与空闲 TTL 自动关闭**，避免长期持有已被 GC `unlink` 的文件；
   - 冷打开**严禁携带 `O_CREAT`**，默认使用 `O_RDWR | O_DIRECT | O_CLOEXEC`（并按需应用 ParaStor 写上下文 ioctl）；显式关闭 `direct_write_enabled` 时使用 Buffered fd。
4. **相邻区间合并、`pwritev` 与可见性落盘**：
   - 按 `offset` 递增合并相邻对齐区间为连续写段（`run`），遵守 `IOV_MAX = 1024` 上限，循环处理 `EINTR` 与合法短写；
   - 只有完整写入且满足跨客户端可见性的对象才能标记 COMMIT。写入报错、
     异常短写或可见性无法确认的项标记 ABORT。无法区分受影响范围时，
     放弃整个相关写段，其他确认成功的对象仍可提交。
   - Buffered 模式对写入的文件执行 `fdatasync`。失败时放弃依赖此次刷盘的项。
5. **汇总与释放**。每个对象只确定一次结果。超期的 I/O 迟到完成时不得再发布。
   Buffer 必须保留到对应 I/O 实际结束，无需等待 Commit 应答。

### 5.5 阶段五：整批 Commit，Server 串行执行事务

1. Client 汇总所有已分配对象，写入成功项标记 COMMIT，放弃项标记 ABORT。
   为整个请求独立随机选路一次，发送一个 `CommitBatchPut`。单批跨桶、
   超过单事务预算或部分写盘失败均不增加 RPC 次数。
2. 接收 Server 的 Write Pool 将完整列表交给 IndexStore。IndexStore 按桶边界、
   对象数和字节预算依次切分并串行提交数据库事务。每笔事务重新读取并复核
   本次涉及的桶和正向记录，不能沿用上一笔的校验结果。不访问反向索引。
3. 按[数据库设计 §4.2](index-store.md) 逐项处理。条件匹配才发布或删除，
   未匹配的记录保持原样，继续处理其他项。即使全跳过也返回 `OK`。
   Client 按返回的退役桶列表清理对应写 fd，不因跳过而重试。
4. 数据库访问失败或事务结果未知时停止后续事务，返回系统错误。此前已提交的
   事务保持生效。Client 不重发，不重新分配，不用 ABORT 撤销结果未知的请求。

例如 400 个已分配对象分布在两个桶，每桶 200 个且均未超过字节预算。
Client 共发送一次 Begin 和一次 Commit。两个 Server 可以不同，各自
在本进程内串行执行两笔数据库事务。若第一个桶中有一个 key 已过期，
其余 399 项均满足发布条件，则发布 399 项，跳过 1 项，Commit 返回 OK。

---

## 6. 并发控制、资源隔离与预创建桶池

### 6.1 MoonIndex Server 写路径并发模型

```mermaid
flowchart LR
    RPC["RpcDispatcher / RPC I/O 线程（检查注册租约与准入，按方法分发）"] --> Q_R1["Lane 1 有界队列"]
    RPC --> Q_R2["Lane 2 有界队列"]
    RPC --> Q_CA["Commit / Abort 专属有界队列"]

    Q_R1 --> L1["Allocation Lane 1（内存 mem_tail + 激活桶 1）"]
    Q_R2 --> L2["Allocation Lane 2（内存 mem_tail + 激活桶 2）"]
    Q_CA --> CAW["无状态 Commit / Abort 工作池"]

    POOL["单机共享预建桶池（不入库，目标 2×N = 4）"] -.切桶弹出.-> L1
    POOL -.切桶弹出.-> L2
    BG_CREATE["后台补桶线程（排他创建，并发=2，带退避）"] --> POOL

    L1 -.切桶超时兜底.-> SEALER["轻量封存补写（仅 ACTIVE -> SEALED 固化 mem_tail）"]
    L2 -.切桶超时兜底.-> SEALER

    L1 --> DB_R["DB Begin 并发配额"]
    L2 --> DB_R
    CAW --> DB_C["DB Commit / Abort 独立保底配额"]
    SEALER --> DB_C
```

关键隔离规则：
1. **Commit/Abort 独立保底配额**：保留独立线程池、有界队列与 DB 并发额度，防止 Begin 洪峰挤压整批提交。
2. **有界队列快速拒绝**：Lane 队列满或等待已耗尽 RPC 剩余预算时立即返回 `UNAVAILABLE_IN_CURRENT_STATUS`。
3. **无全局写入硬上限快照**：不维护全局容量/桶数硬拒写快照键；当 ParaStor 物理空间不足触发 `ENOSPC` 时，预建池与写盘自动失败并退避告警，配合 GC 高水位淘汰与清理积压监控收敛。

### 6.2 单机共享预创建桶池（不入库）与耗尽降级

复用现有 `ImmutableBucketAllocator` 的后台预创建桶池机制并扩展为单机多 Lane 共享：

1. **本地排他预建（不入库）**：
   - 目标预建数 `ready_bucket_target = 2 × num_lanes`（默认 `4` 个），并发度 `2`；
   - 原子递增本机 `bucket_id`（上限 `INT32_MAX`），拼接 `bucket_{server_epoch}_{bucket_id:06d}.data`，以 `O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC` + `ftruncate(bucket_capacity)` 排他创建文件后入共享池并 `notify_all()`；**激活前不写 `BucketState`**；
   - 建桶前及放入预建池前检查本地租约。租约失效时停止补桶并退出。
   - `O_EXCL` 返回 `EEXIST` 表示路径冲突，原文件保持不动。即使注册时
     查重通过，也必须停止使用该 UUID 并退出，由外部管理器拉起新进程。
   - 其他创建失败进入指数退避并递增 `bucket_creation_failure_sequence_`。
     仅在租约有效、确认文件由本次调用新建且尚未交付时才删除半成品。
2. **极端耗尽降级**：
   - 切桶发现共享池为空时，若处于失败退避期且无在途建桶，**立即返回错误**；否则唤醒补桶并在 `bucket_pool_cv_.wait_until(deadline)` 上做有界等待（上限 `min(bucket_rollover_wait_ms, remaining_rpc_budget)`，默认 `200 ms`）；
   - 等待后仍无可用桶，执行**前缀截断**：旧桶已确认的前缀位置正常返回，触发切桶对象及后续所有 key 返回 `NO_AVAILABLE_HANDLE` / `UNAVAILABLE_IN_CURRENT_STATUS`。

---

## 7. 异常失败场景与恢复设计

### 7.1 Begin 事务结果未知（`COMMIT_RESULT_UNKNOWN`）防写串机制

```mermaid
flowchart TD
    START["Lane 规划子批区间 [mem_tail, planned_tail)"] --> TX["发起 Begin 事务（锁定复核 BucketState + 写 ObjectIndex + BucketMember）"]
    TX --> RES{"事务返回结果"}

    RES -->|"明确 COMMIT 成功"| OK["更新 mem_tail = planned_tail、重置连续超时计数，继续下一子批"]

    RES -->|"明确回滚 / OCC 冲突"| CONFLICT{"热点 key 冲突且未超重试上限？"}
    CONFLICT -->|"是"| RETRY["mem_tail 不变：重读 ObjectIndex 去重后重规划重试（最多 2 次）"]
    CONFLICT -->|"否"| TRUNC_DEF["mem_tail 不变：前缀截断，后续 key 返回失败"]

    RES -->|"结果未知 / 超时"| UNK["mem_tail = planned_tail（绝不回退），不发放位置，连续超时++，前缀截断返回 DFS_NETWORK_TIMEOUT"]

    UNK --> CB{"连续超时达到熔断阈值？"}
    CB -->|"是"| OPEN["写熔断器 OPEN：冷却期内直接拒写，防止空洞耗尽桶空间"]
    CB -->|"否"| DONE["不确定区间留作桶内空洞，潜在占位按 30s 规则与整桶 GC 回收"]
```

1. **区间绝不重叠（I2）**：无论超时子批 `A` 是否落库，Lane 的 `mem_tail` 已跳过 `[old_tail, A.planned_tail)` 且不向 Client 发放位置；后续子批 `B` 使用不相交区间。若 `A` 实际落库，其 `PENDING` 占位在 30s 后可被新写分配新位置惰性覆盖，并随 `BucketMember` 由整桶 GC 清理。
2. **切桶瞬间超时收敛**：若 `A` 是触发 `B1 -> B2` 切桶的首笔事务，Lane 保持 `active_bucket = B2`、`B2.mem_tail = A.planned_tail` 并将 `B1` 加入本地轻量 `pending_seal_buckets`；下一子批 `B` 允许 `BucketState(B2)` 缺失或已为 `ACTIVE`；后台轻量补写发现 `B1` 仍为 `ACTIVE` 时补置 `SEALED` 并固化 `B1.mem_tail`。
3. **连续超时熔断**：单 Lane 连续超时达阈值（默认 `3` 次）立即进入 `OPEN` 熔断（冷却 `5s`，不推进 `mem_tail`），防空跳耗尽整桶，冷却后 `HALF_OPEN` 探测自愈。

### 7.2 分配期前缀截断、逐项发布与 Server 生命周期

- **分配期前缀截断（I5）**：规划阶段遇单对象过大或单记录超限，先提交前方已规划前缀子批，出错 key 及后续全部截断；提交阶段遇 DB 超时或切桶无桶，保留已提交的前缀子批，当前及后续子批全部截断，绝不“前败后成”。
- **逐项处理（I6）**：文件 I/O 的失败范围按 §5.4 判定，条件不匹配只影响
  对应 key。所有项在一次 Commit RPC 中处理，业务跳过不触发整批回滚。
- **Server 生命周期**（[路由设计](routing.md) §4.4）：
  - 计划下线时关闭入口，发布 DRAINING，保持续租并排空已接收请求。
    固化 `mem_tail` 并封桶，清理未激活的本机预建文件，校验归属后注销双键。
  - 确认失租、注册归属异常或超过安全截止点时，立即停止准入、分配、建桶、
    激活、补封和 GC。放弃未发出的授权，进程退出，禁止在原进程内重新注册。
    新进程使用新 UUID、新桶池，不恢复旧尾指针。
  - 本地检查与数据库提交之间存在时间窗口。已发出的 Begin 可能在失租后
    落库，甚至激活新桶。已封存的桶拒绝追加，未封存的旧桶由 GC 后续扫描
    处理。未返回的位置不复用，PENDING 按 30 秒规则过期。
  - 已返回的有效预留可由其他实例提交。GC 扫完桶状态后线性一致读取
    `epochs/`，对离线 UUID 的 ACTIVE 桶复核封存。未入库文件按
    [双向对账规则](eviction.md) §7 复核，不能确认旧写已隔离时保留文件。
- **Client 优雅退出**：停止接收新写入，未开始的 I/O 标记放弃。
  仍可汇总时按原批次提交一次。已发出提交的请求不补发 ABORT。
  在途 I/O 结束前保留 Buffer 引用。

### 7.3 全量异常场景汇总矩阵

| 分类 | # | 异常场景 | 检测手段 | 处理与恢复动作 | 最终状态与不变量保障 |
| --- | --- | --- | --- | --- | --- |
| **Client 前台** | 1 | 非法入参（空批、0 字节、单对象 > 桶容量或单 key 超后端上限） | Client / Server 校验 | 拦截或前缀截断返回 `INVALID_PARAMS` | 不分配空间，守住 I3、I5 |
| | 2 | 批内包含重复 key | Server 预去重 | 首次正常分配，后续重复位标记 `REPLICA_IS_NOT_READY` 跳过（不写入 `BucketMember`） | 避免单事务键冲突，守住 I4 |
| | 3 | Buffer 耗尽 | 暂存超时 | 保留已暂存前缀，其余放弃，统一汇总 | 不拆 RPC |
| | 4 | D2H 或拷贝失败 | 拷贝接口报错 | 失败项及未暂存项标记 ABORT | 不发布未写完的数据 |
| | 5 | 无法入队 | 队列满或关闭 | 释放未使用的 Buffer，无法发送时等待占位到期 | 不阻塞前台 |
| | 6 | Client 进程崩溃（`SIGKILL` / OOM） | 无显式通知 | 30s 占位到期后由下次 Put 分配新位置惰性覆盖，或随整桶 GC 通过 `BucketMember` CAS 清理 | 半成品永不可读，守住 I1、I7 |
| **网络与 etcd** | 7 | Client 轮询 etcd 失败或无候选（`candidates.empty()`） | 30s 轮询失败 / 空候选 | 轮询失败保留最近成功快照，结合本地连接状态选路；成功读空表则清空快照；无候选返 `DFS_SERVICE_UNAVAILABLE` | 写请求不等待 etcd |
| | 8 | `BeginBatchPut` 连接失败 / 超时 / 响应丢包 | RPC 错误或超时 | **前台绝不重试**，立即返回失败（连接故障/非 `READY` 触发本地临时排除供后续请求规避）；若服务端已提交，潜在占位按 30s 规则过期回收 | 保护前台延迟，守住 I2、I7 |
| | 9 | Commit 超时、失败或结果未知 | RPC 错误或系统错误 | 不重发、不重新分配、不补发 ABORT | 已提交事务保留 |
| | 10 | 部分或全部项不匹配 | 逐项条件检查 | 跳过并统计，其余项继续，处理完成返回 OK | 无业务重试 |
| | 11 | Client 与原 Begin Server 网络分区 | Commit 独立随机选路 | 可在其他实例提交，若仍选中失联实例则本次失败 | 不依赖原分配者内存 |
| **Server 与桶池** | 12 | 多 Server 并发抢写同一热点 key | Begin 事务 OCC 冲突 | `mem_tail` 不推进，重读 `ObjectIndex` 重规划重试 ≤ 2 次，落败方见 `REPLICA_IS_NOT_READY` 跳过 | 守住 I4，不浪费空间 |
| | 13 | 切桶时单机共享预建池耗尽 | 预建池为空 | 退避期立即失败；否则唤醒补桶并有界等待；仍无桶前缀截断返 `NO_AVAILABLE_HANDLE` | 守住 I5，不阻塞前台 |
| | 14 | 预建失败或桶号耗尽 | 检查 errno 和本地计数器 | 同名冲突保留文件并退出，其他错误按 §6.2 退避，耗尽停止取号 | 禁止覆盖或回绕 |
| | 15 | 宕机或同地址重启 | 注册 UUID 变化 | 新进程另建桶池，旧桶由 GC 复核封存 | 不接管旧桶，允许有效提交 |
| | 16 | 失租或进程暂停 | 本地截止点和注册归属校验 | 停止发放位置并退出，已在途的事务按 §7.2 收敛 | 已封存桶不再追加 |
| | 17 | Server 优雅退出 / 滚动升级 | `READY -> DRAINING` | 停接新 RPC → 发布 `DRAINING` → 置自身 `ACTIVE` 桶为 `SEALED`（固化 `mem_tail`）→ 删本机预建空文件 → 注销退出 | 升级零停顿，在途 Commit 跨机完成 |
| | 18 | Begin 流量洪峰挤压 Commit | 独立线程池与 DB 并发配额 | `CommitBatchPut` 走独立保底配额，Begin 队列满直返 `UNAVAILABLE_IN_CURRENT_STATUS` | 防止已写盘子批饿死超期 |
| **IndexStore** | 19 | Begin 事务明确回滚 | DB 返回明确回滚 | `mem_tail` 不推进，非冲突错误前缀截断返回 | 不产生无谓空洞，守住 I5 |
| | 20 | Begin 事务结果未知 / 超时 | DB 返回 `COMMIT_RESULT_UNKNOWN` / 超时 | **`mem_tail` 不回退**（跳空洞）、不发放位置，前缀截断返 `DFS_NETWORK_TIMEOUT` | 100% 防止区间重叠，守住 I2 |
| | 21 | DB 连续超时雪崩 | 连续超时计数达阈值 | 写熔断器 `OPEN` 冷却拒写，半开探测恢复 | 防止空跳耗尽整桶空间 |
| | 22 | 大批触发事务大小上限或单 key 超 FDB 10,000 B 限制 | 服务端规划切片 | 按 256 对象与 256 KiB 事务预算切分子批，单 key 超限返回 `INVALID_PARAMS` | 严格满足 FDB/TiKV 限制 |
| | 23 | TiKV Snapshot Isolation 写偏序风险 | 适配器事务锁定复核 `BucketState` | 避免 GC 将桶置 `CLEANING` 清理完后仍有迟到 Begin/Commit 写入 | 守住 I8、G1 |
| | 24 | 占位过期、被删除、位置变化或桶已退役 | 按 key 复核条件 | 跳过失效项，继续发布匹配项。仅业务跳过时返回 OK | 不覆盖新位置，不触发重试 |
| | 25 | 跨节点时间偏移 | 比较 `uint64` 时间戳 | 先比较再减法，负时间差不触发覆盖，记异常。正常满 30 秒即可覆盖 | 防止无符号下溢 |
| **DFS 文件系统** | 26 | 打开失败 | ENOENT 或 ESTALE | 清理该桶 fd，相关项标记 ABORT | 禁止创建文件 |
| | 27 | 直接写不支持或未对齐 | EINVAL 或 EOPNOTSUPP | 放弃受影响项并告警 | 禁止静默降级 |
| | 28 | 写入失败或异常短写 | 检查写段结果 | 无法确认完整写入的对象标记 ABORT | 保留其他成功项 |
| | 29 | 刷盘失败 | fdatasync 报错 | 放弃依赖本次刷盘的项 | 未确认可见的对象不发布 |
| | 30 | 写盘超期 | 本地单调时钟 | 未完成项标记 ABORT，迟到 I/O 不再改结果 | 不单独补发 RPC |

---

## 8. 关键配置参数、可观测性与测试验证

### 8.1 推荐默认配置参数

| 模块 | 参数名 | 推荐默认值 | 说明与约束 |
| --- | --- | --- | --- |
| Server 通道 | `write_lanes_per_server` | `2` | 每台 Server 的分配通道数（可配置） |
| Server 桶池 | `ready_bucket_target` | `2 × write_lanes_per_server`（默认 `4`） | 单机共享预创建桶池目标容量（不入库） |
| Server 桶池 | `bucket_create_concurrency` | `2` | 后台并发排他预建桶线程数 |
| Server 桶池 | `bucket_rollover_wait_ms` | `200 ms` | 预建池耗尽时的最大等待预算（受 RPC 剩余预算截断） |
| 桶规格 | `bucket_capacity_bytes` | 全群固定配置（如 `64 GiB`） | 单桶容量上限与单对象对齐大小上限 |
| 桶规格 | `bucket_alignment_bytes` | 全群固定配置（默认 `4096`） | 对齐粒度（2 的幂，且 `>= 4 KiB` 满足 `O_DIRECT`） |
| 事务切分 | `max_tx_keys_per_sub_batch` | `256` | Server 每笔 Begin 或 Commit 事务的对象上限，独立于 RPC 消息大小限制 |
| 事务切片 | `max_tx_metadata_bytes` | `256 KiB` | 单事务预算（`BucketMember` 为空值，不再受 FDB 单 Value 100,000 B 限制） |
| 占位期限 | `pending_ttl_ms` | `30000 ms`（30 秒） | 统一 `PENDING` 占位有效期（对齐代码库 `DEFAULT_PUT_START_DISCARD_TIMEOUT = 30` 与 [index-store.md](index-store.md)） |
| 写盘预算 | `batch_write_deadline_ms` | `25000 ms` | Client 自发出 Begin 起用单调时钟限制写盘时间，预留提交时间 |
| GC 保护 | `clock_skew_grace_ms` | `3000 ms` | 用于 GC 封桶和读保护，不延长 PENDING 的 30 秒期限 |
| DB 保护 | `index_tx_timeout_ms` | `2000 ms` | 单次事务超时（低于 FDB 5s 硬限） |
| DB 保护 | `db_timeout_circuit_breaker_threshold` | 连续 `3` 次超时 | 触发 Lane 写熔断，冷却期默认 `5000 ms` |
| Client 写盘 | `direct_write_enabled` | `true` | 默认 `O_DIRECT`；置 `false` 时启用 Buffered + `fdatasync` |
| Client fd 缓存 | `client_write_fd_cache_max_entries` / `idle_ttl_ms` | `512` / `120000 ms` | 按代际和本地桶号缓存写 fd，LRU + 空闲超时自动关闭（`BeginBatchPut` / `CommitBatchPut` 均固定单次直发，不换 Server 重试） |

### 8.2 核心可观测性指标与基线验收

结合 [设计基线](baseline.md)（500 节点、4,000 Client、≤ 20 Server，正常运行时写 RPC 平均延迟上限 **≤ 100 ms**，重点检查 P99 与 P99.9，写 RPC 延迟与 Client 异步写文件耗时分开统计）：

- **前台与预留**：`moonindex_reserve_latency_us`（均值 / P50 / P99 / P99.9）、
  `moonindex_reserve_keys_total`（按 `outcome` 区分 `ok`、
  `object_already_exists`、`replica_is_not_ready`、`truncated`、`failed`）、
  `moonindex_reserve_sub_batches_per_req`、
  `moonindex_reserve_prefix_truncations_total{reason}`。
- **桶池与切桶**：`moonindex_bucket_rollover_total`、`moonindex_bucket_pool_ready_count`、`moonindex_bucket_pool_exhausted_total`、`moonindex_bucket_pool_wait_latency_us`、`moonindex_bucket_seal_retry_total`。
- **DB 异常与熔断**：`moonindex_index_tx_latency_us{op=begin|commit|abort|seal}`、`moonindex_index_tx_unknown_total`、`moonindex_index_hole_bytes_total`、`moonindex_write_circuit_breaker_open_total`。
- **Client 异步写与发布**：`moonindex_client_staging_wait_us`、
  `moonindex_client_dfs_write_latency_us`、
  `moonindex_client_merged_runs_per_batch`，
  `moonindex_commit_transactions_per_req`，
  `moonindex_commit_skipped_keys_total{reason}`，
  `moonindex_commit_latency_us`（整批 RPC 均值 / P99 / P99.9）、
  `moonindex_commit_total{status}`、`moonindex_commit_items_total{action}`、
  `moonindex_pending_expired_total`。

### 8.3 故障注入与验证矩阵

1. **防写串压测（I2）**：向 Begin 事务注入 `COMMIT_RESULT_UNKNOWN`，验证 Lane 跳过不确定区间不回退、不发放位置，所有成功发布对象读回 CRC-32C 100% 一致、物理区间零重叠。
2. **切桶瞬间超时与封桶固化**：在触发 `B1 -> B2` 切桶的 Begin 事务上注入超时，验证后续批次正常激活 `B2` 且 `B1` 经兜底置为 `SEALED` 并固化 `allocated_bytes = mem_tail`。
3. **连续超时熔断**：注入连续 DB 超时，验证达阈值后熔断器打开不再空跳耗尽桶空间，恢复后半开自愈。
4. **分配期前缀截断（I5）**：构造跨 2 个桶的 400-key 批次，在切桶时耗尽预建池或注入单对象超桶容量（`INVALID_PARAMS`），验证前桶前缀成功且可读、后桶全部截断。
5. **跨桶与部分失败（I6）**：同一次 Begin 跨两个桶。注入写段失败、过期占位
   和已发布项，验证一次 Commit 内串行执行多笔事务，成功项发布，放弃项
   条件删除，失效项跳过。全部跳过仍返回 OK，数据库错误不返回业务成功。
6. **跨实例 Commit**：Begin 返回后关闭原实例。验证选中其他候选时可发布
   有效预留，若仍选中失联实例则本次失败，均不二次选路。
7. **失租和迟到事务（I8）**：暂停进程跨过本地截止点，验证恢复后不再发放位置。
   注入已发送的激活事务迟到落库，验证 GC 下一轮封存且空间不复用。
   已 SEALED 的桶拒绝新 Begin，CLEANING 的桶跳过迟到发布项。注入同名文件冲突，
   验证保留原文件并退出。
8. **30 秒边界重写（I4）**：同一位置在 29,999 ms 仍受保护。30,000 ms
   时新 Begin 即可分配新位置。旧 Commit 返回 OK 但不发布该项，
   旧 ABORT 也不能删除新占位。
   再模拟第 5 秒原桶进入 CLEANING，第 6 秒同 key 再次 Begin。
   若正向占位仍在，验证跳过且不查询原桶；若 GC 已删除占位，
   验证可立即重新分配。原占位保留到第 30 秒时，验证可换新位置，
   且旧桶后续 GC 不会删除新记录。
9. **相同本地序号、不同注册代际**：验证不同 `server_epoch` 拥有相同 `bucket_id`（`shard_idx`）时，Client 写 fd 缓存、打开与提交互不串桶。
10. **[基线性能验收](baseline.md)**：模拟多 Client 并发读写，分别验证 `BeginBatchPut` 和 `CommitBatchPut` 的平均延迟 ≤ 100 ms，重点检查各方法的 P99 和 P99.9；Client 异步写文件耗时另计；单独报告故障和切主期间的均值、P99、P99.9、样本量和超时率。
