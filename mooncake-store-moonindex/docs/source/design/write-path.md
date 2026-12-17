# MoonIndex 写入路径详细设计

本文是 [MoonIndex 整体架构设计](architecture.md) 的写入子系统详细设计，以
[设计基线](baseline.md)、[服务发现与请求路由](routing.md)、[数据库表与事务设计](index-store.md)
和 [淘汰与 GC 详细设计](eviction.md) 为前置约束，覆盖从 Mooncake Client 发起 `BatchPut`、
MoonIndex Server 批量占位、Client 异步写 DFS（ParaStor）到无状态 `CommitBatchPut`（含 `COMMIT` / `ABORT` 分支）的端到端流程、
并发控制与全量异常恢复协议。

## 1. 设计范围与系统边界

### 1.1 覆盖范围

本文聚焦 MoonIndex 自身端到端写入链路：

- **Mooncake Client（MoonIndex Write Client）**：复用本地 `ServerRouter` 均匀随机选路（30 秒周期轮询 etcd）、
  发起 `BeginBatchPut`（不传 `batch_id`）、统一 Buffer 暂存、按代际和本地桶号缓存写 fd 并后台合并写 DFS、
  跨客户端可见性保障、CRC-32C 校验计算、无状态 `CommitBatchPut`（`COMMIT` 发布 / `ABORT` 条件删除 `PENDING`）与优雅退出排空。
- **MoonIndex Server（写入侧）**：`RpcDispatcher` 准入与队列隔离、Write Pool 与
  Allocation Lane 串行分配、服务端按事务/单值上限与切桶边界切分子批（sub-batch）、
  单机共享预创建桶池（不入库）管理、DB 超时熔断、无状态 `CommitBatchPut` 处理以及切桶即时封存（固化 `allocated_bytes`）。
- **IndexStore 与 IndexStoreAdapter（TiKV TxnKV / FDB）**：严格操作 `ObjectIndex`、`BucketMember`、`BucketState` 三张逻辑表，由适配层负责物理前缀/Subspace 映射、TiKV 桶状态事务锁定与冲突转换（详见 [index-store.md](index-store.md)）。
- **DFS（ParaStor）与 etcd**：本地排他预建桶文件与对齐写盘、基于 `(server_id, server_epoch)` 与
  `STARTING` / `READY` / `DRAINING` 的服务注册及存活围栏。

### 1.2 与现有 Mooncake Client 的衔接边界

MoonIndex 写入客户端保持与现有 `mooncake-store` Client 对外接口兼容，复用已验证的数据面基础能力，并与 L3 内存缓存严格解耦：

1. **统一 Buffer 复用**：复用 `ClientBufferAllocator`（`DfsBufferUsageKind::kWrite`）执行 4 KiB 及以上对齐的暂存分配与用量统计，支持 GPU/加速器 D2H 与 Host `memcpy` 拷贝。
2. **桶内数据布局与直写复用**：沿用 `BucketEntryLayout` 的 `[value bytes][zero padding]` 对齐布局，不写 key 头；默认通过 `PosixFsAdapter` 的 `O_DIRECT` + `pwritev`（及已有区间合并能力）直写共享桶文件。
3. **文件定位**。Begin 返回的 `file_path` 只含创建桶的 `server_epoch`
   十进制字符串，`shard_idx` 只含本地 `bucket_id`。Client 同时核对
   这两个字段来复用 FD、合并 I/O 和比较副本。文件名在打开时生成，
   详见 [index-store.md](index-store.md) §2。
4. **L3 内存双写解耦**：当推理引擎（如 SGLang）同时启用 L3 内存缓存与 MoonIndex L4 时，MoonIndex 写入运行在独立异步通道上。MoonIndex 分配拒绝、截断、Buffer 分配失败或后台写盘超时**均不得阻塞或回滚 L3 内存副本发布**，也不得长时间占用推理引擎源显存/内存。

---

## 2. 核心语义与安全不变量

MoonIndex 作为允许丢失重算的共享 KV Cache，以“绝不返回脏数据、绝不阻塞推理前台、异常可自愈收敛”为核心原则。写入路径的所有协议与异常处理必须同时满足以下 **8 条安全不变量**：

| 编号 | 不变量 | 含义与保障手段 |
| --- | --- | --- |
| **I1** | 绝不暴露未发布或未落盘数据 | `ObjectIndex` 处于 `PENDING` 时读路径严格不命中；仅当 DFS 写入完成、满足跨客户端可见性（`O_DIRECT` 或 Buffered+`fdatasync`）且 Commit 事务成功后才置为 `COMMITTED`。 |
| **I2** | 文件区间绝不重叠写串 | 同一桶内任意对齐区间 `[offset, offset + aligned_size)` 至多分配给一个子批。单 Lane 内存 `mem_tail` 严格单调递增，Begin 事务结果未知时 `mem_tail` **绝不回退**；Server 重启/宕机使用新 `server_epoch` 换新桶，彻底避免物理区间重叠。 |
| **I3** | 单个 key 绝不跨桶 | 每个对象完整落入单个桶内；`aligned_size > bucket_capacity` 或单 key 触发后端单记录上限的对象直接拒绝，不切分跨桶或截断 key。 |
| **I4** | 严格不可变与占位期双去重 | `COMMITTED` 且原桶可读（`ACTIVE`/`SEALED`）的 key 直接跳过并返回 `OBJECT_ALREADY_EXISTS`（同 key 同内容及长度由上层保证）；未过 30s + 时钟偏差保护的 `PENDING` 跳过并返回 `REPLICA_IS_NOT_READY`；仅当缺失、原桶已确认退役或旧 `PENDING` 超过 30s + 时钟偏差保护后才分配新物理位置并覆盖。 |
| **I5** | 分配期前缀连续性 | 服务端在单 Lane 内按输入顺序分配并切分子批；去重跳过不破坏前缀连续；一旦遇到真正的分配错误，立即停止后续所有 key 分配（**只能前面成功后面失败，绝不能后面成功前面失败**）。 |
| **I6** | 子批写入全成全败 | 服务端返回的每个子批是独立的异步写与 `CommitBatchPut` 单元。单个子批内任意 key/I/O run 写失败、刷盘失败或超期，该子批整体放弃提交并可异步发起 `CommitBatchPut(ABORT)` 条件删除 `PENDING`；不同子批之间可独立成功或失败。 |
| **I7** | 桶内已分配区间永不复用 | 桶为 Append-Only，尾指针 `mem_tail` 严格单调递增；后续写盘失败、`ABORT` 删除或 30s 占位超时**绝不回退 `mem_tail`、不复用死空间**，残留空间随整桶 GC 回收。 |
| **I8** | 状态与位置围栏 | Begin 事务强制校验目标桶为本次注册代际持有的 `ACTIVE` 桶（TiKV 须事务内锁定复核 `BucketState` 防写偏序）；Commit 事务强制校验 `BucketMember(server_epoch, bucket_id, start_offset)` 完整性与顺序、`BucketState ∈ {ACTIVE, SEALED}`、逐项 `PENDING` 的 `(server_epoch, bucket_id, offset, object_size)` 及 `now_ms - put_start_time_ms < 30000`，阻止僵尸 Server 或迟到 Client 污染数据。 |

### 2.1 同 Key 冲突决策表

| `ObjectIndex` 当前状态 | 请求场景 | 处理方式与约束 |
| --- | --- | --- |
| 不存在，或原桶已确认退役（`CLEANING` / 缺失） | 任意合法写入 | 分配新物理位置 `(server_epoch, bucket_id, offset)`，写 `PENDING`（记录 `put_start_time_ms = now_ms`）与 `BucketMember`，返回 `OK` |
| `PENDING`（未过 30s 接管窗口，`now_ms - put_start_time_ms < 30000 + clock_skew_grace_ms`） | 并发写入（其他 Client 抢写或批内重复 key） | 返回 `REPLICA_IS_NOT_READY` 直接跳过（Begin 不传 `batch_id` 且不重试；禁止分配第二份空间） |
| `PENDING`（已过 30s 接管窗口，`now_ms - put_start_time_ms >= 30000 + clock_skew_grace_ms`） | 新写入（B 接管重写） | 为 B 在当前激活桶分配**新物理位置 `(new_server_epoch, new_bucket_id, new_offset)`** 并惰性覆盖旧 `PENDING`（刷新 `put_start_time_ms = now_ms`，同时写新桶 `BucketMember`），返回 `OK`；A 残留写入的旧区间绝不复用，随整桶 GC 清理 |
| `COMMITTED`（原桶 `ACTIVE` / `SEALED`） | 任意合法写入 | 直接返回 `OBJECT_ALREADY_EXISTS` 跳过写盘（同 key 同内容及长度由上层保证） |
| 已通过 `ABORT` 删除 / 已超时被 B 接管 / 超过 30s 发布期限 / 原桶已 `CLEANING` | A 旧 I/O 恢复后迟到的 Commit | 逐项校验 `BucketState`、`(server_epoch, bucket_id, offset, object_size)` 与 `now_ms - put_start_time_ms < 30000` 失败，整子批拒绝提交（返回 `BUCKET_NOT_FOUND` / `OBJECT_NOT_FOUND` / `INVALID_WRITE`，Client 不重试）；因物理空间不复用，旧 I/O 绝不覆盖 B 新数据 |

> **补充说明**：Client 收到 `OBJECT_ALREADY_EXISTS` 或 `REPLICA_IS_NOT_READY` 时，视作不打断前缀的去重跳过，仅对返回 `OK`（已获分配）的项执行统一 Buffer 拷贝与 DFS 写盘。

---

## 3. 数据模型衔接与跨模块契约

写入路径严格使用 [index-store.md](index-store.md) 定义的 **3 张逻辑表**（经 `IndexStoreAdapter` 接入 TiKV TxnKV 或 FDB），无独立预留表、无全局桶号发号器、无全局容量快照键：

### 3.1 三张逻辑表在写路径中的职责

| 逻辑表 | Key | 写路径写入内容 | 写路径并发约束 |
| --- | --- | --- | --- |
| `ObjectIndex` | 完整 `ObjectKey` | Begin 写 `PENDING`（37 B：`state`, `server_epoch`, `bucket_id`, `offset`, `object_size`, `put_start_time_ms`）；Commit 改为 `COMMITTED`（33 B：CRC-32C 替换 `put_start_time_ms`）；`CommitBatchPut(ABORT)` 条件删除匹配的 `PENDING`（数据库无 `ABORTED` 状态） | 同 key 并发 Begin 须先读后写，冲突方明确回滚后重读重规划 |
| `BucketMember` | `server_epoch` (8 B)、`bucket_id` (4 B)、`start_offset` (8 B) | Begin 为本子批实际新分配/覆盖的 key 写入 1 行（`uint16 count` + 重复 `(uint16 len, bytes key)`）；Commit 与 `ABORT` **均不写此表** | 不同子批 `start_offset` 互不重叠，零行冲突；跳过项不写入，全跳过不写空行 |
| `BucketState` | `server_epoch` (8 B)、`bucket_id` (4 B) | 新桶激活写 `ACTIVE`（`last_access_ms = state_changed_ms = now_ms`，`allocated_bytes = 0`）；切桶/优雅下线直接置 `SEALED`（更新 `state_changed_ms = now_ms`，固化 `allocated_bytes = mem_tail`） | 常规同桶 Begin/Commit 不改写此行；**TiKV（Snapshot Isolation）须在事务内锁定复核 `BucketState`** 防止与 GC `SEALED -> CLEANING` 产生写偏序 |

### 3.2 代际、本地桶号与预创建桶

- **无全局发号器**：KV 独立保存两个字段。`server_epoch` 为本机创建 etcd 注册键时的 `CreateRevision`，`bucket_id` 由本机各 Lane 与预建线程共享原子递增（范围 `1..INT32_MAX`，耗尽停止取号，禁止截断或回绕）。
- **文件命名与排他创建**：统一置于同一 DFS 根目录，命名为 `bucket_{server_epoch}_{bucket_id:06d}.data`（如 `bucket_10086_000001.data`）。预建线程使用 `O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC` + `ftruncate` 排他创建并放入本机共享预建池；**激活前不写入 `BucketState`**。
- **单桶与单记录限制**：`bucket_capacity` 与 `alignment` 全群固定；子批同时受桶边界、256 对象上限、256 KiB 事务预算及 FDB 单 Key ≤ 10,000 B / 单 Value ≤ 100,000 B（含前缀与编码开销）约束，预计超限前先拆子批，单对象仍超限返回 `INVALID_PARAMS`。

### 3.3 跨模块数据契约（供读路径与 GC 对齐）

1. **对读路径的契约（对齐 [read-path.md](read-path.md)）**：
   - `Get` / `Exist` 仅当 `ObjectIndex.state == COMMITTED` 且 `BucketState.state ∈ {ACTIVE, SEALED}` 时返回命中；`PENDING` 与 `CLEANING`/缺失桶一律返回未命中。
   - **仅成功的 `Get` 命中更新桶热度，`Exist` 不更新**；热度写回不得修改 `BucketState.state_changed_ms`。
   - `Get` 返回 `file_path`（代际字符串）、`shard_idx`（本地桶号）、偏移、长度、`crc32c` 与读保护信息。
2. **对 GC 路径的契约（对齐 [eviction.md](eviction.md)）**：
   - 切桶或优雅下线置 `SEALED` 时必须固化 `BucketState.allocated_bytes = mem_tail`（供低利用率优先淘汰使用）；
   - 低利用率与常规高水位 LRU 淘汰仅从已过 **30 秒 + 时钟偏差保护**（`now_ms - state_changed_ms >= 30000 + clock_skew_grace_ms`）的 `SEALED` 桶中选取，绝不淘汰 `ACTIVE` 桶；
   - 桶进入 `CLEANING` 后禁止任何新 Begin 与 Commit；物理删桶仍由 `CLEANING` 读保护宽限期（默认 `60s`）兜底，满宽限期后由 GC Leader 分发给全集群健康 `READY` Server 并行回收：**先 `unlink` 桶文件，再按 `BucketMember` 分批 CAS 删除仍指向本桶的 `ObjectIndex`（含过期 `PENDING`）及 `BucketMember`，最后确认成员清空后删除 `BucketState`**。

---

## 4. RPC 协议与状态机

### 4.1 选路与不重试策略总览

对齐 [routing.md](routing.md) §1.2、§3.2–§3.4：

| RPC 方法 | 调用时机 | 路由方式（`ServerRouter`，30s 轮询 etcd） | 客户端故障处理策略 |
| --- | --- | --- | --- |
| `BeginBatchPut` | 前台热路径（源显存/内存仍被占用） | 不传 `batch_id`，从健康 `READY` 候选中均匀随机选 1 台 Server | **绝不重试**（固定单次尝试；无论超时、连接失败、过载或非 `READY` 立即失败返回，避免久占推理引擎内存/显存；连接故障或非 `READY` 触发本地临时排除供后续请求规避） |
| `CommitBatchPut`（`COMMIT` / `ABORT`） | 后台写盘并满足可见性后发 `COMMIT`；前台暂存失败或后台写盘失败/超期后异步发 `ABORT` | **完全无状态**，从健康 `READY` 候选中均匀随机选 1 台 Server | **绝不换 Server 重试**（固定单次尝试；`COMMIT` 遇故障、超时或结果未知直接结束，不重新分配且**严禁凭 `COMMIT` 超时补发 `ABORT`**；`ABORT` 仅在本地暂存/写盘失败时 Best-Effort 条件删除 `PENDING`，失败由 30s 超时接管与整桶 GC 兜底；连接故障或非 `READY` 仅触发本地临时排除供后续请求规避） |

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
    uint32_t input_index;      // 在请求 items 中的原始下标
    std::string key;
    uint64_t offset;           // 桶内对齐偏移
    uint64_t object_size;      // 原始大小
    uint64_t aligned_size;     // 按集群固定 alignment 对齐后的占用大小
};

struct SubBatchGrant {
    std::string file_path;  // 仅含创建桶的代际，如 "10086"
    int32_t shard_idx;      // 本地桶号，如 1
    uint64_t start_offset;          // 本子批首个分配对象的字节偏移（BucketMember 定位键）
    uint64_t alignment;             // 集群固定对齐粒度（>= 4096）
    int64_t put_start_time_ms;      // 服务端权威占位开始时间（统一 30s 有效期）
    std::vector<AllocatedItemGrant> items;
};

struct BeginBatchPutResponse {
    ErrorCode status;                       // OK（含全成功与前缀部分成功）或整体错误码
    std::vector<ErrorCode> key_status;      // 与请求 items 一一对应
    std::vector<SubBatchGrant> sub_batches; // 按前缀顺序排列，每个子批归属单个桶
};
```

#### 4.2.2 `CommitBatchPut`（无状态批量发布 / 条件删除 `PENDING`）

```cpp
enum class CommitAction : uint8_t {
    COMMIT = 0,                // 校验并原子将 PENDING 更新为 COMMITTED
    ABORT = 1                  // 本地暂存或 DFS 写盘失败时，条件删除匹配的 PENDING（无 ABORTED 状态）
};

struct CommitItem {
    std::string key;
    uint64_t offset;
    uint64_t object_size;      // COMMIT 分支必传；ABORT 分支可为 0
    uint32_t crc32c;           // COMMIT 分支：仅对 object_size 原始数据计算的 CRC-32C；ABORT 分支忽略
};

struct CommitBatchPutRequest {
    CommitAction action = CommitAction::COMMIT;
    uint64_t server_epoch;     // 由原分配的 file_path 解析
    uint32_t bucket_id;        // 由原分配的 shard_idx 取得
    uint64_t start_offset;     // COMMIT 分支用于 BucketMember 定位；ABORT 分支忽略
    std::vector<CommitItem> items; // COMMIT 分支按原分配顺序排列
};

// CommitBatchPutResponse.status 直接使用 mooncake::ErrorCode：
//   OK                            : 发布成功 / 幂等已发布 / ABORT 条件删除完成
//   BUCKET_NOT_FOUND              : 终态：桶已 CLEANING 或已删除（Client 须立即清本地写 fd 缓存）
//   OBJECT_NOT_FOUND              : 终态：BucketMember 或某项 ObjectIndex 缺失
//   INVALID_WRITE                 : 终态：超过 30s 期限、与 BucketMember/正向位置不符或已被新写接管
//   UNAVAILABLE_IN_CURRENT_STATUS : Server 过载或非 READY（Client 不换 Server 重试）
//   INTERNAL_ERROR                : DB 瞬时冲突/超时（Client 不换 Server 重试）
struct CommitBatchPutResponse {
    ErrorCode status;
    std::string detail;
};
```

### 4.3 对象索引状态机（`ObjectIndex`）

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

```mermaid
sequenceDiagram
    autonumber
    participant Engine as 推理引擎（SGLang）
    participant Client as Mooncake Client
    participant S1 as MoonIndex Server A（Begin）
    participant S2 as 随机健康 Server B（Commit）
    participant DB as IndexStoreAdapter -> TiKV / FDB
    participant DFS as DFS（ParaStor 桶文件）

    Engine->>Client: BatchPut(keys, slices, timeout)
    Note over Client: 从 ServerRouter 均匀随机选 Server A；不传 batch_id，不做前置准入，整批直发不拆批
    Client->>S1: BeginBatchPut(items)

    rect rgb(235, 248, 242)
        Note over S1,DB: 进入 1 条 Allocation Lane 串行处理，按子批上限与切桶边界切分为 SubBatch 0..k
        S1->>DB: Begin Tx(SubBatch 0): 锁定复核 BucketState(ACTIVE)，写 ObjectIndex(PENDING, put_start_time_ms) + BucketMember(server_epoch, bucket_id, start_offset)
        DB-->>S1: Tx 0 Committed
        opt 跨桶切换（从单机共享预建池取新桶，预建桶未入库）
            S1->>DB: Begin Tx(SubBatch 1): 旧桶 ACTIVE->SEALED(固化 mem_tail)，新桶写 ACTIVE，写 ObjectIndex(PENDING) + BucketMember
            DB-->>S1: Tx 1 Committed
        end
    end

    S1-->>Client: BeginBatchPutResponse(key_status, sub_batches[])

    rect rgb(237, 245, 255)
        Note over Client: 仅对 OK（已分配）项按子批前缀顺序分配统一 Buffer（短超时）并拷贝 D2H/memcpy，入后台写队列
        Client-->>Engine: 返回「已接收」（调用方可复用源显存/内存）
    end

    par 每个 SubBatch 作为独立异步写单元并行执行
        Note over Client: 检查 deadline（< 30s），合并同桶相邻对齐区间，在暂存 Host Buffer 上计算每对象 CRC-32C
        Client->>DFS: 按代际和桶号生成文件名，打开文件（严禁 O_CREAT）执行 O_DIRECT pwritev（或 Buffered + fdatasync）
        DFS-->>Client: 全部区间写盘完成
        Note over Client: 立即释放统一 Buffer（不等待网络 Commit）
        Client->>S2: 无状态 CommitBatchPut(COMMIT, server_epoch, bucket_id, start_offset, items_with_crc)
        S2->>DB: Commit Tx: 读 BucketMember 验完整性与顺序，锁定复核 BucketState(ACTIVE/SEALED)，核对 30s 内 PENDING；更新为 COMMITTED
        DB-->>S2: Tx Committed
        S2-->>Client: CommitBatchPutResponse(OK)
    end
    Note over DB,DFS: 发布事务成功后，其他 Client 立即可命中读取并校验 CRC-32C
```

### 5.1 阶段一：Client 发起 Begin

1. **轻量参数检查**：校验 Client 未关闭、请求非空、每个对象 `value_size > 0`；**不做前置统一 Buffer 准入拦截**，避免 `OBJECT_ALREADY_EXISTS` / `REPLICA_IS_NOT_READY` 对象白占 Buffer 与 D2H 带宽。
2. **均匀随机选路与直发**：Client 不拆批，**不生成/传递 `batch_id`**，经 `ServerRouter` 从健康 `READY` 候选数组中均匀随机选 1 台 Server（候选为空立即返回 `DFS_SERVICE_UNAVAILABLE`）发送 `BeginBatchPut`。
3. **绝不重试**：`BeginBatchPut` 遇到连接失败、Server 故障、非 `READY` 或超时**立即返回失败，绝不重试**，严守前台延迟与显存周转。

### 5.2 阶段二：Server Allocation Lane 串行分配、切分子批与切桶

1. **派发与准入**：`RpcDispatcher` 仅在 `MembershipManager` 为 `READY` 且续租有效时将请求投递至 1 条 Allocation Lane（非 `READY` 或队列满立即返回 `UNAVAILABLE_IN_CURRENT_STATUS`）。Lane 串行执行前检查本机 `READY` 状态与 DB 连续超时熔断器状态（§7.1）。
2. **去重预读与子批规划**：
   - Lane 对批内重复 key 先去重（后续重复位标记 `REPLICA_IS_NOT_READY`），批查 `ObjectIndex` 及已发布对象引用的 `BucketState`，按 §2.1 决策表标记 `OBJECT_ALREADY_EXISTS` / `REPLICA_IS_NOT_READY` 跳过项与待分配项；
   - **全去重短路**：若全部 key 均跳过（无新增分配），不推进 `mem_tail`、不写 `BucketMember` 空行，直接返回 `OK` 与空 `sub_batches`；
   - 按输入顺序结合 Lane 内存 `mem_tail` 规划连续对齐区间：校验 `aligned_size <= bucket_capacity` 与单 key 编码未超后端限制；达到以下任一条件立即收口提交当前子批事务：
     1. 子批新增对象数达 `256`、事务元数据达 `256 KiB` 或 `BucketMember` 单 Value 接近 FDB `100,000 B` 上限；
     2. 当前激活桶剩余空间 `bucket_capacity - cur_offset < aligned_size`（即将切桶）；
     3. 到达输入末尾。
3. **单子批 Begin 事务内容**：
   - **桶状态校验与切桶**：
     - 常规写入：事务内读取并锁定复核 `BucketState(server_epoch, bucket_id)`（TiKV 防 SI 写偏序），要求 `state == ACTIVE` 且 `server_epoch == self.epoch`；
     - 切入新桶（从单机共享预建池弹出，未入库）：若 `BucketState(server_epoch, new_bucket_id)` 不存在则插入 `ACTIVE`（`last_access_ms = state_changed_ms = now_ms`，`allocated_bytes = 0`）；若前次切桶事务超时不确定导致已存在 `ACTIVE` 则允许继续使用；
     - 同步封存旧桶：若 `BucketState(server_epoch, old_bucket_id).state == ACTIVE`，在同一事务内置为 `SEALED`，写入 `state_changed_ms = now_ms` 并**固化 `allocated_bytes = old_bucket.mem_tail`**（供低利用率优先淘汰使用；若切桶事务超时不确定，将旧桶的代际和桶号加入本地轻量 `pending_seal_buckets` 后台补置 `SEALED`）。
   - **写入正反向索引**：事务内复核本子批各 `ObjectIndex`（若并发被抢占则冲突回滚后重读重规划，≤ 2 次），统一记录 `put_start_time_ms = now_ms`，写入全部 `ObjectIndex(PENDING)` 以及 1 行 `BucketMember(server_epoch, bucket_id, start_offset)`（仅含本次实际新增/覆盖的 key）。
   - 事务明确提交成功后，推进 Lane 内存 `mem_tail = planned_tail`、重置 `db_consecutive_timeouts = 0`，将子批加入响应列表并继续处理余下 key。
4. **共享预创建桶池切桶**：稳态下从单机共享预建池（目标 `2 × num_lanes`，默认 4 个）零等待弹出新桶并异步补桶；极端耗尽时的有界等待与前缀截断见 §6.2。

### 5.3 阶段三：Client 暂存统一 Buffer 与前台返回

1. Client 收到 `BeginBatchPutResponse` 后，仅针对 `sub_batches` 中已分配项（`key_status[i] == OK`）按**前缀顺序**逐个子批暂存：
   - 申请对齐统一 Buffer（`staged_bytes = sum(aligned_size)`，等待上限受 `min(dfs_write_arena_wait_ms, remaining_fg_budget)` 严控）；
   - 执行 GPU D2H / Host `memcpy` 拷贝并将尾部对齐 padding 清零；
   - 封装 `AsyncSubBatchWriteTask` 投递后台写线程池队列。
2. 任意子批 `k` 分配/拷贝/入队失败时：立即中止 `k..m` 的暂存并异步发起 `CommitBatchPut(ABORT)` 条件删除 `PENDING`；已入队前缀 `0..k-1` 正常推进；前台立即返回每 key 结果，推理引擎随即安全复用源缓冲区。

### 5.4 阶段四：Client 后台合并写 DFS 与可见性保障

每个 `AsyncSubBatchWriteTask` 仅涉及单个桶文件，独立执行：

1. **入池超期短路**：先检查 `now >= sub_batch_deadline`（`sub_batch_write_deadline_ms` 严格约束 `< 30s`，不再沿用现有 `DfsBatchPutTimeoutMs` 的 110s～390s）；超期直接跳过 I/O，释放 Buffer 并转入异步 `CommitBatchPut(ABORT)`。
2. **后台计算 CRC-32C**：在暂存 Host Buffer 上逐对象计算 `crc32c`（仅覆盖 `object_size` 有效字节，不含 padding）。
3. **按代际和桶号打开或复用写 fd**：
   - 从 `file_path` 解析代际，从 `shard_idx` 取得本地桶号。仅当两者都相同时
     才复用写 fd。冷打开时按 §3.2 构造文件名。配置 **LRU 容量上限与空闲 TTL 自动关闭**，避免长期持有已被 GC `unlink` 的文件；
   - 冷打开**严禁携带 `O_CREAT`**，默认使用 `O_RDWR | O_DIRECT | O_CLOEXEC`（并按需应用 ParaStor 写上下文 ioctl）；显式关闭 `direct_write_enabled` 时使用 Buffered fd。
4. **相邻区间合并、`pwritev` 与可见性落盘**：
   - 按 `offset` 递增合并相邻对齐区间为连续写段（`run`），遵守 `IOV_MAX = 1024` 上限，循环处理 `EINTR` 与合法短写；
   - **子批全成全败（I6）**：任一 `run` 报错（`EIO`/`ENOSPC`/`ENOENT`/`ESTALE`/非法短写），立即中止剩余 `run`，整子批失败并转入异步 `CommitBatchPut(ABORT)`；
   - `O_DIRECT` 模式写完即满足跨客户端可见性；Buffered 模式**必须在全部 `pwritev` 完成后对 fd 执行 `fdatasync(fd)`**，失败则整子批失败并转入 `CommitBatchPut(ABORT)`。
5. **二次超期检查与立即释放 Buffer**：写盘后复检 `now >= sub_batch_deadline`，超期禁止 `COMMIT`（转入 `ABORT`）；**无论成败，在发起网络 `CommitBatchPut` RPC 前立即释放统一 Buffer**。

### 5.5 阶段五：无状态 `CommitBatchPut`（`COMMIT` 发布与 `ABORT` 条件删除）

#### `COMMIT` 分支（对齐 [index-store.md](index-store.md) §4.2）

Client 随机选择 1 台健康 `READY` Server 发送 `CommitBatchPut(action = COMMIT)`（**固定单次尝试，不换 Server 重试**）。接收方在 Write Pool 单个 ACID 事务内执行：

1. 按请求中原分配的代际、桶号和子批起始偏移读取 `BucketMember(server_epoch, bucket_id, start_offset)`，核对提交列表的完整性与顺序（不符返回 `INVALID_WRITE`；缺失返回 `OBJECT_NOT_FOUND`）。
2. 读取并锁定复核 `BucketState(server_epoch, bucket_id)`（TiKV 防 SI 写偏序）：校验 `state ∈ {ACTIVE, SEALED}`；若已 `CLEANING` 或不存在返回 `BUCKET_NOT_FOUND`（**Client 收到后立即清理代际和桶号均匹配的本地写 fd 缓存**）。
3. 批量读取 `ObjectIndex(keys)` 并逐项核对：
   - **幂等已发布项**：若当前已是 `COMMITTED` 且 `(server_epoch, bucket_id, offset, object_size, crc32c)` 完全一致，视为幂等成功；
   - **其他位置已发布**：若其他可读位置已有有效 `COMMITTED`，保留原记录，同一事务发布其余匹配项；
   - **待发布匹配项**：须为 `PENDING`、`(server_epoch, bucket_id, offset, object_size)` 精确匹配且 `now_ms - put_start_time_ms < 30000`（超过 30s 即使未被接管也拒绝提交）；
   - 若任一项遇到其他分配的 `PENDING`、缺失或超过 30s 期限，整子批不发布并返回 `OBJECT_NOT_FOUND` / `INVALID_WRITE`。
4. 原子将所有待发布匹配项更新为 `COMMITTED`（CRC-32C 替换 `put_start_time_ms`），返回 `OK`。
5. 若 Commit 事务返回**结果未知**或 RPC 超时/失败：Client **不换 Server 重试**，不重新分配，也**严禁凭一次 `COMMIT` 超时补发 `ABORT`** 撤销可能已发布的数据；若事务实际已落库则对象可读，若未落库则原 `PENDING` 占位在 30s 后自动过期并随整桶 GC 清理。

#### `ABORT` 分支（无状态条件删除 `PENDING`）

当本地暂存或 DFS 写盘失败/超期时，Client 异步随机选择 1 台健康 `READY` Server 发送 `CommitBatchPut(action = ABORT)`（**Best-Effort，单次尝试不重试**）：
- 接收方按请求携带的 `server_epoch` 与 `bucket_id`，在 1 个事务内批量读取 `ObjectIndex`，**仅对 `state == PENDING && server_epoch == req.server_epoch && bucket_id == req.bucket_id && offset == item.offset` 的记录执行条件删除**（数据库无 `ABORTED` 状态，绝不删除 `COMMITTED` 或已被新写入接管的 `PENDING`）；
- **不删除 `BucketMember` 行，不回退 `mem_tail`**，留待整桶 GC 一并回收。

---

## 6. 并发控制、资源隔离与预创建桶池

### 6.1 MoonIndex Server 写路径并发模型

```mermaid
flowchart LR
    RPC["RpcDispatcher / RPC I/O 线程（准入校验与分发）"] --> Q_R1["Lane 1 有界队列"]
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
1. **Commit/Abort 独立保底配额**：保留独立线程池、有界队列与 DB 并发额度，防止 Begin 洪峰挤压已写盘子批发布。
2. **有界队列快速拒绝**：Lane 队列满或等待已耗尽 RPC 剩余预算时立即返回 `UNAVAILABLE_IN_CURRENT_STATUS`。
3. **无全局写入硬上限快照**：不维护全局容量/桶数硬拒写快照键；当 ParaStor 物理空间不足触发 `ENOSPC` 时，预建池与写盘自动失败并退避告警，配合 GC 高水位淘汰与清理积压监控收敛。

### 6.2 单机共享预创建桶池（不入库）与耗尽降级

复用现有 `ImmutableBucketAllocator` 的后台预创建桶池机制并扩展为单机多 Lane 共享：

1. **本地排他预建（不入库）**：
   - 目标预建数 `ready_bucket_target = 2 × num_lanes`（默认 `4` 个），并发度 `2`；
   - 原子递增本机 `bucket_id`（上限 `INT32_MAX`），拼接 `bucket_{server_epoch}_{bucket_id:06d}.data`，以 `O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC` + `ftruncate(bucket_capacity)` 排他创建文件后入共享池并 `notify_all()`；**激活前不写 `BucketState`**；
   - 创建失败时删除半成品文件、递增 `bucket_creation_failure_sequence_`、记录错误并进入指数退避窗口。
2. **极端耗尽降级**：
   - 切桶发现共享池为空时，若处于失败退避期且无在途建桶，**立即返回错误**；否则唤醒补桶并在 `bucket_pool_cv_.wait_until(deadline)` 上做有界等待（上限 `min(bucket_rollover_wait_ms, remaining_rpc_budget)`，默认 `200 ms`）；
   - 等待后仍无可用桶，执行**前缀截断**：旧桶已提交前缀子批正常返回，触发切桶对象及后续所有 key 返回 `NO_AVAILABLE_HANDLE` / `UNAVAILABLE_IN_CURRENT_STATUS`。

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

### 7.2 分配期前缀截断、子批写盘 All-or-Nothing 与 Server 生命周期

- **分配期前缀截断（I5）**：规划阶段遇单对象过大或单记录超限，先提交前方已规划前缀子批，出错 key 及后续全部截断；提交阶段遇 DB 超时或切桶无桶，保留已提交的前缀子批，当前及后续子批全部截断，绝不“前败后成”。
- **子批写盘 All-or-Nothing（I6）**：单子批内任一 `pwritev` 报错、异常短写或 Buffered 模式 `fdatasync` 失败，整子批放弃提交并可异步发起 `CommitBatchPut(ABORT)` 条件删除 `PENDING`；同原始 `BatchPut` 的其他子批互不影响。
- **Server 宕机、重启与僵尸围栏**：
  - 重启使用新 etcd `CreateRevision`（新 `server_epoch`）与全新共享预建池，**绝不恢复旧桶尾指针**；
  - 优雅下线（`DRAINING`）：停接新 RPC → 发布 `DRAINING` → 排空已接收 RPC → 将自身所有 `ACTIVE` 桶置为 `SEALED`（固化 `mem_tail`）→ 删除本机预建池空文件 → 校验 `CreateRevision` 注销退出；
  - 异常崩溃：在途子批仍可向任意健康 Server 完成 `Commit`；GC Leader 通过比对 `server_epoch` 发现下线后，将孤儿 `ACTIVE` 桶估算 `allocated_bytes`（或 `UINT64_MAX`）并置 `SEALED`，遗留预建空文件由 30 分钟双向对账清理；
  - 僵尸 Server 防护：`MembershipManager` 失活即主动停写；即便迟到 Begin 发往 DB，也被 `BucketState == ACTIVE` 事务锁定校验拦截。
- **Client 优雅退出（`Drain`）**：拒绝新写、唤醒 Buffer 等待者、取消未开始 I/O 的队列任务并可异步发 `CommitBatchPut(ABORT)`，对在途 `pwritev` 任务有界等待排空防悬空指针。

### 7.3 全量异常场景汇总矩阵

| 分类 | # | 异常场景 | 检测手段 | 处理与恢复动作 | 最终状态与不变量保障 |
| --- | --- | --- | --- | --- | --- |
| **Client 前台** | 1 | 非法入参（空批、0 字节、单对象 > 桶容量或单 key 超后端上限） | Client / Server 校验 | 拦截或前缀截断返回 `INVALID_PARAMS` | 不分配空间，守住 I3、I5 |
| | 2 | 批内包含重复 key | Server 预去重 | 首次正常分配，后续重复位标记 `REPLICA_IS_NOT_READY` 跳过（不写入 `BucketMember`） | 避免单事务键冲突，守住 I4 |
| | 3 | 统一 Buffer 耗尽 / 分配超时 / 超上限 | `allocate_aligned_wait` 失败 | 停止该子批及后续暂存，异步发 `CommitBatchPut(ABORT)`，已入队前缀保留 | 前台快速返回，源显存释放，守住 I5 |
| | 4 | GPU D2H / Host `memcpy` 失败 | 拷贝接口返回错误 | 释放 Buffer，中止该子批及后续暂存并异步发 `CommitBatchPut(ABORT)` | 不写脏数据，守住 I1、I5 |
| | 5 | 后台写队列满 / Client 正在关闭 | 有界队列满 / `shutting_down_` | 释放 Buffer，异步发 `CommitBatchPut(ABORT)`，前台返回失败 | 不 OOM、不阻塞前台 |
| | 6 | Client 进程崩溃（`SIGKILL` / OOM） | 无显式通知 | 30s 占位到期后由下次 Put 分配新位置惰性覆盖，或随整桶 GC 通过 `BucketMember` CAS 清理 | 半成品永不可读，守住 I1、I7 |
| **网络与 etcd** | 7 | Client 轮询 etcd 失败或无健康候选（`candidates.empty()`） | 30s 轮询失败 / 空候选 | 轮询失败保留最近成功快照，结合本地健康状态选路；成功读空表则清空快照；无候选返 `DFS_SERVICE_UNAVAILABLE` | 写请求不等待 etcd |
| | 8 | `BeginBatchPut` 连接失败 / 超时 / 响应丢包 | RPC 错误或超时 | **前台绝不重试**，立即返回失败（连接故障/非 `READY` 触发本地临时排除供后续请求规避）；若服务端已提交，潜在占位按 30s 规则过期回收 | 保护前台延迟，守住 I2、I7 |
| | 9 | `CommitBatchPut(COMMIT)` 失败 / 超时 / 结果未知 | RPC 错误、超时或 `INTERNAL_ERROR` | **不换 Server 重试**（连接故障/非 `READY` 仅本地临时排除供后续请求规避）；不重新分配，也**严禁凭超时补发 `ABORT`** 撤销可能已发布的数据；未发布占位由 30s 过期与整桶 GC 兜底 | 避免跨机重试放大，不破坏可能已提交数据，允许按 miss 重算 |
| | 10 | `CommitBatchPut(ABORT)` 失败 / 超时 | RPC 错误或超时 | **不换 Server 重试**，直接放弃，由 30s 占位到期惰性覆盖与整桶 GC 兜底 | 占位最终收敛 |
| | 11 | Client 与原 Begin Server 网络分区 | Commit 无状态随机选其他健康节点 | `CommitBatchPut` 天然绕开分区节点完成发布或条件删除 | 无单点依赖 |
| **Server 与桶池** | 12 | 多 Server 并发抢写同一热点 key | Begin 事务 OCC 冲突 | `mem_tail` 不推进，重读 `ObjectIndex` 重规划重试 ≤ 2 次，落败方见 `REPLICA_IS_NOT_READY` 跳过 | 守住 I4，不浪费空间 |
| | 13 | 切桶时单机共享预建池耗尽 | 预建池为空 | 退避期立即失败；否则唤醒补桶并有界等待；仍无桶前缀截断返 `NO_AVAILABLE_HANDLE` | 守住 I5，不阻塞前台 |
| | 14 | 后台排他预建桶文件失败（DFS 故障/`ENOSPC`）或 `bucket_id` 耗尽 | `open(O_EXCL)`/`ftruncate` 失败 | 删除半成品文件（未入库无需改 DB），更新失败序号并指数退避 | 避免风暴重试 |
| | 15 | Server 进程宕机 / OOM / 同地址重启 | etcd 租约过期或 `CreateRevision` 变更 | 新 `server_epoch` 新建桶池不复用旧桶；GC 接管孤儿 `ACTIVE` 估算 `allocated_bytes` 置 `SEALED`；遗留预建空文件由 30m 对账回收 | 已写数据可发布、旧桶不泄漏 |
| | 16 | 僵尸 Server（STW / 与 etcd 断连脑裂） | `MembershipManager` 失活 + `BucketState` 事务锁围栏 | 主动停止准入；即便发往 DB 也被 `BucketState == ACTIVE` 事务校验拦截 | 杜绝脑裂写串，守住 I2、I8 |
| | 17 | Server 优雅退出 / 滚动升级 | `READY -> DRAINING` | 停接新 RPC → 发布 `DRAINING` → 置自身 `ACTIVE` 桶为 `SEALED`（固化 `mem_tail`）→ 删本机预建空文件 → 注销退出 | 升级零停顿，在途 Commit 跨机完成 |
| | 18 | Begin 流量洪峰挤压 Commit | 独立线程池与 DB 并发配额 | `CommitBatchPut` 走独立保底配额，Begin 队列满直返 `UNAVAILABLE_IN_CURRENT_STATUS` | 防止已写盘子批饿死超期 |
| **IndexStore** | 19 | Begin 事务明确回滚 | DB 返回明确回滚 | `mem_tail` 不推进，非冲突错误前缀截断返回 | 不产生无谓空洞，守住 I5 |
| | 20 | Begin 事务结果未知 / 超时 | DB 返回 `COMMIT_RESULT_UNKNOWN` / 超时 | **`mem_tail` 不回退**（跳空洞）、不发放位置，前缀截断返 `DFS_NETWORK_TIMEOUT` | 100% 防止区间重叠，守住 I2 |
| | 21 | DB 连续超时雪崩 | 连续超时计数达阈值 | 写熔断器 `OPEN` 冷却拒写，半开探测恢复 | 防止空跳耗尽整桶空间 |
| | 22 | 大批触发事务或 FDB 单 Value 100 KB 限制 | 服务端规划切片 | 按 256 对象、256 KiB 事务预算及单 Value 上限切分子批 | 严格满足 FDB/TiKV 限制 |
| | 23 | TiKV Snapshot Isolation 写偏序风险 | 适配器事务锁定复核 `BucketState` | 避免 GC 将桶置 `CLEANING` 清理完后仍有迟到 Begin/Commit 写入 | 守住 I8、G1 |
| | 24 | Commit 时占位过 30s / 已 `ABORT` 删除 / 桶已 `CLEANING` / key 已被 B 接管 | Commit 事务原子校验失败 | 返回终态错误（`BUCKET_NOT_FOUND` 同步按代际和桶号清本地写 fd 缓存）；因物理空间不复用，旧 I/O 绝不覆盖 B 数据 | 守住 I1、I2、I7、I8 |
| | 25 | 节点间时钟轻微偏移 | NTP + `clock_skew_grace_ms` | 过期覆盖叠加时钟偏差保护（`>= 30s + clock_skew_grace_ms`）；无法确认到期时暂不接管 | 安全性不受轻微偏移影响 |
| **DFS 文件系统** | 26 | 桶文件 `open` 失败 / `ENOENT` / `ESTALE` | POSIX errno | 按代际和桶号清理本地写 fd 缓存；不可恢复时整子批失败并异步发 `CommitBatchPut(ABORT)`，**严禁 `O_CREAT` 新建孤儿文件** | 守住 I1、I6 |
| | 27 | `O_DIRECT` 不支持或缓冲/偏移不对齐 | `EINVAL` / `EOPNOTSUPP` | 严禁静默降级为无刷盘 Buffered 写；整子批失败并告警 | 守住跨客户端可见性 I1 |
| | 28 | `pwritev` 报错（`EIO`/`ENOSPC`）或异常短写 | syscall 返回错误或 0 | 中止该子批剩余 run，释放 Buffer，整子批失败并异步发 `CommitBatchPut(ABORT)` | 守住 I6（单子批全成全败） |
| | 29 | Buffered 模式 `fdatasync` 失败或超时 | `fdatasync` 非 0 | 禁止 `COMMIT`，释放 Buffer，整子批失败并异步发 `CommitBatchPut(ABORT)` | 守住跨客户端可见性 I1 |
| | 30 | 写盘完成但超过 `sub_batch_deadline` | `steady_clock` 判定超期 | 禁止 `COMMIT`，释放 Buffer，整子批失败并异步发 `CommitBatchPut(ABORT)` | 避免贴近 30s 边界引发竞态 |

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
| 事务切片 | `max_tx_keys_per_sub_batch` | `256` | 单子批 / 单次 Begin 事务最大对象数 |
| 事务切片 | `max_tx_metadata_bytes` | `256 KiB` | 单事务预算（同时受 FDB 单 Value ≤ 100,000 B 约束） |
| 占位期限 | `pending_ttl_ms` | `30000 ms`（30 秒） | 统一 `PENDING` 占位有效期（对齐代码库 `DEFAULT_PUT_START_DISCARD_TIMEOUT = 30` 与 [index-store.md](index-store.md)） |
| 占位期限 | `sub_batch_write_deadline_ms` | `25000 ms`（硬约束：严格 `< pending_ttl_ms`） | Client 单子批异步写盘止损截止时间，**不再沿用现有 `DfsBatchPutTimeoutMs` 的 110s～390s** |
| 占位期限 | `clock_skew_grace_ms` | `3000 ms` | 过期占位接管与 GC 封桶保护期的时钟偏移容错窗 |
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
  `moonindex_client_merged_runs_per_sub_batch`、
  `moonindex_commit_latency_us{action=commit|abort}`（均值 / P99 / P99.9）、
  `moonindex_commit_total{action=commit|abort, status}`、
  `moonindex_pending_expired_total`。

### 8.3 故障注入与验证矩阵

1. **防写串压测（I2）**：向 Begin 事务注入 `COMMIT_RESULT_UNKNOWN`，验证 Lane 跳过不确定区间不回退、不发放位置，所有成功发布对象读回 CRC-32C 100% 一致、物理区间零重叠。
2. **切桶瞬间超时与封桶固化**：在触发 `B1 -> B2` 切桶的 Begin 事务上注入超时，验证后续批次正常激活 `B2` 且 `B1` 经兜底置为 `SEALED` 并固化 `allocated_bytes = mem_tail`。
3. **连续超时熔断**：注入连续 DB 超时，验证达阈值后熔断器打开不再空跳耗尽桶空间，恢复后半开自愈。
4. **分配期前缀截断（I5）**：构造跨 2 个桶的 400-key 批次，在切桶时耗尽预建池或注入单对象超桶容量（`INVALID_PARAMS`），验证前桶前缀成功且可读、后桶全部截断。
5. **子批写盘 All-or-Nothing（I6）**：在同一子批第 2 个 `pwritev` 注入 `EIO` 或 `fdatasync` 失败，验证该子批 0 个 key 发布并触发 `CommitBatchPut(ABORT)` 条件删除 `PENDING`；同批另一健康子批正常发布。
6. **原 Server 宕机无状态 Commit**：在 Begin 返回后、Client 写盘完成前强杀原 Server，验证 Client 随机向存活 Server 完成 `CommitBatchPut(COMMIT)`（按原分配的代际、桶号和起始偏移校验 `BucketMember`），且 GC Leader 将孤儿 `ACTIVE` 桶置为 `SEALED`。
7. **僵尸 Server 脑裂围栏与 TiKV 写偏序（I8）**：模拟 Server A 与 etcd 断连致 GC 将其激活桶置 `SEALED`/`CLEANING`，恢复其 DB 通路后发起 Begin 验证 100% 被拦截；`CLEANING` 桶的迟到 Commit 返回 `BUCKET_NOT_FOUND` 并按代际和桶号清理本地写 fd。
8. **热点同 key 并发去重与 30s 边界重写（I4）**：多 Client 并发向不同 Server 写入相同 prefix key，验证同一 30s 有效期内仅 1 份授权（其余返 `REPLICA_IS_NOT_READY`）；超过 30s 即使未被接管也拒绝旧 Commit；超过 30s + 时钟偏差后新写入分配新偏移覆盖，验证旧 `COMMIT` 与旧 `ABORT` 均不能改变或误删新位置。
9. **相同本地序号、不同注册代际**：验证不同 `server_epoch` 拥有相同 `bucket_id`（`shard_idx`）时，Client 写 fd 缓存、打开与提交互不串桶。
10. **[基线性能验收](baseline.md)**：模拟多 Client 并发读写，分别验证 `BeginBatchPut` 和 `CommitBatchPut` 的平均延迟 ≤ 100 ms，重点检查各方法的 P99 和 P99.9；Client 异步写文件耗时另计；单独报告故障和切主期间的均值、P99、P99.9、样本量和超时率。
