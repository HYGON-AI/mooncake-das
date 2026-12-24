# MoonIndex 写入路径详细设计

本文是 [MoonIndex 整体架构设计](architecture.md) 的写入子系统详细设计，以
[设计基线](baseline.md)、[服务发现与请求路由](routing.md)、[数据库表与事务设计](index-store.md)
和 [淘汰与 GC 详细设计](eviction.md) 为前置约束，覆盖从 Mooncake Client 发起 `BatchPut`、
MoonIndex Server 批量占位、Client 异步写 DFS（ParaStor）到无状态 `BatchPutEnd`（逐项 `END` 或 `REVOKE`）的端到端流程、
并发控制与全量异常恢复协议。

## 1. 设计范围与系统边界

### 1.1 覆盖范围

本文聚焦 MoonIndex 自身端到端写入链路：

- **Mooncake Client（MoonIndex Write Client）**：复用本地 `ServerRouter` 均匀随机选路（30 秒周期轮询 etcd）、
  发起 `BatchPutStart`（不传 `batch_id`）、统一 Buffer 暂存、按代际和本地桶号缓存写 fd 并后台合并写 DFS、
  跨客户端可见性保障、CRC32C 校验计算、无状态 `BatchPutEnd`（`END` 发布 / `REVOKE` 条件删除 `PENDING`）与优雅退出排空。
- **MoonIndex Server（写入侧）**：`RpcDispatcher` 准入与队列隔离、Write Pool 与
  Allocation Lane 串行分配，Server 进程内的 IndexStore 按事务预算和桶边界切分并串行执行，
  单机共享预建桶池、超时熔断以及切桶时封存旧桶。
- **IndexStore 与 IndexStoreAdapter** 通过事务管理正向、反向、桶状态和访问时间。
- **DFS（ParaStor）与 etcd**：本地排他预建桶文件与对齐写盘、基于 `(server_id, server_epoch)` 与
  `STARTING` / `READY` / `DRAINING` 的服务注册及存活围栏。

### 1.2 与现有 Mooncake Client 的衔接边界

MoonIndex 写入客户端保持与现有 `mooncake-store` Client 对外接口兼容，复用已验证的数据面基础能力，并与 L3 内存缓存严格解耦：

1. **统一 Buffer 复用**：复用 `ClientBufferAllocator`（`DfsBufferUsageKind::kWrite`）执行 4 KiB 及以上对齐的暂存分配与用量统计，支持 GPU/加速器 D2H 与 Host `memcpy` 拷贝。
2. **桶内数据布局与直写复用**：沿用 `BucketEntryLayout` 的 `[value bytes][zero padding]` 对齐布局，不写 key 头；默认通过 `PosixFsAdapter` 的 `O_DIRECT` + `pwritev`（及已有区间合并能力）直写共享桶文件。
3. **文件定位**。`BatchPutStart` 返回的 `file_path` 只含创建桶的 `server_epoch`
   UUID 文本，`shard_idx` 只含本地 `bucket_id`。Client 同时核对
   这两个字段来复用 FD、合并 I/O 和比较副本。文件名在打开时生成，
   详见 [index-store.md](index-store.md) §2。
4. **L3 内存双写解耦**：当推理引擎（如 SGLang）同时启用 L3 内存缓存与 MoonIndex L4 时，MoonIndex 写入运行在独立异步通道上。MoonIndex 分配拒绝、截断、Buffer 分配失败或后台写盘超时**均不得阻塞或回滚 L3 内存副本发布**，也不得长时间占用推理引擎源显存/内存。

---

## 2. 核心语义与安全不变量

MoonIndex 作为允许丢失重算的共享 KV Cache，以“绝不返回脏数据、绝不阻塞推理前台、异常可自愈收敛”为核心原则。写入路径的所有协议与异常处理必须同时满足以下 **8 条安全不变量**：

| 编号 | 不变量 | 含义与保障手段 |
| --- | --- | --- |
| **I1** | 绝不暴露未发布或未落盘数据 | `ObjectIndex` 处于 `PENDING` 时读路径严格不命中；仅当 DFS 写入完成、满足跨客户端可见性（`O_DIRECT` 或 Buffered+`fdatasync`）且 对应的 `END` 动作在 `BatchPutEnd` 事务中成功提交后才置为 `COMMITTED`。 |
| **I2** | 文件区间绝不重叠写串 | 同一桶内任意对齐区间 `[offset, offset + aligned_size)` 至多分配给一个子批。单 Lane 内存 `append_offset` 严格单调递增，`BatchPutStart` 事务结果未知时 `append_offset` **绝不回退**；Server 重启/宕机使用新 UUID 换新桶，彻底避免物理区间重叠。 |
| **I3** | 单个 key 绝不跨桶 | 每个对象完整落入单个桶内；`aligned_size > bucket_capacity` 或单 key 触发后端单记录上限的对象直接拒绝，不切分跨桶或截断 key。 |
| **I4** | 排重 | 保留所有 COMMITTED，只有 PENDING 满 30 秒允许新 `BatchPutStart` 覆盖 |
| **I5** | 分配期前缀连续性 | 服务端在单 Lane 内按输入顺序分配，IndexStore 按事务预算切分；去重跳过不破坏前缀连续；一旦遇到真正的分配错误，立即停止后续所有 key 分配（**只能前面成功后面失败，绝不能后面成功前面失败**）。 |
| **I6** | 整批路由，逐项处理 | 同一批只发一次 `BatchPutStart`，汇总写盘结果后至多发一次 `BatchPutEnd`。Server 内部串行分事务，发布条件不满足的 key 跳过并按成功处理。 |
| **I7** | 区间不复用 | 已分配区间写入失败、撤回或被覆盖均不回退尾指针，空间随整桶回收 |
| **I8** | 位置校验 | `BatchPutStart` 校验本代际 ACTIVE 目标桶，`BatchPutEnd` 仅核对正向占位和原位置 |

### 2.1 同 Key 冲突决策表

| 情形 | 处理 | 单项结果 |
| --- | --- | --- |
| 同批后续重复项 | Lane 只处理首次出现的 key | `REPLICA_IS_NOT_READY`（-703） |
| 正向记录缺失 | 分配并插入 PENDING | OK |
| PENDING 不足 30 秒 | 保留现有记录 | `OBJECT_ALREADY_EXISTS`（-705） |
| PENDING 满 30 秒 | 更新到新位置，旧区间不复用 | OK |
| COMMITTED | 跳过，直至 GC 删除该行 | `OBJECT_ALREADY_EXISTS`（-705） |

批内去重先于数据库排重。两种跳过都不产生新位置，不打断分配前缀。
数据库排重不查原桶。即使原桶处于 CLEANING，仍保留 COMMITTED 记录。
Client 仅向返回 OK 且带分配位置的项写入。

比较 `now_s` 和 `put_start_time_s` 前先排除时钟回退。时间戳之差达到
30 秒时允许覆盖，原占位未被覆盖或删除时仍可发布。

---

## 3. 数据模型衔接与跨模块契约

采用[数据库表与事务设计](index-store.md)中的四张逻辑表。
占位和发布共用正向表，不需要单独的预留表或全局发号器。

### 3.1 各表的写入边界

| 表 | 写入内容 | 事务约束 |
| --- | --- | --- |
| ObjectIndex | `BatchPutStart` 写 PENDING（45 B），发布后 37 B，带校验值时 41 B | 同一 key 的并发写必须检测冲突 |
| BucketMember | 每个新分配项写一条空值反向记录 | 与正向占位一起提交，保留到 GC |
| BucketState | 激活、封存和退役 | `BatchPutStart` 在事务内保护目标桶的 ACTIVE 条件 |
| BucketAccess | 激活时写初始时间，退役时删除 | 两次都和状态变化同事务，热度仅改已有行 |

### 3.2 代际、本地桶号与预创建桶

- **身份**：本机启动生成 UUID v4，按[注册流程](routing.md) §2.2 将地址和
  UUID 原子注册。`server_epoch` 为注册成功的 UUID。`bucket_id` 由 Lane 和
  预建线程共享原子计数器，范围 `1..INT32_MAX`，耗尽停止取号。两字段独立编码。
- **文件**：单目录下使用 `bucket_{server_epoch}_{bucket_id:06d}.data`。
  例如 `bucket_550e8400-e29b-41d4-a716-446655440000_000001.data`。
  排他预建，激活前不写 `BucketState`，同名冲突处理见 §6.2。
- **单桶与单记录限制**：`bucket_capacity` 与 `alignment` 全群固定；因 `BucketMember` 为逐 key 空值（`0 B`），不再受后端单 Value 100,000 B 上限约束，子批受桶边界、256 对象上限、256 KiB 事务预算及后端单 Key 上限（如 FDB 单物理 Key ≤ 10,000 B，含前缀及 20 B 桶标识开销）约束，预计超限前先拆子批，单对象仍超限返回 `INVALID_PARAMS`。

### 3.3 跨模块数据契约（供读路径与 GC 对齐）

- [读路径](read-path.md)只批查 `ObjectIndex`。Get 和 Exist 仅命中
  COMMITTED。Get 返回位置、长度、校验值和读保护信息。仅 Get 命中计热。
- [GC](eviction.md)仅从封存保护期已满的 SEALED 桶选取淘汰对象。
  进入 CLEANING 时删除访问时间行。未删的正向记录仍按正常条件处理。
  反向索引清空后等待 30 秒，再删文件和桶状态。

---

## 4. RPC 协议与状态机

### 4.1 选路与不重试策略总览

对齐 [routing.md](routing.md) §1.2、§3.2–§3.4：

| RPC 方法 | 调用时机 | 路由方式（`ServerRouter`，30s 轮询 etcd） | 客户端故障处理策略 |
| --- | --- | --- | --- |
| `BatchPutStart` | 前台热路径（源显存/内存仍被占用） | 不传 `batch_id`，在本地 `READY` 候选中整批随机选路 | **绝不重试**（固定单次尝试；无论超时、连接失败、过载或非 `READY` 立即失败返回，避免久占推理引擎内存/显存；连接故障或非 `READY` 触发本地临时排除供后续请求规避） |
| `BatchPutEnd` | 汇总原批次中所有已分配项的写盘结果后 | 独立随机选路一次，同一次请求可跨桶 | 业务跳过按成功处理。RPC 超时或数据库结果未知时不重发，不补发 `REVOKE` |

### 4.2 RPC 接口定义

`BatchPutStart` 沿用原有批量占位名称。原 DFS 路径按结果分组调用
`BatchPutEnd` 和 `BatchPutRevoke`。带分配代际时分别使用 `BatchPutEndV2` 和 `BatchPutRevokeV2`。
MoonIndex 复用 Store 的分组流程和两个 V2 接口的入参。`PutCompletion` 按原分配批次
收集 `ObjectMetaV2` 和 `RevokeObjectMetaV2`，用 key 匹配原桶 UUID、桶号和偏移。
V2 调用只暂存结果，`Flush()` 统一返回整批汇报状态。即使 Store 按 128 项分组，
MoonIndex 也只发送一次 `BatchPutEnd`，逐项标记 `END` 或 `REVOKE`，失败不重发。
`IndexStoreAdapter::Commit()` 仅指数据库事务提交。

Client 沿用 Store 的 `MOONCAKE_STORE_CHECKSUM`，进程首次使用时读取，默认关闭。
设置为 `1` 时，原 Store 使用 CRC64，MoonIndex 使用 CRC32C。两者共用一个开关。
Store V2 的校验值容器仍为 64 位，MoonIndex 在协议边界检查取值范围并写入 32 位字段。
关闭时省略 `object_checksum`，写盘成功的对象仍按 `END` 发布。
`REVOKE` 不携带校验值。

MoonIndex 的 RPC 使用独立的 `mooncake::moonindex::ErrorCode`（`int32_t`），
仅定义 Server 协议需要的错误码，保留 Store 中对应的名称、数值和语义。
Client 在接口边界按约定映射错误码。对象状态使用
[`mooncake::moonindex::BucketEntryState`](index-store.md)，只含 `PENDING` 和 `COMMITTED`。

#### 4.2.1 `BatchPutStart`（批量占位）

```cpp
struct BatchPutStartItem {
    std::string key;
    uint64_t object_size;       // 原始对象字节数，必须 > 0
};

struct BatchPutStartRequest {
    std::string client_id;
    std::vector<BatchPutStartItem> items;
    uint32_t rpc_timeout_ms;   // 前台剩余超时预算，约束服务端等待
};

// key_status 使用 MoonIndex 的 ErrorCode：
//   OK                            : 已分配位置并写入 PENDING，Client 需写 DFS 并调用 BatchPutEnd
//   OBJECT_ALREADY_EXISTS (-705)   : COMMITTED 或未满 30 秒的 PENDING
//   REPLICA_IS_NOT_READY (-703)    : 同一请求中后续重复项
//   NO_AVAILABLE_HANDLE           : DFS 空间不足、桶号耗尽或等预建桶超时
//   INVALID_PARAMS                : 空 key、0 字节、单对象超桶容量或超后端单记录上限（前缀截断）
//   DFS_NETWORK_TIMEOUT           : IndexStore 事务超时或已熔断（前缀截断）
//   UNAVAILABLE_IN_CURRENT_STATUS : 写队列满、非 READY、失租或前缀截断

struct BatchPutStartResult {
    uint32_t input_index;       // 原请求下标
    std::string file_path;      // 创建桶的 UUID 规范文本
    int32_t shard_idx;          // 本地桶号
    uint64_t offset;
    uint64_t object_size;
    uint64_t aligned_size;
    uint64_t put_start_time_s; // Unix 秒
};

struct BatchPutStartResponse {
    ErrorCode status;
    uint64_t alignment;
    std::vector<ErrorCode> key_status;  // 与输入一一对应
    std::vector<BatchPutStartResult> allocated_items;  // 仅含获得位置的项
};
```

#### 4.2.2 `BatchPutEnd`（逐项发布或撤回）

```cpp
enum class PutAction : uint8_t {
    END = 0,
    REVOKE = 1
};

struct BatchPutEndItem {
    std::string key;
    ServerEpoch server_epoch; // 原副本 file_path 解析为 16 字节 UUID
    uint32_t bucket_id;       // 原副本 shard_idx
    uint64_t offset;
    PutAction action;      // 本项写盘结果
    std::optional<uint32_t> object_checksum;  // END 可选
};

struct BatchPutEndRequest {
    std::vector<BatchPutEndItem> items;  // 可包含多个桶
};

struct BatchPutEndResponse {
    ErrorCode status;
};
```

### 4.3 对象索引状态机（`ObjectIndex`）

```mermaid
stateDiagram-v2
    [*] --> PENDING : 缺失时 BatchPutStart 插入
    PENDING --> PENDING : 满 30 秒后新 BatchPutStart 覆盖，换位置
    PENDING --> COMMITTED : END 匹配，按需写入 crc32c
    PENDING --> [*] : REVOKE 匹配或 GC 条件删除
    COMMITTED --> [*] : GC 条件删除
```

COMMITTED 不允许直接覆盖。只有 `BatchPutEnd` 中位置匹配的 `END` 或 `REVOKE` 才能发布或撤回占位。
若正向行已不存在，迟到的动作不能新建该行。

---

## 5. 端到端正常写入路径

```mermaid
sequenceDiagram
    participant E as 推理引擎
    participant C as Mooncake Client
    participant A as Server A
    participant B as Server B
    participant DB as IndexStore
    participant F as ParaStor
    E->>C: BatchPut
    C->>A: 随机选路，整批 BatchPutStart
    A->>A: 单 Lane 去重和规划
    loop 按桶和事务预算串行执行
        A->>DB: 校验目标桶，按 key 复核正向表
        DB-->>A: 仅对缺失或可覆盖的项分配
        A->>DB: 同事务写入正向占位和反向成员
        DB-->>A: 事务结果
    end
    A-->>C: 一次返回副本信息和逐项状态
    C->>C: 暂存到统一 Buffer 并入队
    C-->>E: 已接收
    opt 有分配且能汇总结果
        C->>F: 后台合并写入
        F-->>C: 写入与可见性结果
        C->>B: 重新随机选路，整批 BatchPutEnd
        loop 按桶和事务预算串行执行
            B->>DB: 仅复核 ObjectIndex 的 PENDING 和原位置
            B->>DB: 条件发布或撤回，不匹配则跳过
            DB-->>B: 事务结果
        end
        B-->>C: 返回整批处理状态
    end
```

A 和 B 可以是同一个实例。数据库事务的切分对 Client 透明。
文件 I/O 不在数据库事务内，无分配时不写文件、不发 `BatchPutEnd`。

### 5.1 阶段一：Client 发起 `BatchPutStart`

Client 内部用 `StartBatchPut` 准备请求，调用 Server 的 `BatchPutStart`。
下文沿用原 Client 的函数名描述各阶段，执行顺序和重试规则以 MoonIndex 协议为准。

1. **入参校验。** 检查 Client、空批和对象长度。只为已分配项申请 Buffer，
   跳过项不占用暂存空间。
2. **均匀随机选路与直发**：Client 不拆批，**不生成/传递 `batch_id`**，经 `ServerRouter` 在本地 `READY` 候选中整批随机选路（候选为空立即返回 `DFS_SERVICE_UNAVAILABLE`）发送 `BatchPutStart`。
3. **绝不重试**：`BatchPutStart` 遇到连接失败、Server 故障、非 `READY` 或超时**立即返回失败，绝不重试**，严守前台延迟与显存周转。

### 5.2 阶段二：Lane 规划空间，IndexStore 串行执行 `BatchPutStart` 事务

1. **派发与准入**：`RpcDispatcher` 仅允许注册租约有效的 `READY` 实例接收
   新请求。队列满或非 READY 返回 `UNAVAILABLE_IN_CURRENT_STATUS`。
   Lane 出队时检查本地租约和 DB 熔断器。每次事务（含冲突重试）、等待预建桶返回、
   激活新桶及发放位置前均检查本地安全截止点。失效按 §7.2 退出。
2. **去重与事务规划**。同一批只进入一条 Lane。事务切分由 Server 内的
   IndexStore 执行，不向 Client 暴露事务边界。
   - Lane 按输入顺序去重，后续重复项标记 -703。批查 `ObjectIndex`
     规划分配。事务内重读同一 key，按第 2.1 节排重，不查原桶。
     COMMITTED 或不足 30 秒的 PENDING 返回 -705。
   - 全部跳过时不推进 `append_offset`，不写反向表，返回 OK 与空 `allocated_items`。
   - `ReserveInBucket` 从 Lane 的 `append_offset` 开始规划，按输入顺序调用
     `ComputeBucketEntryLayout` 计算对齐区间。`planned_append_offset` 表示纳入当前计划的
     最后一个区间的末尾，初值为 `append_offset`。逐项检查 `aligned_size <= bucket_capacity`
     和后端单 Key 编码长度限制。满足以下任一条件时，IndexStore 先提交当前非空事务。
     1. 再加入下一个对象会超过 `256` 个对象或 `256 KiB` 事务预算（因 `BucketMember` 为逐 key 空值，不再受单 Value 100 KB 限制）；
     2. 当前激活桶剩余空间 `bucket_capacity - planned_append_offset < aligned_size`（即将切桶）；
     3. 到达输入末尾。
3. **每笔 `BatchPutStart` 事务的操作**：
   - **桶状态校验与切桶**：
     - 常规写入：事务内读取并锁定复核 `BucketState(server_epoch, bucket_id)`（TiKV 防 SI 写偏序），要求 `state == ACTIVE` 且 `server_epoch == self.epoch`；
     - 切桶时，`PromoteReadyBucket` 从共享池取出预建桶，确认本代际有效且 Lane 独占该桶。激活事务写入
       `BucketState`（ACTIVE，`state_changed_s = now_s`）与
       `BucketAccess`（`last_access_s = now_s`）。`SealActiveBucket` 在同一事务中将旧桶
       从 ACTIVE 封存为 SEALED，更新状态变更时间，保留访问时间。
       低利用率标志的判定和赋值规则待定。
     - 首次激活遇到已有记录须停止并保留原桶。仅第 7.1 节中同一 Lane
       对同一次切桶结果未知的恢复可以复核后继续。
   - **正反向写入。** IndexStore 仅为新分配项写入 PENDING、原始长度、位置、
     `put_start_time_s = now_s` 和对应的 `BucketMember` 空值行。
   - 每次事务明确成功后推进 `append_offset = planned_append_offset`，重置连续超时计数。
     按原下标将位置追加到同一个 `allocated_items` 数组，继续处理剩余 key。
     发生截断时保留已确认的前缀。整批结束后统一复核租约并返回。
4. **共享预创建桶池切桶**：稳态下从单机共享预建池（目标 `2 × num_lanes`，默认 4 个）零等待弹出新桶并异步补桶；极端耗尽时的有界等待与前缀截断见 §6.2。

### 5.3 阶段三：Client 暂存统一 Buffer 与前台返回

有分配时，`SubmitDfsWrites` 为本批创建 `AsyncDfsWriteContext`，用 `keys`、`descriptors`
保存已分配项的 key 和副本位置，通过 `unified_buffer_allocator` 申请 `staging_buffer`。

1. Client 按 `input_index` 将 `allocated_items` 对应到源数据，只暂存已分配项。
   无分配时直接结束，不发 `BatchPutEnd`。申请对齐 Buffer 时，等待上限取
   `dfs_write_arena_wait_ms` 和前台剩余预算的较小值。
2. `StageDfsWriteData` 按输入顺序执行 D2H 或 Host 拷贝，填零对齐部分。遇到暂存失败则停止
   后续暂存，保留已完成的前缀。将本次 BatchPut 作为一个后台任务入队，记录 `enqueued_at`，
   成功入队后返回各项接收结果，调用方可复用源缓冲区。
3. 未暂存成功或无法入队的项记录为放弃。已分配项的最终结果统一汇总，
   无法安排后台处理时，保留占位供后续 `BatchPutStart` 覆盖或 GC 清理。

### 5.4 阶段四：Client 后台合并写 DFS 与可见性保障

`RunAsyncDfsWrite` 在 `AsyncDfsWriteContext` 中维护原请求中每个已分配项的写盘结果。
按桶合并文件 I/O 只影响读写文件的方式，不产生额外的 `BatchPutEnd` 请求。

1. **写盘预算**。从 Client 发起 `BatchPutStart` 前记录的本地单调时间开始计时，
   包含 RPC、暂存和排队耗时。到达 `deadline`（默认 25 秒）后停止启动新 I/O，未完成项标记放弃。
   写盘预算独立于新 `BatchPutStart` 的覆盖条件。`BatchPutEnd` 不复核占位年龄。
2. **可选校验值**。开启校验时，MoonIndex 后台写任务在调用 `BatchWrite` 前
   计算暂存数据的 CRC32C，只覆盖有效字节，跳过对齐填充。
3. **按代际和桶号打开或复用写 fd**：
   - 从 `file_path` 解析代际，从 `shard_idx` 取得本地桶号。仅当两者都相同时
     才复用写 fd。冷打开时按 §3.2 构造文件名。配置 **LRU 容量上限与空闲 TTL 自动关闭**，避免长期持有已被 GC `unlink` 的文件；
   - 冷打开**严禁携带 `O_CREAT`**，默认使用 `O_RDWR | O_DIRECT | O_CLOEXEC`（并按需应用 ParaStor 写上下文 ioctl）；显式关闭 `direct_write_enabled` 时使用 Buffered fd。
4. **相邻区间合并、`pwritev` 与可见性落盘**：
   - 按 `offset` 递增合并相邻对齐区间为连续写段（`run`），遵守 `IOV_MAX = 1024` 上限，循环处理 `EINTR` 与合法短写；
   - 只有完整写入且满足跨客户端可见性的对象才能标记 `END`。写入报错、
     异常短写或可见性无法确认的项标记 `REVOKE`。无法区分受影响范围时，
     放弃整个相关写段，其他确认成功的对象仍可提交。
   - Buffered 模式对写入的文件执行 `fdatasync`。失败时放弃依赖此次刷盘的项。
5. **汇总与释放**。每个对象只确定一次结果。超期的 I/O 迟到完成时不得再发布。
   Buffer 必须保留到对应 I/O 实际结束，无需等待 `BatchPutEnd` 应答。

### 5.5 阶段五：整批 `BatchPutEnd`，Server 串行执行事务

1. Client 在 `RunAsyncDfsWrite` 中汇总所有已分配对象，写入成功项标记 `END`，放弃项标记 `REVOKE`。
   为整个请求独立随机选路一次，发送一个 `BatchPutEnd`。单批跨桶、
   超过单事务预算或部分写盘失败均不增加 RPC 次数。
2. 接收 Server 的 Write Pool 将完整列表交给 IndexStore。IndexStore 按桶边界、
   对象数和字节预算串行执行事务。每笔只读写 `ObjectIndex`。
3. 按 key 核对 PENDING、`server_epoch`、`bucket_id` 和 `offset`。
   不查桶状态，不核对时间或长度。`END` 将状态改为 COMMITTED，
   删除占位时间，有校验值时写入 `crc32c`。`REVOKE` 删除匹配的正向记录。
   不匹配则跳过，全部跳过仍返回 OK。两种动作都保留反向成员。
   响应只含处理状态。写 fd 按缓存容量、空闲 TTL 和 I/O 错误清理。
4. 数据库访问失败或事务结果未知时停止后续事务，返回系统错误。此前已提交的
   事务保持生效。Client 不重发，不重新分配，不对结果未知的项补发 `REVOKE`。

例如 400 个已分配对象分布在两个桶，每桶 200 个且均未超过字节预算。
Client 共发送一次 `BatchPutStart` 和一次 `BatchPutEnd`。两个 Server 可以不同，各自
在本进程内串行执行两笔数据库事务。若第一个桶中一个 key 的位置已被替换，
其余 399 项均满足发布条件，则发布 399 项，跳过 1 项，`BatchPutEnd` 返回 OK。

---

## 6. 并发控制、资源隔离与预创建桶池

### 6.1 MoonIndex Server 写路径并发模型

```mermaid
flowchart LR
    RPC["RpcDispatcher 复核注册租约并分发"] --> Q_R1["Lane 0 有界队列"]
    RPC --> Q_R2["Lane 1 有界队列"]
    RPC --> Q_CA["BatchPutEnd 专属有界队列"]

    Q_R1 --> L1["Lane 0 · 内存尾指针与独占激活桶"]
    Q_R2 --> L2["Lane 1 · 内存尾指针与独占激活桶"]
    Q_CA --> CAW["无状态 BatchPutEnd 工作池"]

    POOL["单机共享预建桶池（不入库，目标 2×N = 4）"] -.切桶弹出.-> L1
    POOL -.切桶弹出.-> L2
    BG_CREATE["后台补桶线程（排他创建，并发=2，带退避）"] --> POOL

    L1 -.切桶超时.-> SEALER["补封旧桶 ACTIVE → SEALED"]
    L2 -.切桶超时兜底.-> SEALER

    L1 --> DB_R["DB BatchPutStart 并发配额"]
    L2 --> DB_R
    CAW --> DB_C["DB BatchPutEnd 独立保底配额"]
    SEALER --> DB_C
```

关键隔离规则：
1. **`BatchPutEnd` 独立保底配额**：保留独立线程池、有界队列与 DB 并发额度，防止 `BatchPutStart` 洪峰挤压整批提交。
2. **有界队列快速拒绝**：Lane 队列满或等待已耗尽 RPC 剩余预算时立即返回 `UNAVAILABLE_IN_CURRENT_STATUS`。
3. **无全局写入硬上限快照**：不维护全局容量/桶数硬拒写快照键；当 ParaStor 物理空间不足触发 `ENOSPC` 时，预建池与写盘自动失败并退避告警，配合 GC 高水位淘汰与清理积压监控收敛。

### 6.2 单机共享预创建桶池（不入库）与耗尽降级

注册 STARTING 后先初始化 RPC、数据库及桶池。每条 Lane 激活一个桶，
再备足共享预建桶（默认 4 个），全部完成后才发布 READY。
预建文件在激活前没有桶状态行或访问时间行。
参考 Store 的 `ImmutableBucketAllocator` 后台预建机制，MoonIndex 独立实现单机多 Lane 共享桶池。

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

### 7.1 `BatchPutStart` 事务结果未知（`COMMIT_RESULT_UNKNOWN`）防写串机制

```mermaid
flowchart TD
    START["Lane 规划区间 [append_offset, planned_append_offset)"]
    START --> TX["BatchPutStart 事务复核目标桶，写入正向占位与反向成员"]
    TX --> RES{"事务返回结果"}

    RES -->|"数据库事务明确提交成功"| OK["更新 append_offset = planned_append_offset、重置连续超时计数，继续下一子批"]

    RES -->|"明确回滚 / OCC 冲突"| CONFLICT{"热点 key 冲突且未超重试上限？"}
    CONFLICT -->|"是"| RETRY["append_offset 不变：重读 ObjectIndex 去重后重规划重试（最多 2 次）"]
    CONFLICT -->|"否"| TRUNC_DEF["append_offset 不变：前缀截断，后续 key 返回失败"]

    RES -->|"结果未知 / 超时"| UNK["尾指针移至 planned_append_offset，不发放位置"]
    UNK --> TIMEOUT["累计超时，前缀截断返回 DFS_NETWORK_TIMEOUT"]

    TIMEOUT --> CB{"连续超时达到熔断阈值？"}
    CB -->|"是"| OPEN["写熔断器 OPEN：冷却期内直接拒写，防止空洞耗尽桶空间"]
    CB -->|"否"| DONE["不确定区间留作桶内空洞，潜在占位按 30s 规则与整桶 GC 回收"]
```

1. **区间绝不重叠（I2）**：无论超时子批 `A` 是否落库，Lane 的 `append_offset` 已跳过 `[old_append_offset, A.planned_append_offset)` 且不向 Client 发放位置；后续子批 `B` 使用不相交区间。若 `A` 实际落库，其 `PENDING` 占位在 30s 后可被新写分配新位置惰性覆盖，并随 `BucketMember` 由整桶 GC 清理。
2. **切桶结果未知。** 若 B1 切到 B2 时事务超时，保留 B2 的计划尾指针，
   将 B1 加入 `pending_seal_buckets`。下次操作必须复核 B2 属于
   本 Lane 的这次激活。未激活时按激活协议写入两行，已激活时不得重置热度。
   后台发现 B1 仍为 ACTIVE 时条件补封，更新状态变更时间。
3. **连续超时熔断**：单 Lane 连续超时达阈值（默认 `3` 次）立即进入 `OPEN` 熔断（冷却 `5s`，不推进 `append_offset`），防空跳耗尽整桶，冷却后 `HALF_OPEN` 探测自愈。

### 7.2 分配期前缀截断、逐项发布与 Server 生命周期

- **分配期前缀截断（I5）**：规划阶段遇单对象过大或单记录超限，先提交前方已规划前缀子批，出错 key 及后续全部截断；提交阶段遇 DB 超时或切桶无桶，保留已提交的前缀子批，当前及后续子批全部截断，绝不“前败后成”。
- **逐项处理（I6）**：文件 I/O 的失败范围按 §5.4 判定，条件不匹配只影响
  对应 key。所有项在一次 `BatchPutEnd` RPC 中处理，业务跳过不触发整批回滚。
- **Server 生命周期**（[路由设计](routing.md) §4.4）：
  - 计划下线时关闭入口，发布 DRAINING，保持续租并排空已接收请求。
    封存当前激活桶，清理未激活的本机预建文件，校验归属后注销双键。
  - 确认失租、注册归属异常或超过安全截止点时，立即停止准入、分配、建桶、
    激活、补封和 GC。放弃未发出的授权，进程退出，禁止在原进程内重新注册。
    新进程使用新 UUID、新桶池，不恢复旧尾指针。
  - 本地检查与数据库提交之间存在时间窗口。已发出的 `BatchPutStart` 可能在失租后
    落库，甚至激活新桶。已封存的桶拒绝追加，未封存的旧桶由 GC 后续扫描
    处理。未返回的位置不复用，PENDING 满 30 秒后可由新 `BatchPutStart` 覆盖。
  - 已返回的有效预留可由其他实例提交。GC 扫完桶状态后线性一致读取
    `epochs/`，对离线 UUID 的 ACTIVE 桶复核封存。未入库文件按
    [双向对账规则](eviction.md) §7 复核，不能确认旧写已隔离时保留文件。
- **Client 优雅退出**：停止接收新写入，未开始的 I/O 标记放弃。
  仍可汇总时按原批次提交一次。已发出提交的请求不补发 `REVOKE`。
  `DrainAsyncDfsWrites` 等待在途 I/O 结束，期间保留 Buffer 引用。

### 7.3 全量异常场景汇总矩阵

| 分类 | # | 异常场景 | 检测手段 | 处理与恢复动作 | 最终状态与不变量保障 |
| --- | --- | --- | --- | --- | --- |
| **Client 前台** | 1 | 非法入参（空批、0 字节、单对象 > 桶容量或单 key 超后端上限） | Client / Server 校验 | 拦截或前缀截断返回 `INVALID_PARAMS` | 不分配空间，守住 I3、I5 |
| | 2 | 批内重复 key | Lane 去重 | 首项正常处理，后续项 -703，不新增反向行 | I4 |
| | 3 | Buffer 耗尽 | 暂存超时 | 保留已暂存前缀，其余放弃，统一汇总 | 不拆 RPC |
| | 4 | D2H 或拷贝失败 | 拷贝接口报错 | 失败项及未暂存项标记 `REVOKE` | 不发布未写完的数据 |
| | 5 | 无法入队 | 队列满或关闭 | 释放未使用的 Buffer，无法发送时等待后续覆盖或 GC | 不阻塞前台 |
| | 6 | Client 进程崩溃 | 无显式通知 | 占位满 30 秒后可由新 Put 覆盖，或随桶回收 | I1、I7 |
| **网络与 etcd** | 7 | Client 轮询 etcd 失败或无候选（`candidates.empty()`） | 30s 轮询失败 / 空候选 | 轮询失败保留最近成功快照，结合本地连接状态选路；成功读空表则清空快照；无候选返 `DFS_SERVICE_UNAVAILABLE` | 写请求不等待 etcd |
| | 8 | `BatchPutStart` 断连或超时 | RPC 错误 | 不重发，已写占位满 30 秒可覆盖 | I2、I7 |
| | 9 | `BatchPutEnd` 超时、失败或结果未知 | RPC 错误或系统错误 | 不重发、不重新分配、不补发 `REVOKE` | 已提交事务保留 |
| | 10 | 部分或全部项不匹配 | 逐项条件检查 | 跳过并统计，其余项继续，处理完成返回 OK | 无业务重试 |
| | 11 | Client 与原 `BatchPutStart` Server 网络分区 | `BatchPutEnd` 独立随机选路 | 可在其他实例提交，若仍选中失联实例则本次失败 | 不依赖原分配者内存 |
| **Server 与桶池** | 12 | 跨实例抢写 | 事务冲突 | 回滚后重读，最多重试 2 次，已有有效记录返回 -705 | I4 |
| | 13 | 切桶时单机共享预建池耗尽 | 预建池为空 | 退避期立即失败；否则唤醒补桶并有界等待；仍无桶前缀截断返 `NO_AVAILABLE_HANDLE` | 守住 I5，不阻塞前台 |
| | 14 | 预建失败或桶号耗尽 | 检查 errno 和本地计数器 | 同名冲突保留文件并退出，其他错误按 §6.2 退避，耗尽停止取号 | 禁止覆盖或回绕 |
| | 15 | 宕机或同地址重启 | 注册 UUID 变化 | 新进程另建桶池，旧桶由 GC 复核封存 | 不接管旧桶，允许有效提交 |
| | 16 | 失租或进程暂停 | 本地截止点和注册归属校验 | 停止发放位置并退出，已在途的事务按 §7.2 收敛 | 已封存桶不再追加 |
| | 17 | 计划下线 | DRAINING | 排空请求、封桶、删预建文件、注销 | 在途 `BatchPutEnd` 可跨实例完成 |
| | 18 | `BatchPutStart` 洪峰 | 独立线程池和数据库额度 | 保留 `BatchPutEnd` 配额，`BatchPutStart` 队列满时拒绝新请求 | 避免提交积压 |
| **IndexStore** | 19 | `BatchPutStart` 事务明确回滚 | DB 返回明确回滚 | `append_offset` 不推进，非冲突错误前缀截断返回 | 不产生无谓空洞，守住 I5 |
| | 20 | `BatchPutStart` 事务结果未知 / 超时 | DB 返回 `COMMIT_RESULT_UNKNOWN` / 超时 | **`append_offset` 不回退**（跳空洞）、不发放位置，前缀截断返 `DFS_NETWORK_TIMEOUT` | 100% 防止区间重叠，守住 I2 |
| | 21 | DB 连续超时雪崩 | 连续超时计数达阈值 | 写熔断器 `OPEN` 冷却拒写，半开探测恢复 | 防止空跳耗尽整桶空间 |
| | 22 | 大批触发事务大小上限或单 key 超 FDB 10,000 B 限制 | 服务端规划切片 | 按 256 对象与 256 KiB 事务预算切分子批，单 key 超限返回 `INVALID_PARAMS` | 严格满足 FDB/TiKV 限制 |
| | 23 | `BatchPutStart` 与封桶并发 | 事务内保护目标桶状态 | 避免封桶后插入新成员 | I8、G1 |
| | 24 | 占位已删除或位置变化 | 按 key 复核 | 跳过不匹配项，继续处理其他项 | 保护新位置 |
| | 25 | 跨节点时间偏移 | 比较 `uint64` 时间戳 | 先比较再减法，负时间差不触发覆盖，记异常。正常满 30 秒即可覆盖 | 防止无符号下溢 |
| **DFS 文件系统** | 26 | 打开失败 | ENOENT 或 ESTALE | 清理该桶 fd，相关项标记 `REVOKE` | 禁止创建文件 |
| | 27 | 直接写不支持或未对齐 | EINVAL 或 EOPNOTSUPP | 放弃受影响项并告警 | 禁止静默降级 |
| | 28 | 写入失败或异常短写 | 检查写段结果 | 无法确认完整写入的对象标记 `REVOKE` | 保留其他成功项 |
| | 29 | 刷盘失败 | fdatasync 报错 | 放弃依赖本次刷盘的项 | 未确认可见的对象不发布 |
| | 30 | 写盘超期 | 本地单调时钟 | 未完成项标记 `REVOKE`，迟到 I/O 不再改结果 | 不单独补发 RPC |

---

## 8. 关键配置参数、可观测性与测试验证

### 8.1 推荐默认配置参数

| 模块 | 参数名 | 推荐默认值 | 说明与约束 |
| --- | --- | --- | --- |
| Server 通道 | `write_lanes_per_server` | `2` | 每台 Server 的分配通道数（可配置） |
| Server 桶池 | `ready_bucket_target` | `2 × write_lanes_per_server`（默认 `4`） | 单机共享预创建桶池目标容量（不入库） |
| Server 桶池 | `bucket_create_concurrency` | `2` | 后台并发排他预建桶线程数 |
| Server 桶池 | `bucket_rollover_wait_ms` | `200 ms` | 预建池耗尽时的最大等待预算（受 RPC 剩余预算截断） |
| 桶规格 | `bucket_capacity` | 全群固定配置（如 `64 GiB`） | 单桶容量上限与单对象对齐大小上限 |
| 桶规格 | `alignment` | 全群固定配置（默认 `4096`） | 对齐粒度（2 的幂，且 `>= 4 KiB` 满足 `O_DIRECT`） |
| 事务切分 | `max_tx_keys_per_sub_batch` | `256` | Server 每笔 `BatchPutStart` 或 `BatchPutEnd` 事务的对象上限，独立于 RPC 消息大小限制 |
| 事务切片 | `max_tx_metadata_bytes` | `256 KiB` | 单事务预算（`BucketMember` 为空值，不再受 FDB 单 Value 100,000 B 限制） |
| GC 保护 | `pending_ttl_ms` | 30000 | `BatchPutStart` 覆盖阈值 30 秒，不自动删除占位 |
| 写盘预算 | `batch_write_deadline_ms` | `25000 ms` | Client 自发出 `BatchPutStart` 起用单调时钟限制写盘时间，预留提交时间 |
| GC 保护 | `clock_skew_grace_ms` | `3000 ms` | 用于 GC 封桶和读保护，不延长 PENDING 的 30 秒期限 |
| DB 保护 | `index_tx_timeout_ms` | `2000 ms` | 单次事务超时（低于 FDB 5s 硬限） |
| DB 保护 | `db_timeout_circuit_breaker_threshold` | 连续 `3` 次超时 | 触发 Lane 写熔断，冷却期默认 `5000 ms` |
| Client 写盘 | `direct_write_enabled` | `true` | 默认 `O_DIRECT`；置 `false` 时启用 Buffered + `fdatasync` |
| Client fd 缓存 | `client_write_fd_cache_max_entries` / `idle_ttl_ms` | `512` / `120000 ms` | 按代际和本地桶号缓存写 fd，LRU + 空闲超时自动关闭（`BatchPutStart` / `BatchPutEnd` 均固定单次直发，不换 Server 重试） |

### 8.2 核心可观测性指标与基线验收

结合 [设计基线](baseline.md)（500 节点、4,000 Client、≤ 20 Server，正常运行时写 RPC 平均延迟上限 **≤ 100 ms**，重点检查 P99 与 P99.9，写 RPC 延迟与 Client 异步写文件耗时分开统计）：

- **前台与预留**：`moonindex_batch_put_start_latency_us`（均值 / P50 / P99 / P99.9）、
  `moonindex_batch_put_start_keys_total`（按 `outcome` 区分 `ok`、
  `object_already_exists`、`replica_is_not_ready`、`truncated`、`failed`）、
  `moonindex_batch_put_start_sub_batches_per_req`、
  `moonindex_batch_put_start_prefix_truncations_total{reason}`。
- **桶池与切桶**：`moonindex_bucket_rollover_total`、`moonindex_bucket_pool_ready_count`、`moonindex_bucket_pool_exhausted_total`、`moonindex_bucket_pool_wait_latency_us`、`moonindex_bucket_seal_retry_total`。
- **DB 异常与熔断**：`moonindex_index_tx_latency_us{op=batch_put_start|batch_put_end|seal}`、`moonindex_index_tx_unknown_total`、`moonindex_index_hole_bytes_total`、`moonindex_write_circuit_breaker_open_total`。
- **Client 异步写与发布**：`moonindex_client_staging_wait_us`、
  `moonindex_client_dfs_write_latency_us`、
  `moonindex_client_merged_runs_per_batch`，
  `moonindex_batch_put_end_transactions_per_req`，
  `moonindex_batch_put_end_skipped_keys_total{reason}`，
  `moonindex_batch_put_end_latency_us`（整批 RPC 均值 / P99 / P99.9）、
  `moonindex_batch_put_end_total{status}`、`moonindex_batch_put_end_items_total{action=end|revoke}`、
  `moonindex_pending_expired_total`（按满 30 秒后实际覆盖的项计数）。

### 8.3 故障注入与验证矩阵

1. **防写串压测（I2）**：读写两端开启校验，向 `BatchPutStart` 事务注入 `COMMIT_RESULT_UNKNOWN`，验证 Lane 跳过不确定区间不回退、不发放位置，所有成功发布对象读回 CRC32C 100% 一致、物理区间零重叠。
2. **切桶超时**。验证 B2 激活时两行同事务创建，B1 补封不重置热度。
3. **连续超时熔断**：注入连续 DB 超时，验证达阈值后熔断器打开不再空跳耗尽桶空间，恢复后半开自愈。
4. **分配期前缀截断（I5）**：构造跨 2 个桶的 400-key 批次，在切桶时耗尽预建池或注入单对象超桶容量（`INVALID_PARAMS`），验证前桶前缀成功且可读、后桶全部截断。
5. **跨桶与部分失败（I6）**。同一次 `BatchPutStart` 跨两个桶。注入写段失败、被替换的占位
   和已发布项，验证一次 `BatchPutEnd` 内串行执行多笔事务，成功项发布，放弃项
   条件删除，失效项跳过。全部跳过仍返回 OK，数据库错误不返回业务成功。
6. **跨实例 `BatchPutEnd`**：`BatchPutStart` 返回后关闭原实例。验证选中其他候选时可发布
   有效预留，若仍选中失联实例则本次失败，均不二次选路。
7. **失租和迟到事务（I8）**：暂停进程跨过本地截止点，验证恢复后不再发放位置。
   注入已发送的激活事务迟到落库，验证 GC 下一轮封存且空间不复用。
   封存后拒绝追加。CLEANING 内仍匹配的占位可提交。注入同名文件冲突，
   验证保留原文件并退出。
8. **覆盖边界（I4）**。验证同批后续重复项返回 -703。新 `BatchPutStart` 遇到
   29 秒的占位返回 -705。满 30 秒后分别验证两种并发顺序。
   旧 `BatchPutEnd` 先发布则新 `BatchPutStart` 返回 -705。新 `BatchPutStart` 先覆盖则旧分配的 `END`
   或 `REVOKE` 跳过。GC 清理前 COMMITTED 不得覆盖，删除后才可插入。
   访问跟踪应显示排重不查原桶，提交只访问正向表。
9. **相同本地序号、不同注册代际**：验证不同 `server_epoch` 拥有相同 `bucket_id`（`shard_idx`）时，Client 写 fd 缓存、打开与提交互不串桶。
10. **[基线性能验收](baseline.md)**：模拟多 Client 并发读写，分别验证 `BatchPutStart` 和 `BatchPutEnd` 的平均延迟 ≤ 100 ms，重点检查各方法的 P99 和 P99.9；Client 异步写文件耗时另计；单独报告故障和切主期间的均值、P99、P99.9、样本量和超时率。
