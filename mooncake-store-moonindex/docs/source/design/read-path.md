# MoonIndex 单副本 · 读路径详细设计

[返回文档目录](../../README.md)

[整体架构](architecture.md) · [设计基线](baseline.md) · [服务发现与路由](routing.md) · [内存索引与桶状态](index-store.md) · [写入路径](write-path.md) · [淘汰与 GC](eviction.md)

本文说明 BatchGet、BatchQuery 和 BatchIsExist 如何通过 L3 分流、
按目标单跳查询、直读共享 DFS 并校验结果。Client 已支持缺桶异步反馈。
属主按代际复核，只有确认文件缺失才触发缺桶退役。

## 1. 设计范围与系统边界

### 1.1 基线约束与设计目标

依据 [设计基线](baseline.md)（500 推理节点、4,000 Client、≤ 20 Server、3 etcd 节点、百亿级 key）：

- **单跳低延迟元数据查询**：正常运行时，读 RPC（`BatchGetReplicaList`、`BatchExistKey`）算术平均延迟 **≤ 20 ms**，同时报告 P99、P99.9、样本量与超时率；切主、Server 故障及恢复期间单独统计。
- **零放大未命中**：`ObjectIndex` 仅保存本进程当前 UUID 分配的记录；记录缺失、`PENDING` 或新准入发现桶已退役时返回 `MISS`，**绝不向其他节点二次跳查**，无恢复会话与索引回传。
- **本机直接原子计热**：仅 Get 在桶准入成功时原子更新本机桶表的 `last_hit_sec`；`BatchExistKey` 不计热、不读文件；彻底取消外部 DB 热度写回线程。
- **计时独立**。Client 沿用 Store 的批量读超时。延迟删除从退役排空后起算，
  慢读可以跨过删除时刻。
- **对外接口与 L3 分流完全兼容**：保持既有 `mooncake-store` 对外 API 不变；默认读策略先查 L3 内存缓存，仅明确未命中项透传 MoonIndex L4，保留 L3 命中与错误原样返回。

### 1.2 Client 复用边界与单副本聚焦

| 层次 | 复用现有 `mooncake-store` 能力 | MoonIndex 单副本实现重点 |
| --- | --- | --- |
| **对外 API 与 L3 分流** | 完整保持 `Get`、`BatchGet`、`BatchQuery`、`BatchQueryReadOnly`、`IsExist`、`BatchIsExist`、`BatchIsExistByReplicaType` 签名与语义 | 适配层（[adapter.cpp](../../../client/src/adapter.cpp)）在 `DEFAULT` 策略下先查 L3，仅 `OBJECT_NOT_FOUND`/`false` 透传 L4；将命中项映射为 `QueryResult`（保留 `file_path` UUID 与 `shard_idx` 桶号） |
| **路由与 RPC** | 成员快照、WRH、按目标限流和连接池 | 同目标单发，缺桶反馈定向原进程 |
| **DFS 数据面** | Store 批量读取、在途准入、校验和预取 | 分层路径，按文件和实际读模式缓存句柄 |
| **Server 读侧** | 挂载健康快照、读线程池 | 批内去重、本机查表、Get 命中计热 |

## 2. 核心语义与安全不变量

读路径所有协议、锁操作与异常分支必须满足以下 **7 条安全不变量**：

| 编号 | 不变量 | 含义与保障手段 |
| --- | --- | --- |
| **R1** | 发布可见性与一步逻辑失效 | 读到已提交槽位且本批对该桶的准入成功才命中。退役阻止后续新准入，已获准的批内结果可以继续展开。 |
| **R2** | 绝不返回损坏或截断数据 | 短读或 I/O 报错严格 Fail-Closed；开启 `MOONCAKE_STORE_CHECKSUM` 且对象携带校验值时，必须通过有效字节的 CRC-32C 校验才返回成功。 |
| **R3** | 分层不可变路径防串读 | 桶文件 append-only 不可变且 `{root}/epoch_{server_epoch}/bucket_{bucket_id:06d}.data` 永不复用；Client 同时核对 `file_path` 与 `shard_idx` 打开文件与复用 fd，慢读跨过删盘时刻，按实际读取或校验结果返回，禁止改读新代同号桶。 |
| **R4** | 逐 Key 独立返回且保持原序 | 跨多目标 Server 并发查询后按原下标还原；单个 key 未命中、单子批 RPC 失败、单桶缺失或单对象 CRC 失败仅影响对应项，且**绝不把 RPC 失败伪装成未命中**。 |
| **R5** | 读取资源生命周期 | 查表时拷贝位置。在途读持有句柄和目标缓冲区直到结束。排空后延迟 30 秒删盘 |
| **R6** | 仅 Get 命中计热 | `BatchGetReplicaList` 命中时原子刷新本机桶 `last_hit_sec`（单调取大）；未命中、`BatchExistKey` 均不更新热度。 |
| **R7** | 缺桶反馈 | 定向原进程，按代际校验。属主复核挂载和文件后再决定是否退役 |

### 2.1 对象命中判定表

| 本机 `ObjectIndex` 与桶状态 | `BatchGetReplicaList` | `BatchExistKey` | 本机桶 `last_hit_sec` |
| --- | --- | --- | --- |
| 有效 `COMMITTED`（桶为 `ACTIVE` 或 `SEALED`） | `OK`，返回副本位置、可选校验值与读保护信息 | `1` | **仅 Get 命中时原子取大更新** |
| `PENDING` | `OBJECT_NOT_FOUND`（-704） | `0` | 不更新 |
| 记录缺失 | `OBJECT_NOT_FOUND`（-704） | `0` | 不更新 |
| 新准入时桶已 `RETIRING`（即使还未清表） | `OBJECT_NOT_FOUND`（-704） | `0` | 不更新 |
| 子批 RPC 错误 / 超时 / 服务不可用 | 对应项返回 RPC 错误（**绝不转 `MISS`**） | 对应项返回错误 | 不更新 |

## 3. RPC 协议、读保护与 Client 兼容适配

### 3.1 路由与不重试策略总览

| RPC 方法 | 调用时机 | 路由策略 | 目标 UUID 校验与故障处理 |
| --- | --- | --- | --- |
| `BatchGetReplicaList` | Get、查询和预取 | WRH 选址，同目标合批 | 单发，断连和传输超时触发限流 |
| `BatchExistKey` | 存在性查询 | 同上 | 同上 |
| `BatchInvalidateDfsBuckets` | 桶文件缺失 | 按原进程分组 | 不重试，限流时跳过 |

引擎可传入 `route_hints`。Python 辅助函数以 128 项划窗。
L3 过滤、Session 刷新和预取保留原路由键，按所选子集重建区间。
缺少提示的项按完整 key 选址。参见[路由示例](routing.md)。

### 3.2 查询、存在性与反馈报文

以[业务 RPC 与处理器接入](rpc-protocol.md)为准。

- RpcChannel 先校验租户和策略，DEFAULT 与 DFS_ONLY 共用原生读方法。
  请求只传 client_id、keys 和 rpc_timeout_ms，保留原读池的出队预算检查。
- Get 返回同序扁平位置和状态。RpcChannel 按[位置编码](index-store.md#23-由位置计算-v2-分配代号)
  生成 COMPLETE DFS 描述符，将相对保护时长传给上层，保留校验值 0 和缺省的区别。
  Exist 返回 0/1 字节。两种查询均保留业务错误。
- 上层 BatchInvalidateDfsBucketsV2 按原进程分批、去重。网络复用
  BatchInvalidateDfsBuckets，每项传原代际和本地桶号。合法桶号范围为
  1～INT32_MAX。跨代不查盘，生产处理范围见第 4.2 节。

### 3.3 DFS 读取超时与延迟删除

命中回包的 `read_protection_window_ms` 默认 25000，须为正且能放入 uint32。
该字段供协议兼容，Client 不据此设置 MoonIndex 文件的读取截止时间。
Client 读取和属主回收可以交错，删盘不会等待远端读任务结束。

```mermaid
sequenceDiagram
    participant C as Mooncake Client
    participant S as 属主 Server (Read Pool)
    participant E as 属主本地回收 Executor
    participant F as ParaStor
    C->>C: 元数据查询使用独立 RPC 超时
    C->>S: BatchGetReplicaList，按目标合批
    S->>S: 按完整 key 去重，在分片读锁内拷出已提交值
    S->>S: 收集结束后按桶判定准入，Get 获准时计热
    S-->>C: 返回 (file_path=UUID, shard_idx=bucket_id, offset, aligned_size, 可选校验值)
    E->>E: 置本机桶 RETIRING，阻止新准入并等在途准入退出
    par 已取得位置的在途读取
        C->>C: 等待 DFS 读取名额，准入后单独计时
        C->>F: 按 Store 批量读取策略读 root/epoch_UUID/bucket_ID.data
        F-->>C: 返回数据 · 校验长度与可选 CRC-32C
    and 属主并行回收 (路径 A 清表 + 路径 B 30s 保护期)
        E->>E: 路径 A 异步扫 BucketArena 清正向索引并归还 Slab
        E->>E: 路径 B 自排空时刻按本机单调时钟等满 30s
    end
    E->>F: 复核挂载健康后直接 unlink 桶文件 (失败转入本机 CLEANING 退避队列)
```

- **元数据查询**　L3、MoonIndex RPC、Session 等待和预取前的停留时间均不扣减 DFS I/O 预算。
  MoonIndex 的不可变位置不受元数据窗口限制。原有 L3 与普通 Master 的租约规则不变。
- **读取超时**　沿用 Store 的 `DfsBatchGetTimeoutMs`。申请在途名额时独立等待，
  获得名额后重新计时。每次批读按实际请求总大小计算，默认固定 70 秒加 10 秒乘以系数。
  不超过 1 GiB、超过 1 GiB 且不超过 4 GiB、超过 4 GiB 的系数依次为 2、8、16，
  默认预算依次为 90、150、230 秒。基准值为 0 时关闭该计时。
- **缓冲区与结果**　有缓冲区所有者时，超时可提前返回，后台任务完成前仍持有缓冲区和在途配额。
  无所有者时沿用阻塞读，避免返回后继续写调用方内存。慢读跨过删盘时刻，完整读取且校验通过仍成功。
  桶文件缺失时仍异步反馈。短读、校验错误、根目录失效和普通超时不触发缺桶复核。
- **延迟删盘**。属主置 RETIRING 并排空桶准入后，再按单调时钟默认等待
  30 秒，复核租约、共享挂载、本代目录身份和文件类型后删除。

### 3.4 现有 Mooncake Client 对外接口兼容映射

| 现有 `mooncake-store` Client API | MoonIndex 单副本适配映射（见 [adapter.cpp](../../../client/src/adapter.cpp)） |
| --- | --- |
| `BatchQuery(keys, ...)` | DEFAULT 只透传 L3 明确未命中项。DFS_ONLY 直查 |
| `Get(key, slices)` / `BatchGet(keys, slices)` | 先经 `BatchQuery` 获取 `QueryResult`，再复用 `DistributedStorageBackend::BatchRead` 执行 DFS 直读与可选 CRC-32C 校验 |
| `BatchGet(keys, query_results, slices)` | 复用已返回的位置，批量读取并校验 |
| `IsExist` / `BatchIsExist` / `BatchIsExistByReplicaType(..., DFS)` | `DEFAULT` 先查 L3，仅 `false` 项透传调用 `BatchExistKey`（`DFS` 专用接口直调），逐 key 返回布尔值，**不更新桶热度、不触发文件 I/O** |
| `BatchQueryReadOnly` | 保留 Master 只读查询。当前生产调用来自本地 SSD 预取，筛选 `LOCAL_DISK` 副本。DFS 读取与 Session 预取不调用该接口，不增加 MoonIndex RPC 或计热 |

与 Store 一致，`BatchGetReplicaList` 和 `BatchExistKey` 不按 key 个数限制单个目标的子批。
路由后发往同一 Server 的 key 仍合为一次 RPC，超过 4096 项也不拆包。保留逐项回填、
单个 key 的长度校验、传输层报文约束、队列容量及超时控制。老版本 Server 仍可能拒绝大批次，
混合部署时先升级 Server，再放开发往该目标的批量。

## 4. 端到端正常读取与缺失桶定向复核

### 4.1 `BatchGet` / `BatchIsExist` 端到端流程

```mermaid
sequenceDiagram
    participant C as Mooncake Client
    participant S as 属主 Server
    participant F as ParaStor
    C->>C: 固定 READY 快照，按窗口首或完整 key 选址并合批
    C->>S: 并发直发各目标子批 BatchGetReplicaList 或 BatchExistKey
    S->>S: Read Pool 去重并逐片拷值，释放读锁
    S->>S: 收集完成后在本批内复用桶准入结果
    alt RPC 失败或超时
        S-->>C: 返回错误 (对应项返错不伪装 MISS · 不重试)
    else BatchExistKey 成功
        S-->>C: 按子批原序返回 1 或 0 (不计热)
    else BatchGetReplicaList 成功
        S->>S: Get 仅在实际取得桶准入时原子更新热度
        S-->>C: 返回位置与可选校验值
        C->>C: 收齐各目标子批按原下标还原 · 校验边界与 UUID 格式
        C->>F: 准入后按描述符读已有桶文件
        F-->>C: 校验读取长度与可选 CRC-32C · 逐 key 返回结果
    end
```

1. **去重和拷值**。[ObjectIndex::ReadBatch](../../../include/moonindex/object_index.h)
   对每个首次出现的完整 key 调用 [StageRead](../../../src/object_index.cpp)。
   每次只持一个分片的读锁。缺失和 PENDING 留空，Exist 只取桶号，
   Get 另取偏移、有效长度和可选校验值。重复项记录首次下标。
   最多 128 项用栈上的暂存行，超过后改用动态数组。最多 512 项使用
   1024 槽的去重表，更大的批次用哈希映射。这两个阈值都不限制 RPC 批量。
2. **按桶准入和展开**。全部行收集完才在无分片锁的情况下调用
   `AdmitRead`。8 个槽按 `bucket_id & 7` 选取，每槽保存完整桶号和成败。
   桶号相同直接复用，冲突时重新准入并覆盖。成功的 Get 在准入期间取
   `max(last_hit_sec, now_s)`，Exist 不计热。返回布尔值前已释放准入。
   同 key 重复项复制首项结果。不同 key 的同桶判定只在本次收集内复用。
   例如桶号 1、1、9、1 依次访问时需要 3 次实际判定。
   退役若发生在拷值与首次判定之间，本次判定失败。若发生在判定成功后，
   同批仍可使用缓存的结果。不会跨批保存准入，也不会持锁等待 Client 读盘。
3. **Client 核验与直读**。检查回包长度、进程 UUID、桶号、位置、对齐与容量边界。
   按[描述符映射规则](architecture.md)复用 Store 的 `BatchRead`。
   启用校验且对象带校验值时，仅对有效字节做 CRC-32C 校验。
4. **相邻读取的合并条件**。[Store 文件后端][store-io]在多个任务且 DFE
   扩展可用时尝试合并。单任务或扩展不可用时走原有逐对象读取路径，
   多项可并发执行。一次元数据 RPC 不能推断为一次物理读取。

[store-io]:
  ../../../../mooncake-store/src/l4/distributed_storage_backend_l4.cpp

### 4.2 缺失桶定向反馈与属主复核

[Client](../../../client/src/adapter.cpp)仅收集桶文件级的 `FILE_NOT_FOUND`。
按进程 UUID 和桶号去重，不保留用户读缓冲区。生产通道按属主逐组异步反馈，
前台读不等待，DFS 写线程也不等待。每次发送前重查原进程和网络状态。
原进程离线、处于 DRAINING、网络受限或 Client 正在关闭时，跳过尚未获准的组。
已发出的反馈随关闭流程排空。反馈结果不改写读取结果。

每个 Client 最多一个在途反馈批次。生产异步路径每批最多保留 4,096 个去重桶，
进程内最多 64 个批次，每地址最多 4 个在途请求。超额提示可跳过，不重试，
不占[写入预留](write-path.md#461-写入容量预留)。这些限制只约束后台反馈，
不限制 Get 或 Exist 的 key 数。

[分发器](../../../src/rpc_dispatcher.cpp)校验代际。跨代返回
`VERIFY_UNAVAILABLE`。同代有效非空请求进入独立队列，交给
[MissingBucketVerifier](../../../src/missing_bucket_verifier.cpp)复核。
客户端反馈和定时对账共用同一套目录身份校验、按桶去重与双重确认。
仅桶文件连续两次返回 ENOENT 才能退役。父目录缺失、目录被替换、挂载不可信、
权限错误以及其他 DFS 异常均保留索引。两次检查之间文件恢复也保留索引。

**缺桶复核的冷却**　两条入口共用同一个复核器。同一桶已有探测在途时，
后来的请求先等它结束，再检查桶状态和缓存。实际探测返回文件存在或无法复核时，
将结果与到期时刻记入 `cooldown_map_`，默认 10 秒内复用，期间不再探测文件。
同一桶再次查到过期条目时，先移除条目再尝试复核。当前写入路径没有把到期时刻
加入 `expirations_`，因此不会按到期顺序批量回收。没有后续访问的条目可能继续留在内存中。
冷却时间只约束结果的复用时长。

```mermaid
flowchart TD
    ERR["Client 直读 DFS 遇到 ENOENT 或 ESTALE"] --> EVICT["仅移除实际报错的读句柄 · 单项返 FILE_NOT_FOUND"]
    EVICT --> DEDUP_C["Client 按 (UUID, bucket_id) 批内去重，最多一个反馈任务在途"]
    DEDUP_C --> OWNER{"能定位原进程，且允许发送？"}
    OWNER -->|"否"| DROP["丢弃反馈"]
    OWNER -->|"是"| RPC["异步定向发送 BatchInvalidateDfsBuckets"]
    RPC --> EPOCH{"属主核验全部 report.server_epoch == local_uuid?"}
    EPOCH -->|"否"| UNAVAIL["返回 VERIFY_UNAVAILABLE"]
    EPOCH -->|"同代"| STATE{"桶仍为 ACTIVE 或 SEALED？"}
    STATE -->|"否"| EARLY["根据桶状态返回，不探测"]
    STATE -->|"是"| BUSY{"同桶已有探测在途？"}
    BUSY -->|"是"| WAIT["等待结束后重查"]
    WAIT --> STATE
    BUSY -->|"否"| COOL{"有未到期的冷却结果？"}
    COOL -->|"是"| CACHE["直接返回缓存结果"]
    COOL -->|"否"| PROBE["移除本桶过期记录，校验原路径并探测"]
    PROBE -->|"首次缺失"| AGAIN["复核授权和路径，再探测一次"]
    PROBE -->|"存在或无法确认"| SAVE["缓存本次结果，默认复用 10 秒"]
    AGAIN -->|"存在或无法确认"| SAVE
    AGAIN -->|"仍缺失"| RET["桶锁内复核授权和状态"]
    RET -->|"获准退役"| DONE["提交清表，返回 MARKED_CLEANING"]
    RET -->|"未获准"| EARLY
```

## 5. Server 端读路径并发隔离与过载保护

```mermaid
flowchart LR
    IO["RPC 入口按方法检查准入和租约"] --> QR["Read Pool 有界队列"]
    IO --> QW["Start 共享有界队列"]
    IO --> QE["独立终态队列 EndV2 / RevokeV2"]
    IO --> QINV["独立缺失桶复核队列"]

    QR --> RW["Read Pool 工作线程 (去重 · 查本机 ObjectIndex)"]
    RW --> STRIPE["逐 key 持分片读锁拷值"]
    STRIPE --> DONE["全部收集完成，已释放分片锁"]
    DONE --> BKT["按桶复用准入结果，仅 Get 计热"]
    QINV --> VER["属主复核，确认缺桶后退役清表"]
```

- **资源隔离**。查询、分配、终态与缺桶请求分开排队。达到内存硬上限只拒绝新 Start。
- **入口与出队**。要求 READY 和租约有效。队满快速拒绝，排队超出请求预算则返回超时。
  [查询处理器](../../../src/data_handlers.cpp)在查表前后检查租约和挂载健康。
  检查失败返回业务错误，不作为未命中。

## 6. 异常场景汇总矩阵

| 分类 | # | 异常场景 | 检测手段 | 处理与恢复动作 | 最终状态与不变量 |
| --- | --- | --- | --- | --- | --- |
| **Client 路由与前台** | 1 | 空批、空 key 或单个 key 超长 | Client / Server 校验 | Client 空批直接返回空结果。Server 收到空批或非法 key 时返回 `INVALID_PARAMS`，不重试 | 保留原有参数校验 |
| | 2 | 无可用 `READY` Server（候选为空） | `ServerRouter` 候选为空 | 立即返回 `DFS_SERVICE_UNAVAILABLE`（不阻塞等 etcd） | 保护前台延迟 |
| | 3 | 跨多目标并发读时某一个子批失败/超时/断连 | 子批 RPC 结果 | 网络错误后对原目标按需限流，仅该子批下标返错（**不转 `MISS`**），其余成功子批照常读盘 | 守住 R4，杜绝重试风暴 |
| | 4 | Client 快照略陈旧，命中 `DRAINING` Server | Server 返 `UNAVAILABLE_IN_CURRENT_STATUS` | 当次直返，不重试，不触发网络限流 | 读到状态变化后再调整选址 |
| | 5 | 服务端响应长度、边界或 UUID 格式非法 | Client 协议校验 | 判定 `RPC_FAIL`，直接失败不重试 | 防止下标错位或越界读 |
| | 6 | 缺某段窗口首 key | 引擎未传该段首 key | 仅该段退化逐 key 选址，若因此未命中返回 `MISS` 由引擎重算，不探测其他节点 | 单跳零放大 |
| | 7 | Client 正在关闭（`shutting_down_`） | 状态标志 | 拒绝新读、丢弃未发缺失上报、排空在途 DFS 读 | 无析构期悬空引用 |
| **Server Read Pool** | 8 | Read Pool 队列满或排队耗尽 `rpc_timeout_ms` | 队列深度 / 剩余预算 | 立即返 `UNAVAILABLE_IN_CURRENT_STATUS` 或超时，Client 不重试 | 防止长尾积压 |
| | 9 | 注册失租或达 12 秒安全截止点 | 入口与出队检查租约 | 拒绝新读并停服退出；Client 返回错误，上层回退重算 | 严守租约纪律 |
| | 10 | 批内重复 key（`[k1, k2, k1]`） | Read Pool 预去重 | 只查一次 `ObjectIndex`，仅 Get 命中计一次热，按原下标展开返回 | 守住 R4、R6 |
| | 11 | 同址重启后新进程收到旧视图发来的读请求 | 本机空索引 | 直接返回干净 `MISS`（不误报错），由上层重算回填新桶 | 零放大平滑恢复 |
| | 12 | 查到 `PENDING` 或新准入时桶已 `RETIRING` | 槽位状态 / 桶共享准入 | 严格返回 `OBJECT_NOT_FOUND`（`Exist` 返 `0`），不计热 | 守住 R1、R6 |
| | 13 | 写入洪峰 | 独立读队列 | 读写分别排队，95% 时只拒绝新 Start | 延迟需实测 |
| **DFS 读超时与缺失复核** | 14 | 已取得准入名额的可计时读超时 | Store 动态 I/O 截止时间 | 返回 `DFS_BATCH_GET_TIMEOUT`，保留缓冲区直到实际读取结束，不上报缺桶 | 守住 R5 |
| | 15 | 极端慢读越过 30 秒删盘保护期撞上已 `unlink` 文件 | `open` 返 `ENOENT`/`ESTALE` | 单项返 `FILE_NOT_FOUND`，按原代际异步反馈。冷打开失败不移除并发打开的句柄 | 守住 R3、R4 |
| | 16 | 同代有效报告 | 属主复核 | 按桶返回复核结果，不改变原读结果 | R7 |
| | 17 | 跨代上报 | 代际检查 | 返回 `VERIFY_UNAVAILABLE`，不改桶状态 | R7 |
| | 18 | 属主复核 | 挂载和文件检查 | 仅健康且确认缺失才退役 | R7 |
| | 19 | 多 Client 重复上报 | 批内去重、单在途 | 属主按桶冷却，默认 10 秒 | R7 |
| **DFS 数据面（复用层）** | 20 | 不同进程同 `bucket_id` 共存 | 按 `(UUID, bucket_id)` 隔离路径与 fd | 彻底位于不同 `epoch_{uuid}/` 子目录，绝不串读 | 守住 R3 |
| | 21 | `O_DIRECT` 读遇 `EFAULT` 或不支持 | `DirectReadAt` 报错 | 自动回退 Buffered 只读句柄重读（复用 `DistributedStorageBackend`） | 兼容异构内存布局 |
| | 22 | `preadv` 返 `EIO` 或异常短读 | 读结果校验 | 仅对应 key 返回 `FILE_READ_FAIL`，不影响同批其他 key | 守住 R2、R4 |
| | 23 | 开启校验后数据 CRC-32C 不匹配 | `VerifyRead` 失败 | 仅对应 key 返回 `CHECKSUM_MISMATCH`，绝不交付脏数据 | 守住 R2、R4 |
| | 24 | 慢盘读超时 / 长期持有已 `unlink` 桶 fd | 在途准入 + `shared_ptr<BufferHandle>` + fd LRU/TTL | 读写独立淘汰，移除缓存后由最后一个在途引用释放句柄。实际空间释放时间单独验证 | 内存安全与空间回收 |

## 7. 关键配置参数、可观测性与故障注入验证

### 7.1 推荐默认配置参数

| 模块 | 参数名 | 推荐默认值 | 说明与硬约束 |
| --- | --- | --- | --- |
| 兼容旧配置 | `max_read_batch_keys` | `0` | 已停用。旧命令行参数只作兼容，未注册为 JSON 或在线参数。Get 和 Exist 均无此数量限制 |
| 服务端隔离 | `read_pool_threads` / `read_pool_queue_size` | 如 `32` 线程 / 队列 `2048` | 与 Write Pool 及后台任务完全隔离 |
| 读 | `batch_get_timeout_ms` / `batch_timeout_fixed_ms` | 10 / 70 秒 | §3.3 |
| 删盘延迟 | `gc_retire_grace_period_ms` | 30000 ms | 从排空查表后起算 |
| 数据校验 | `MOONCAKE_STORE_CHECKSUM` | 可选 | 开启且对象带校验值时校验有效字节 CRC-32C，`0` 合法 |
| 缺桶复核 | `server_missing_bucket_cooldown_ms` | 10000 ms | 属主按桶冷却 |
| Client 读句柄 | `MOONCAKE_MOONINDEX_FD_READ_CAPACITY` | 65536 项 | 每个专用后端的直接读与缓冲读合计，按实际模式分别缓存 |
| Client 写句柄 | `MOONCAKE_MOONINDEX_FD_WRITE_CAPACITY` | 1024 项 | 独立的写 LRU，读写额度互不借用 |
| 空闲超时 | `MOONCAKE_MOONINDEX_FD_IDLE_TIMEOUT_MS` | 60000 ms | 两侧共用时长，各句柄从最近一次取用起计时 |
| 主动清理周期 | `MOONCAKE_MOONINDEX_FD_SWEEP_INTERVAL_MS` | 5000 ms | 没有业务请求时也分别检查读写 LRU 表尾 |

[专用后端](../../../client/src/bucket_files.cpp)初始化时读取一次配置。
缺省项使用默认值，显式配置须为正的 32 位无符号整数，非法值会使本次初始化失败。
访问时先移除本侧已到期的句柄，再按最近使用顺序淘汰。到期边界包含等于空闲超时的时刻。
只查询元数据、命中内存或完成先前的 I/O 都不刷新空闲时间。

[定时清理](../../../client/src/bucket_fd_sweeper.h)优先复用 FileStorage 的 Buffer GC 线程，在释放 Buffer 锁后检查到期时间。
没有该线程或 GC 周期无法整除清理周期时，使用进程共享的 Store `DeadlineScheduler`。
两种入口互斥。停止 GC 后仍有外部引用的后端恢复独立调度，后端析构时取消待执行任务并等待当前清理结束。
默认无新访问时约在最后取用后 60～65 秒移除缓存引用，另计调度延迟。
移除和关闭分开处理，最后一个在途引用释放后才关闭。文件被删除后，仍可使用的旧句柄可能继续被取用。

读盘或范围读已有的文件长度检查明确返回 `ENOENT`、`ESTALE` 时，
仅在创建者 UUID、桶号、实际读模式和句柄对象都匹配时移除缓存项。直接读回退后由缓冲读句柄承担自身的错误。
迟到的错误不能移除同键新句柄。定时清理不发 RPC、不探测文件状态，也不触发缺桶反馈。

容量限制缓存持有的引用，文件按需打开。默认读写缓存同时满载时每个后端共 66560 项。
部署时应核对进程文件描述符上限，为其他后端、网络连接、并发打开和在途 I/O 预留余量。

### 7.2 读路径指标

[当前 Server 接口](eviction.md)提供 `moonindex_rpc_latency_microseconds`、
`moonindex_rpc_read_queue_depth`、`moonindex_index_lookup_ns_total` 和
`moonindex_missing_bucket_*`。按 [设计基线](baseline.md) 区分元数据 RPC、
本机索引查找与 Client 直读 DFS I/O。

- Server 完整 `/metrics` 中 `moonindex_read_keys_total` 按
  `method=BatchGetReplicaList/BatchExistKey` 和 `outcome` 分类。
  `hit` 为已提交且桶准入成功，`miss` 为无记录，`pending` 为尚未发布，
  `retiring` 为有已提交记录但桶已不能准入。后三者对外均返回未命中。
  仅在本机查表完整成功后累计，批内重复项按原始输入次数展开。
  查询前拒绝、整批查表错误不记为未命中。查表后失租仍可能导致批级失败。
- 查看命中率时，同一方法的 `hit` 增量除以四类结果的总增量。
  本地查找总耗时用 `moonindex_index_lookup_ns_total`，
  分方法的排队、执行、总耗时使用 Server 的 RPC 直方图。
- [Client 指标](client-modes.md#6-观察指标和联调范围)给出包含网络的 RPC 延迟、
  批次读取量、底层块大小和带宽。后端成功读取的 key 和字节在 CRC 校验前累计。
  CRC 失败时该项向业务返回错误，并增加 `mooncake_dfs_read_errors_total`，
  已计入的读取量、批次大小和延迟仍保留。
  读节点因超时或断连进入冷却后，后续被拦截的子批单独计入
  `mooncake_dfs_moonindex_throttled_total`，不增加已发 RPC 次数。
  `mooncake_dfs_moonindex_read_fd_cache_size` 统计当前读缓存条目，
  包含两种读模式。过期、LRU 淘汰、精确失效或清扫后按实际条目数更新。
  缺桶反馈沿用 Server 复核计数。

### 7.3 故障注入与验证矩阵

1. **发布可见性与单跳零放大（R1）**：验证缺失、`PENDING` 与已置 `RETIRING` 桶均立即返回 `OBJECT_NOT_FOUND`（`Exist` 返 `0`），确认全程仅 1 次元数据 RPC、无二次跳查。
2. **并发退役与读保护**。验证排空后至少等满 30 秒才删除，
   分别核对已打开句柄、删后冷打开、缺桶反馈与缓冲区释放。
3. **跨目标部分故障与按需恢复（R4）**：跨 Server A、B 并发读时对 B 注入断连、`DRAINING` 或队列满，验证仅 B 对应下标返错（不伪装 `MISS`）、选址保持不变，同时 A 对应项正常读回。仅断连或网络超时触发限流，B 每秒最多放行一个新子批。
4. **仅 Get 计热（R6）。** 在冻结快照后对入选的冷桶持续调用 `BatchExistKey`，
   验证 `last_hit_sec` 不变。对另一入选桶跨秒执行 `BatchGetReplicaList` 命中，
   再下发引用该快照的阈值策略，验证属主只跳过热度已推进的桶，不补选其他桶。
5. **定向反馈**。挂起反馈时，单个 DFS 写线程仍能完成写盘与发布。
   验证限流、关停和跨代时的跳过规则。分别注入误报、挂载失效和真实缺桶，
   仅最后一种允许退役。
6. **分层路径防串读与可选 CRC-32C（R2、R3）**：验证不同进程同 `bucket_id` 位于各自 `epoch_{uuid}/` 子目录互不串桶；开启 `MOONCAKE_STORE_CHECKSUM` 时篡改单对象 1 字节（并覆盖 `crc32c == 0` 用例），验证仅该对象返回 `CHECKSUM_MISMATCH`，同批其余项返回 `OK`。
7. **L3 分流与对外兼容回归**：复用 `Client::BatchQuery` / `BatchGet` / `BatchIsExist` 验证 `DEFAULT`（仅 L3 miss 透传 L4）、`DFS_ONLY` 与 `MEMORY_ONLY` 语义，并验证冷桶 `unlink` 后只读 fd 按 LRU/TTL 及时关闭。
8. **读延迟压测**。验证正常读 RPC 均值不超过 20 ms，单列尾延迟和故障期结果。
   同时覆盖 95% 硬上限下拒绝新 Start、保留读路径的场景。
