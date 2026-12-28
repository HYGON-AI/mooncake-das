# MoonIndex 单副本 · 读路径详细设计

[返回文档目录](../../README.md)

[整体架构](architecture.md) · [设计基线](baseline.md) · [服务发现与路由](routing.md) · [内存索引与桶状态](index-store.md) · [写入路径](write-path.md) · [淘汰与 GC](eviction.md)

本文定义单副本架构下从 Mooncake Client 发起 `BatchGet` / `BatchQuery` / `BatchIsExist`、经 L3 分流后按前缀窗口无权 HRW 单跳查询属主 Server 本机内存索引、Client 直读共享 DFS（ParaStor）并执行可选 CRC-32C 校验，到遇缺失桶定向反馈原属主复核的端到端流程与全量异常处理。

## 1. 设计范围与系统边界

### 1.1 基线约束与设计目标

依据 [设计基线](baseline.md)（500 推理节点、4,000 Client、≤ 20 Server、3 etcd 节点、百亿级 key）：

- **单跳低延迟元数据查询**：正常运行时，读 RPC（`BatchGetReplicaList`、`BatchExistKey`）算术平均延迟 **≤ 20 ms**，同时报告 P99、P99.9、样本量与超时率；切主、Server 故障及恢复期间单独统计。
- **零放大未命中**：`ObjectIndex` 仅保存本进程当前 UUID 分配的记录；记录缺失、`PENDING` 或本机桶已 `RETIRING` 时立即返回 `MISS`，**绝不向其他节点二次跳查**，无恢复会话与索引回传。
- **本机直接原子计热**：仅 `BatchGetReplicaList` 命中时在锁内原子更新本机桶表的 `last_hit_sec`；`BatchExistKey` 不计热、不读文件；彻底取消外部 DB 热度写回线程。
- **DFS 读超时与删盘分开计时。** Client 沿用 Store 的批量读超时。属主在 `RETIRING` 排空查表后至少等待 30 秒才 `unlink`。慢读可以跨过删除时刻。
- **对外接口与 L3 分流完全兼容**：保持既有 `mooncake-store` 对外 API 不变；默认读策略先查 L3 内存缓存，仅明确未命中项透传 MoonIndex L4，保留 L3 命中与错误原样返回。

### 1.2 Client 复用边界与单副本聚焦

| 层次 | 复用现有 `mooncake-store` 能力 | MoonIndex 单副本实现重点 |
| --- | --- | --- |
| **对外 API 与 L3 分流** | 完整保持 `Get`、`BatchGet`、`BatchQuery`、`BatchQueryReadOnly`、`IsExist`、`BatchIsExist`、`BatchIsExistByReplicaType` 签名与语义 | 适配层（[adapter.cpp](../../../client/src/adapter.cpp)）在 `DEFAULT` 策略下先查 L3，仅 `OBJECT_NOT_FOUND`/`false` 透传 L4；将命中项映射为 `QueryResult`（保留 `file_path` UUID 与 `shard_idx` 桶号） |
| **路由与 RPC** | 进程内 `ServerRouter` / `ConnectionManager`（每 30 秒全量查询 + 按目标限流） | `BatchGetReplicaList` / `BatchExistKey` 按 `W = 8` 前缀窗口无权 HRW 第一名扁平合批（**固定单次直发，绝不重试**）；`BatchInvalidateDfsBuckets` 按 `server_epoch` 分组异步定向发回原属主 Server |
| **DFS 数据面** | 复用 `DistributedStorageBackend::BatchRead`（`O_DIRECT` 优先 + `EFAULT` Buffered 回退、同桶相邻区间合并、在途准入与超时防 UAF）、可选 CRC-32C 校验与 `RealClient` Buffer/Prefetch | 按 `(file_path, shard_idx, 实际读模式)` 缓存只读 fd，路径构造为 `{root}/epoch_{server_epoch}/bucket_{bucket_id:06d}.data`；沿用 Store 的准入等待和动态读超时 |
| **Server 读侧** | 参考 `CheckDfsMount` 的挂载健康检查逻辑 | Read Pool 批内去重查本机 `ObjectIndex`、单向锁序值拷贝与原子计热、属主侧缺失桶 `stat` 复核置 `RETIRING` |

## 2. 核心语义与安全不变量

读路径所有协议、锁操作与异常分支必须满足以下 **7 条安全不变量**：

| 编号 | 不变量 | 含义与保障手段 |
| --- | --- | --- |
| **R1** | 发布可见性与一步逻辑失效 | 仅 `COMMITTED` 且所属本机桶处于 `ACTIVE` 或 `SEALED` 的槽位命中；`PENDING`、缺失或桶已置 `RETIRING` 均严格返回未命中。 |
| **R2** | 绝不返回损坏或截断数据 | 短读或 I/O 报错严格 Fail-Closed；开启 `MOONCAKE_STORE_CHECKSUM` 且对象携带校验值时，必须通过有效字节的 CRC-32C 校验才返回成功。 |
| **R3** | 分层不可变路径防串读 | 桶文件 append-only 不可变且 `{root}/epoch_{server_epoch}/bucket_{bucket_id:06d}.data` 永不复用；Client 同时核对 `file_path` 与 `shard_idx` 打开文件与复用 fd，慢读跨过删盘时刻，按实际读取或校验结果返回，禁止改读新代同号桶。 |
| **R4** | 逐 Key 独立返回且保持原序 | 跨多目标 Server 并发查询后按原下标还原；单个 key 未命中、单子批 RPC 失败、单桶缺失或单对象 CRC 失败仅影响对应项，且**绝不把 RPC 失败伪装成未命中**。 |
| **R5** | 在途读保护与零悬空引用 | 属主在 `key 条带锁` 内值拷贝位置后释放桶准入；置 `RETIRING` 并排空查表后至少等满 30 秒才 `unlink`。已提交的 I/O 持有句柄和目标缓冲区直至真正结束。 |
| **R6** | 仅 Get 命中计热 | `BatchGetReplicaList` 命中时原子刷新本机桶 `last_hit_sec`（单调取大）；未命中、`BatchExistKey` 均不更新热度。 |
| **R7** | 缺失桶复核不误伤健康桶 | Client 缺失桶反馈定向发往原属主并强校 `server_epoch == local_uuid`；属主必须先验证 `CheckDfsMount == kPresent` 并按分层路径复核 `stat == ENOENT` 才可将本机桶置为 `RETIRING`。 |

### 2.1 对象命中判定表

| 本机 `ObjectIndex` 与桶状态 | `BatchGetReplicaList` | `BatchExistKey` | 本机桶 `last_hit_sec` |
| --- | --- | --- | --- |
| 有效 `COMMITTED`（桶为 `ACTIVE` 或 `SEALED`） | `OK`，返回副本位置、可选校验值与读保护信息 | `1` | **仅 Get 命中时原子取大更新** |
| `PENDING` | `OBJECT_NOT_FOUND`（-704） | `0` | 不更新 |
| 记录缺失 | `OBJECT_NOT_FOUND`（-704） | `0` | 不更新 |
| 桶已 `RETIRING`（即使后台尚未扫完清表） | `OBJECT_NOT_FOUND`（-704） | `0` | 不更新 |
| 子批 RPC 错误 / 超时 / 服务不可用 | 对应项返回 RPC 错误（**绝不转 `MISS`**） | 对应项返回错误 | 不更新 |

## 3. RPC 协议、读保护与 Client 兼容适配

### 3.1 路由与不重试策略总览

| RPC 方法 | 调用时机 | 路由策略 | 目标 UUID 校验与故障处理 |
| --- | --- | --- | --- |
| `BatchGetReplicaList` | `Get` / `BatchGet` / `BatchQuery` / 预取 | 按固定窗口（`W = 8`）无权 HRW 第一名扁平合批（缺首 key 段逐项选址） | 不强校 `target_epoch`（同址重启直返干净 `MISS`）；**绝不重试**，断连和传输超时触发按目标限流，业务拒绝不改变选址或限流状态 |
| `BatchExistKey` | `IsExist` / `BatchIsExist` / `BatchIsExistByReplicaType` | 同上，窗口 HRW 第一名扁平合批 | 同上，**绝不重试** |
| `BatchInvalidateDfsBuckets` | 直读桶文件遇 `ENOENT` 或 `ESTALE` 时异步触发 | 按 `server_epoch` 分组定向发回原返回位置的属主 Server（属主已离线则丢弃） | 接收端**强制核对** `server_epoch == local_uuid`；Client Best-Effort，不重试、不阻塞前台 |

### 3.2 查询、存在性与反馈报文

以[业务 RPC 与处理器接入](rpc-protocol.md)为准。

- RpcChannel 先校验租户和策略，DEFAULT 与 DFS_ONLY 共用原生读方法。
  请求只传 client_id、keys 和 rpc_timeout_ms，保留原读池的出队预算检查。
- Get 返回同序扁平位置和状态。RpcChannel 按[位置编码](index-store.md#23-由位置计算-v2-分配代号)
  生成 COMPLETE DFS 描述符，将相对保护时长传给上层，保留校验值 0 和缺省的区别。
  Exist 返回 0/1 字节。两种查询均保留业务错误。
- 上层 BatchInvalidateDfsBucketsV2 按原进程分批、去重。网络复用
  BatchInvalidateDfsBuckets，每项传原代际和本地桶号。合法桶号范围为
  1～INT32_MAX。复核结果与输入等长同序，跨代不查盘。

### 3.3 DFS 读取超时与服务端延迟删除

```mermaid
sequenceDiagram
    participant C as Mooncake Client
    participant S as 属主 Server (Read Pool)
    participant E as 属主本地回收 Executor
    participant F as ParaStor
    C->>C: 元数据查询使用独立 RPC 超时
    C->>S: BatchGetReplicaList (窗口 HRW 扁平合批)
    S->>S: 条带锁内查 ObjectIndex · 桶共享准入校验 ACTIVE/SEALED · 值拷贝并原子计热
    S-->>C: 返回 (file_path=UUID, shard_idx=bucket_id, offset, aligned_size, 可选校验值)
    E->>E: 置本机桶 RETIRING (关闭新读取 · 排空微秒级 in_flight 查表)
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
- **Server 删盘起点**：属主将桶置 `RETIRING` 并排空微秒级 `in_flight` 查表临界区后，以本机单调时钟起算等足 **30 秒**（`gc_retire_grace_period_ms = 30000`）才执行 `unlink`，无跨机时钟偏差问题。

### 3.4 现有 Mooncake Client 对外接口兼容映射

| 现有 `mooncake-store` Client API | MoonIndex 单副本适配映射（见 [adapter.cpp](../../../client/src/adapter.cpp)） |
| --- | --- |
| `BatchQuery(keys, ...)` | `DEFAULT` 策略先查 L3 内存，仅将 `OBJECT_NOT_FOUND` 项按窗口 HRW 合批调用 `BatchGetReplicaList`；`DFS_ONLY` 直查 MoonIndex；命中项封装为 `QueryResult`（保留 `file_path` UUID 与 `shard_idx` 本地桶号、`aligned_size`、`object_checksum` 与 仅对 MoonIndex DFS 使用 `lease_timeout = time_point::max()`） |
| `Get(key, slices)` / `BatchGet(keys, slices)` | 先经 `BatchQuery` 获取 `QueryResult`，再复用 `DistributedStorageBackend::BatchRead` 执行 DFS 直读与可选 CRC-32C 校验 |
| `BatchGet(keys, query_results, slices)` | 复用原位置，按 `(file_path, shard_idx)` 合并同桶相邻区间直读 DFS 并校验 |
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
    C->>C: 固定 READY 快照 · 按 W=8 窗口算无权 HRW 第 1 名并扁平合批
    C->>S: 并发直发各目标子批 BatchGetReplicaList 或 BatchExistKey
    S->>S: Read Pool 批内去重 · 单向锁序 (key 条带锁 -> 桶共享准入) 查 ObjectIndex
    alt RPC 失败或超时
        S-->>C: 返回错误 (对应项返错不伪装 MISS · 不重试)
    else BatchExistKey 成功
        S-->>C: 按子批原序返回 1 或 0 (不计热)
    else BatchGetReplicaList 成功
        S->>S: 仅对 COMMITTED 且非 RETIRING 命中项值拷贝并原子刷新本机桶 last_hit_sec
        S-->>C: 返回位置与可选校验值
        C->>C: 收齐各目标子批按原下标还原 · 校验边界与 UUID 格式
        C->>F: 准入后按 (UUID, bucket_id) 合并相邻偏移直读
        F-->>C: 校验读取长度与可选 CRC-32C · 逐 key 返回结果
    end
```

1. **批内去重与 O(1) 内存查找**：Server Read Pool 先对子批内重复 key 建立去重映射表（重复 key 仅查一次 `ObjectIndex`，按原下标扇出返回，仅 Get 命中计一次热）。
2. **本机单向锁序查表**：对每个唯一 key 加对应 `key 条带锁` → 查 `ObjectIndex` 槽位 → 校验 `state == COMMITTED` 且逐字节核对完整 key → 获取 `bucket_id` 的轻量桶共享准入 → 确认桶处于 `ACTIVE` 或 `SEALED` → 锁内值拷贝位置信息（约 28 B），`Get` 命中同时原子更新 `bucket.last_hit_sec = max(last_hit_sec, now_s)` → 立即释放桶准入与条带锁。
3. **Client 合法性核验与直读**：Client 收到各子批响应后，逐项校验 `items.size()`、`file_path` UUID v4 规范格式、`shard_idx > 0`、`offset + aligned_size <= bucket_capacity` 与对齐一致性；按 `(file_path, shard_idx)` 合并同桶相邻区间，通过 `DistributedStorageBackend::BatchRead`（`O_DIRECT` 优先 + `EFAULT` 自动回退 Buffered）读取 `{root}/epoch_{server_epoch}/bucket_{bucket_id:06d}.data`，开启 `MOONCAKE_STORE_CHECKSUM` 且对象携带 `object_checksum` 时校验有效字节的 CRC-32C。

### 4.2 缺失桶定向反馈与属主复核

```mermaid
flowchart TD
    ERR["Client 直读 DFS 遇到 ENOENT 或 ESTALE"] --> EVICT["仅移除实际报错的读句柄 · 单项返 FILE_NOT_FOUND"]
    EVICT --> DEDUP_C["Client 按 (UUID, bucket_id) 批内去重，最多一个反馈任务在途"]
    DEDUP_C --> OWNER{"原属主 (server_id, server_epoch) 仍在当前成员表中?"}
    OWNER -->|"否 (属主已离线, 由 Leader 30s 目录清理兜底)"| DROP["丢弃上报"]
    OWNER -->|"是"| RPC["异步定向发送 BatchInvalidateDfsBuckets 至原属主 Server"]
    RPC --> EPOCH{"属主核验全部 report.server_epoch == local_uuid?"}
    EPOCH -->|"否"| UNAVAIL["返回 VERIFY_UNAVAILABLE"]
    EPOCH -->|"是"| COOL["属主低优先级线程单机冷却去重 (10s)"]
    COOL --> MNT{"CheckDfsMount() == kPresent?"}
    MNT -->|"否"| UNAVAIL
    MNT -->|"是"| STAT["按 root/epoch_UUID/bucket_ID.data 执行 stat()"]
    STAT -->|"文件存在"| FALSE["返回 STILL_EXISTS_ON_DFS 并告警 (绝不误伤健康桶)"]
    STAT -->|"其他 errno"| UNAVAIL
    STAT -->|"确认 ENOENT"| RET["本机桶锁复核 ACTIVE/SEALED -> 置 RETIRING 排空清表"]
    RET --> DONE["返回 MARKED_CLEANING (或已退役返 ALREADY_CLEANING_OR_DELETED)"]
```

## 5. Server 端读路径并发隔离与过载保护

```mermaid
flowchart LR
    IO["RPC I/O 线程 (轻量校验 · READY 与 12s 截止点)"] --> QR["Read Pool 有界队列"]
    IO --> QW["Write Pool 独立队列 (Lanes + End)"]
    IO --> QINV["低优先级缺失桶复核队列"]

    QR --> RW["Read Pool 工作线程 (去重 · 查本机 ObjectIndex)"]
    RW --> STRIPE["key 条带锁 (值拷贝 · 微秒级临界区)"]
    STRIPE --> BKT["local_buckets 共享准入 · 原子刷新 last_hit_sec"]
    QINV --> VER["MissingBucketVerifier (CheckDfsMount + stat -> 置 RETIRING)"]
    VER --> BKT
```

- **物理资源隔离**：Read Pool、Write Pool 与后台缺失桶复核/清表使用独立线程池与有界队列。单机内存触及 95% 硬上限拒写 `BatchPutStart` 时，**读路径完全不受影响**，仍以微秒级内存查找保障 ≤ 20 ms 读均值基线。
- **入口与出队预算剪枝**　入口检查 `READY`、12 秒本地租约安全截止点、批次非空、单个 key 长度及队列深度。队满直返 `UNAVAILABLE_IN_CURRENT_STATUS`。出队时若请求的 `rpc_timeout_ms` 预算耗尽，直接放弃查表返回超时。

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
| | 12 | 查到 `PENDING` 或桶已 `RETIRING` | 槽位状态 / 桶共享准入 | 严格返回 `OBJECT_NOT_FOUND`（`Exist` 返 `0`），不计热 | 守住 R1、R6 |
| | 13 | 写入洪峰或单机达 95% 内存硬上限 | 独立 Read Pool | 95% 仅拒新 `BatchPutStart`，读路径照常查表服务 | 守住 20 ms 读延迟基线 |
| **DFS 读超时与缺失复核** | 14 | 已取得准入名额的可计时读超时 | Store 动态 I/O 截止时间 | 返回 `DFS_BATCH_GET_TIMEOUT`，保留缓冲区直到实际读取结束，不上报缺桶 | 守住 R5 |
| | 15 | 极端慢读越过 30 秒删盘保护期撞上已 `unlink` 文件 | `open` 返 `ENOENT`/`ESTALE` | 单项返 `FILE_NOT_FOUND`，按原代际异步反馈。冷打开失败不移除并发打开的句柄 | 守住 R3、R4 |
| | 16 | 单 Client 节点挂载异常误报缺失桶 | 属主 `CheckDfsMount` 健康且 `stat == 0` | 返回 `STILL_EXISTS_ON_DFS` 并告警，绝不置 `RETIRING` | 守住 R7，零误伤健康桶 |
| | 17 | 属主挂载异常或已重启换代收到缺失上报 | `CheckDfsMount` 异常或 `epoch != local_uuid` | 返回 `VERIFY_UNAVAILABLE`，不改桶状态 | 守住 R7 |
| | 18 | 确认文件缺失 | 属主挂载健康且 `stat == ENOENT` | 属主本机桶锁置 `RETIRING` 排空并异步清表（无需删文件） | 守住 R7，快速摘除悬空索引 |
| | 19 | 4,000 Client 同时命中缺失桶引发上报风暴 | Client 单在途限流与批内去重，属主 10 秒冷却 | 绝大多数重复上报在本地或入口折叠丢弃 | 零风暴冲击 ParaStor |
| **DFS 数据面（复用层）** | 20 | 不同进程同 `bucket_id` 共存 | 按 `(UUID, bucket_id)` 隔离路径与 fd | 彻底位于不同 `epoch_{uuid}/` 子目录，绝不串读 | 守住 R3 |
| | 21 | `O_DIRECT` 读遇 `EFAULT` 或不支持 | `DirectReadAt` 报错 | 自动回退 Buffered 只读句柄重读（复用 `DistributedStorageBackend`） | 兼容异构内存布局 |
| | 22 | `preadv` 返 `EIO` 或异常短读 | 读结果校验 | 仅对应 key 返回 `FILE_READ_FAIL`，不影响同批其他 key | 守住 R2、R4 |
| | 23 | 开启校验后数据 CRC-32C 不匹配 | `VerifyRead` 失败 | 仅对应 key 返回 `CHECKSUM_MISMATCH`，绝不交付脏数据 | 守住 R2、R4 |
| | 24 | 慢盘读超时 / 长期持有已 `unlink` 桶 fd | 在途准入 + `shared_ptr<BufferHandle>` + fd LRU/TTL | 读写独立淘汰，移除缓存后由最后一个在途引用释放句柄。实际空间释放时间单独验证 | 内存安全与空间回收 |

## 7. 关键配置参数、可观测性与故障注入验证

### 7.1 推荐默认配置参数

| 模块 | 参数名 | 推荐默认值 | 说明与硬约束 |
| --- | --- | --- | --- |
| 兼容旧配置 | `max_read_batch_keys` | `0` | 已停用。旧配置字段和命令行参数仍可传入，任何值均不限制 Get 或 Exist 的 key 数量 |
| 服务端隔离 | `read_pool_threads` / `read_pool_queue_size` | 如 `32` 线程 / 队列 `2048` | 与 Write Pool 及后台任务完全隔离 |
| DFS 读（R5） | `batch_get_timeout_ms` / `batch_timeout_fixed_ms` | 10000 / 70000 ms | 按请求字节数计算，见 §3.3 |
| 删盘延迟（R5） | `gc_retire_grace_period_ms` | `30000 ms`（30 秒） | 属主置 `RETIRING` 排空微秒级查表后到 `unlink` 的最短等待 |
| 数据校验 | `MOONCAKE_STORE_CHECKSUM` | 可选 | 开启且对象带校验值时校验有效字节 CRC-32C，`0` 合法 |
| 缺失桶复核 | `server_missing_bucket_cooldown_ms` | 10000 ms | 属主按桶冷却。Client 沿用批内去重和单在途 |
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

### 7.2 核心可观测性指标

按 [设计基线](baseline.md) 分开统计元数据 RPC、本机索引查找与 Client 直读 DFS I/O，以及正常运行与故障切换时段：

- **读 RPC 与路由**：`moonindex_read_rpc_latency_us{method=batch_get_replica_list|batch_exist_key, phase=normal|fault}`（正常均值 ≤ 20 ms，重点监控 P99 / P99.9）、`moonindex_read_rpc_total{method, status}`、`moonindex_client_server_excluded_total{reason}`、`moonindex_read_pool_queue_depth`。
- **本机索引命中**：`moonindex_read_lookup_latency_us`、`moonindex_read_keys_total{method, outcome=hit|miss|pending|retiring}`。
- **缺失桶复核与数据面**：`moonindex_missing_bucket_reports_total{result}`、`moonindex_client_read_fd_cache_size`（DFS 读带宽、IOPS、合并段数与 CRC 错误复用现有 `dfs_metric`）。

### 7.3 故障注入与验证矩阵

1. **发布可见性与单跳零放大（R1）**：验证缺失、`PENDING` 与已置 `RETIRING` 桶均立即返回 `OBJECT_NOT_FOUND`（`Exist` 返 `0`），确认全程仅 1 次元数据 RPC、无二次跳查。
2. **并发退役与读保护（R3、R5）**：高并发读某封存桶的同时触发 `RETIRING`，验证旧位置仍能启动读取，属主最早于排空后第 30 秒才 `unlink`。分别核对已打开句柄、删后冷打开、缺桶反馈与缓冲区释放，确保无串读、死锁或悬空引用。
3. **跨目标部分故障与按需恢复（R4）**：跨 Server A、B 并发读时对 B 注入断连、`DRAINING` 或队列满，验证仅 B 对应下标返错（不伪装 `MISS`）、选址保持不变，同时 A 对应项正常读回。仅断连或网络超时触发限流，B 每秒最多放行一个新子批。
4. **仅 Get 计热（R6）。** 在冻结快照后对入选的冷桶持续调用 `BatchExistKey`，
   验证 `last_hit_sec` 不变。对另一入选桶跨秒执行 `BatchGetReplicaList` 命中，
   再下发引用该快照的阈值策略，验证属主只跳过热度已推进的桶，不补选其他桶。
5. **缺失桶定向属主复核（R7）**：模拟单 Client 挂载异常（属主 `stat == 0`）、属主挂载异常、属主已重启换代以及真实删文件四种场景，验证仅在属主同代、挂载健康且 `stat == ENOENT` 时将桶置为 `RETIRING`。
6. **分层路径防串读与可选 CRC-32C（R2、R3）**：验证不同进程同 `bucket_id` 位于各自 `epoch_{uuid}/` 子目录互不串桶；开启 `MOONCAKE_STORE_CHECKSUM` 时篡改单对象 1 字节（并覆盖 `crc32c == 0` 用例），验证仅该对象返回 `CHECKSUM_MISMATCH`，同批其余项返回 `OK`。
7. **L3 分流与对外兼容回归**：复用 `Client::BatchQuery` / `BatchGet` / `BatchIsExist` 验证 `DEFAULT`（仅 L3 miss 透传 L4）、`DFS_ONLY` 与 `MEMORY_ONLY` 语义，并验证冷桶 `unlink` 后只读 fd 按 LRU/TTL 及时关闭。
8. **20 ms 读延迟基线压测**：在 4,000 Client 并发混合读写回填及 95% 内存拒写压测下，验证正常读 RPC 均值 ≤ 20 ms，重点观测 P99 / P99.9 与故障期间单独统计指标。
