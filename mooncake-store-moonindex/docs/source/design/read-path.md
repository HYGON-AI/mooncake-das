# MoonIndex 单副本 · 读路径详细设计

[返回文档目录](../../README.md)

[整体架构](architecture.md) · [设计基线](baseline.md) · [服务发现与路由](routing.md) · [内存索引与桶状态](index-store.md) · [写入路径](write-path.md) · [淘汰与 GC](eviction.md)

本文定义单副本架构下从 Mooncake Client 发起 `BatchGet` / `BatchQuery` / `BatchIsExist`、经 L3 分流后按前缀窗口无权 HRW 单跳查询属主 Server 本机内存索引、Client 直读共享 DFS（ParaStor）并执行可选 CRC-32C 校验，到读保护期内遇缺失桶定向反馈原属主复核的端到端流程与全量异常处理。

## 1. 设计范围与系统边界

### 1.1 基线约束与设计目标

依据 [设计基线](baseline.md)（500 推理节点、4,000 Client、≤ 20 Server、3 etcd 节点、百亿级 key）：

- **单跳低延迟元数据查询**：正常运行时，读 RPC（`BatchGetReplicaList`、`BatchExistKey`）算术平均延迟 **≤ 20 ms**，同时报告 P99、P99.9、样本量与超时率；切主、Server 故障及恢复期间单独统计。
- **零放大未命中**：`ObjectIndex` 仅保存本进程当前 UUID 分配的记录；记录缺失、`PENDING` 或本机桶已 `RETIRING` 时立即返回 `MISS`，**绝不向其他节点二次跳查**，无恢复会话与索引回传。
- **本机直接原子计热**：仅 `BatchGetReplicaList` 命中时在锁内原子更新本机桶表的 `last_hit_sec`；`BatchExistKey` 不计热、不读文件；彻底取消外部 DB 热度写回线程。
- **纯时间窗口零写开销读保护**：`BatchGet` 不写读租约、无跨机协调，依靠 Client 25 秒读窗口与属主 `RETIRING` 排空后 30 秒延迟 `unlink` 保护在途读取。
- **对外接口与 L3 分流完全兼容**：保持既有 `mooncake-store` 对外 API 不变；默认读策略先查 L3 内存缓存，仅明确未命中项透传 MoonIndex L4，保留 L3 命中与错误原样返回。

### 1.2 Client 复用边界与单副本聚焦

| 层次 | 复用现有 `mooncake-store` 能力 | MoonIndex 单副本实现重点 |
| --- | --- | --- |
| **对外 API 与 L3 分流** | 完整保持 `Get`、`BatchGet`、`BatchQuery`、`BatchQueryReadOnly`、`IsExist`、`BatchIsExist`、`BatchIsExistByReplicaType` 签名与语义 | 适配层（[adapter.cpp](../../../client/src/adapter.cpp)）在 `DEFAULT` 策略下先查 L3，仅 `OBJECT_NOT_FOUND`/`false` 透传 L4；将命中项映射为 `QueryResult`（保留 `file_path` UUID 与 `shard_idx` 桶号） |
| **路由与 RPC** | 进程内 `ServerRouter` / `ConnectionManager`（Watch + 30 秒兜底 + 本地熔断） | `BatchGetReplicaList` / `BatchExistKey` 按 `W = 8` 前缀窗口无权 HRW 第一名扁平合批（**固定单次直发，绝不重试**）；`BatchInvalidateDfsBuckets` 按 `server_epoch` 分组异步定向发回原属主 Server |
| **DFS 数据面** | 复用 `DistributedStorageBackend::BatchRead`（`O_DIRECT` 优先 + `EFAULT` Buffered 回退、同桶相邻区间合并、在途准入与超时防 UAF）、可选 CRC-32C 校验与 `RealClient` Buffer/Prefetch | 按 `(file_path, shard_idx)` 缓存只读 fd（LRU + 空闲 TTL 自动关闭），路径构造为 `{root}/epoch_{server_epoch}/bucket_{bucket_id:06d}.data`；I/O 前预检 25 秒读保护窗口 |
| **Server 读侧** | 参考 `CheckDfsMount` 的挂载健康检查逻辑 | Read Pool 批内去重查本机 `ObjectIndex`、单向锁序值拷贝与原子计热、属主侧缺失桶 `stat` 复核置 `RETIRING` |

## 2. 核心语义与安全不变量

读路径所有协议、锁操作与异常分支必须满足以下 **7 条安全不变量**：

| 编号 | 不变量 | 含义与保障手段 |
| --- | --- | --- |
| **R1** | 发布可见性与一步逻辑失效 | 仅 `COMMITTED` 且所属本机桶处于 `ACTIVE` 或 `SEALED` 的槽位命中；`PENDING`、缺失或桶已置 `RETIRING` 均严格返回未命中。 |
| **R2** | 绝不返回损坏或截断数据 | 短读或 I/O 报错严格 Fail-Closed；开启 `MOONCAKE_STORE_CHECKSUM` 且对象携带校验值时，必须通过有效字节的 CRC-32C 校验才返回成功。 |
| **R3** | 分层不可变路径防串读 | 桶文件 append-only 不可变且 `{root}/epoch_{server_epoch}/bucket_{bucket_id:06d}.data` 永不复用；Client 同时核对 `file_path` 与 `shard_idx` 打开文件与复用 fd，极端慢读越过 30 秒保护期最坏仅遇 `ENOENT`/`ESTALE` 安全失败。 |
| **R4** | 逐 Key 独立返回且保持原序 | 跨多目标 Server 并发查询后按原下标还原；单个 key 未命中、单子批 RPC 失败、单桶缺失或单对象 CRC 失败仅影响对应项，且**绝不把 RPC 失败伪装成未命中**。 |
| **R5** | 在途读保护与零悬空引用 | 属主在 `key 条带锁` 内值拷贝位置后释放桶准入；置 `RETIRING` 排空微秒级查表后等满本机单调时钟 30 秒才 `unlink`，覆盖从 Client 首次查询前起算的 25 秒读窗口。 |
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
| `BatchGetReplicaList` | `Get` / `BatchGet` / `BatchQuery` / 预取 | 按固定窗口（`W = 8`）无权 HRW 第一名扁平合批（缺首 key 段逐项选址） | 不强校 `target_epoch`（同址重启直返干净 `MISS`）；**绝不重试**，遇网络错、超时或 `UNAVAILABLE_IN_CURRENT_STATUS` 触发 Client 本地 `Exclude` |
| `BatchExistKey` | `IsExist` / `BatchIsExist` / `BatchIsExistByReplicaType` | 同上，窗口 HRW 第一名扁平合批 | 同上，**绝不重试** |
| `BatchInvalidateDfsBuckets` | 读保护期内直读 DFS 遇 `ENOENT` 或 `ESTALE` 时异步触发 | 按 `server_epoch` 分组定向发回原返回位置的属主 Server（属主已离线则丢弃） | 接收端**强制核对** `server_epoch == local_uuid`；Client Best-Effort，不重试、不阻塞前台 |

### 3.2 复用既有协议报文

读路径**直接复用现有 [include/moonindex/rpc_types.h](../../../include/moonindex/rpc_types.h)** 报文定义，零线协议破坏：

- **`BatchGetReplicaListRequest` / `BatchGetReplicaListResponse`**：扁平 `keys` 列表 + `client_id` + `rpc_timeout_ms`。响应返回批级 `status`、`read_lease_deadline_s`（绝对 Unix 秒）、`read_protection_window_ms`（相对时长，默认 `25000`）与同序 `items`（含 `status`、`file_path` 属主 UUID、`shard_idx` 本地桶号、`offset`、`object_size`、`aligned_size` 与 `std::optional<uint32_t> object_checksum`，`0` 值合法）。
- **`BatchExistKeyRequest` / `BatchExistKeyResponse`**：扁平 `keys` 列表，返回批级 `status` 与同序字节数组 `exists`（`0` 或 `1`，批级失败绝不等同于全 `0`）。
- **`BatchInvalidateDfsBucketsRequest` / `BatchInvalidateDfsBucketsResponse`**：`reports` 携带 `(server_epoch, bucket_id)` 列表与 `reason`。响应逐项返回 `MissingBucketVerifyStatus`（保持枚举值兼容：`MARKED_CLEANING` 对应单副本下属主已复核缺失并本机置 `RETIRING`，`ALREADY_CLEANING_OR_DELETED` 对应桶已 `RETIRING` 或已销毁，`STILL_EXISTS_ON_DFS` 对应文件仍在，`VERIFY_UNAVAILABLE` 对应挂载异常、代际不匹配或冷却跳过）。

### 3.3 纯时间窗口读保护协议

```mermaid
sequenceDiagram
    participant C as Mooncake Client
    participant S as 属主 Server (Read Pool)
    participant E as 属主本地回收 Executor
    participant F as ParaStor
    C->>C: 记录本机单调时钟 t_start (25s 读窗口起点)
    C->>S: BatchGetReplicaList (窗口 HRW 扁平合批)
    S->>S: 条带锁内查 ObjectIndex · 桶共享准入校验 ACTIVE/SEALED · 值拷贝并原子计热
    S-->>C: 返回 (file_path=UUID, shard_idx=bucket_id, offset, aligned_size, 25s 窗口)
    E->>E: 置本机桶 RETIRING (关闭新读取 · 排空微秒级 in_flight 查表)
    par 已取得位置的在途读取
        C->>F: 预检未超 25s 窗口 · 合并连续偏移直读 root/epoch_UUID/bucket_ID.data
        F-->>C: 返回数据 · 校验长度与可选 CRC-32C
    and 属主并行回收 (路径 A 清表 + 路径 B 30s 保护期)
        E->>E: 路径 A 异步扫 BucketArena 清正向索引并归还 Slab
        E->>E: 路径 B 自排空时刻按本机单调时钟等满 30s
    end
    E->>F: 复核挂载健康后直接 unlink 桶文件 (失败转入本机 CLEANING 退避队列)
```

- **Client 计时起点**：从发起首次元数据查询前记录的 `t_start` 开始计默认 **25 秒**（`read_protection_window_ms = 25000`）。排队、RPC、复用 `QueryResult`、预取与 DFS I/O 共用同一截止点，**不按响应到达时刻续期**；进入 DFS 读前超期则跳过 I/O 直接返回 `BATCH_GET_LEASE_EXPIRED`（不上报缺失桶）。实际单次 DFS 读超时受 `min(dfs_batch_get_timeout_ms, remaining_read_protection_window_ms)` 截断。
- **Server 删盘起点**：属主将桶置 `RETIRING` 并排空微秒级 `in_flight` 查表临界区后，以本机单调时钟起算等足 **30 秒**（`gc_retire_grace_period_ms = 30000`）才执行 `unlink`，无跨机时钟偏差问题。

### 3.4 现有 Mooncake Client 对外接口兼容映射

| 现有 `mooncake-store` Client API | MoonIndex 单副本适配映射（见 [adapter.cpp](../../../client/src/adapter.cpp)） |
| --- | --- |
| `BatchQuery(keys, ...)` | `DEFAULT` 策略先查 L3 内存，仅将 `OBJECT_NOT_FOUND` 项按窗口 HRW 合批调用 `BatchGetReplicaList`；`DFS_ONLY` 直查 MoonIndex；命中项封装为 `QueryResult`（保留 `file_path` UUID 与 `shard_idx` 本地桶号、`aligned_size`、`object_checksum` 与 `lease_timeout = t_start + 25s`） |
| `Get(key, slices)` / `BatchGet(keys, slices)` | 先经 `BatchQuery` 获取 `QueryResult`，再复用 `DistributedStorageBackend::BatchRead` 执行 DFS 直读与可选 CRC-32C 校验 |
| `BatchGet(keys, query_results, slices)` | 预检本地 25 秒读窗口，按 `(file_path, shard_idx)` 合并同桶相邻区间直读 DFS 并校验 |
| `IsExist` / `BatchIsExist` / `BatchIsExistByReplicaType(..., DFS)` | `DEFAULT` 先查 L3，仅 `false` 项透传调用 `BatchExistKey`（`DFS` 专用接口直调），逐 key 返回布尔值，**不更新桶热度、不触发文件 I/O** |
| `BatchQueryReadOnly` | **待确认项**：沿用既有文档标注，只读查询接口能否直接用于后续文件读取以及是否计入 Get 热度，后续在适配层统一确认 |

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
        S-->>C: 返回错误 (Client 触发本地 Exclude · 对应项返错不伪装 MISS · 不重试)
    else BatchExistKey 成功
        S-->>C: 按子批原序返回 1 或 0 (不计热)
    else BatchGetReplicaList 成功
        S->>S: 仅对 COMMITTED 且非 RETIRING 命中项值拷贝并原子刷新本机桶 last_hit_sec
        S-->>C: 返回位置与 25s 读保护信息
        C->>C: 收齐各目标子批按原下标还原 · 校验边界与 UUID 格式
        C->>F: 预检未超 25s · 按 (UUID, bucket_id) 合并相邻偏移直读
        F-->>C: 校验读取长度与可选 CRC-32C · 逐 key 返回结果
    end
```

1. **批内去重与 O(1) 内存查找**：Server Read Pool 先对子批内重复 key 建立去重映射表（重复 key 仅查一次 `ObjectIndex`，按原下标扇出返回，仅 Get 命中计一次热）。
2. **本机单向锁序查表**：对每个唯一 key 加对应 `key 条带锁` → 查 `ObjectIndex` 槽位 → 校验 `state == COMMITTED` 且逐字节核对完整 key → 获取 `bucket_id` 的轻量桶共享准入 → 确认桶处于 `ACTIVE` 或 `SEALED` → 锁内值拷贝位置信息（约 28 B），`Get` 命中同时原子更新 `bucket.last_hit_sec = max(last_hit_sec, now_s)` → 立即释放桶准入与条带锁。
3. **Client 合法性核验与直读**：Client 收到各子批响应后，逐项校验 `items.size()`、`file_path` UUID v4 规范格式、`shard_idx > 0`、`offset + aligned_size <= bucket_capacity` 与对齐一致性；按 `(file_path, shard_idx)` 合并同桶相邻区间，通过 `DistributedStorageBackend::BatchRead`（`O_DIRECT` 优先 + `EFAULT` 自动回退 Buffered）读取 `{root}/epoch_{server_epoch}/bucket_{bucket_id:06d}.data`，开启 `MOONCAKE_STORE_CHECKSUM` 且对象携带 `object_checksum` 时校验有效字节的 CRC-32C。

### 4.2 缺失桶定向反馈与属主复核

```mermaid
flowchart TD
    ERR["Client 直读 DFS 遇到 ENOENT 或 ESTALE"] --> EVICT["按 (UUID, bucket_id) 失效本地只读 fd · 单项返 FILE_NOT_FOUND"]
    EVICT --> WIN{"当前 steady_clock < read_deadline (仍在 25s 窗口内)?"}
    WIN -->|"否 (大概率正常 GC 已删盘)"| SKIP_C["不上报 · 仅记本地统计指标"]
    WIN -->|"是 (保护期内异常缺失)"| DEDUP_C["Client 按 (UUID, bucket_id) 冷却去重并检查单在途限流"]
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
- **入口与出队预算剪枝**：入口检查 `READY`、12 秒本地租约安全截止点、`max_read_batch_keys`（默认 `4096`）及队列深度（满则直返 `UNAVAILABLE_IN_CURRENT_STATUS`）；出队时若 `rpc_timeout_ms` 剩余预算已耗尽，直接放弃查表返回超时。

## 6. 异常场景汇总矩阵

| 分类 | # | 异常场景 | 检测手段 | 处理与恢复动作 | 最终状态与不变量 |
| --- | --- | --- | --- | --- | --- |
| **Client 路由与前台** | 1 | 非法入参（空批、空 key、超 `max_read_batch_keys`） | Client / Server 校验 | 立即返回 `INVALID_PARAMS`，不重试 | 防止异常大请求耗尽资源 |
| | 2 | 无可用 `READY` Server（候选为空） | `ServerRouter` 候选为空 | 立即返回 `DFS_SERVICE_UNAVAILABLE`（不阻塞等 etcd） | 保护前台延迟 |
| | 3 | 跨多目标并发读时某一个子批失败/超时/断连 | 子批 RPC 结果 | 触发本地 `Exclude` 摘除坏节点；仅该子批下标返错（**不转 `MISS`**），其余成功子批照常读盘 | 守住 R4，杜绝重试风暴 |
| | 4 | Client 快照略陈旧，命中 `DRAINING` Server | Server 返 `UNAVAILABLE_IN_CURRENT_STATUS` | 立即本地 `Exclude` 摘除供后续规避；当次请求直接失败不重试 | 无需等兜底轮询，后续即刻绕开 |
| | 5 | 服务端响应长度、边界或 UUID 格式非法 | Client 协议校验 | 判定 `RPC_FAIL`，直接失败不重试 | 防止下标错位或越界读 |
| | 6 | 缺某段窗口首 key | 引擎未传该段首 key | 仅该段退化逐 key 选址，若因此未命中返回 `MISS` 由引擎重算，不探测其他节点 | 单跳零放大 |
| | 7 | Client 正在关闭（`shutting_down_`） | 状态标志 | 拒绝新读、丢弃未发缺失上报、排空在途 DFS 读 | 无析构期悬空引用 |
| **Server Read Pool** | 8 | Read Pool 队列满或排队耗尽 `rpc_timeout_ms` | 队列深度 / 剩余预算 | 立即返 `UNAVAILABLE_IN_CURRENT_STATUS` 或超时，Client 不重试 | 防止长尾积压 |
| | 9 | 注册失租或达 12 秒安全截止点 | 入口与出队检查租约 | 拒绝新读并停服退出；Client 触发熔断，上层回退重算 | 严守租约纪律 |
| | 10 | 批内重复 key（`[k1, k2, k1]`） | Read Pool 预去重 | 只查一次 `ObjectIndex`，仅 Get 命中计一次热，按原下标展开返回 | 守住 R4、R6 |
| | 11 | 同址重启后新进程收到旧视图发来的读请求 | 本机空索引 | 直接返回干净 `MISS`（不误报错），由上层重算回填新桶 | 零放大平滑恢复 |
| | 12 | 查到 `PENDING` 或桶已 `RETIRING` | 槽位状态 / 桶共享准入 | 严格返回 `OBJECT_NOT_FOUND`（`Exist` 返 `0`），不计热 | 守住 R1、R6 |
| | 13 | 写入洪峰或单机达 95% 内存硬上限 | 独立 Read Pool | 95% 仅拒新 `BatchPutStart`，读路径照常查表服务 | 守住 20 ms 读延迟基线 |
| **读保护与缺失复核** | 14 | 进入 DFS I/O 前已超 25 秒读窗口 | Client `steady_clock` 预检 | 跳过 DFS I/O，返回 `BATCH_GET_LEASE_EXPIRED`，不上报缺失桶 | 守住 R5 |
| | 15 | 极端慢读越过 30 秒删盘保护期撞上已 `unlink` 文件 | `open` 返 `ENOENT`/`ESTALE` | 清理本地只读 fd，单项返 `FILE_NOT_FOUND`（超保护期不上报） | 守住 R3、R4 |
| | 16 | 单 Client 节点挂载异常误报缺失桶 | 属主 `CheckDfsMount` 健康且 `stat == 0` | 返回 `STILL_EXISTS_ON_DFS` 并告警，绝不置 `RETIRING` | 守住 R7，零误伤健康桶 |
| | 17 | 属主挂载异常或已重启换代收到缺失上报 | `CheckDfsMount` 异常或 `epoch != local_uuid` | 返回 `VERIFY_UNAVAILABLE`，不改桶状态 | 守住 R7 |
| | 18 | 确认文件缺失 | 属主挂载健康且 `stat == ENOENT` | 属主本机桶锁置 `RETIRING` 排空并异步清表（无需删文件） | 守住 R7，快速摘除悬空索引 |
| | 19 | 4,000 Client 同时命中缺失桶引发上报风暴 | Client 单在途限流 + 冷却去重 + 属主 10 秒冷却 | 绝大多数重复上报在本地或入口折叠丢弃 | 零风暴冲击 ParaStor |
| **DFS 数据面（复用层）** | 20 | 不同进程同 `bucket_id` 共存 | 按 `(UUID, bucket_id)` 隔离路径与 fd | 彻底位于不同 `epoch_{uuid}/` 子目录，绝不串读 | 守住 R3 |
| | 21 | `O_DIRECT` 读遇 `EFAULT` 或不支持 | `DirectReadAt` 报错 | 自动回退 Buffered 只读句柄重读（复用 `DistributedStorageBackend`） | 兼容异构内存布局 |
| | 22 | `preadv` 返 `EIO` 或异常短读 | 读结果校验 | 仅对应 key 返回 `FILE_READ_FAIL`，不影响同批其他 key | 守住 R2、R4 |
| | 23 | 开启校验后数据 CRC-32C 不匹配 | `VerifyRead` 失败 | 仅对应 key 返回 `CHECKSUM_MISMATCH`，绝不交付脏数据 | 守住 R2、R4 |
| | 24 | 慢盘读超时 / 长期持有已 `unlink` 桶 fd | 在途准入 + `shared_ptr<BufferHandle>` + fd LRU/TTL | 超时防 UAF；LRU（256～512）+ 空闲 TTL（30～120 s）自动关冷 fd 释放块 | 内存安全与空间回收 |

## 7. 关键配置参数、可观测性与故障注入验证

### 7.1 推荐默认配置参数

| 模块 | 参数名 | 推荐默认值 | 说明与硬约束 |
| --- | --- | --- | --- |
| 服务端查询 | `max_read_batch_keys` | `4096` | 单次 `BatchGetReplicaList` / `BatchExistKey` 最大 key 数 |
| 服务端隔离 | `read_pool_threads` / `read_pool_queue_size` | 如 `32` 线程 / 队列 `2048` | 与 Write Pool 及后台任务完全隔离 |
| 读保护（R5） | `read_protection_window_ms` | `25000 ms`（25 秒） | 自 Client 首次查询前计；DFS 超时受剩余窗口截断 |
| 读保护（R5） | `gc_retire_grace_period_ms` | `30000 ms`（30 秒） | 属主置 `RETIRING` 排空微秒级查表后到 `unlink` 的最短等待 |
| 数据校验 | `MOONCAKE_STORE_CHECKSUM` | 可选 | 开启且对象带校验值时校验有效字节 CRC-32C，`0` 合法 |
| 缺失桶复核 | `client_missing_bucket_cooldown_ms` / `server_` | `30000 ms` / `10000 ms` | 按 `(server_epoch, bucket_id)` 冷却去重 + Client 单在途限流 |
| Client fd 缓存 | 只读 fd LRU 上限 / 空闲 TTL | `256～512` / `30～120 s` | 按 `(file_path, shard_idx)` 索引（现有 `bucket_files.cpp` 为 256 / 30 s） |

### 7.2 核心可观测性指标

按 [设计基线](baseline.md) 分开统计元数据 RPC、本机索引查找与 Client 直读 DFS I/O，以及正常运行与故障切换时段：

- **读 RPC 与路由**：`moonindex_read_rpc_latency_us{method=batch_get_replica_list|batch_exist_key, phase=normal|fault}`（正常均值 ≤ 20 ms，重点监控 P99 / P99.9）、`moonindex_read_rpc_total{method, status}`、`moonindex_client_server_excluded_total{reason}`、`moonindex_read_pool_queue_depth`。
- **本机索引命中**：`moonindex_read_lookup_latency_us`、`moonindex_read_keys_total{method, outcome=hit|miss|pending|retiring}`。
- **缺失桶复核与数据面**：`moonindex_missing_bucket_reports_total{result}`、`moonindex_client_read_lease_expired_before_io_total`、`moonindex_client_read_fd_cache_size`（DFS 读带宽、IOPS、合并段数与 CRC 错误复用现有 `dfs_metric`）。

### 7.3 故障注入与验证矩阵

1. **发布可见性与单跳零放大（R1）**：验证缺失、`PENDING` 与已置 `RETIRING` 桶均立即返回 `OBJECT_NOT_FOUND`（`Exist` 返 `0`），确认全程仅 1 次元数据 RPC、无二次跳查。
2. **并发退役与读保护（R3、R5）**：高并发读某封存桶的同时触发 `RETIRING`，验证排空前拿到的位置在 25 秒窗口内全部成功读回，且属主最早于排空后第 30 秒才 `unlink` 文件，零死锁、零 UAF。
3. **跨目标部分故障与本地熔断（R4）**：跨 Server A、B 并发读时对 B 注入断连、`DRAINING` 或队列满，验证仅 B 对应下标返错（不伪装 `MISS`）、绝不换节点重试且本地立即 `Exclude(B)`，同时 A 对应项正常读回。
4. **仅 Get 计热（R6）。** 在冻结快照后对入选的冷桶持续调用 `BatchExistKey`，
   验证 `last_hit_sec` 不变。对另一入选桶跨秒执行 `BatchGetReplicaList` 命中，
   再下发引用该快照的阈值策略，验证属主只跳过热度已推进的桶，不补选其他桶。
5. **缺失桶定向属主复核（R7）**：模拟单 Client 挂载异常（属主 `stat == 0`）、属主挂载异常、属主已重启换代以及真实删文件四种场景，验证仅在属主同代、挂载健康且 `stat == ENOENT` 时将桶置为 `RETIRING`。
6. **分层路径防串读与可选 CRC-32C（R2、R3）**：验证不同进程同 `bucket_id` 位于各自 `epoch_{uuid}/` 子目录互不串桶；开启 `MOONCAKE_STORE_CHECKSUM` 时篡改单对象 1 字节（并覆盖 `crc32c == 0` 用例），验证仅该对象返回 `CHECKSUM_MISMATCH`，同批其余项返回 `OK`。
7. **L3 分流与对外兼容回归**：复用 `Client::BatchQuery` / `BatchGet` / `BatchIsExist` 验证 `DEFAULT`（仅 L3 miss 透传 L4）、`DFS_ONLY` 与 `MEMORY_ONLY` 语义，并验证冷桶 `unlink` 后只读 fd 按 LRU/TTL 及时关闭。
8. **20 ms 读延迟基线压测**：在 4,000 Client 并发混合读写回填及 95% 内存拒写压测下，验证正常读 RPC 均值 ≤ 20 ms，重点观测 P99 / P99.9 与故障期间单独统计指标。
