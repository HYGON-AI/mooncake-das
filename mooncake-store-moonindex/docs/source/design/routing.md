# MoonIndex 单副本 · 服务发现与请求路由

[返回文档目录](../../README.md)

[整体架构](architecture.md) · [设计基线](baseline.md) · [内存索引](index-store.md) · [淘汰与 GC](eviction.md)

Mooncake Client 启动时从 etcd 读取一次 `servers/`，之后每 30 秒全量刷新。
只有成功读到的成员列表决定选址。连接故障只限制发往原目标的新 RPC。
业务请求按前缀窗口计算 **无权 Rendezvous 哈希（HRW）第一名**，将落到同一目标 Server 的多个窗口拍平为扁平 key 列表一次发出。
**[两个终态方法](rpc-protocol.md)与 `BatchInvalidateDfsBuckets` 均固定定向回原属主进程，业务 RPC 失败不换节点重试。**

## 1. 路由模块与边界

```mermaid
flowchart TB
    subgraph Client["Mooncake Client 进程内"]
        DISC["ServiceDiscovery (启动时与每 30 秒全量读取 servers/)"]
        RTR["ServerRouter (窗口 HRW · 按目标合批)"]
        CONN["ConnectionManager (按 server_id + epoch 复用长连接)"]
        DISC -->|"原子更新 READY 快照"| RTR
        RTR -->|"选定目标与代际"| GATE["按目标限制故障期的新请求"]
        GATE -->|"放行"| CONN
        CONN -.->|"断连或网络超时"| GATE
    end
    ETCD[("etcd (servers/)")] -.->|"全量 Range"| DISC
    CONN -->|"扁平 Start / Get / Exist · 定向 End / 缺失反馈"| S1["Server 1 (UUID1)"]
    CONN -->|"扁平 Start / Get / Exist · 定向 End / 缺失反馈"| S2["Server 2 (UUID2)"]
    CONN -->|"扁平 Start / Get / Exist · 定向 End / 缺失反馈"| S3["Server 3 (UUID3)"]
```

Discovery、Router、Connection 均位于发起方进程内，无需独立路由代理。
业务请求只读进程内的成员快照。网络异常不会改写 etcd、候选集合或权重。
Server 之间不接管彼此的桶尾指针。

| 模块 | Mooncake Client 内 | MoonIndex Server 内 |
| --- | --- | --- |
| Discovery（服务发现） | 每 30 秒全量读取 `servers/`（不感知 `gc_leader`） | Range + Watch 订阅 `servers/` 与 `gc_leader` |
| Router（选路） | 前缀窗口 + 无权 HRW 取第一名、同节点扁平合批、按目标限流 | 按指定 `(server_id, server_epoch)` 定向查找目标 |
| Connection（RPC 连接） | 按地址与代际复用长连接、反馈可达性 | 按需复用 Leader 与属主间的长连接 |
| EtcdConnection | 仅供 Discovery 读取 `servers/` | 共用于两步原子注册、续租复核、成员 Watch 与 GC 选主 |

### 1.1 各类 RPC 路由目标与代际校验边界

| RPC 方法 | 选择目标方式 | 接收端目标 UUID 校验 | 失败处理 |
| --- | --- | --- | --- |
| `BatchPutStart` | 按窗口 HRW 第一名扁平合批 | 不强校 `target_epoch`（兼容现有报文，同址重启新进程可直接受理） | 单次发送，断连或网络超时后按需限流 |
| `BatchGetReplicaList` / `BatchExistKey` | 按窗口 HRW 第一名扁平合批 | 不强校 `target_epoch`（同址重启新进程直接返回干净 `MISS`） | 单次发送，断连或网络超时后按需限流 |
| `BatchPutEndV2` / `BatchPutRevokeV2` | 按原分配进程 `(server_id, server_epoch)` 聚合定向发送 | **强制核对** `server_epoch == local_uuid`，跨代拒绝 | 绕过限流，原进程可定位时只尝试一次 |
| `BatchInvalidateDfsBuckets` | 异步定向发回返回副本位置的属主 `(server_id, server_epoch)` | **强制核对** `server_epoch == local_uuid`；属主离线直接丢弃 | 限流期间跳过，不重试 |
| `ApplyEvictionPolicy` | Leader 定向到属主 | 核验任期、目标代际、轮次与快照 | 由下轮重算 |
| `ReportBucketSummary` | 属主定向到 Leader | 核验任期、两端代际及序号 | 下个周期覆盖 |

## 2. 服务注册与成员同步

### 2.1 地址、实例身份与 etcd 键空间

`server_id` 是规范化后的对外服务 `IP:Port`（IPv6 地址使用方括号，多网卡部署只注册配置指定地址）。
`server_epoch`（下文简称 `epoch`）是进程启动时生成的 [UUID v4](https://www.rfc-editor.org/rfc/rfc9562.html#section-5.4)（小写、带连字符 36 字符文本）。
地址可复用，同址重启必须生成新 UUID；**一个进程生命周期内只允许成功注册一次。**

以下键均位于 `/moonindex/{cluster}/` 前缀下，已彻底移除原多副本方案的 `exit/{UUID}` 与 `eviction_guard` 键：

| etcd 键 | 值示例 | 用途 |
| --- | --- | --- |
| `servers/10.0.0.2:50051` | `{"server_epoch":"U","state":"READY"}` | Client 与 Server 发现成员（不含 `STARTING`，不传权重） |
| `epochs/U` | `10.0.0.2:50051` | 在线 UUID 查重、GC Leader 30 秒顶层目录巡检判活 |
| `gc_leader` | 选主组件维护 | GC Leader 选举（使用独立租约） |

`epochs/{uuid}` 与 `servers/{ip:port}` 绑定**同一个注册 Lease**。
注册值不包含权重、负载、桶数或容量，etcd 常态零业务事务写入。

### 2.2 两步无 `STARTING` 原子注册与计划下线

```mermaid
flowchart TD
    START["1. 生成 UUID v4 · 申请 15s Lease 并启动续租"] --> TX1{"事务一: 原子写 epochs/UUID"}
    TX1 -->|"UUID 冲突"| NEW["重新生成候选 UUID"]
    NEW --> TX1
    TX1 -->|"结果未知"| Q1{"线性一致回查归属本 Lease?"}
    Q1 -->|"否"| STOP
    Q1 -->|"是"| POOL
    TX1 -->|"成功"| POOL["2. 校验挂载 · 创建 root/epoch_UUID/ · 激活首桶并备足 4 预建桶"]
    POOL -->|"失租或同名文件冲突"| STOP
    POOL --> TX2{"事务二: 原子写 servers/IP:Port = READY"}
    TX2 -->|"地址已占用"| WAIT["带抖动退避等待 (保持续租)"]
    WAIT --> TX2
    TX2 -->|"结果未知"| Q2{"两键均属本 Lease 且 READY?"}
    Q2 -->|"否"| STOP
    Q2 -->|"是"| READY
    TX2 -->|"成功"| READY["READY · 接收前台读写并启动 5s 摘要上报"]
    READY -->|"计划下线"| DRAIN["DRAINING · 关入口 · 释放选主 · 排空并封桶"]
    DRAIN --> OK["条件注销双键并主动撤销 Lease · 退出"]
    READY -->|"12s 截止点 / 失租 / 冲突"| STOP["立即停服退出 (原进程不再注册)"]
    DRAIN -->|"失租"| STOP
    STOP --> NEXT["外部管理器退避拉起新进程 (新 UUID)"]
```

**为什么要拆成两步事务且去掉 `STARTING` 态？**

- **事务一先占 `epochs/{uuid}`**：在本地创建 `root/epoch_{uuid}/` 目录前，先在 etcd 原子占位：
  ```text
  E = epochs/{uuid}
  IF Version(E) == 0
  THEN Put(E, ip:port, lease)
  ELSE Get(E)
  ```
  这样即使 ParaStor 启动期预建 6 个 4 GiB 桶文件较慢，GC Leader 每 30 秒扫描顶层 `epoch_*` 目录时也能立即在 `epochs/` 中看到该在线 UUID，彻底杜绝新目录被误判为离线孤儿目录。
- **本地备齐桶池后再执行事务二直注 `READY`**：完成挂载校验、建立 `root/epoch_{uuid}/`、每条 Lane 激活 1 个桶并备足 4 个预建桶后，再原子写入 `servers/{ip:port}`：
  ```text
  S = servers/{ip:port}
  E = epochs/{uuid}
  IF Version(S) == 0 AND Lease(E) == lease AND Value(E) == ip:port
  THEN Put(S, {"server_epoch": uuid, "state": "READY"}, lease)
  ELSE Get(S), Get(E)
  ```
  Client 只观察 `servers/`，成员视图中彻底没有 `STARTING` 协调态，实例一出现即可立即承接流量。

**计划下线（优雅滚动升级）。** 收到退出信号后，在同一事务内校验两键归属、状态与 Lease ID，将 `servers/{ip:port}` 更新为 `DRAINING`，关闭新请求准入并主动释放 GC 领导权；排空短时在途请求、封存活跃桶并清理本机未激活预建文件；最后条件删除双键并**主动撤销注册 Lease**。Client 在下一次成功轮询后切流。中途失租直接转入第 4.4 节强制退出流程。

| `servers/` 注册状态 | Client 选路行为 |
| --- | --- |
| `READY` | 加入候选数组，网络失败不改变归属 |
| `DRAINING` | 移出候选数组，已接收的在途请求继续收尾 |
| 记录消失 | 移除成员并清理该 `(server_id, server_epoch)` 的连接 |

> [ServiceDiscovery](../../../client/include/moonindex/discovery.h) 仍能解析旧版 `STARTING`，该状态不参与路由。

### 2.3 Client 与 Server 成员同步

每个进程配置 3 个 etcd 地址，由 `EtcdConnection` 复用连接与重连；同一进程内共享一份只读成员快照。

**Client 每 30 秒读取一次完整列表。**

1. 启动时同步读取 `/moonindex/{cluster}/servers/` 全部记录。同一进程内，同集群、同 etcd 地址配置共享一个轮询线程。Client 不创建 Watch。
2. 此后按单调时钟每 30 秒读取一次。上一轮未结束时跳过错过的周期，查询失败不加速轮询。业务 RPC 不触发查询。
3. 整批检查前缀、地址、UUID、状态、权重和版本。重复地址或 UUID、解析失败、版本倒退均保留上一次完整快照。
4. 完整读取成功时按 `(server_id, server_epoch)` 对比新旧成员，清理已下线或换代的旧连接；成功读到空列表时发布空快照，禁止继续沿用旧成员；读取失败或超时保留最近成功快照，下一轮重试。首次成功前或候选为空时，业务请求立即返回 `DFS_SERVICE_UNAVAILABLE`。

**Server：Range + Watch 同步。**
Server 通过 Range + Watch 订阅 `servers/` 以发现各属主，并观察
`gc_leader` 以定向上报等深直方图。成员版本与连接代际分开保存，
同址重启更换 UUID，不能沿用旧代际的报告或策略。

## 3. Client 端前缀窗口路由与扁平合批

### 3.1 候选列表、连接隔离与网络故障恢复

- **候选数组**：仅包含 `READY` 实例，按规范化 `server_id` 字节序升序排列，保证全群同一成员视图下的计算顺序完全一致。
- **连接隔离**　[RpcChannel](../../../client/src/rpc_channel.cpp) 按目标地址、进程 UUID 和连接策略共享 MoonIndex 连接池。
  同址换代后新请求使用独立连接池。仅修改权重不重建连接，也不改变在途请求的归属。
- **连接池回收**　[RpcPoolLease](../../../client/src/rpc_pool.h) 的注册表仅保留弱引用。
  成员移除、换代或 Router 关闭后，旧快照、并发调用和其他 Client 可继续持有原通道。
  最后一个使用者退出后移除对应注册项，锁外释放池和空闲连接。旧代际的释放不影响同地址的新连接。
  复用 Store 的 I/O 执行器和单发逻辑。MoonIndex 关闭底层建连重试及后台探活，由路由层按需恢复。
  普通 Master 的连接池和生命周期保持不变。
- **限流范围**　同一条路由中的 `BatchPutStart`、`BatchGetReplicaList` 和 `BatchExistKey`
  共享一个目标进程的网络状态。只有传输层断连或超时才进入限流，分别返回 `RPC_FAIL`
  或 `DFS_NETWORK_TIMEOUT`。业务错误、排队到期和回包格式错误不触发限流。
- **按需恢复**　首个网络错误返回后等待一秒。期间发往该目标的新请求直接返回原错误。
  满一秒只放行一个新子批，尚未返回时继续拦截其他子批。收到有效回包即恢复正常发送，
  包括业务拒绝。尝试失败则再等一秒。没有新请求就不发包，不重放已失败的操作。
- **并发与隔离**　[拆批时](../../../client/src/client.cpp)先跳过已受限的目标，
  [发送前](../../../client/src/router.cpp)再检查一次。其他目标按原下标返回。
  同址同代刷新保留网络状态，换代后重新开始。旧请求的迟到结果不能覆盖恢复状态。
- **已分配写入和缺桶反馈**　EndV2、RevokeV2 在原进程仍可定位时各尝试一次，
  不受限流影响。缺桶反馈遇到限流直接跳过，也不占恢复机会。终态和反馈结果均不改变普通请求的网络状态。

### 3.2 前缀窗口划分与无权 Rendezvous 哈希（HRW）

```mermaid
flowchart LR
    REQ["请求 K3 ~ K11 (固定窗口 W = 8)"] --> W1["窗口 1: K3 ~ K8 · 路由 key = K1"]
    REQ --> W2["窗口 2: K9 ~ K11 · 路由 key = K9"]
    W1 -->|"HRW(ns, K1) → 第 1 名 = B"| MERGE["Client 本地按目标扁平合并 (9 个完整 key)"]
    W2 -->|"HRW(ns, K9) → 第 1 名 = B"| MERGE
    MERGE -->|"1 次扁平 RPC (不传窗口边界)"| SB["Server B (本机查表 / Lane 分配)"]
    SB -->|"按同序返回"| RES["Client 按原下标还原顺序"]
```

- **固定窗口边界**：推理引擎从前缀链 root 后第 1 项起按固定窗口 `W`（默认 `W = 8`）划窗。第 `i` 项所属窗口首项下标为：
  ```text
  window_head(i) = 1 + W × floor((i - 1) / W)
  ```
  窗口首 key 不必出现在本次请求对象列表中（如请求 `K3～K11` 时，首段 `K3～K8` 仍传入窗口首 key `K1`，尾段 `K9～K11` 传入 `K9`），保证同一前缀段无论从哪一页起读、补写或预取，都命中同一台 Server 与连续桶区间。
- **缺首 key 局部回退**：若引擎无法提供某段的窗口首 key（如拿不到 `K1`），**仅对该段（`K3～K8`）退化为按各自完整 key 逐项计算 HRW**，严禁将段内中间 key（如 `K3`）冒充窗口首 key；同批次中已提供首 key 的其余段（如 `K9～K11`）继续按窗口路由。索引查表始终核对完整对象 key，因退化路由导致的未命中允许重算回填，不探测其他节点。
- **无权 Rendezvous 哈希（首版不引入权重）**：只对当前 `READY` 候选实例打分，取 64 位哈希最小的唯一第一名，零浮点计算、无备节点排名：
  ```text
  candidates = snapshot.READY - locally_excluded
  if candidates.empty():
      return DFS_SERVICE_UNAVAILABLE

  for server in candidates:
      h = XXH3_64(seed, encode(namespace, route_key, server_id))

  target = argmin(h, server_id)   // 同哈希值按规范 server_id 字节序升序决胜
  ```
  编码版本、字段长度前缀、全局 `seed` 与窗口大小 `W` 在集群内统一。
  节点总数和进程 `server_epoch`（UUID）均不参与打分：当单机原址重启时，其 `server_id` 不变，其余 19 台节点的窗口归属保持 100% 稳定。

### 3.3 扁平合批与原下标还原

单次 `BatchPut`、`BatchGet` 或 `BatchIsExist` 在入口固定一份 `READY` 成员快照，避免同一批次中途因视图刷新产生分裂。

1. **同节点多窗口拍平**：所有路由至同一目标 Server 的完整 key（无论来自几个前缀窗口，还是包含缺首 key 退化的逐项 key）直接合并为**单次扁平 key 列表 RPC**，不携带窗口分段元数据；Client 本地记录每个子批条目到外层原始下标的映射。
2. **跨节点并发扇出**：若批次涉及多个目标 Server，按目标节点拆分子批并发发送 RPC（单次请求并发数不超过当前在线节点数，最多 20）。收齐各子批响应后按原下标回填结果；**任一子批 RPC 失败仅标记该子批对应项失败，绝不伪装为 `MISS`**，且不换节点重试。
3. **终态严格回原分配进程**。Client 保留每项的原地址、进程代际和分配代号。
   成功项通过 BatchPutEndV2 提交，失败或超期项通过 BatchPutRevokeV2 撤销。
   RpcChannel 把代号还原为桶号和字节偏移，两个独立的网络方法共享原终态队列。
   每个原进程的每个非空动作组只发一次，不改投同址新进程。

## 4. Server 端入站分发、实例间调用与租约自停

```mermaid
flowchart LR
    IN["RPC I/O 线程 (校验 READY 与 12s 本地截止点)"] --> QR["Read Pool 有界队列 (Get / Exist)"]
    IN --> QWS["Write Lanes 有界队列 (BatchPutStart)"]
    IN --> QWE["独立保底队列 (EndV2 / RevokeV2 · 核对同代 UUID)"]
    IN --> QINV["低优先级队列 (BatchInvalidateDfsBuckets · 核对同代 UUID)"]
    IN --> QGC["本机回收 Executor · 核验策略与快照"]

    ETCD_C["EtcdConnection"] --> MEM["MembershipManager (双步注册 · 5s 续租 · 12s Watchdog)"]
    ETCD_C --> SD["Server Discovery (Range + Watch servers/ & gc_leader)"]
    SD --> OUT_R["出站定向 Router"]
    OUT_R --> OUT_C["ConnectionManager (按 server_id + epoch 复用)"]
    OUT_C -->|"等深摘要上报 / 阈值下发"| PEER["GC Leader 或属主"]
```

### 4.1 入站请求分发（`RpcDispatcher`）

Client 已完成最终选址，接收端不将业务请求转发给其他 Server：
1. **准入与截止点检查**：入口直接检查本机是否处于 `READY` 且未超过本地单调时钟租约截止点（12 秒）；`DRAINING` 或已超期立即拒绝新请求（返回 `UNAVAILABLE_IN_CURRENT_STATUS`）。
2. **隔离队列分发。** 读请求入 Read Pool，`BatchPutStart` 进入 Allocation Lane，
   两个 V2 终态方法共用独立保底队列，缺失桶反馈进入低优先级复核队列。
   `ApplyEvictionPolicy` 进入本机回收 Executor。排空期间仅在注册租约仍有效、
   策略和快照均通过校验时处理本代控制请求。
3. **快速失败**：任一有界队列饱和立即在 I/O 线程返回 `UNAVAILABLE_IN_CURRENT_STATUS`，不阻塞等待空位。

### 4.2 Server 间定向调用

常规 GC 的两种调用均按地址与进程 UUID 定向，目标在本机时直接走相同处理逻辑。
远端按 `(server_id, server_epoch)` 复用连接，禁止转发给其他实例。

- **属主 → Leader**　每 5 秒发送 `ReportBucketSummary`，包含状态计数、
  低利用率数量及等深直方图（默认每组 16 桶）。Leader 校验目标代际、任期、
  上报者身份和递增的 `report_seq`，每个在线进程只保留最新有效版本。
- **Leader → 属主**　每 30 秒计算统一策略，有回收目标时并行发送
  `ApplyEvictionPolicy`。各节点共享同一轮次和复合阈值，每份请求单独绑定
  `target_epoch` 与对应 `report_seq`。重复轮次不重复执行，拒绝旧代际、
  旧任期和缺失或过期的快照。失败时按后续报告重算。

一个决策周期内不追加明细查询。常规 GC 不传桶 ID，低频在线对账仍拉取属主桶清单，
Client 缺失反馈仍按 UUID 与桶号定向。详见[GC 详设](eviction.md) §4、§6。

### 4.3 租约监控与提前 3 秒自停退出（`LeaseWatchdog`）

`MembershipManager` 内的 `LeaseWatchdog` 独立于业务线程监控注册 Lease（GC 选主租约另行维护；仅失主时停止 GC 调度，注册租约仍有效可继续提供前台服务）：

| 配置 | 默认值 | 含义 |
| --- | --- | --- |
| `server_lease_ttl` | 15 s | 注册租约 TTL，以 etcd 实际确认值为准 |
| `keepalive_interval` | 5 s | 续租与归属复核间隔 |
| `lease_safety_margin` | 3 s | 本地提前停服的安全余量 |
| `lease_watchdog_interval` | 100 ms | Watchdog 本地检查周期 |
| `server_exit_timeout` | 2 s | 失效后允许进程收尾的最长时间 |

首次拿到租约及每次续租确认时，按本地单调时钟更新安全截止点：

```text
deadline = request_sent_at + confirmed_ttl - lease_safety_margin
```

- **单调先检后续**：只接受匹配当前注册尝试与当前 Lease ID 的有效确认，忽略乱序旧响应。**先检查原截止点，再处理续租确认**，迟到响应绝不能复活已过期的进程身份（例如第 0 秒发出的续租确认了 15 秒 TTL，未再获得新确认时，第 12 秒起立即停服）。
- **每轮复核双键归属**：注册成功后，续租线程每轮用一次只读事务复核 `epochs/{uuid}` 与 `servers/{ip:port}`（发布 `READY` 后）的归属及 Lease ID；仅当续租与归属复核同时成功才推进截止点。
- **失效即退**：到达 12 秒安全截止点、确认失租、发现任一键丢失或被替换、或进程长时间暂停恢复后发现已超期时，立即原子关闭准入，停止分配、建桶、发布与 GC 调度，非零退出（收尾超 2 秒强制终止），由外部管理器退避拉起新进程并使用新 UUID 与新目录。禁止以失效身份执行 `DRAINING` 注销。

该“第 12 秒提前自停”纪律与 GC Leader 确认失租后的“30 秒离线目录保护期”叠加，确保任何旧进程在目录删除前已停止发放位置至少 33 秒。DFS 读取独立使用 Store 的动态超时，旧位置可能跨过删盘时刻。

## 5. 成员变化与在途请求

| 事件 | 路由收敛与成员视图变化 | 新请求与在途请求处理 |
| --- | --- | --- |
| 单机崩溃 / 断网 | 网络错误后保留原路由，按需每秒最多试一个新请求。注册失租后，Client 在下一次成功轮询时移除该节点 | 只有读取到成员变化后，后续请求才会重新选址。若仅 Client 到 Server 的链路断开，etcd 仍列为 `READY`，相关请求持续返错 |
| 计划内滚动升级 | 节点发布 `DRAINING`，排空后主动撤租。Client 在读到状态或删除后切流 | 轮询前可能收到业务拒绝。正常情况下成员变更到切流需等待至多一个轮询周期加查询耗时。etcd 异常时可能更久 |
| 同地址重启 | 下一次成功读取新 UUID 后换用新连接和独立网络状态 | 同一地址仍参与相同打分。原终态不改投新进程 |
| 集群扩容（20 → 21 台） | 各 Client 轮询到新增 `READY` 节点后更新候选 | 仅约 4.8% 窗口迁入新节点冷回填，95.2% 留在原节点无迁移、零掉命中；原节点上不再被访问的旧记录随冷桶淘汰 |
| GC Leader 切主 | 新主通过 `gc_leader` 选出，Server 刷新摘要上报目标 | Client 完全无感；各在线 Server 前台读写与本地 85%/95% 内存自保照常运行 |
| etcd 长时间不可达 | Client 保留最近成功快照，Server 最多沿用原 12 秒安全截止点 | 到达 12 秒后 Server 停服退出，Client 侧 L4 失败由上层推理引擎回退重算，L3 独立运行 |

## 6. 规模估算与验证要点

按 [设计基线](baseline.md) 的 500 推理节点（4,000 个 Client 进程）、≤ 20 台 Server、3 节点 etcd 估算：

| 资源 | 估算条件 | 规模 |
| --- | --- | --- |
| Client 全量轮询 | 4,000 进程各每 30 秒读取一次 | 平均约 133 次 Range/s，每次返回 ≤ 20 条记录。集中启动时存在瞬时峰值 |
| Client → Server 长连接 | 按需建立，全连接最坏情况每对复用 1 条 | 全群上限 80,000 条（单台 Server 上限 4,000 条），建议分批预热 |
| Server 续租归属复核 | 20 台每 5 秒复核一次 | 约 4 次只读事务/s，etcd 常态零业务写 |
| Server 间长连接 | 仅 GC Leader 与其余 19 台按需通信 | 至多 38 条（无 380 条全互联复制连接） |

**核心验证矩阵：**

| 验证场景 | 验收要点 |
| --- | --- |
| 固定窗口与缺首 key 回退 | `W = 8`，验证 `K3～K11` 同快照读写命中同一节点；移除 `K1` 后仅 `K3～K8` 退化逐项选址，`K9～K11` 仍按 `K9` 路由 |
| 无权 HRW 确定性与重启不洗牌 | 跨进程验证同快照 `XXH3_64` 结果一致；20 台单机原址重启时其余 19 台归属 100% 不变；扩容 20 → 21 仅 ~4.8% 迁移 |
| 扁平合批与原下标还原 | 多窗口命中同一 Server 合并为单次扁平 RPC；跨多节点子批乱序返回时原下标 100% 还原；单子批失败不伪装为 `MISS` |
| 代际隔离与终态校验 | `BatchPutStart` 后重启同址新进程，验证旧代终态和 `BatchInvalidateDfsBuckets` 被新代际拒绝，而新 `BatchGet` 直接返回干净 `MISS` |
| 两步注册防 30 秒误删 | 故意延迟启动期建桶超过 40 秒，验证先占 `epochs/{uuid}` 后，GC Leader 30 秒顶层巡检绝不误删正在启动的 `epoch_{uuid}/` 目录 |
| 成员变更与故障恢复 | 主动撤租后记录下一轮成功读取的切流时间。网络超时不改选址，故障期间每秒最多尝试一个新子批，迟到错误不影响恢复 |
| 12 秒自停与查询异常 | 阻断 Server 与 etcd 的网络，验证 12 秒自停。Client 查询失败保留快照，成功读到空列表立即清空候选 |
