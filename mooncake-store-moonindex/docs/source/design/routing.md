# MoonIndex 单副本 · 服务发现与请求路由

[返回文档目录](../../README.md)

[整体架构](architecture.md) · [设计基线](baseline.md) · [内存索引](index-store.md) · [淘汰与 GC](eviction.md)

Mooncake Client 启动时从 etcd 拉取 `servers/` 快照，随后通过 **Watch 实时订阅 + 30 秒轮询兜底**同步成员，并结合本地连接快速熔断维护候选列表。
业务请求按前缀窗口计算 **无权 Rendezvous 哈希（HRW）第一名**，将落到同一目标 Server 的多个窗口拍平为扁平 key 列表一次发出。
**`BatchPutEnd` 与 `BatchInvalidateDfsBuckets` 均固定定向回原属主进程，业务 RPC 失败不换节点重试。**

## 1. 路由模块与边界

```mermaid
flowchart TB
    subgraph Client["Mooncake Client 进程内"]
        DISC["ServiceDiscovery (Watch + 30s Range 兜底 · 仅 servers/)"]
        RTR["ServerRouter (W=8 前缀窗口 · 无权 HRW 取第一名 · 扁平合批 · 本地熔断)"]
        CONN["ConnectionManager (按 server_id + epoch 复用长连接)"]
        DISC -->|"原子更新 READY 快照"| RTR
        RTR -->|"选定目标与代际"| CONN
        CONN -.->|"断连 / 超时 / 拒绝立即 Exclude"| RTR
    end
    ETCD[("etcd (servers/)")] -.->|"Watch + 30s Range"| DISC
    CONN -->|"扁平 Start / Get / Exist · 定向 End / 缺失反馈"| S1["Server 1 (UUID1)"]
    CONN -->|"扁平 Start / Get / Exist · 定向 End / 缺失反馈"| S2["Server 2 (UUID2)"]
    CONN -->|"扁平 Start / Get / Exist · 定向 End / 缺失反馈"| S3["Server 3 (UUID3)"]
```

Discovery、Router、Connection 均位于发起方进程内，无需独立路由代理。
业务请求只读本地成员快照，本地熔断摘除仅影响本进程后续选路，不改写 etcd 全局注册状态。
Server 之间不接管彼此的桶尾指针。

| 模块 | Mooncake Client 内 | MoonIndex Server 内 |
| --- | --- | --- |
| Discovery（服务发现） | Watch + 30 秒全量 Range 订阅 `servers/`（不感知 `gc_leader`） | Range + Watch 订阅 `servers/` 与 `gc_leader` |
| Router（选路） | 前缀窗口 + 无权 HRW 取第一名、同节点扁平合批、本地熔断 | 按指定 `(server_id, server_epoch)` 定向查找目标 |
| Connection（RPC 连接） | 按 `(server_id, server_epoch)` 复用业务长连接，反馈可达性 | 仅按需建立 Leader ↔ 属主之间的摘要上报与 `EvictBuckets` 长连接 |
| EtcdConnection | 仅供 Discovery 读取与 Watch `servers/` | 共用于两步原子注册、续租复核、成员 Watch 与 GC 选主 |

### 1.1 各类 RPC 路由目标与代际校验边界

| RPC 方法 | 选择目标方式 | 接收端目标 UUID 校验 | 失败处理 |
| --- | --- | --- | --- |
| `BatchPutStart` | 按窗口 HRW 第一名扁平合批 | 不强校 `target_epoch`（兼容现有报文，同址重启新进程可直接受理） | 不重试，失败触发本地熔断 |
| `BatchGetReplicaList` / `BatchExistKey` | 按窗口 HRW 第一名扁平合批 | 不强校 `target_epoch`（同址重启新进程直接返回干净 `MISS`） | 不重试，失败触发本地熔断 |
| `BatchPutEnd`（含 `END` / `REVOKE`） | 按原分配进程 `(server_id, server_epoch)` 聚合定向发送 | **强制核对** `server_epoch == local_uuid`，跨代拒绝 | 不重试、不改投其他节点 |
| `BatchInvalidateDfsBuckets` | 异步定向发回返回副本位置的属主 `(server_id, server_epoch)` | **强制核对** `server_epoch == local_uuid`；属主离线直接丢弃 | Best-Effort，不重试 |
| `EvictBuckets`（Leader → 属主） | GC Leader 按桶属主 `(server_id, server_epoch)` 定向调用 | **强制核对** `target_epoch == local_uuid` | 按任期退避重试或由下轮重发 |
| 封存桶摘要上报（Server → Leader） | 各 Server 定向发往当前 `gc_leader` | 核对 Leader 选主任期 `term` | 下个 5 秒周期覆盖上报 |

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

**计划下线（优雅滚动升级）。** 收到退出信号后，在同一事务内校验两键归属、状态与 Lease ID，将 `servers/{ip:port}` 更新为 `DRAINING`，关闭新请求准入并主动释放 GC 领导权；排空短时在途请求、封存活跃桶并清理本机未激活预建文件；最后条件删除双键并**主动撤销注册 Lease**，触发 Client Watch 秒级切流（省去 15 秒失租等待盲区）。中途失租直接转入第 4.4 节强制退出流程。

| `servers/` 注册状态 | Client 选路行为 |
| --- | --- |
| `READY` | 本地未熔断摘除时加入候选数组 |
| `DRAINING` | 移出候选数组，已接收的在途请求继续收尾 |
| 记录消失 | 移除成员并清理该 `(server_id, server_epoch)` 的连接 |

> 实现衔接：当前代码 [discovery.h](../../../client/include/moonindex/discovery.h) 中仍保留 `STARTING` 枚举解析，落地单副本时可移除 `STARTING` 并将 `ServiceDiscovery` 扩展为 Watch + 30 秒轮询兜底。

### 2.3 Client 与 Server 成员同步

每个进程配置 3 个 etcd 地址，由 `EtcdConnection` 复用连接与重连；同一进程内共享一份只读成员快照。

**Client：etcd Watch + 30 秒全量轮询兜底。**
1. 启动时立即同步执行一次 `servers/` 前缀 Range，记录响应 Revision `R`，解析全部合法 `READY`/`DRAINING` 记录并发布初始快照。
2. 从 `R + 1` 启动单个 `servers/` 前缀 Watch，按 Revision 顺序增量应用新增、状态更新与删除事件，并原子替换只读快照；Watch 断连后保留最近快照，后台带随机抖动退避重连，若历史已压缩（compacted）则重做全量 Range 并重建 Watch，忽略旧订阅的迟到回调。
3. 同时保留后台定时全量 Range 任务：首个 30 秒窗口内随机错峰启动，之后每 30 秒执行一次全量校对兜底（上一轮未结束则跳过），防止静默断流导致视图长期陈旧。
4. 完整读取成功时按 `(server_id, server_epoch)` 对比新旧成员，清理已下线或换代的旧连接；成功读到空列表时发布空快照，禁止继续沿用旧成员；读取失败或超时保留最近成功快照，下一轮重试。首次成功前或候选为空时，业务请求立即返回 `DFS_SERVICE_UNAVAILABLE`。

**Server：Range + Watch 同步。**
Server 同样通过 Range + Watch 订阅 `servers/`（用于 GC Leader 发现属主并发出 `EvictBuckets`）以及观察 `gc_leader`（用于各 Server 定向发送 5 秒封存桶摘要）。成员快照版本与连接代际分开保存，状态变化保留 UUID，同址重启更换 UUID。

## 3. Client 端前缀窗口路由与扁平合批

### 3.1 候选列表、连接隔离与本地快速熔断

- **候选数组**：仅包含 `READY` 且本地未熔断排除的实例，按规范化 `server_id` 字节序升序排列，保证全群同一成员视图下的计算顺序完全一致。
- **连接隔离**：`ConnectionManager` 按 `(server_id, server_epoch)` 管理长连接，按需异步建连或分批预热；同地址出现新代际时隔离旧连接，忽略旧代际迟到的断连/错误回调。
- **本地快速熔断（沿用现有 [router.cpp](../../../client/src/router.cpp) 策略）**：业务 RPC 遇到连接失败、断开、超时或服务端返回 `UNAVAILABLE_IN_CURRENT_STATUS` 时，立即调用 `Exclude(target)` 将该实例移出本进程候选数组（当次 RPC 仍直接失败返回，不换节点重试）；后台在下一次刷新周期对被排除实例执行 `Probe()` 探活，探活成功后重新恢复为新 `Target`（使探活前发出的迟到错误不会撤销本次恢复）。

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
- **无权 Rendezvous 哈希（首版不引入权重）**：只对当前 `READY` 且未本地摘除的候选实例打分，取 64 位哈希最小的唯一第一名，零浮点计算、无备节点排名：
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
3. **`BatchPutEnd` 严格回原分配进程**：`BatchPutStart` 返回后，Client 记住每个成功分配项所属的分配进程 `(server_id, server_epoch)`。异步写盘结束后，按原分配进程聚合跨桶结果（成功项 `END`、失败或超期项 `REVOKE`），至多向每个原分配进程发送一次 `BatchPutEnd`；禁止按最新成员表重算路由或交由同址新进程代发。

## 4. Server 端入站分发、实例间调用与租约自停

```mermaid
flowchart LR
    IN["RPC I/O 线程 (校验 READY 与 12s 本地截止点)"] --> QR["Read Pool 有界队列 (Get / Exist)"]
    IN --> QWS["Write Lanes 有界队列 (BatchPutStart)"]
    IN --> QWE["独立保底队列 (BatchPutEnd · 核对同代 UUID)"]
    IN --> QINV["低优先级队列 (BatchInvalidateDfsBuckets · 核对同代 UUID)"]
    IN --> QGC["本机回收 Executor (EvictBuckets · 核对 term 与 UUID)"]

    ETCD_C["EtcdConnection"] --> MEM["MembershipManager (双步注册 · 5s 续租 · 12s Watchdog)"]
    ETCD_C --> SD["Server Discovery (Range + Watch servers/ & gc_leader)"]
    SD --> OUT_R["出站定向 Router"]
    OUT_R --> OUT_C["ConnectionManager (按 server_id + epoch 复用)"]
    OUT_C -->|"5s 摘要上报 / EvictBuckets"| PEER["GC Leader 或目标属主 Server"]
```

### 4.1 入站请求分发（`RpcDispatcher`）

Client 已完成最终选址，接收端不将业务请求转发给其他 Server：
1. **准入与截止点检查**：入口直接检查本机是否处于 `READY` 且未超过本地单调时钟租约截止点（12 秒）；`DRAINING` 或已超期立即拒绝新请求（返回 `UNAVAILABLE_IN_CURRENT_STATUS`）。
2. **隔离队列分发**：读请求入 Read Pool；`BatchPutStart` 进入 Allocation Lane；`BatchPutEnd` 进入独立保底队列，防止新占位洪峰阻塞已写完数据的发布；缺失桶反馈进入低优先级复核队列；GC Leader 下发的 `EvictBuckets` 进入本机回收 Executor（排空期间仍允许处理本代 `EvictBuckets`）。
3. **快速失败**：任一有界队列饱和立即在 I/O 线程返回 `UNAVAILABLE_IN_CURRENT_STATUS`，不阻塞等待空位。

### 4.2 Server 间定向调用

单副本模式下无横向复制与跨机恢复流量，Server 间仅存在两类轻量控制面定向 RPC：
- **各 Server → GC Leader**：每 5 秒定向发送本机封存桶摘要（携带上报者 `server_epoch` 与轮次）；
- **GC Leader → 桶属主 Server**：每 30 秒选桶后按属主 `(server_id, server_epoch)` 定向发送 `EvictBuckets(term, target_epoch, bucket_ids[])`。

Router 按目标 `server_id` 查找本地成员表并核对目标代际（若目标即本机则直接调用本地处理逻辑）；远端目标按 `(server_id, server_epoch)` 复用长连接。接收端执行前强制复核 `target_epoch == local_uuid`，目标离线、不可达或代际不匹配时直接返回原因，禁止随机改投。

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

该“第 12 秒提前自停”纪律与 GC Leader 确认失租后的“30 秒离线目录保护期”叠加，确保任何旧进程在目录删除前已停止发放位置至少 33 秒，安全覆盖客户端 25 秒数据面读写窗口。

## 5. 成员变化与在途请求

| 事件 | 路由收敛与成员视图变化 | 新请求与在途请求处理 |
| --- | --- | --- |
| 单机崩溃 / 断网 | 连接错误触发 Client 本地即刻熔断摘除；Watch 在租约满 15 秒过期时全群推送删除（极端丢事件由 30 秒轮询兜底） | 该机约 5.0% 窗口由当前次优节点接管，首次读单跳返回 `MISS` 后重算回填新桶；崩溃前未 `End` 的在途写放弃；旧 `epoch_{uuid}/` 目录在失租满 30 秒后由 Leader 整批清理 |
| 计划内滚动升级 | 节点转 `DRAINING` 排空并主动撤销 Lease，Client Watch **秒级（< 1 秒）**切流 | 省去 15 秒失租盲区；原在途请求平稳收尾，新请求立刻切走 |
| 同地址重启 | 新进程先占 `epochs/{new_uuid}`、备齐桶池再注 `READY`，Watch 推送新代际并隔离旧连接 | 该地址 HRW 排名不变，其余 19 台 95.0% 窗口零波动；重启节点 5.0% 窗口空表热身，故障期间临时写入次优节点的少量旧记录随桶变冷自然淘汰 |
| 集群扩容（20 → 21 台） | 新节点注册 `READY` 后通过 Watch 下发全群 | 仅约 4.8% 窗口迁入新节点冷回填，95.2% 留在原节点无迁移、零掉命中；原节点上不再被访问的旧记录随冷桶淘汰 |
| GC Leader 切主 | 新主通过 `gc_leader` 选出，Server 刷新摘要上报目标 | Client 完全无感；各在线 Server 前台读写与本地 85%/95% 内存自保照常运行 |
| etcd 长时间不可达 | Client 保留最近成功快照，Server 最多沿用原 12 秒安全截止点 | 到达 12 秒后 Server 停服退出，Client 侧 L4 失败由上层推理引擎回退重算，L3 独立运行 |

## 6. 规模估算与验证要点

按 [设计基线](baseline.md) 的 500 推理节点（4,000 个 Client 进程）、≤ 20 台 Server、3 节点 etcd 估算：

| 资源 | 估算条件 | 规模 |
| --- | --- | --- |
| Client Watch 流 | 4,000 个 Client 订阅 `servers/` | 4,000 条常驻流；成员极少变动，单次上下线全群扇出总流量 < 1 MB |
| Client 兜底轮询 | 4,000 进程每 30 秒错峰全量 Range 一次 | 稳态约 133 次逻辑 Range/s，每次返回 ≤ 20 条记录 |
| Client → Server 长连接 | 按需建立，全连接最坏情况每对复用 1 条 | 全群上限 80,000 条（单台 Server 上限 4,000 条），建议分批预热 |
| Server 续租归属复核 | 20 台每 5 秒复核一次 | 约 4 次只读事务/s，etcd 常态零业务写 |
| Server 间长连接 | 仅 GC Leader 与其余 19 台按需通信 | 至多 38 条（无 380 条全互联复制连接） |

**核心验证矩阵：**

| 验证场景 | 验收要点 |
| --- | --- |
| 固定窗口与缺首 key 回退 | `W = 8`，验证 `K3～K11` 同快照读写命中同一节点；移除 `K1` 后仅 `K3～K8` 退化逐项选址，`K9～K11` 仍按 `K9` 路由 |
| 无权 HRW 确定性与重启不洗牌 | 跨进程验证同快照 `XXH3_64` 结果一致；20 台单机原址重启时其余 19 台归属 100% 不变；扩容 20 → 21 仅 ~4.8% 迁移 |
| 扁平合批与原下标还原 | 多窗口命中同一 Server 合并为单次扁平 RPC；跨多节点子批乱序返回时原下标 100% 还原；单子批失败不伪装为 `MISS` |
| 代际隔离与 `BatchPutEnd` 校验 | `BatchPutStart` 后重启同址新进程，验证旧 `BatchPutEnd` 和 `BatchInvalidateDfsBuckets` 被新代际拒绝，而新 `BatchGet` 直接返回干净 `MISS` |
| 两步注册防 30 秒误删 | 故意延迟启动期建桶超过 40 秒，验证先占 `epochs/{uuid}` 后，GC Leader 30 秒顶层巡检绝不误删正在启动的 `epoch_{uuid}/` 目录 |
| 主动撤租约与本地熔断恢复 | 计划下线主动撤租约验证 Watch 切流 < 1 秒；注入断连 / `UNAVAILABLE_IN_CURRENT_STATUS` 验证立即 `Exclude`，恢复后 `Probe()` 自动回流且旧回调不回滚状态 |
| 12 秒自停与 Watch 异常 | 阻断 Server 与 etcd 网络，验证满 12 秒准时拒服退出；注入 Watch 断开与历史压缩，验证 Client 通过重建 Watch 及 30 秒兜底准确收敛 |
