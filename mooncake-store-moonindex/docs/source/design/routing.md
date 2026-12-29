# MoonIndex 单副本 · 服务发现与请求路由

[返回文档目录](../../README.md)

[整体架构](architecture.md) · [设计基线](baseline.md) · [内存索引](index-store.md) · [淘汰与 GC](eviction.md)

Mooncake Client 启动时从 etcd 读取一次 `servers/`，之后每 30 秒全量刷新。
只有成功读到的成员列表决定选址。连接故障只限制发往原目标的新 RPC。
Client 按可选窗口首或完整 key 选一个目标，按目标合并完整 key 后发送。
内置注册默认等权，Client 也能读取带权重的成员记录。
**[两个终态方法](rpc-protocol.md)与 `BatchInvalidateDfsBuckets` 均固定定向回原属主进程，业务 RPC 失败不换节点重试。**

## 1. 路由模块与边界

```mermaid
flowchart TB
    subgraph Client["Mooncake Client 进程内"]
        DISC["ServiceDiscovery (启动时与每 30 秒全量读取 servers/)"]
        RTR["Router (WRH 选址 · 按目标合批)"]
        CONN["RpcChannel (按地址、代际和连接策略复用连接池)"]
        DISC -->|"原子更新 READY 快照"| RTR
        RTR -->|"选定目标与代际"| GATE["按目标限制故障期的新请求"]
        GATE -->|"放行"| CONN
        CONN -.->|"断连或网络超时"| GATE
    end
    ETCD[("etcd (servers/)")] -.->|"全量 Range"| DISC
    CONN -->|"扁平 Start / Get / Exist · 定向终态 / 缺失反馈"| S1["Server 1 (UUID1)"]
    CONN -->|"扁平 Start / Get / Exist · 定向终态 / 缺失反馈"| S2["Server 2 (UUID2)"]
    CONN -->|"扁平 Start / Get / Exist · 定向终态 / 缺失反馈"| S3["Server 3 (UUID3)"]
```

Discovery、Router、Connection 均位于发起方进程内，无需独立路由代理。
业务请求只读进程内的成员快照。网络异常不会改写 etcd、候选集合或权重。
Server 之间不接管彼此的桶尾指针。

| 模块 | Mooncake Client 内 | MoonIndex Server 内 |
| --- | --- | --- |
| 成员发现 | 启动时和每 30 秒全量读取 | 维护自身注册，GC Leader 还读取在线成员 |
| 选路 | 对 READY 成员打分，再对故障目标限流 | 本机处理，不转发 |
| 连接 | 按地址、代际和连接策略复用 | GC 远端请求按次建连，建连和调用共用超时预算 |
| etcd | 只读 `servers/` | 两步注册、续租复核及条件注销 |

### 1.1 各类 RPC 路由目标与代际校验边界

| RPC 方法 | 选择目标方式 | 接收端目标 UUID 校验 | 失败处理 |
| --- | --- | --- | --- |
| `BatchPutStart` | WRH 选址并合批 | 可由同址新进程受理 | 单发，另查写入许可 |
| `BatchGetReplicaList` / `BatchExistKey` | 同上 | 查接收进程的索引 | 单发，网络失败后限流 |
| `BatchPutEndV2` / `BatchPutRevokeV2` | 按原分配进程 `(server_id, server_epoch)` 聚合定向发送 | **强制核对** `server_epoch == local_uuid`，跨代拒绝 | 绕过限流，原进程可定位时只尝试一次 |
| `BatchInvalidateDfsBuckets` | 原进程 | 跨代拒绝 | 限流或无法定位时跳过 |

同代有效的[缺桶反馈](read-path.md)交给原进程复核，回包不改变原始读取结果。

## 2. 服务注册与成员同步

### 2.1 地址、实例身份与 etcd 键空间

`server_id` 是规范化后的对外服务 `IP:Port`（IPv6 地址使用方括号，多网卡部署只注册配置指定地址）。
`server_epoch`（下文简称 `epoch`）是进程启动时生成的 [UUID v4](https://www.rfc-editor.org/rfc/rfc9562.html#section-5.4)（小写、带连字符 36 字符文本）。
地址可复用，同址重启必须生成新 UUID；**一个进程生命周期内只允许成功注册一次。**

以下键均位于 `/moonindex/{cluster}/` 前缀下，已彻底移除原多副本方案的 `exit/{UUID}` 与 `eviction_guard` 键：

| etcd 键 | 值示例 | 用途 |
| --- | --- | --- |
| `servers/10.0.0.2:50051` | `{"server_epoch":"U","state":"READY"}` | 对外发布成员 |
| `epochs/U` | `10.0.0.2:50051` | 占用 UUID，复核进程身份 |
| `gc_leader` | `{"server_id":"10.0.0.2:50051","server_epoch":"U"}` | 独立租约，键的创建修订号作为任期 |

`epochs/{uuid}` 与 `servers/{ip:port}` 绑定**同一个注册 Lease**。
[注册端](../../../src/etcd_registration.cpp)只发布进程 UUID 和状态。
[Client](../../../client/src/discovery.cpp)还接受可选的 `weight`，
取值为正的 32 位无符号整数，缺省为 1。当前内置注册的成员均等权。
不要手动改写在线注册值，续租时会复核归属和内容。

### 2.2 两步无 `STARTING` 原子注册与计划下线

```mermaid
flowchart TD
    CHECK["校验挂载，生成 UUID，监听 RPC，关闭业务准入"] --> LEASE["申请 Lease"]
    LEASE --> TX1{"占用 epochs/UUID"}
    TX1 -->|"确认成功"| POOL["续租，绑定目录及共享 HTTP 端口，激活 Lane 并补满预建池"]
    TX1 -->|"冲突或无法确认"| STOP["停止本次启动"]
    POOL -->|"失败"| STOP
    POOL --> TX2{"校验归属并写入 servers/IP:Port = READY"}
    TX2 -->|"冲突或无法确认"| STOP
    TX2 -->|"确认成功"| VALID{"复核租约、挂载和桶池"}
    VALID -->|"失败"| STOP
    VALID -->|"通过"| READY["放开前台读写"]
    READY -->|"计划下线"| DRAIN["关闭新准入，发布 DRAINING，等待已接收的 Start"]
    DRAIN --> GRACE["接收同代终态，最多等到宽限期或总截止点"]
    GRACE -->|"留足窗口且仍有预算"| FIN["关队列、排空、复核归属并封桶"]
    FIN -->|"正常完成"| OK["清理未交付的预建文件，条件注销并撤租"]
    READY -->|"失租"| FAIL["关闭准入，退出进程"]
    DRAIN -->|"失租或注册失败"| FAIL
    GRACE -->|"失租或预算耗尽"| FAIL
    FIN -->|"超时或复核失败"| FAIL
```

**为什么要拆成两步事务且去掉 `STARTING` 态？**

- **事务一先占 `epochs/{uuid}`**：在本地创建 `root/epoch_{uuid}/` 目录前，先在 etcd 原子占位：
  ```text
  E = epochs/{uuid}
  IF Version(E) == 0
  THEN Put(E, ip:port, lease)
  ELSE Get(E)
  ```
  新目录创建前即可查到在线身份，供后续 GC 巡检判活。
- **发布前准备**。占用代际后创建本代目录，先尝试绑定共享目录身份。
  发布 READY 前必须绑定共享 HTTP 端口，端口占用则取消启动。
  即使关闭指标，管理接口与健康检查仍需要该端口。
  共享目录身份无法确认时禁用在线修复，缺桶反馈保留索引，已退役桶的删盘任务退避。
- **桶池准备好后发布 READY**。预建池先备齐 `ready_buckets_per_lane × L` 个桶，
  为 `L` 条 Lane 各激活一个，再把共享池补回同一目标。
  默认 `L = 8`，每条 Lane 贡献 2 个待用名额，共 8 个活跃桶和 16 个预建桶。随后执行事务二。
  ```text
  S = servers/{ip:port}
  E = epochs/{uuid}
  IF Version(S) == 0 AND Lease(E) == lease AND Value(E) == ip:port
  THEN Put(S, {"server_epoch": uuid, "state": "READY"}, lease)
  ELSE Get(S), Get(E)
  ```
  两步事务结果未知时回查归属。冲突或无法确认时终止本次启动，
  不在本进程内循环换 UUID 或等待地址释放。默认启动总预算 60 秒。
  READY 发布后还有一次本地检查，期间请求仍可能收到业务拒绝。

**计划下线**。退出信号立即阻止新 Start、Get 和 Exist。主线程启动整体退出计时，
通知 GC 和目录对账线程停止，校验双键及租约，切换到 `DRAINING`。
[总退出预算](../../../src/server.cpp)为 `terminal_grace_ms + server_lease_ttl_ms`，
默认 45 秒，包括 DRAINING 注册、排空已接收的 Start、终态接收和后续收尾。
[ServerLifecycle::Drain](../../../src/server_lifecycle.cpp)在 Start 排空后重算剩余时间，
接收同代 EndV2、RevokeV2 的窗口为 `min(配置宽限期, 剩余预算)`，队列暂时为空也会继续等。
例如前序步骤耗时 20 秒时，默认最多再等 25 秒，无法留足 30 秒，正常排空将返回超时。
预算充足时才继续关队列、排空、复核归属、封桶、清理未交付文件、条件注销并撤租。
失租时按第 4.3 节自停。

| `servers/` 注册状态 | Client 选路行为 |
| --- | --- |
| `READY` | 加入候选数组，网络失败不改变归属 |
| `DRAINING` | 不再参与新选址和缺桶反馈，可定位的原进程仍接收在途终态 |
| 记录消失 | 移除成员并清理该 `(server_id, server_epoch)` 的连接 |

> [ServiceDiscovery](../../../client/include/moonindex/discovery.h) 仍能解析旧版 `STARTING`，该状态不参与路由。

### 2.3 Client 与 Server 成员同步

etcd 地址来自配置。Client 共享发现结果，Server 独立维护本进程的注册租约。

**Client 每 30 秒读取一次完整列表。**

1. 启动时同步读取 `/moonindex/{cluster}/servers/` 全部记录。同一进程内仅当集群、etcd 地址串、轮询周期和恢复间隔均相同时共享 Router 及轮询线程。Client 不创建 Watch。
2. 此后按单调时钟每 30 秒读取一次。上一轮未结束时跳过错过的周期，查询失败不加速轮询。业务 RPC 不触发查询。
3. 整批检查前缀、地址、UUID、状态、权重和版本。重复地址或 UUID、解析失败、版本倒退均保留上一次完整快照。
4. 完整读取成功时按 `(server_id, server_epoch)` 对比新旧成员，清理已下线或换代的旧连接；成功读到空列表时发布空快照，禁止继续沿用旧成员；读取失败或超时保留最近成功快照，下一轮重试。首次成功前或候选为空时，业务请求立即返回 `DFS_SERVICE_UNAVAILABLE`。

**Server 成员同步**。注册续租复核自身键。GC Leader 首次收报和决策前读取在线成员。
未知地址、同址换代可触发额外刷新，每秒最多一次。详见[淘汰方案](eviction.md)。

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

**慢节点写入保护。** 除共享网络状态外，每个 Client 还用
[WriteGate](../../../client/src/write_gate.cpp)单独管理每个目标的写入许可。
判断依据是地址、实际进程代际和本次许可的版本。拒写不改变 WRH 排名、其他目标或读准入。

1. Start、End 或 Revoke 断连、网络超时，或单次耗时达到
   `min(1000 ms, timeout_ms)` 时暂停该目标的新写。新写可通过最早的在途请求
   提前发现超龄，不必等它超时。DFS 等待与写盘耗时、缺桶反馈不参与判慢。
2. 仍有超龄请求时继续拦截。冷却 `retry_interval_ms`（默认 1 秒）后，
   新写按需触发一次 [Ping](../../../src/rpc_dispatcher.cpp)。触发检查的子批仍失败，
   不申请位置或写 DFS。Ping 独立于普通网络探测，失败或代际不符则再次冷却。
3. Ping 只验证原进程 READY 且能应答。成功后仅放行一个新的正常写子批，
   仍须遵守网络限流及[容量预留](write-path.md#461-写入容量预留)。
   没拿到位置时保留试写状态。终态能及时正常回包后才全面放行。
   若只有终态队列慢，试写子批可能已写盘，随后再次暂停。旧代或旧许可的回包不能解除限制。

### 3.2 可选窗口与加权 Rendezvous 哈希（WRH）

**引擎传参**。优先看[逐项路由入口](client-modes.md)。`route_keys`
与物理 key 一一对应，每项为窗口首或 `None`。部分入口也接受 `route_hints`，
两者不能同时传非空值。下面以区间形式给出同一规则。

[Python 辅助函数](../../../../python/mooncake/store/routing.py)
从 root 后第一项开始，每 128 项划一个窗口。原链位置从 0 开始，
位置 `i` 对应的窗口首位置为 `i - i % 128`。调用方传入本批实际选择的原链位置。
[BatchRouteHints](../../../../mooncake-store/include/batch_route_hints.h)
存放稀疏三元组 `(key, start_idx, end_idx)`。这里的 key 是窗口首，
下标指向**本次批次**，从 0 开始、左闭右开。窗口首可以在批次外。

```python
from mooncake.store.routing import build_route_hints

chain = [f"K{i}" for i in range(1, 132)]
positions = range(2, 131)  # K3 到 K131，共 129 项
hints = build_route_hints(chain, positions)
assert hints == [("K1", 0, 126), ("K129", 126, 129)]

chain[0] = None
assert build_route_hints(chain, positions) == [("K129", 126, 129)]
```

- 示例第二次调用中，K3 到 K128 各自按完整 key 选址，K129 到 K131 仍按 K129。
  两种参数均省略时整批按完整 key 选址。两种调用混用允许冷未命中。
- 区间须有序、非空、互不重叠且不越界，窗口首不能为空。
  同批重复对象的有效路由键须一致。旧二元组不接受。
- L3 过滤、写入子集、Session 和预取按保留项重建段表。
  Client 不根据子批首项猜测窗口，Server 只收到完整对象 key。
  同窗只保证在相同成员视图下选中同一目标，不保证文件偏移连续。

**选址**。[路由计划](../../../client/src/route_plan.cpp)按批次顺序处理各段和空隙。
候选集是本次快照的全部 READY 成员。非空请求无候选时返回
`DFS_SERVICE_UNAVAILABLE`。只有一个候选时直接选它。
多个候选按[排名规则](../../../client/src/route_rank.h)取最小元组。

```text
fields = (routing_namespace, route_key, canonical_server_id)
data = concat(uint32_le(byte_length(f)) + bytes(f) for f in fields)
h = XXH3_64bits_withSeed(data, byte_length(data), 0)
if all_weights_equal:
    rank = (h, canonical_server_id)
else:
    u = ((h >> 12) + 0.5) * 2**-52
    rank = (-log1p(-u) * (1.0 / weight), h, canonical_server_id)
```

等权时直接比较无符号 64 位哈希，发生碰撞再按地址字节序决定。
进程 UUID、节点总数和权重不参与哈希编码。同址换代且权重不变时归属不变。
选址完成后才检查网络限流，不移除候选，也不尝试第二名。

### 3.3 扁平合批与原下标还原

单次 `BatchPut`、`BatchGet` 或 `BatchIsExist` 在入口固定一份 `READY` 成员快照，避免同一批次中途因视图刷新产生分裂。

1. **同节点多窗口拍平**：所有路由至同一目标 Server 的完整 key（无论来自几个前缀窗口，还是包含缺首 key 退化的逐项 key）直接合并为**单次扁平 key 列表 RPC**，不携带窗口分段元数据；Client 本地记录每个子批条目到外层原始下标的映射。
2. **跨节点并发**。每个目标一个子批，按原下标回填。一个目标失败只影响该子批，
   返回具体错误，不改写为 `MISS` 或换节点重试。
3. **终态严格回原分配进程**。Client 保留每项的原地址、进程代际和分配代号。
   成功项通过 BatchPutEndV2 提交，失败或超期项通过 BatchPutRevokeV2 撤销。
   RpcChannel 把代号还原为桶号和字节偏移，两个独立的网络方法共享原终态队列。
   每个原进程的每个非空动作组只发一次，不改投同址新进程。

## 4. Server 端入站分发、实例间调用与租约自停

```mermaid
flowchart LR
    IN["RPC 入口按方法检查准入和租约"] --> QR["读队列 Get / Exist"]
    IN --> QWS["Start 共享有界队列"]
    QWS -->|"空闲线程领取整个子批"| LANES["每个线程绑定一条 Lane"]
    IN --> QWE["终态队列 EndV2 / RevokeV2 · 校验代际"]
    IN --> QINV["缺桶反馈队列 · 同代复核"]
    IN --> QGC["控制面队列 · 摘要上报与 GC 策略"]
    REG["注册与续租复核"] -->|"失租关停"| IN
```

### 4.1 入站请求分发

接收端直接处理本机请求，不转发给其他 Server。

1. Start、Get 和 Exist 要求本机 READY、租约有效、挂载健康。
   同代终态可在排空宽限期内继续受理，短暂挂载异常不改变既有分配的归属。
2. 读、写、终态和控制请求隔离。队列满时快速返回 `UNAVAILABLE_IN_CURRENT_STATUS`。
3. [生产入口](../../../src/server.cpp)已绑定 Start、共用终态处理、Get、Exist
   和缺桶复核。摘要和策略通过独立的控制面回调处理。

### 4.2 Server 间定向调用（GC）

常规 GC 的两种调用均按地址与进程 UUID 定向，目标在本机时直接走相同处理逻辑。
远端按地址建连，接收方核对目标代际。建连与调用默认共用 2 秒，不改投其他实例。

- **属主 → Leader**　每 5 秒发送 `ReportBucketSummary`，包含状态计数
  和等深直方图（默认每组 16 桶）。Leader 校验目标代际、任期、
  上报者身份和递增的 `report_seq`，每个在线进程只保留最新有效版本。
- **Leader → 属主**　每 30 秒计算统一策略，有回收目标时并行发送
  `ApplyEvictionPolicy`。各节点共享同一轮次和复合阈值，每份请求单独绑定
  `target_epoch` 与对应 `report_seq`。重复轮次不重复执行，拒绝旧代际、
  旧任期和缺失或过期的快照。失败时按后续报告重算。

一个决策周期内不追加明细查询。常规 GC 不传桶 ID，低频在线对账由各 Server 在本机完成，
Client 缺失反馈仍按 UUID 与桶号定向。详见[GC 详设](eviction.md) §4、§6。

### 4.3 注册租约监控与提前自停

续租复核与本地监控独立于业务请求，以下为默认配置。

| 配置 | 默认值 | 含义 |
| --- | --- | --- |
| `server_lease_ttl_ms` | 15 s | 计算本地截止点时取申请值与确认值中较小者 |
| `keepalive_interval_ms` | 5 s | 续租与归属复核间隔 |
| `lease_safety_margin_ms` | 3 s | 本地提前停服的安全余量 |
| `lease_watchdog_interval_ms` | 100 ms | 本地检查周期 |
| `server_exit_timeout_ms` | 2 s | 失效后允许进程收尾的最长时间 |

首次拿到租约及每次续租确认时，按本地单调时钟更新安全截止点：

```text
ttl = min(confirmed_ttl, requested_ttl)
deadline = request_sent_at + ttl - lease_safety_margin
```

- **单调先检后续**：只接受匹配当前注册尝试与当前 Lease ID 的有效确认，忽略乱序旧响应。**先检查原截止点，再处理续租确认**，迟到响应绝不能复活已过期的进程身份（例如第 0 秒发出的续租确认了 15 秒 TTL，未再获得新确认时，第 12 秒起立即停服）。
- **每轮复核双键归属**：注册成功后，续租线程每轮用一次只读事务复核 `epochs/{uuid}` 与 `servers/{ip:port}`（发布 `READY` 后）的归属及 Lease ID；仅当续租与归属复核同时成功才推进截止点。
- **失效即退**。超过安全截止点、确认失租或发现归属冲突时关闭准入，
  停止新分配和发布，非零退出。收尾超默认 2 秒强制终止。
  禁止以失效身份执行注销或重新注册。

默认 12 秒截止点约束本进程何时停服。[GC 目标](eviction.md)另设离线目录保护期。
这两个时间均不限制 Client 的 DFS 读写时长。

## 5. 成员变化与在途请求

| 事件 | 路由收敛与成员视图变化 | 新请求与在途请求处理 |
| --- | --- | --- |
| 单机崩溃 / 断网 | 网络错误后保留原路由，按需每秒最多试一个新请求。注册失租后，Client 在下一次成功轮询时移除该节点 | 只有读取到成员变化后，后续请求才会重新选址。若仅 Client 到 Server 的链路断开，etcd 仍列为 `READY`，相关请求持续返错 |
| 计划内滚动升级 | 节点发布 `DRAINING`，排空后主动撤租。Client 在读到状态或删除后切流 | 轮询前可能收到业务拒绝。正常情况下成员变更到切流需等待至多一个轮询周期加查询耗时。etcd 异常时可能更久 |
| 同地址重启 | 下一次成功读取新 UUID 后换用新连接和独立网络状态 | 同一地址仍参与相同打分。原终态不改投新进程 |
| 等权扩容（20 → 21 台） | 成功刷新后纳入新节点 | 均匀哈希时预期约 1/21 路由键迁移，可能冷未命中 |
| GC 切主 | Server 重新发现 Leader | Client 不参与选主 |
| etcd 长时间不可达 | Client 保留最近成功快照，Server 最多沿用原 12 秒安全截止点 | 到达 12 秒后 Server 停服退出，Client 侧 L4 失败由上层推理引擎回退重算，L3 独立运行 |

## 6. 规模估算与验证要点

按 [设计基线](baseline.md) 的 500 推理节点（4,000 个 Client 进程）、≤ 20 台 Server、3 节点 etcd 估算：

| 资源 | 估算条件 | 规模 |
| --- | --- | --- |
| Client 全量轮询 | 4,000 进程各每 30 秒读取一次 | 平均约 133 次 Range/s，每次返回 ≤ 20 条记录。集中启动时存在瞬时峰值 |
| Client → Server 长连接 | 按需建立，全连接最坏情况每对复用 1 条 | 全群上限 80,000 条（单台 Server 上限 4,000 条），建议分批预热 |
| Server 续租归属复核 | 20 台每 5 秒复核一次 | 约 4 次只读事务/s，etcd 常态零业务写 |
| Server 间 GC 请求 | 远端按次建连 | 发送策略默认最多并发 4 个目标 |

**核心验证矩阵：**

| 验证场景 | 验收要点 |
| --- | --- |
| 窗口与回退 | 验证第 3.2 节示例、无提示、缺段、乱序选择和过滤后下标 |
| WRH 确定性 | 等权走整数路径，异权按权重打分。同址换代不改变归属，网络失败不改候选 |
| 扁平合批与原下标还原 | 多窗口命中同一 Server 合并为单次扁平 RPC；跨多节点子批乱序返回时原下标 100% 还原；单子批失败不伪装为 `MISS` |
| 代际隔离与终态校验 | `BatchPutStart` 后重启同址新进程，验证旧代终态和 `BatchInvalidateDfsBuckets` 被新代际拒绝，而新 `BatchGet` 直接返回干净 `MISS` |
| 两步注册 | 延迟建桶期间已占用 UUID，未发布 READY。地址冲突启动失败，已有成员保持不变 |
| 成员变更与故障恢复 | 主动撤租后记录下一轮成功读取的切流时间。网络超时不改选址，故障期间每秒最多尝试一个新子批，迟到错误不影响恢复 |
| 12 秒自停与查询异常 | 阻断 Server 与 etcd 的网络，验证 12 秒自停。Client 查询失败保留快照，成功读到空列表立即清空候选 |
