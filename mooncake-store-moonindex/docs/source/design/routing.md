# MoonIndex 服务发现与请求路由

Mooncake Client 启动时从 etcd 获取 Server 列表，随后每 30 秒轮询一次。
业务请求只读本地成员快照和连接状态。
**`BatchPutStart`、`BatchPutEnd`、`BatchGetReplicaList` 和 `BatchExistKey` 各自整批随机选路。**
各实例独立管理桶池，共享对象正向索引、桶反向索引和桶状态。
分配空间和发布索引可以由不同实例完成。

本文细化[整体架构设计](architecture.md)中的第 2.2 节。
读写模块负责请求错误处理、重复 key 的事务冲突处理、占位与位置校验和
Lane 并发保护（Client 侧读写 RPC 均不换 Server 重试）。

## 1. 路由层架构与职责

![Mooncake Client 路由层、MoonIndex Server 集群及依赖](image/moonindex-routing.svg)

图 1　上方展示 Mooncake Client 内的路由层。虚线表示访问 etcd，
实线表示进程内调用、业务 RPC 和数据库访问。三条 RPC 连线表示可选目标，
每次请求只发给其中一台 Server。Server 端的注册、发现和连接管理见图 2。

### 1.1 路由模块的位置与职责

Discovery、Router、Connection 位于发起 RPC 的进程内。
Mooncake Client 用它们发起业务请求，MoonIndex Server 用它们发起
实例间调用。两端各自维护成员快照和连接，无需部署独立的路由服务。

| 模块 | Mooncake Client 内 | MoonIndex Server 内 |
| --- | --- | --- |
| Discovery（服务发现） | 每 30 秒全量拉取成员并发布快照 | 通过 Range + Watch 维护成员快照 |
| Router（选路） | 结合快照和本地连接状态，为每次 RPC 选一台 | 按指定成员身份查找目标地址 |
| Connection（RPC 连接） | 复用业务长连接，反馈可达性 | 按需建立和复用到其他 Server 的连接 |
| EtcdConnection（etcd 连接） | 为 Discovery 提供访问 etcd 的客户端 | 供注册、续租和 Discovery 共用 |

Discovery 在后台同步成员。Router 将选中的地址和代际交给 Connection。
Connection 将连接故障和恢复事件反馈给 Router，影响本进程后续选路。
连接故障不会直接改写 etcd 中的全局成员状态。

### 1.2 各类请求如何选择目标

| RPC | 如何选择目标 | Server 如何处理 |
| --- | --- | --- |
| `BatchPutStart` | 整批从候选列表中均匀随机选取 | 一条 Lane 为整批分配空间 |
| `BatchGetReplicaList` / `BatchExistKey` | 整批从候选列表中均匀随机选取 | Read Pool 批查共享索引 |
| `BatchPutEnd`（含 `REVOKE` 分支） | 汇总各项动作后整批独立随机选取 | Write Pool 校验信息并发布索引或条件删除 PENDING |
| Server 间 RPC | 调用方按目标身份（`server_id` + `epoch`）查本地成员表 | 按地址直连目标实例（如 GC Leader 分发 `ReclaimBucket`） |

`BatchPutEnd` 和查询共用随机选路逻辑。接收方在写线程池执行 `BatchPutEnd`，
无需转发给分配空间的 Server。

## 2. 服务注册与成员同步

### 2.1 地址与实例身份

`server_id` 是对外服务的 `IP:Port`，多网卡部署时只注册配置指定的地址。
`server_epoch`（下文简称 `epoch`）是进程启动时生成的
[UUID v4](https://www.rfc-editor.org/rfc/rfc9562.html#section-5.4)。
地址可以复用，同地址重启必须生成新 UUID。**一个进程只允许成功注册一次。**

以下路径相对于 `/moonindex/{cluster}/`。示例用 U 代表完整 UUID，
实际写入使用小写、带连字符的 36 字符文本。

| etcd 键 | 值示例 | 用途 |
| --- | --- | --- |
| `servers/10.0.0.2:50051` | `{"server_epoch":"U","state":"READY"}` | 按地址发现成员 |
| `epochs/U` | `10.0.0.2:50051` | 在线 UUID 查重、GC 判断桶归属 |
| `gc_leader` | 选主组件维护 | GC 选举使用独立租约 |

前两条记录绑定**同一个注册 Lease**。注册值不包含负载、桶数或容量。
Client 只读 `servers/`，Server 订阅该目录。GC Leader 扫完桶状态后
单独线性一致读取 `epochs/`（见[淘汰设计](eviction.md) §5.1）。

### 2.2 原子注册与计划下线

```mermaid
flowchart TD
    START["新进程生成 UUID v4，申请并续租 Lease"] --> TX{"原子注册地址与 UUID"}
    TX -->|"地址已占用"| WAIT["退避等待"]
    WAIT --> TX
    TX -->|"仅 UUID 冲突"| NEW["重新生成候选 UUID"]
    NEW --> TX
    TX -->|"成功"| INIT["STARTING · 初始化 RPC、数据库和桶池"]
    TX -->|"结果未知"| QUERY{"两键都属于本次租约？"}
    QUERY -->|"确认"| INIT
    QUERY -->|"无法确认"| STOP
    INIT --> POOL["各 Lane 激活一个桶，备足共享预建桶"]
    POOL -->|"失租或同名文件冲突"| STOP
    POOL --> READY["READY · 接收请求"]
    READY -->|"计划下线"| DRAIN["DRAINING · 排空并封桶"]
    DRAIN --> OK["校验归属，注销双键并退出"]
    INIT -->|"失租或同名文件冲突"| STOP
    READY -->|"失租或同名文件冲突"| STOP
    DRAIN -->|"失租"| STOP
    STOP["停服退出，原进程不再注册"] --> NEXT["外部管理器退避拉起新进程"]
    classDef normal fill:#ddf6ec,stroke:#60b597
    classDef stopped fill:#fff3ce,stroke:#e4ac37
    class READY,OK normal
    class STOP,NEXT stopped
```

图中失租包括确认注册失效和超过本地安全截止点。短时断连的处理见 §4.4。

`MembershipManager` 启动时生成 UUID，申请注册 Lease 并开始续租。
通过一个 [etcd 事务](https://etcd.io/docs/v3.6/learning/api/#transaction)
同时检查两个键，避免并发启动时发生先查后写的竞争。

```text
S = servers/{ip:port}
E = epochs/{uuid}
IF Version(S) == 0 AND Version(E) == 0
THEN
    Put(S, {server_epoch: uuid, state: STARTING}, lease)
    Put(E, ip:port, lease)
ELSE
    Get(S), Get(E)
```

| 结果 | 动作 |
| --- | --- |
| 地址已占用 | 保持未注册，带抖动退避重试，绝不覆盖旧记录 |
| 地址空闲、UUID 被占用 | 生成新 UUID，重新执行整个事务 |
| 两键创建成功 | 进入 STARTING，初始化连接和桶池，每条 Lane 激活一个桶并备足共享预建桶后发布 READY |
| 结果未知 | 线性一致回查两键及 Lease ID。仅两键均属本次尝试才继续。无法确认则停止启动并退出，交由新进程重试 |

更新 `READY` 或 `DRAINING` 时，在同一事务内校验两键映射、预期状态和
注册 Lease ID，仅更新地址记录并保留租约。在线查重不覆盖已离线的历史 UUID。
若排他建桶遇到同名文件，保留原文件，停止使用本代际并退出，详见
[写入路径](write-path.md) §6.2。

计划下线时，先关闭入口并发布 `DRAINING`，释放 GC 领导权，保持续租。
排空已接收请求，封存激活桶并清理本机未激活的预建文件。最后用相同的
归属条件原子删除两键并撤销本次租约。若中途失租，立即转入 §4.4 的退出流程。
其他实例可以提交原有的有效预留。

| 注册状态 | 四类读写 RPC 的选路行为 |
| --- | --- |
| STARTING | 保存成员信息，暂不选用 |
| READY | 本地未排除时加入候选数组 |
| DRAINING | 移出候选数组，已接收的请求继续执行 |
| 注册记录消失 | 移除成员并清理该代际的连接 |

### 2.3 Client 和 Server 如何同步成员

每个进程配置 3 个 etcd 地址，由 `EtcdConnection` 负责连接复用和重连。
同一进程内的请求共享一份成员快照。Client 和 Server 分别按以下方式更新。

**Client 每 30 秒轮询一次。** 部署时，基础服务全部就绪才启动 Server，
Server 就绪后才启动 Client。GC 选举不阻塞读写。

1. 启动时立即向 etcd 发起一次前缀 Range，读取本集群全部注册记录。
   每个进程只维护一个后台轮询任务，不建立 Watch。
2. 各进程在首个 30 秒窗口内随机错开定时任务的起点，之后固定每 30 秒
   查询一次。每轮只发起一次逻辑 Range，无需向 3 个节点分别查询。
   上一轮尚未结束时跳过本次触发，避免并发刷新。
3. 完整读取成功后，按 `(server_id, epoch)` 比较新旧成员，清理已下线
   或代际变化的旧连接，原子替换快照。同代际保留本地连接状态。
   成功读到空列表时发布空快照，禁止继续使用旧成员。
4. 查询失败或超时则保留最近一次成功的快照，下一轮再查。首次成功前
   或没有候选实例时，业务请求立即返回 `DFS_SERVICE_UNAVAILABLE`。
   RPC 失败只触发本地连接状态更新，不额外查询 etcd。

**Server 通过 Range + Watch 同步。**

1. 启动时全量读取注册前缀，记录响应版本 R，从 R + 1 开始 Watch。
   每进程只订阅一个 `servers/` 前缀，按序应用新增、更新和删除事件。
2. 同一响应内的事件可共享版本号，应用完整响应后再推进同步进度。
   Watch 中断时保留最近的成员快照，后台带随机抖动退避重连。
   若历史已压缩或无法确认事件连续，重新全量读取并订阅，
   忽略旧订阅的迟到回调。本机准入仍按第 4.4 节处理。

**成员快照版本和进程身份分开保存。** Range 响应版本用于衔接 Watch，
连接按 `(server_id, server_epoch)` 隔离，UUID 从 `servers/` 的值读取。
状态变化保留 UUID，同地址重启更换 UUID。忽略旧连接的迟到回调。

实现时复用 `mooncake-common/etcd/etcd_wrapper.go` 的多键条件写入能力。
适配层还需支持回查冲突记录、比较租约、条件删除两键，并向
`MembershipManager` 传递续租请求发出时间、Lease ID 和响应 TTL。

## 3. Client 端路由

### 3.1 候选列表与连接

Discovery（`ServiceDiscovery`）保存成员地址、代际和注册状态。
Connection（`ConnectionManager`）按 `(server_id, epoch)` 管理连接。
Router（`ServerRouter`）在成员或连接状态变化时重建只读候选数组。

- **候选数组。** 只包含 READY 且本地未判定为不可用的实例。
  统一地址表示后按 `server_id` 字节序升序排列，IPv6 地址使用方括号。
  相同成员和连接状态产生相同顺序，不依赖 Range 返回记录的顺序。
- **连接管理。** 每个 Client 保存全部成员，按需异步建连并复用。
  可分批预热，避免 4,000 个进程启动时同时连接所有 Server。
  RPC 不可达时临时移出本地候选，后台探测恢复后再加入。
  同地址出现新代际时，隔离旧连接和连接状态。

每次选路只读一次快照，数组长度和下标访问使用同一版本。
Client 在发起业务 RPC 时读取当前候选列表，包括异步任务发出的 `BatchPutEnd`。
候选数为零时立即返回 `DFS_SERVICE_UNAVAILABLE`（无可用 Server），避免越界或同步等待 etcd。

### 3.2 读写请求统一随机选路

`BatchPutStart`、`BatchGetReplicaList`、`BatchExistKey` 和 `BatchPutEnd` 共用同一套均匀随机选路逻辑：每次 RPC 从
当前候选数组中等概率选择一个下标，整批发给对应实例。首版不查询 Server
负载，不给实例设置权重。读线程池批查共享索引。写线程池处理 `BatchPutStart` 和 `BatchPutEnd`，两次请求可以由不同实例接收。

### 3.3 `BatchPut` 与 `BatchPutStart`

Mooncake Client 发起 BatchPut 时**无需生成或传递 `batch_id`**，直接按
随机选路为整批选择目标实例。

```text
candidates = snapshot.candidates
n = size(candidates)
if n == 0:
    return DFS_SERVICE_UNAVAILABLE

target = candidates[uniform_random(0, n - 1)]
```

Client 不按 key 选路或拆批，由目标 Server 内的一条 Allocation Lane
统一分配连续空间，保持批量 I/O 局部性。随机选路有助于均衡批次数，单批大小
差异仍可能导致字节数和 IOPS 不均。

不同 Client 并发写入相同 key 时，请求可能到达不同 Server。重复 key 的互斥
由共享数据库事务保证（见 [数据库表与事务设计](index-store.md)）。

### 3.4 `BatchPutEnd` 如何跨实例发布（含 `REVOKE` 分支）

1. 整个 BatchPut 只向一个实例发起一次 `BatchPutStart`。接收 Server 的 IndexStore
   按事务预算与桶边界串行处理，各笔事务同时写入正向占位和反向成员。
   一次返回分配结果，每个对象的 `file_path` 只传创建者 UUID，
   `shard_idx` 传本地桶号。Client 无需感知事务边界。
2. Client 只为已分配项汇总写盘结果，整批重新随机选路一次，发送一个
   `BatchPutEnd`。每项携带原位置及 `END` 或 `REVOKE` 动作。
   即使对象分布在不同桶中，也不分桶发送。没有获得任何分配则无需提交。
3. 接收 Server 串行分事务，只核对正向记录的 PENDING 状态以及原位置
   （创建代际、桶号、偏移）。不查桶状态、长度或时间。满 30 秒仅允许
   新 `BatchPutStart` 覆盖。原占位仍匹配即可提交，不匹配的项跳过并按成功处理。
   Client 不重试。提交不改变桶的分配权。

`server_epoch` 区分同一地址的注册代际。原桶的创建代际与处理 `BatchPutEnd`
的实例代际可以不同。跨实例校验和迟到提交规则见
[数据库表与事务设计](index-store.md)。

## 4. Server 端路由

![MoonIndex Server 入站分发、注册和实例间调用](image/moonindex-server-routing.svg)

图 2　同一台 Server 有两种角色。接收业务 RPC 时，它在本机选择处理队列。
发起实例间 RPC 时，它通过本地路由层解析指定目标。成员管理在后台运行，
RPC I/O 线程无需等待 etcd 查询、连接建立或数据库事务。

### 4.1 Server 如何连接 etcd

每台 Server 同时注册自身并发现其他实例。两类连接分别管理。

| 连接模块 | 目标 | 使用者与职责 |
| --- | --- | --- |
| `EtcdConnection` | 配置中的 3 个 etcd 地址 | 供成员管理、服务发现访问 etcd |
| `ConnectionManager` | 成员快照中的 Server 地址 | 按目标实例管理出站 RPC 长连接 |

- **注册自身。** MembershipManager 通过 EtcdConnection 申请并续租
  Lease、写入注册状态和注销本机记录。续租结果决定本机是否继续准入。
- **发现其他实例。** Discovery 通过同一接入模块全量获取及持续订阅
  成员信息，更新本地快照，供 Router 查询。Watch 恢复由 Discovery
  负责，底层连接恢复后仍需确认事件版本连续。
- **连接目标。** Router 查到目标后，ConnectionManager 直接连接
  目标 Server 的业务端口。etcd 不转发业务请求。某台 Server 的 RPC
  连接失败时，仅更新本地连接状态，保留 etcd 订阅和本机续租。

etcd 客户端由进程持有。路由层复用其接入能力，不为每台对端 Server
或每次业务请求创建新的 etcd 客户端。续租可以使用独立的长连接，
不要求与 Watch 共用同一条 TCP 连接。

### 4.2 入站请求如何分发

`RpcDispatcher` 位于每台 Server 的 RPC 入口，执行轻量校验和队列分发。
Client 已经选好目标 Server，接收方不将业务请求转发给其他 Server。

1. **检查准入。** 读取本机服务状态。只有注册租约有效的 READY 实例接收新的业务 RPC。
   即使 Client 的成员快照尚未更新，正在排空的实例也会拒绝新请求。
2. **按方法分发。** `BatchGetReplicaList` 和 `BatchExistKey` 进入 Read Pool。`BatchPutStart` 和 `BatchPutEnd`
   进入 Write Pool。只有 `BatchPutStart` 需要选择本机分配通道，`BatchPutEnd` 由写线程
   校验提交信息并执行发布事务。
3. **有界排队。** 队列已满时，入口立即向调用方返回繁忙状态，
   不在 RPC I/O 线程等待空位。读写队列分别限制容量。
4. **原连接应答。** 工作线程完成查询或事务后，将结果交回 RPC 层，
   通过本次请求的连接返回。错误处理策略在读写模块中定义（Client 侧读写 RPC 均不换 Server 重试）。

### 4.3 Server 之间如何定向调用

当管理操作需要指定另一台 Server 时，调用方用目标 `server_id`
发起定向调用。若操作只对某次启动有效，调用方同时指定目标 `epoch`。

1. Discovery 在后台同步本集群的所有注册记录。MembershipManager
   和出站 Router 共享这份进程内快照，避免重复订阅。
2. Router 按 `server_id` 查找目标，检查注册状态、本地可达性和指定的
   目标代际。若目标是本实例，按相同的准入条件调用本地处理逻辑。
3. 对远端目标，Connection 按地址和代际复用连接，首次访问时异步建连。
   同地址出现新代际时，清理旧连接，忽略旧代际的迟到连接事件。
4. 若请求指定了代际，接收端执行前再次核对目标身份。
   目标缺失、不可用或代际不匹配时，向调用方返回原因，禁止随机改投。

首版四类读写 RPC 均由 Client 直接调用目标实例。
各 Server 仅聚合 Get 命中的桶热度，定期写回数据库。GC Leader 扫描桶状态
并将 `CLEANING` 桶立即通过上述定向调用（`ReclaimBucket`）分发给
集群内所有可用 `READY` Server 并行回收（仅由 GC Leader 按需向各 Worker
发起出站连接，普通读写无需建立 Server 间常驻全连接）。

### 4.4 租约监控与失效退出

`MembershipManager` 内的 `LeaseWatchdog` 独立于业务线程监控注册 Lease。
下表是建议默认值，GC 选主租约另行维护。仅失去 GC 领导权时，停止调度，
注册仍有效的实例可以继续处理普通请求。

| 配置 | 默认值 | 含义 |
| --- | --- | --- |
| `server_lease_ttl` | 15 s | 申请的注册 TTL，以 etcd 实际确认值为准 |
| `keepalive_interval` | 5 s | 续租间隔 |
| `lease_safety_margin` | 3 s | 本地提前停服的安全余量 |
| `lease_watchdog_interval` | 100 ms | 本地检查周期 |
| `server_exit_timeout` | 2 s | 失效后允许进程收尾的最长时间 |

首次获得租约时按本地单调时钟计算安全截止点，续租时按相同公式计算候选值。

```text
deadline = request_sent_at + confirmed_ttl - lease_safety_margin
```

只接受当前注册尝试、当前 Lease ID 的有效确认。按请求发出时间匹配响应，
忽略乱序旧确认。无法匹配时不延长有效期。**先检查原截止点，后处理续租**，
迟到响应不得恢复已过期的身份。例如最后一次确认对应的请求在第 0 秒发出，
返回 TTL 为 15 秒，未再确认时第 12 秒起拒绝服务。入口和工作线程自己检查
截止点，无需等下一次定时检查。续租间隔应小于本地有效期，
检查周期与退出预算之和应小于安全余量。

注册成功后，续租线程每轮通过一次只读事务复核本机两键映射和 Lease ID。
确认归属异常立即退出，复核超时沿用原截止点。只有续租与归属复核均成功
才延长本地有效期。Watch 发现本机地址被删除或替换时立即关闭准入。
计划注销后停止监控，忽略注销产生的删除通知。

| 事件 | 处理 |
| --- | --- |
| Watch 中断，注册租约仍有效 | 后台重建订阅。定向调用仍核对 UUID，GC 不能用旧快照判孤儿 |
| 单个 etcd 节点断连或暂时收不到续租确认 | 切换端点并尝试恢复，最多沿用原安全截止点 |
| 到达安全截止点、确认租约失效、发现已注册的任一键丢失或归属改变 | 立即关闭准入，停止分配和后台任务，退出进程 |
| 进程长时间暂停后恢复 | 先检查本地截止点。超期走同一退出流程，拒绝迟到续租 |

失效时原子关闭本机准入，停止续租、Lane 分配、建桶与激活，停止 GC
调度、回收和对账，不再发放位置。已发往数据库的事务可能完成，已发出的
DFS I/O 无法撤销。未能返回的位置按占位超时处理，已发放的有效预留仍可
由其他实例提交。不得用失效身份执行计划下线时的封桶、删文件或注销操作。

进程以非零状态退出，收尾超过 2 秒则强制终止。由 systemd 或 Kubernetes
退避拉起新进程。新进程生成新 UUID，若旧地址仍被占用则等待。原进程禁止重新注册。
进程整体暂停期间内部监控也会暂停，因此 2 秒是进程可调度时的收尾预算。
若 etcd 持续不可用，所有 Server 都可能退出。Client 不等待 etcd 恢复，
L4 访问失败时由上层回退重算，L3 独立运行。

## 5. 成员变化与在途请求

成员变更写入 etcd 后，正常情况下 Client 在下一轮查询成功时看到新状态，
等待时间最多约为 30 秒加查询耗时。假设刚续租即宕机，剩余租期约 15 秒，
若注册删除前 Client 刚轮询过，发现删除可能共需约 45 秒，另计清理和查询耗时。
轮询失败会延长窗口。仅业务连接故障而注册仍在续租时，依赖本地判定。
连接异常或收到 `UNAVAILABLE_IN_CURRENT_STATUS` 时，Client 立即在本地临时排除该实例
（供后续请求规避），无需等下一轮；当前读写 RPC 均直接失败返回，不换 Server 重试。

| 事件 | Client 路由表变化 | 已取得预留的批次 |
| --- | --- | --- |
| 扩容 | 轮询到 READY 后参与选路 | 新实例也可以接收 `BatchPutEnd` |
| 计划缩容 | 发现 DRAINING 或收到拒绝后排除该实例 | 提交时从剩余候选实例中随机选择 |
| 本地连接故障 | 本地临时规避该实例 | 有效预留仍可向其他候选实例提交 |
| Lease 过期 | 下次成功轮询发现记录消失后移除旧成员 | 成员删除本身不撤销有效预留 |
| 同地址重启 | 轮询发现新代际后隔离旧连接，仅选用 READY 实例 | 新实例可接收 `BatchPutEnd` |

若候选含 20 台且仅 1 台已宕机，摘除前单次随机选中该实例的概率为 5%。
RPC 无响应时等到调用超时，具体值待定。已取得位置的 Client 直读写 DFS，
不依赖分配实例在线。`BatchPutEnd` 应答丢失时可能已有部分事务成功，不补发 `REVOKE`。

失去注册资格的实例停止新增分配。已发出的 RPC 不随成员表变化自动重发。
若分配者在 `BatchPutStart` 成功后退出，只要预留仍有效，其他实例就可完成发布。
若没有候选，路由层向调用方报告不可用，后续处理由读写模块决定。

**Server 之间不接管旧桶。** 各实例使用自己的桶池处理新增分配。
重启实例新建桶池，放弃旧激活桶剩余空间。旧桶已发布的对象仍可查询。
旧桶封存后停止追加。即使桶已进入 CLEANING，`BatchPutEnd` 也只核对正向占位。
GC 清空索引后，迟到提交不能重建记录。
扩缩容无需迁移历史 key 或桶文件。

## 6. 规模与验证

按[设计基线](baseline.md)中的 500 个推理节点、每节点 8 个独立
Client 进程估算。集群最多 20 个 Server，etcd 为 3 节点，
索引数据库为 3～6 节点。
百亿级 key 存放在索引库中，路由表只随 Server 数量增长。

| 资源 | 估算条件 | 规模 |
| --- | --- | --- |
| Client 成员轮询 | 4,000 个进程，每 30 秒各查一次 | 稳态平均约 133 次 Range/秒 |
| Client 到 etcd 的连接 | 假设每进程对每个地址各保持一条连接 | 约 12,000 条 |
| Client 到 Server 的连接 | 全连接且每对复用一条 | 80,000 条 |
| 注册归属复核 | 每个 Server 每 5 秒复核两键 | 20 台合计约 4 次只读事务/秒 |
| GC 在线 UUID 查询 | Leader 每 30 秒扫描后读一次 | 约 0.033 次/秒，另计对账复核 |
| 单台 Server 的 Client 连接 | 每个 Client 各一条 | 4,000 条 |
| Server 成员订阅 | 每进程一个前缀 Watch | 最多 20 个 |
| Server 间连接 | 20 台全部按方向建连 | 380 条 |

平均轮询量按整个 etcd 集群估算，不含首次拉取和底层重试。每次最多返回
20 条注册记录。集中启动仍可能同时发起 4,000 次首次查询，需单独测量峰值。
连接数取决于客户端实现和连接复用方式，表中未计入续租、选举等额外连接。
稳态选路只读本地内存，不增加索引数据库或 DFS 的 IOPS。
以下项目需要在读、写和混合负载下验证，尚无实测结论。

| 验证场景 | 检查项 |
| --- | --- |
| 4,000 个进程集中启动或重连 | 建连峰值、文件描述符、etcd 负载、同步耗时 |
| `BatchPutStart` 与 `BatchPutEnd` 分别命中两台实例 | 无需转发，发布后任一实例均可查到 |
| `BatchPutStart` 成功后分配者下线 | 其他实例可发布有效预留，不能继续分配旧桶 |
| 本机进入 DRAINING，Client 仍持旧快照 | 入口拒绝新 RPC，已接收请求继续执行 |
| 指定实例重启后收到旧代际的定向调用 | 拒绝执行，不转发到其他实例 |
| 写队列饱和 | 写请求返回繁忙，RPC I/O 线程仍能分发读请求 |
| 下线、重启、旧连接延迟返回 | 旧连接事件不改变新代际的连接状态 |
| Client 轮询超时或返回空表 | 超时保留旧快照，成功空表清空候选，返回 `DFS_SERVICE_UNAVAILABLE` |
| 两次轮询间同地址重启 | 按 UUID 隔离连接，旧注销、续租回调不能影响新进程 |
| 并发注册相同地址或 UUID | 只有一组双键成功，地址冲突等待，UUID 冲突换号，结果未知先回查 |
| Watch 延迟、短暂断连与长期失联 | 短暂抖动可恢复，安全截止点后停服并退出，恢复进程使用新 UUID |
| Client 周期轮询 | 核对 30 秒间隔和每秒请求峰值，确认业务失败不追加查询 |
| Server Watch 中断、历史压缩 | 全量恢复后成员一致，续租和准入独立判断 |
| 大小批次混合 | 按实例统计批次数、字节数、带宽、IOPS 及延迟 |
| 正常运行时持续收发 RPC | 读 RPC 平均延迟 ≤ 20 ms，写 RPC 平均延迟 ≤ 100 ms |
| 扩缩容期间持续收发 RPC | 记录成员收敛时间和读写延迟变化 |
| 切主、Server 故障及恢复 | 单独统计延迟和超时率，允许延迟适当放宽 |

分开测量本地选路、连接等待、元数据 RPC 和 Client 异步文件 I/O。
正常运行时按[设计基线](baseline.md)检查平均延迟上限，并重点评审
各方法的 P99 和 P99.9。切主和故障恢复窗口分别报告，附样本量与超时率。
