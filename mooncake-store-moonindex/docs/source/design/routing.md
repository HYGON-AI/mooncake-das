# MoonIndex 服务发现与请求路由

Mooncake Client 启动时从 etcd 获取 Server 列表，随后每 30 秒轮询一次。
业务请求只读取本地成员快照和连接健康状态。
**Begin、Get、Exist 和 Commit 均各自随机选择一台健康 Server。**
各实例独立管理桶池，共享对象正向索引、桶反向索引和桶状态。
分配空间和发布索引可以由不同实例完成。

本文细化[整体架构设计](architecture.md)中的第 2.2 节。
读写模块负责请求错误处理、重复 key 的事务冲突处理、预留有效性校验和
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
| Router（选路） | 结合快照和本地健康状态，为每次 RPC 选一台 | 按指定成员身份查找目标地址 |
| Connection（RPC 连接） | 复用业务长连接，反馈可达性 | 按需建立和复用到其他 Server 的连接 |
| EtcdConnection（etcd 连接） | 为 Discovery 提供访问 etcd 的客户端 | 供注册、续租和 Discovery 共用 |

Discovery 在后台同步成员。Router 将选中的地址和代际交给 Connection。
Connection 将连接故障和恢复事件反馈给 Router，影响本进程后续选路。
连接故障不会直接改写 etcd 中的全局成员状态。

### 1.2 各类请求如何选择目标

| RPC | 如何选择目标 | Server 如何处理 |
| --- | --- | --- |
| Begin | 从当前健康候选中均匀随机选一台 | 一条 Lane 为整批分配空间 |
| Get / Exist | 从当前健康候选中均匀随机选一台 | Read Pool 批查共享索引 |
| Commit（含 ABORT 分支） | 提交/撤销时独立随机选一台健康实例 | Write Pool 校验信息并发布索引或条件删除 PENDING |
| Server 间 RPC | 调用方按目标身份（`server_id` + `epoch`）查本地成员表 | 按地址直连目标实例（如 GC Leader 分发 `ReclaimBucket`） |

Commit 和查询共用随机选路逻辑。Commit 仍是写请求，由写线程池执行，
无需转发给分配空间的 Server。

## 2. 服务注册与成员同步

### 2.1 地址与实例身份

`server_id` 使用对外提供 RPC 的固定 `IP:Port`。一个 Server 只注册一个
地址，多网卡部署时由配置指定可达地址。同一地址重启后 ID 保持不变。
用注册键的创建版本 `CreateRevision` 作为本次注册的 `epoch`。
同一 etcd 集群内，删除再创建该键会产生新代际。

| 信息 | 示例 | 用途 |
| --- | --- | --- |
| 注册键 | `/moonindex/prod/servers/10.0.0.2:50051` | 集群与地址 |
| 注册值 | `{"state":"READY"}` | 控制新请求准入 |
| 创建版本 | `105` | 区分同一地址的不同实例 |

`prod` 是示例集群名。成员发现只读取本集群的 `servers/` 前缀。
GC 选举使用独立目录。注册值不包含负载、容量、桶数或周期性时间戳。
Server 通过 Lease 续租维持注册，Client 只读成员目录。

### 2.2 Server 注册和下线

每台 Server 的 `MembershipManager` 管理本机注册状态和 Lease，
并通过 Discovery 订阅其他成员。它把本机是否允许接收请求的状态提供给
RPC 入口。Client 只查询成员，不注册自身。

1. Server 申请 Lease 并启动续租。以注册键不存在为条件，原子创建
   绑定 Lease 的 `STARTING` 记录。同地址已注册时等待，禁止直接覆盖。
2. 记录本次注册的 `epoch`，完成 RPC、索引后端和新桶池的初始化。
   在具备服务能力后，将记录改为 `READY`。
3. 计划下线时，本机先停止接收新的业务 RPC，再发布 `DRAINING`。
   保持续租，处理完已接收的 RPC 后注销并关闭连接。
   Client 可在异步文件写入完成后，向其他健康实例提交有效预留。

状态更新和主动注销均须比较原注册键的创建版本，更新时保留原 Lease。
这样旧进程的延迟注销不会删除同地址新进程的记录。

| 注册状态 | Get / Exist / Begin / Commit 的选路行为 |
| --- | --- |
| STARTING | 保存成员信息，暂不选用 |
| READY | 本地健康时加入候选数组 |
| DRAINING | 移出候选数组，已接收的请求继续执行 |
| 注册记录消失 | 移除成员并清理该代际的连接 |

### 2.3 Client 和 Server 如何同步成员

每个进程配置 3 个 etcd 地址，由 `EtcdConnection` 负责连接复用和重连。
同一进程内的请求共享一份成员快照。Client 和 Server 分别按以下方式更新。

**Client 每 30 秒轮询一次。**

1. 启动时立即向 etcd 发起一次前缀 Range，读取本集群全部注册记录。
   每个进程只维护一个后台轮询任务，不建立 Watch。
2. 各进程在首个 30 秒窗口内随机错开定时任务的起点，之后固定每 30 秒
   查询一次。每轮只发起一次逻辑 Range，无需向 3 个节点分别查询。
   上一轮尚未结束时跳过本次触发，避免并发刷新。
3. 完整读取成功后，按 `(server_id, epoch)` 比较新旧成员，清理已下线
   或代际变化的旧连接，原子替换快照。同代际保留本地健康状态。
   成功读到空列表时发布空快照，禁止继续使用旧成员。
4. 查询失败或超时则保留最近一次成功的快照，下一轮再查。首次成功前
   或没有健康候选时，业务请求立即返回 `DFS_SERVICE_UNAVAILABLE`。
   RPC 失败只触发本地健康处理，不额外查询 etcd。

**Server 通过 Range + Watch 同步。**

1. 启动时全量读取注册前缀，记录响应版本 R，从 R + 1 开始 Watch。
   每进程只维护一个前缀订阅，按序应用新增、更新和删除事件。
2. 同一响应内的事件可共享版本号，应用完整响应后再推进同步进度。
   Watch 中断时保留最近的成员快照，后台带随机抖动退避重连。
   若历史已压缩或无法确认事件连续，重新全量读取并订阅，
   忽略旧订阅的迟到回调。本机准入仍按第 4.4 节处理。

**成员版本与实例代际分别保存。** Range 的响应版本代表整个快照，
每条记录的 `CreateRevision` 标识对应实例。状态从 READY 变为 DRAINING 时，
快照会更新，实例代际保持不变。即使两次轮询之间同地址完成注销和重建，
Client 也能按创建版本识别新实例。

实现时需补齐 `mooncake-common/etcd/etcd_wrapper.go` 的字段传递。
两端的 Range 结果都需要返回每条记录的 `CreateRevision`。
Server 的 Watch 回调也须为 PUT 事件提供该字段。

## 3. Client 端路由

### 3.1 候选列表与连接

Discovery（`ServiceDiscovery`）保存成员地址、代际和注册状态。
Connection（`ConnectionManager`）按 `(server_id, epoch)` 管理连接。
Router（`ServerRouter`）在成员或健康状态变化时重建只读候选数组。

- **候选数组。** 只包含 READY 且本地未判定为不可用的实例。
  统一地址表示后按 `server_id` 字节序升序排列，IPv6 地址使用方括号。
  相同成员和健康视图产生相同顺序，不依赖 Range 返回记录的顺序。
- **连接管理。** 每个 Client 保存全部成员，按需异步建连并复用。
  可分批预热，避免 4,000 个进程启动时同时连接所有 Server。
  RPC 不可达时临时移出本地候选，后台探测恢复后再加入。
  同地址出现新代际时，隔离旧连接和健康状态。

每次选路只读一次快照，数组长度和下标访问使用同一版本。
Client 在发起业务 RPC 时读取当前候选列表，包括异步任务发出的 Commit。
候选数为零时立即返回 `DFS_SERVICE_UNAVAILABLE`（无可用 Server），避免越界或同步等待 etcd。

### 3.2 读写请求统一随机选路

`Begin`、`Get`、`Exist` 和 `Commit` 共用同一套均匀随机选路逻辑：每次 RPC 从
当前健康候选数组中等概率选择一个下标，整批发给对应实例。首版不查询 Server
负载，不给实例设置权重。Get 和 Exist 由读线程池批查共享索引；Begin 与
Commit 由写线程池处理，Commit 的接收实例可以与 Begin 相同，也可以不同。

### 3.3 Batch Put 与 Begin

Mooncake Client 发起 Batch Put 时**无需生成或传递 `batch_id`**，直接按
随机选路为整批选择一台健康 Server：

```text
candidates = snapshot.healthy_servers
n = size(candidates)
if n == 0:
    return DFS_SERVICE_UNAVAILABLE

target = candidates[uniform_random(0, n - 1)]
```

同一批内的 key 不参与选路，也不拆批，由目标 Server 内的一条 Allocation Lane
统一分配连续空间，保持批量 I/O 局部性。随机选路有助于均衡批次数，单批大小
差异仍可能导致字节数和 IOPS 不均。

不同 Client 并发写入相同 key 时，请求可能到达不同 Server。重复 key 的互斥
由共享数据库事务保证（见 [数据库表与事务设计](index-store.md)）。

### 3.4 Commit 如何跨实例发布（含 ABORT 分支）

1. Begin 的接收方在同一事务中写入 `PENDING`（记录 `put_start_time_ms`）和
   逐 key 空值桶反向成员。Client 将位置、长度和开始时间交给后台任务。副本的
   `file_path` 只传创建桶的 `server_epoch`（十进制字符串），`shard_idx` 传
   本地桶号。
2. 文件写入完成并满足跨客户端可见性要求后，Client 从健康候选中随机选一台
   Server，发送 `CommitBatchPut(COMMIT)` 分别提交原 `server_epoch`、`bucket_id`、
   偏移、长度和校验值（无需读取 `BucketMember`）；
   若本地暂存或写盘失败，可异步随机选一台健康 Server 发送 `CommitBatchPut(ABORT)`
   按 `(server_epoch, bucket_id, offset)` 条件删除对应的 `PENDING` 记录
   （数据库无 `ABORTED` 状态）。
3. 接收方核对桶状态和未过期（30 秒内）的正向占位，匹配后发布 `COMMITTED`。
   处理 Commit/ABORT 不改变桶的分配权，也无需访问原分配者的内存。

`server_epoch` 区分同一地址的注册代际。原桶的创建代际与处理 Commit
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
  连接失败时，仅更新本地健康状态，保留 etcd 订阅和本机续租。

etcd 客户端由进程持有。路由层复用其接入能力，不为每台对端 Server
或每次业务请求创建新的 etcd 客户端。续租可以使用独立的长连接，
不要求与 Watch 共用同一条 TCP 连接。

### 4.2 入站请求如何分发

`RpcDispatcher` 位于每台 Server 的 RPC 入口，执行轻量校验和队列分发。
Client 已经选好目标 Server，接收方不将业务请求转发给其他 Server。

1. **检查准入。** 读取本机服务状态。只有 READY 实例接收新的业务 RPC。
   即使 Client 的成员快照尚未更新，正在排空的实例也会拒绝新请求。
2. **按方法分发。** Get 和 Exist 进入 Read Pool。Begin 和 Commit
   进入 Write Pool。只有 Begin 需要选择本机分配通道，Commit 由写线程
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
   同地址出现新代际时，清理旧连接，忽略旧代际的迟到健康事件。
4. 若请求指定了代际，接收端执行前再次核对目标身份。
   目标缺失、不可用或代际不匹配时，向调用方返回原因，禁止随机改投。

首版 Get、Exist、Begin 和 Commit 均由 Client 直接调用目标实例。
各 Server 仅聚合 Get 命中的桶热度，定期写回数据库。GC Leader 扫描桶状态
并将 `CLEANING` 桶立即通过上述定向调用（`ReclaimBucket`）分发给
集群内所有健康 `READY` Server 并行回收（仅由 GC Leader 按需向各 Worker
发起出站连接，普通读写无需建立 Server 间常驻全连接）。

### 4.4 成员同步中断与本机租约失效

| 情况 | Server 的处理 |
| --- | --- |
| Watch 中断，本机 Lease 仍有效 | 后台恢复订阅，定向调用仍校验目标身份 |
| 无法确认本机 Lease 仍有效 | 关闭新请求入口，停止新增分配 |
| 本机注册被删除或代际改变 | 保持停止准入，禁止用旧身份覆盖新记录 |
| 重新注册成功 | 以新代际初始化，具备服务能力后才发布 READY |

Watch 反映进程看到的集群成员，本机准入由自身注册和续租状态决定。
注册失效无法撤销已发出的文件 I/O。预留能否发布由写模块在共享数据库中
校验，其他实例可以处理有效预留的 Commit。

## 5. 成员变化与在途请求

成员变更写入 etcd 后，正常情况下 Client 在下一轮查询成功时看到新状态，
等待时间最多约为 30 秒加查询耗时。轮询失败会延长这个窗口。
连接异常或收到 `UNAVAILABLE_IN_CURRENT_STATUS` 时，Client 立即在本地临时排除该实例
（供后续请求规避），无需等下一轮；当前读写 RPC 均直接失败返回，不换 Server 重试。

| 事件 | Client 路由表变化 | 已取得预留的批次 |
| --- | --- | --- |
| 扩容 | 轮询到 READY 后参与选路 | 新实例也可以接收 Commit |
| 计划缩容 | 发现 DRAINING 或收到拒绝后排除该实例 | 提交时从剩余健康实例中随机选择 |
| 本地连接故障 | 本地临时规避该实例 | 有效预留仍可向健康实例提交 |
| Lease 过期 | 下次成功轮询发现记录消失后移除旧成员 | 成员删除本身不撤销有效预留 |
| 同地址重启 | 轮询发现新代际后隔离旧连接，仅选用 READY 实例 | 新实例可接收 Commit |

失去注册资格的实例停止新增分配。已发出的 RPC 不随成员表变化自动重发。
若分配者在 Begin 成功后退出，只要预留仍有效，其他实例就可完成发布。
若没有健康候选，路由层向调用方报告不可用，后续处理由读写模块决定。

**Server 之间不接管旧桶。** 各实例使用自己的桶池处理新增分配。
重启实例新建桶池，放弃旧激活桶剩余空间。旧桶已发布的对象仍可查询。
旧桶进入 SEALED 时停止追加，仍允许有效的在途提交。进入 CLEANING 后
拒绝发布。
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
| Begin 与 Commit 分别命中两台实例 | 无需转发，发布后任一实例均可查到 |
| Begin 成功后分配者下线 | 其他实例可发布有效预留，不能继续分配旧桶 |
| 本机进入 DRAINING，Client 仍持旧快照 | 入口拒绝新 RPC，已接收请求继续执行 |
| 指定实例重启后收到旧代际的定向调用 | 拒绝执行，不转发到其他实例 |
| 写队列饱和 | 写请求返回繁忙，RPC I/O 线程仍能分发读请求 |
| 下线、重启、旧连接延迟返回 | 旧连接事件不改变新代际的健康状态 |
| Client 轮询超时或返回空表 | 超时保留旧快照，成功空表清空候选，返回 `DFS_SERVICE_UNAVAILABLE` |
| 两次轮询间同地址重启 | 按创建版本识别新实例，隔离旧连接和健康事件 |
| Client 周期轮询 | 核对 30 秒间隔和每秒请求峰值，确认业务失败不追加查询 |
| Server Watch 中断、历史压缩 | 全量恢复后成员一致，续租和准入独立判断 |
| 大小批次混合 | 按实例统计批次数、字节数、带宽、IOPS 及延迟 |
| 正常运行时持续收发 RPC | 读 RPC 平均延迟 ≤ 20 ms，写 RPC 平均延迟 ≤ 100 ms |
| 扩缩容期间持续收发 RPC | 记录成员收敛时间和读写延迟变化 |
| 切主、Server 故障及恢复 | 单独统计延迟和超时率，允许延迟适当放宽 |

分开测量本地选路、连接等待、元数据 RPC 和 Client 异步文件 I/O。
正常运行时按[设计基线](baseline.md)检查平均延迟上限，并重点评审
各方法的 P99 和 P99.9。切主和故障恢复窗口分别报告，附样本量与超时率。
