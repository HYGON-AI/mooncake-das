# MoonIndex 单副本实现详设

[文档目录](../../README.md) · [设计基线](baseline.md) ·
[服务端参数](server-parameters.md) · [Client 参数](client-parameters.md)

**适用版本**　MoonIndex 分支 `v0.3.14_dev_moonindex` 的 `d078d9365`。
下文的数量和时长均取这个版本的默认值，容量示例会显式给出假设。

读这套代码时，先分清三个问题。**对象该问谁**由 Client 根据成员快照选址。
**某个位置能否读写**由创建桶的 Server 依据本代内存索引决定。
**哪个文件可以删除**由属主或负责离线清理的 GC Leader 独立复核。
这三次判断用到的身份、锁和时间都不同。

| 想了解的问题 | 阅读位置 |
| --- | --- |
| 和原 L4 相比改了哪些接口、构建和运行路径 | [1　代码差异](#1-代码差异) |
| 数据经过谁、Server 重启后还保留什么 | [2　系统架构](#2-系统架构) |
| Client 怎么选 Server，Server 内有哪些池 | [3　成员与连接池](#3-成员与连接池)、[4　服务端资源池](#4-服务端资源池) |
| 一个 key 存几份，写入和清理怎样避免互相覆盖 | [5　内存表和锁](#5-内存表和锁) |
| 哪一步返回，哪一步真正可读 | [6　写入](#6-写入)、[7　读取](#7-读取) |
| 谁决定淘汰多少，谁真正回收 | [8　全局淘汰](#8-全局淘汰)、[9　本机退役与回收](#9-本机退役与回收) |
| 缺文件、孤儿文件、进程退出怎么处理 | [10　对账与退出](#10-对账与退出) |

## 1 代码差异

### 1.1 如何复现比较

原 L4 分支 `v0.3.14_dev_l4` 的端点是 `449923724`，共同祖先为 `b2c5f301b`。
下表按代码合并时的提交统计，包含测试、基准工具、图片与历史方案文档。
Git 对移动文件启用重命名检测，行数只统计可计算的文本。

| 比较方式 | 文件 | 新增行 | 删除行 | 用途 |
| --- | ---: | ---: | ---: | --- |
| L4 端点与 MoonIndex 端点直接比较 | 318 | 71,264 | 1,365 | 核对两个工作树的实际差别 |
| 共同祖先到 MoonIndex | 288 | 71,191 | 913 | 审查这一侧带来的改动 |
| 其中新目录 `mooncake-store-moonindex/` | 239 | 66,593 | 0 | Server、Client、测试、监控和设计 |
| 其中目录外的改动 | 49 | 4,598 | 913 | 原 Store 接入、公共设施、Python 和打包 |

L4 一侧另有 32 个变更文件。只有 `scripts/build_wheel.sh` 和
`scripts/variant_build.sh` 在两侧都改过。其余 30 个文件只在 L4 一侧变化，
例如 Transfer Engine 和 CI 的独立改动。合并时应分别审查两个打包脚本的变更。
新增模块中的 `src`、`include` 和两处 Client 源码、头文件目录共 93 个文件，
20,570 行。仅 Server 测试、Client 测试和基准工具三个目录就有 38,056 行。

```bash
git merge-base 449923724 d078d9365
git diff -M --shortstat 449923724 d078d9365
git diff -M --stat 449923724...d078d9365
git diff -M --name-status 449923724...d078d9365 -- \
  . ':!mooncake-store-moonindex/'
```

### 1.2 哪些旧路径被改动

| 入口 | 原 L4 路径 | 引入 MoonIndex 后 |
| --- | --- | --- |
| [构建](../../../../CMakeLists.txt) | Store 与 Master | `WITH_MOONINDEX` 默认关闭。打开后可单独构建 Server，生产运行需要 etcd。构建 Store 时始终编入默认元数据转发层，开关控制新后端 |
| [Python 绑定](../../../../mooncake-integration/store/store_py.cpp) | 由原有配置创建 Store | 解析 MoonIndex 配置和路由提示，向批量调用传入窗口首。Python [辅助函数](../../../../python/mooncake/store/routing.py)可按原链位置构造区间 |
| [Store 数据入口](../../../../mooncake-store/src/client_service.cpp) | 调用 MasterClient 查询、分配及结束写入 | 引入 [StoreMetadataClient](../../../client/include/store_metadata.h)。保留[原转发实现](../../../client/src/store_metadata.cpp)，由[适配器](../../../client/src/adapter.cpp)组合 L3 与 L4 |
| [文件后端](../../../../mooncake-store/src/l4/distributed_storage_backend_l4.cpp) | 复用 Store 文件 I/O 与描述符 | 增加分代桶路径、原创建者校验、按读写模式缓存句柄、同代同桶合并及精确失效。继续复用 Buffer、异步写和读超时 |
| [公共 RPC 调用](../../../../mooncake-store/include/rpc_batch_invoker.h) | Master 的批量 RPC | 抽出单次调用与超时处理，MoonIndex 按进程代际共享通道，终态可异步发送。Master 原有连接池仍独立 |
| [挂载检查](../../../../mooncake-common/src/dfs_mount_health.cpp) | 实现在 Store 的分布式存储目录 | 公共文件系统契约和挂载健康检查下沉到 common，Store 保留转接头，Server 可独立使用 |
| [etcd 封装](../../../../mooncake-common/etcd/etcd_wrapper.go) | 既有注册和键操作 | 相对 L4 新增 `EtcdStoreLeaseStep`、`EtcdStoreOwnerTxn`，原导出接口保留。Client 发现用全量轮询 |
| [打包](../../../../scripts/variant_build.sh) | 原 wheel | `--moonindex` 启用 etcd 并打包 Server 与支持 MoonIndex 的 Client，见[构建脚本](../../../../scripts/build_wheel.sh)和[启动入口](../../../../python/mooncake/_launcher.py) |

原 L4 已经有 Start、EndV2、RevokeV2 和直接文件 I/O。变化集中在元数据由谁持有、
谁负责选址、位置如何跨进程识别以及谁有权回收。新增 Server 有自己的
[RPC 契约](../../../include/moonindex/rpc_contract.h)和类型，业务数据不经 Server 中转。

### 1.3 设计文档校正记录

| 主题 | 容易从旧文档得到的理解 | 当前代码中的边界 |
| --- | --- | --- |
| [成员发现](routing.md) | 同集群与地址一定共享 Router | 轮询与重试间隔也必须一致。逐项路由键与区间提示互斥 |
| [批量读](read-path.md) | 在同一把 key 锁内查表、准入、计热 | 先拷值再按桶判定。8 槽缓存只在本次收集后复用 |
| [分配与回收](write-path.md) | 先推进尾指针再追加记录，所有淘汰都按利用率分类 | 先确保目录容量并追加记录，再推进尾指针。只有本机扫描按利用率分类 |
| [内存表](index-store.md) | 清表一条一锁，所有请求都同时持有条带锁和桶准入 | 默认按分片分段清表。批量读、写终态和退役的持锁范围各不相同 |
| [GC](eviction.md) | 退役排空所有读，本机删盘沿用离线限速 | 排空的是本机桶准入。退役删盘与离线清理有不同的工作线程和约束 |
| [运维](server-config.md) | 关闭 Prometheus 后可不绑定 HTTP，终态指标只看合计 | HTTP 在 READY 前绑定。终态队列共用，两个 V2 方法的 RPC 指标分开 |

## 2 系统架构

### 2.1 数据、元数据与控制面

```mermaid
flowchart TB
    E["推理引擎 · Python 或 C++"] --> C["Store Client 适配器"]
    C -->|"L3 路径"| M["原 Master 和内存副本"]
    C -->|"L4 的 key 和路由提示"| R["ServerRouter · 选址与合批"]
    C ==>|"读写实际字节"| D[("共享 DFS")]
    R -->|"业务 RPC"| A["Server A · 本代索引和桶池"]
    R -->|"业务 RPC"| B["Server B · 兼任 GC Leader"]
    A -->|"建桶和回收"| D
    B -->|"建桶和回收"| D
    KV[("etcd · 成员与租约")] -.->|"全量成员"| R
    A -.->|"注册及选主"| KV
    B -.->|"注册及选主"| KV
    A <-->|"上报摘要，接收策略"| B
```

实线表示业务操作及 GC 消息，粗线表示对象数据，虚线表示成员和租约操作。
图中 A、B 都可对外服务。Leader 是其中一台 Server 的临时角色，
同样上报本机摘要和执行策略。它不存储其他节点的 key 或完整桶清单。

| 启动模式 | 普通读和 Exist | 普通写 |
| --- | --- | --- |
| 未启用 MoonIndex | 沿用 Master 策略 | 沿用原路径 |
| 只启用 MoonIndex，Master 地址为空 | 直接访问 L4 | 只走 L4 |
| Master 与 MoonIndex 同时启用 | 默认先查 L3，仅明确未命中项进入 L4。错误保留 | 两侧并行，前台收齐后按项合并，任一侧成功即可返回成功 |

显式读策略可以只查内存或只查 DFS。混合模式的成功无法单独证明 L4 已发布。
详见[模式与入口](client-modes.md)。同一个不可变对象因成员视图不同，
可能被分别回填到两台 Server。Server 不同步这两份索引，也不互相查找缺失项。

### 2.2 地址、代际与对象位置

| 标识 | 谁创建 | 有效范围 |
| --- | --- | --- |
| `server_id` | Server 公布的 RPC 地址 | WRH 使用地址。同址重启后地址可能不变 |
| `server_epoch` | 每次启动生成 UUID v4 | 绑定本次进程、目录和所有桶。重启不扫描恢复旧索引 |
| `bucket_id` | 本代预建池递增分配 | 1 到 INT32_MAX，不回绕。另一进程可有相同桶号 |
| `allocation_generation` | RpcChannel 根据位置编码 | 同代内标识一次分配，供 Store 保存和核验 |
| `leader_term` | etcd 创建 `gc_leader` 键时的修订号 | 约束全局决策和离线清理，独立于进程代际 |

举例，进程 U、桶 7、偏移 4096、对齐 4096。Client 打开的文件是
`{root}/epoch_U/bucket_000007.data`，其中 U 在实际路径中展开为完整 UUID。
分配代号为 `(7 << 32) | 1 = 30064771073`。同址重启的 V 也可能分配
桶 7 的同一偏移，必须同时核对 UUID。桶路径只在各端本地拼接。

[协议映射](rpc-protocol.md)中 `file_path` 携带 U 的规范文本，
`shard_idx` 携带 7。`PrepareDfsIo` 核对创建者和分配代号后，将交给
专用文件后端的描述符副本的 `master_epoch` 清零。定向终态和缺桶反馈
仍使用原进程身份。Server 在网络终态中收到桶号和字节偏移，
无需为每条 Arena 记录额外保存一个分配代号。

## 3 成员与连接池

### 3.1 Client 维护的 Server 池

```mermaid
flowchart TB
    ET["etcd servers 前缀"] -->|"启动同步读取，之后默认每 30 秒"| DISC["ServiceDiscovery"]
    DISC -->|"校验整份结果与版本"| ROUTER["共享 ServerRouter"]
    ROUTER --> SNAP["不可变 RoutingSnapshot · 只有 READY"]
    ROUTER --> ORIG["历史进程到地址的映射"]
    SNAP --> T["Target · 成员、通道、网络状态"]
    T --> CH["RpcChannel"]
    CH --> L["RpcPoolLease · 弱引用注册表"]
    L --> P["YLT 连接池 · 共享 RPC I/O 执行器"]
    ORIG -->|"终态和缺桶反馈定位原进程"| CH
```

1. [SharedRouter](../../../client/src/setup.cpp) 用集群、etcd 地址串、
   轮询间隔和失败重试间隔作为进程内共享键。相同配置复用发现线程和成员状态。
   文件缓存和批次 RPC 预算归各 Client 实例。
2. [成员发现](../../../client/src/discovery.cpp)成功读到空列表会发布空快照。
   读取失败、数据非法或版本倒退保留旧快照。没有候选时返回服务不可用，
   不把失败伪装成对象缺失。DRAINING 成员不承接新路由。
3. [ServerRouter](../../../client/include/moonindex/router.h)在更新时发布新快照。
   在途请求可继续持有旧目标。若同址新进程早于轮询返回，实际应答代际可用于
   后续定向调用，不据此把它加入 READY 列表。
4. [连接池注册表](../../../client/src/rpc_pool.h)以地址、代际、最大连接数、
   socket 配置类型及连接和请求超时为键。最后一个持有者退出后移除注册项，
   在锁外释放池。同址新进程有自己的池。网络请求期间不持路由更新锁。

### 3.2 如何拆批和处理失败

设物理 key 为 `[A, B, C, D]`，路由键为 `[W1, W2, W1, None]`。
若 W1 选中甲，W2 与 D 选中乙，子批就是甲 `[A, C]` 和乙 `[B, D]`。
乙先返回也只写入原下标 1、3。窗口提示仅在 Client 选址时使用。

- [BuildRoutePlan](../../../client/src/route_plan.cpp)在固定快照上按 WRH
  选目标。等权时比较哈希和地址，异权时再应用权重。
  `route_keys` 与 `route_hints` 互斥。L3 过滤后要同步裁剪提示，
  不能用过滤后的首项重新划窗。算法和测试向量见[路由设计](routing.md)。
- [RunGroups](../../../client/src/router.cpp)为同步子批按需创建专用工作池，
  共享上限 20。一个批次内的目标共享绝对截止时间。前台等待各组结束后
  还原顺序。终态与缺桶反馈走异步提交路径。
- 断连或网络超时只限制对应目标。默认一秒后允许一个新子批探测，
  不把失败项重发到第二名。慢写另有[写入许可](../../../client/src/write_gate.cpp)，
  冷却后由新写触发同代 Ping，触发探测的子批仍失败。原写的终态仍需单独收尾。


## 4 服务端资源池

### 4.1 启动时先准备什么

```mermaid
sequenceDiagram
    participant S as MoonIndex Server
    participant D as 共享 DFS
    participant E as etcd
    participant H as HTTP
    participant P as BucketPool
    participant L as 8 条 Lane
    S->>D: 校验挂载和根标识，持有根目录描述符
    loop 依次检查两个读探针
        S->>D: 校验目录和探针内容
        opt 文件不存在
            S->>D: 写临时文件并同步，复核身份后用硬链接发布
            S->>D: 清理临时文件，回读并校验最终文件
        end
    end
    S->>D: 复核原挂载和根标识
    S->>S: 生成 UUID，RPC 暂停业务准入
    S->>E: 申请注册租约，占用 epochs/U
    E-->>S: 确认归属，开始续租
    S->>S: 校验并准备本代目录，记录共享路径身份
    S->>H: 绑定管理和指标端口
    S->>P: 启动预建线程，等待 16 个待用桶
    S->>L: 逐条激活首桶
    L->>P: 各取 1 个
    L->>L: 登记到本机桶表
    S->>P: 等待待用池再次达到 16
    S->>E: 条件发布 servers/地址 为 READY
    S->>S: 复核租约和挂载，开放 RPC 准入
    S->>S: 启动 GC 协调器和目录对账
```

[生产入口](../../../src/server.cpp)将 [ServerLifecycle](../../../src/server_lifecycle.cpp)
分为 `Prepare` 和 `Publish`。HTTP 绑定失败时不会发布 READY。
成员记录已写入与本机真正放行之间有一个短窗口，Client 可能收到业务拒绝。
本机回收线程和内存监控在 RPC 开放前启动。GC 调度和目录对账在发布后启动，
启动失败会记警告。无法确认原共享目录身份时禁止在线修复。
`/health` 只检查就绪、退出、注册租约和挂载，判断后台是否运行还应查看指标。

#### 共享读探针的初始化与恢复

每台 [Server](../../../src/server_mount.cpp) 都在申请注册租约前独立检查，
无需 Master、GC Leader 或引擎参与。部署方须预先准备共享根目录和
`.mooncake_dfs_root_identity`。Server 校验集群标识和挂载，不生成或改写根标识。

1. Server 与原 Master 共用[探针生成算法](../../../../mooncake-common/include/dfs_read_probe.h)
   和[文件发布逻辑](../../../../mooncake-common/include/dfs_root_file.h)。
   `.health1/.mooncake_dfs_read_probe` 和 `.health2/.mooncake_dfs_read_probe`
   各占 1 MiB，按根标识内容、探针序号和 4 KiB 块号生成，所有实例期望相同的两份内容。
2. 通过已打开的目录描述符访问，拒绝符号链接和异常文件类型。
   仅在明确缺失时创建目录或文件。已有文件必须逐字节匹配，正常重启不改写。
3. 同目录独占创建临时文件，写完并执行 `fsync`，复核根和目录后用
   `linkat` 发布，避免覆盖同名文件。发布成功或遇到 `EEXIST` 都清理本次临时文件，
   回读最终文件并校验，随后同步目录。每份探针独立发布，启动中断后可补齐缺少的那份。
4. 挂载变化、根标识异常、内容不符或读写错误均阻止注册，保留已有探针供排查。
   启动完成后，Server 的挂载巡检不再读写这两份文件。运行中若丢失，
   应先确认挂载和根标识正确，再重启任一新版 Server 补建。
   Client 的读超时保护仍由[原生读探测](client-modes.md)解除。

### 4.2 入站线程池与后台任务

```mermaid
flowchart TB
    IO["RPC I/O × 8"] --> D["RpcDispatcher · 按方法检查状态和预算"]
    D --> R["读池 × 32"]
    D --> W["Start 池 × 8"]
    D --> F["终态池 × 4"]
    D --> I["缺桶复核 × 1"]
    D --> G["GC 控制 × 1"]
    R --> IDX["对象索引与本机桶表"]
    W --> L["工作线程 i 绑定 Lane i"]
    L --> IDX
    F --> IDX
    I --> REC["本机回收执行器"]
    G --> GC["报告缓存和本地策略执行"]
    GC --> REC
    HTTP["HTTP × 2"] --> CFG["读指标和配置，发布新配置快照"]
```

[RpcServer](../../../src/rpc_server.cpp)注册网络方法。
[RpcDispatcher](../../../src/rpc_dispatcher.cpp)创建五个 `BoundedWorkerPool`。
每池有独立互斥锁、条件变量与 FIFO。出队后在队列锁外执行，等待容量不含执行中的任务。

| 池 | 线程 | 等待上限 | 处理范围 |
| --- | ---: | ---: | --- |
| 读 | 32 | 2048 | Get 和 Exist 共用 |
| 写入分配 | 8 | 2048 | 所有 Start 共用一个队列，空闲线程领取整个目标子批 |
| 终态 | 4 | 2048 | EndV2 与 RevokeV2 共用，方法指标分开 |
| 缺桶 | 1 | 512 | 复核本代文件，避免 DFS 探测挤占读池 |
| GC 控制 | 1 | 256 | 接收入站摘要和策略。向外发送使用另一组线程 |

队满时拒绝新请求。例子中 8 个 Start 正在执行、2048 个等待，
再来一个 Start 会被拒绝，终态仍有自己的名额。Ping 在分发入口直接处理。
HTTP 默认监听 `0.0.0.0:9104`，业务 RPC 端口默认 `50051`。

| 后台职责 | 默认并发和约束 |
| --- | --- |
| 建桶 | 2 个工作线程共用待用队列和创建中计数 |
| GC 调度 | 选主续租、上报、决策各 1 个线程。注册租约由另一条链路维护 |
| Leader 策略发送 | 按需启动 4 个工作线程，最多等待 32 个任务 |
| 本机内存 | 1 个监控循环，默认每秒评估内存，低利用率扫描单独计时 |
| 本代回收 | 1 个清表线程与 4 个删盘线程，清表 FIFO 和删盘到期堆独立 |
| 目录治理 | 在线对账和离线巡检各有循环。离线文件删除默认并发 8，每秒最多尝试 2048 次 |

### 4.3 共享预建桶池和 Lane

```mermaid
flowchart TB
    W["创建线程在池锁内取号并登记保护"] --> NEW["锁外排他建文件，设置逻辑长度"]
    NEW -->|"成功，挂载和租约仍有效"| Q["ready 队列 · 目标 8 × 2 = 16"]
    NEW -->|"创建失败"| ERR["保留已消费的桶号，按原因退避或停机"]
    Q -->|"队首取出，仍在保护集合"| HAND["Lane 交接中"]
    HAND --> TABLE["登记 LocalBucket，成为 ACTIVE"]
    TABLE --> FIN["结束交接，解除池保护"]
    FIN --> WRITE["Lane 独占追加"]
    WRITE -->|"下一个对象放不下"| SEAL["封存旧桶，重新取桶"]
    SEAL -->|"重新从共享队列取桶"| Q
    Q -.->|"待用数加创建中数量不足"| W
```

[BucketPool](../../../src/bucket_pool.cpp)维护 `ready_`、`in_flight_`、
`protected_ids_` 和 `next_id_`。创建前先记下桶号，释放池锁后执行
[排他创建](../../../src/bucket_file.cpp)和 `ftruncate`。遇同名文件立即走致命失败，
保留原文件。创建期间如果挂载身份可疑，交由可信对账处理。

[AllocationLane](../../../src/allocation_lane.cpp)从池中拿的是桶身份。
正常生产路径交接时才向 `LocalBucketTable` 登记 ACTIVE 桶。
因此待用桶可能只有文件和池记录。在线扫描不能只凭桶表中没有记录就删除文件。
`FinishHandoff` 在本次交接退出时撤销保护。

默认无流量且启动成功时有 8 个活跃桶和 16 个待用桶。
按每桶 4 GiB 举例，文件逻辑长度合计 96 GiB，无法据此推算 DFS 物理占用。
切桶最多等待 `min(200 ms, 剩余 RPC 预算)`。无创建任务且正在失败退避时
可以立即失败。启动等待使用独立启动预算。

## 5 内存表和锁

### 5.1 从完整 key 找对象，从桶反查全部旧记录

```mermaid
flowchart TB
    K["完整 key"] --> HASH["HashKey64"]
    HASH --> SH["高 32 位取掩码 · ObjectIndex 分片"]
    SH --> T["FlatSlotTable · 标签数组和指针数组"]
    B["bucket_id"] --> BS["桶号取掩码 · LocalBucketTable 分片"]
    BS --> LB["shared_ptr 持有 LocalBucket"]
    LB --> G["gate、尾偏移、有效字节、命中秒"]
    LB --> AR["BucketArena"]
    AR --> SL["Slab · 按追加顺序遍历"]
    SL --> H["32 B 头和完整 key"]
    T -->|"当前槽位指针"| H
    H -->|"桶号、偏移、有效长度"| DATA[("DFS 中的对象字节")]
```

正向目录只指向某个 key 的当前槽位。反向遍历直接使用每桶 Arena，
其中也保留被覆盖或撤销的旧记录。对象内容保存在 DFS。
这解释了为何单项撤销可以立即解除占位，内存与文件空间要到整桶回收时才释放。

| 结构 | 组织与锁 | 读取和变更 |
| --- | --- | --- |
| [ObjectIndex](../../../include/moonindex/object_index.h) | 默认 16,384 片，每片一个 `shared_mutex` 和 `FlatSlotTable` | 读锁拷值，写锁占位、终态、扩缩容和摘指针 |
| [LocalBucketTable](../../../include/moonindex/local_bucket_table.h) | 默认 64 片，每片一个 `shared_mutex` 和桶号到 `shared_ptr` 的哈希表 | 取引用后释放表锁，再操作桶。快照分片收集，不能当作全机同一瞬间的状态 |
| `LocalBucket` | `state_mutex_`、`drain_cv_`、原子 `gate_` | 状态迁移、保护期、冷却、清表及删盘完成标记。尾指针、有效字节和命中秒分别原子更新 |
| [BucketArena 和 BucketSlabPool](../../../include/moonindex/bucket_arena.h) | 一个桶一个 Arena，池用互斥锁保护空闲块 | Lane 顺序追加，默认每块 2 MiB，池最多缓存 64 个空闲块 |
| `AllocationLane` 与 `BucketPool` | 每 Lane 一个 `lane_mutex_`，预建池另有互斥锁和条件变量 | 同一 Lane 串行处理一个完整子批。等待切桶期间不占用 key 分片锁 |

**正向表查找**　[FlatSlotTable](../../../src/object_index.cpp)用
`(hash64 >> 32) & shard_mask` 选片，低 32 位作为 `hash_tag`。
按 `hash_tag & (capacity - 1)` 取起始槽，线性探测。空标签为零，
先比较 1 B 非零标签，再比较记录头哈希和完整 key。删除后移位填洞。
64 位进程的每个目录槽按 8 B 指针加 1 B 标签计，另计未使用槽位和分片开销。

**扩缩容**　未配置预留时按需从 16 槽起步。若再插入一项会超过 75%，
先尝试翻倍。删除后占用严格低于 1/8 才尝试缩容，保留约两倍在用槽数，
向上取二次幂且不低于初始预留。若每片预留 1024 槽，默认片数下目录占
`16384 × 1024 × 9 = 144 MiB`。这部分需要计入启动内存校验。

### 5.2 记录布局和准入字

| 记录头偏移 | 字段 | 说明 |
| --- | --- | --- |
| 0～7 | `offset` | DFS 文件内字节偏移 |
| 8～15 | `time_or_crc` | 占位时存 Unix 秒，提交后复用为 CRC32C |
| 16～23 | `bucket_id`、`object_size` | 两个 32 位整数，长度只算有效数据 |
| 24～27 | `key_len`、`state`、`flags` | 2、1、1 字节。校验值是否存在由标志位表示 |
| 28～31 | `hash_tag` | 哈希低 32 位 |
| 32 起 | 完整 key | 记录总长向上对齐到 8 B，文件中对象另按默认 4096 B 对齐 |

例如 65 B 的 key 占 `align_up(32 + 65, 8) = 104 B` 的 Arena 记录。
一个 4097 B 的对象占用 8192 B 的文件区间，End 成功后有效字节数只增加 4097。

[桶准入](../../../src/local_bucket_table.cpp)把状态和计数放在同一个 64 位原子中。

```text
63         61 60 59                                         0
+------------+--+--------------------------------------------+
| state      | C| in_flight                                  |
+------------+--+--------------------------------------------+
```

高 3 位是桶状态，C 是短暂的最终检查位，低 60 位是已获准操作数。
普通准入用 CAS 在允许的状态下加一。遇到 C 等待并重判。
`BucketAdmissionGuard` 退出时减一，最后一个退役中的准入负责通知排空等待者。
这个数不包含 Client 持有的文件句柄和在途 DFS I/O。

### 5.3 哪些锁会同时持有

| 操作 | 持锁和释放顺序 |
| --- | --- |
| Start | Lane 锁 → 对象分片写锁 → 检查旧桶准入并释放 → 目标 ACTIVE 桶准入。需要切桶时先退出本次占位函数 |
| End / Revoke | 对象分片写锁 → 校验当前记录 → ACTIVE 或 SEALED 桶准入 → 修改后释放 |
| 批量 Get / Exist | 逐 key 加分片读锁并拷值，释放所有分片锁后才按桶取得短时准入 |
| GC 快照 | 逐片持桶表读锁收集桶引用。释放所有分片锁后，逐桶持状态锁取值。全程不申请桶准入 |
| 完整指标采集 | 逐片尝试取桶表读锁并读取原子计数，遇竞争就省略本次桶状态与 Arena 使用量样本 |
| 退役 | 取桶引用并释放桶表分片锁 → 桶状态锁 → 按需短暂取得任期授权。释放授权后才等待排空，条件变量等待期间释放状态锁 |
| 清表 | 持有桶引用，分组后一次只取一把对象分片写锁，无桶状态锁。最后归还 Arena |
| 删除桶描述符 | 两路完成后用桶表分片写锁移除映射。仍持有 `shared_ptr` 的任务可安全退出 |

可对照一个容易出错的交错。线程甲已在桶 7 的 Arena 发现旧 K，线程乙往桶 12 写入
同名 K 并更换目录指针。甲随后取得分片写锁，`EraseExact` 比较当前指针与旧地址，
两者不同便跳过。如果甲先摘除，乙随后正常插入。两个顺序都保留新 K。
跨线程保护靠的是同一分片锁内的指针比较，单独比较 key 字符串会误删。


## 6 写入

### 6.1 前台返回和后台可见是两个时刻

```mermaid
sequenceDiagram
    participant U as 调用方
    participant C as Client
    participant S as 属主 Server
    participant W as Store 写线程
    participant F as 共享 DFS
    U->>C: BatchPut，完整 key 和数据
    C->>S: BatchPutStart，按目标并发
    S->>S: 排重、分配对齐偏移、安装 PENDING
    S-->>C: 逐项状态和成功项位置
    C->>C: 复核写许可，复制有效字节，补零
    C->>W: 暂存入队
    C-->>U: L4 前台已接收，仍可能查不到
    W->>F: 打开原进程的已有文件并写入
    F-->>W: 按对象返回结果
    W->>S: 成功项 EndV2，失败项 RevokeV2
    alt 非空请求跨代
        S-->>W: 批级 INVALID_WRITE，逐项数组为空
        W->>W: Client 将批错误展开到本次发送的各项
    else 同代且通过入口检查
        S->>S: 按项核对原位置与桶准入，发布或撤销
        S-->>W: 逐项终态结果，后台记录
    end
```

图中只画 L4 支路。混合模式普通双写由 Client 在独立线程池执行 L3 前台，
在调用线程推进 L4 暂存。两侧各自准备请求，保留源缓冲区直至可以安全复用。
显式写策略与普通 Put 的默认行为见[读写结果](client-modes.md)。

**可见性**　Start 返回位置后，只能说明本代已占位。即使 DFS 写成功，
也要等匹配的 EndV2 将槽位改为 COMMITTED 后，查询才可返回该位置。
业务要求跨机立即读回时，应按 L4 读策略单独核验，不能用 L3 命中替代。

### 6.2 Server 如何给一个子批分配位置

```mermaid
flowchart TB
    IN["线程领取整个 Start 子批，锁住本 Lane"] --> NEXT["按原序取一项"]
    NEXT --> DUP{"本批已见该 key？"}
    DUP -->|"是"| SKIP["记录 -703，继续后续项"]
    DUP -->|"否"| CHECK{"长度、对齐和单桶容量合法？"}
    CHECK -->|"否"| CUT["当前及后续项返回失败，保留成功前缀"]
    CHECK -->|"是"| RES["ReservePending 持分片写锁重新判重"]
    RES -->|"可准入的旧桶中有有效记录"| OLD["记录 -705，继续后续项"]
    RES -->|"无活跃桶或空间不够"| ROT["释放分片锁，封存旧桶，取新桶"]
    ROT -->|"失败"| CUT
    ROT -->|"激活成功"| AGAIN["重试当前项一次，重新判重"]
    RES -->|"紧凑布局可放下"| FIRST{"本子批在该桶首次分配？"}
    FIRST -->|"是"| PLAN["查询 DFE 批首偏移"]
    PLAN -->|"有效策略返回放不下"| ROT
    PLAN -->|"可放下或回退紧凑布局"| ADD["保证目录容量，追加记录并更新正向指针"]
    FIRST -->|"否，按对象粒度追加"| ADD
    AGAIN -->|"可分配，重算新桶批首"| ADD
    AGAIN -->|"另一 Lane 已占位"| OLD
    AGAIN -->|"仍无法分配"| CUT
    ADD -->|"成功"| OK["记录原下标、桶号和偏移，继续"]
    ADD -->|"分配失败"| CUT
```

[AllocationLane](../../../src/allocation_lane.cpp)为每个子批取一次起始墙钟秒。
批内重复与跨批冲突使用不同错误码。空 key 会直接截断。
槽位为 PENDING 时，覆盖阈值为 `ceil(pending_ttl_ms / 1000)` 秒，
按 Unix 秒差比较，墙钟回拨时不覆盖。旧桶只有 ACTIVE 和 SEALED 两种状态允许准入。
可准入的旧桶中，已提交的对象和未到期的占位均返回 -705。
旧桶进入 RETIRING 或 CLEANING 后，即使旧指针尚未摘除，也可以另分配新位置。
返回前还要复核注册租约，失效时整批不能继续发放位置。

Server 创建 Lane 时初始化进程共享的 [DFE 加载器](../../../../mooncake-common/src/ext/dfe_loader.cpp)。
[插件发布检查](../../../../plugins/verify_release.sh)与加载器使用同一份
[公共 ABI 头文件](../../../../mooncake-common/include/ext/mooncake_private_ext_abi.h)。
检查程序编译时直接引用 DFE 和 AHE 的版本宏与结构体大小。Store 旧路径保留转发头。
完整包必须同时提供 DFE、AHE 和 `mc_copy_kernel.co`。单插件包需显式指定
`EXPECT_PROVIDERS=dfe` 或 `ahe`。AHE 握手成功后还会核对
`create`、`submit`、`sync`、`destroy` 四个必要回调，无需启动设备任务。

判重并取得目标桶准入后，首次分配才调用 `AlignBatchOffset`，传入对象对齐后的长度。
批首粒度必须为 2 的幂、不小于对象粒度且能整除桶容量。返回的起点须不小于桶尾、
符合对象对齐并能放下完整对象。插件拒绝、粒度或偏移无效时按原桶尾紧凑追加。
有效策略报告空间不足则切桶。若新空桶从零可容纳该对象却仍报告放不下，
从零分配，避免反复切桶。只有成功追加记录才推进桶尾，批首间隙不产生索引记录。
[写路径示例](write-path.md)给出了默认 512 KiB 批首和 4 KiB 对象的具体偏移。

假设关闭批首对齐，桶只剩 8192 B，按 4096 B 对齐。A 写 4097 B 后耗尽空间，
第二个 A 返回 -703，B 需要 4096 B 触发切桶。若等不到新桶，
A 的首项可以继续提交，B 和后续项返回失败。若成功切桶，B 要再次判重，
因为等待期间另一条 Lane 可能已为 B 分配了位置。
因空间不足封桶后，Lane 在锁内保留待切桶状态。即使中间多次取桶失败，
也只在新桶激活时增加一次切桶计数。首次激活、外部退役后的补桶和退出封桶均不计。

### 6.3 Client 写盘结果与终态

```mermaid
flowchart TB
    A["已取得的本代分配"] --> P{"写许可、暂存与入队成功？"}
    P -->|"失败项"| R["收集撤销项"]
    P -->|"已入队"| IO["后台执行 DFS I/O"]
    IO --> TIME{"整个上下文超期或结果数量错误？"}
    TIME -->|"是，全部撤销"| R
    TIME -->|"否"| ITEM{"逐项写入成功？"}
    ITEM -->|"是"| E["收集发布项，可带 CRC32C"]
    ITEM -->|"否"| R
    E --> SEND["分别按原进程与动作合批，单次异步发送"]
    R --> SEND
    SEND --> EPOCH{"原分配代际与接收进程相同？"}
    EPOCH -->|"否"| BATCH["批级 INVALID_WRITE，不入终态队列"]
    BATCH --> MAP["Client 回填每个已发送下标"]
    EPOCH -->|"是"| V{"当前占位与位置匹配且获桶准入？"}
    V -->|"有效 End"| PUB["原地改为 COMMITTED，累加有效字节"]
    V -->|"有效 Revoke"| DEL["只摘当前指针，不回退文件尾"]
    V -->|"旧占位或桶已退役"| NO["该项 INVALID_WRITE，不修改当前记录"]
```

- [SubmitDfsWrites](../../../../mooncake-store/src/client_service.cpp)
  从 Start 之后、暂存之前按有效字节量设置写预算，覆盖暂存、排队和写入。
  默认不超过 1 GiB、超过 1 至 4 GiB、超过 4 GiB 分别用 110、230、390 秒。
  已发起的文件操作必须结束后才能释放缓冲区。默认仍要求直接写，不能静默降级。
- [PutCompletion](../../../client/src/client.cpp)按实际创建者收集动作。
  提交与撤销可以同时出现，同一个位置只走一个动作。终态超时代表结果未知，
  不重放，也不补发相反动作。已返回的前台状态不会被后台修改。
- 对非空、身份格式有效的请求，[分发器](../../../src/rpc_dispatcher.cpp)
  先核对代际。跨代直接返回批错误，`key_status` 为空。
  [RpcChannel](../../../client/src/rpc_channel.cpp)按发送时保存的下标展开该错误。
  同代且批状态为 OK 时，Client 按 `key_status` 逐项回填。
- [CompletePending](../../../src/object_index.cpp)在分片写锁内核对 key、
  PENDING、桶号和偏移。只有 ACTIVE 或 SEALED 可准入，RETIRING 和 CLEANING
  都拒绝迟到的发布或撤销。30 秒只是允许覆盖的门槛，
  不触发定时删除。第 31 秒才来的 End 若仍匹配可以发布，若已被替换则返回
  `INVALID_WRITE`（-700）。旧占位与已提交对象都不能直接在同代原位置重写。

## 7 读取

### 7.1 从 L3 过滤到 L4 逐项回填

```mermaid
flowchart TB
    B["Get 或 Exist"] --> M{"读策略和模式"}
    M -->|"混合默认或仅内存"| L["先查 L3"]
    L -->|"命中、错误或仅内存"| OUT["按原下标回填"]
    L -->|"混合默认且明确未命中"| G["保留对应路由键，按目标合批"]
    M -->|"仅 DFS 或纯 L4 默认"| G
    G --> R["Get 查位置，Exist 查存在性"]
    R -->|"RPC 失败，保留错误"| OUT
    R -->|"未命中，或 Exist 的 0 / 1"| OUT
    R -->|"Get 命中"| V["检查 UUID、桶号、偏移、大小和容量"]
    V -->|"合法"| IO["等待读准入，按原代际和桶号读 DFS"]
    V -->|"回包不合法，不读盘"| OUT
    IO -->|"长度和可选校验通过"| OUT
    IO -->|"读失败或校验失败"| OUT
    IO -.->|"仅文件级缺失"| F["异步定向反馈，前台不等待"]
```

[ReadThrough](../../../client/src/read_through.h)区分业务未命中和请求失败。
Exist 返回 0 或 1，不读文件。Get 命中仅表示已找到已提交的位置。
可能出现元数据命中但 DFS 冷打开失败，也可能已经打开的句柄在文件被删除后仍可读。
超时、短读、校验失败和共享根异常均不能凭此直接使 Server 退役桶。

### 7.2 Server 分两阶段完成批量查表

```mermaid
flowchart TB
    IN["ReadBatch 收到完整 key 数组"] --> D["按 key 去重，记下首次下标"]
    D --> S["StageRead 逐片加读锁，查完整 key"]
    S -->|"缺失或 PENDING"| EMPTY["暂存空行"]
    S -->|"COMMITTED"| COPY["Get 拷位置与校验值，Exist 只拷桶号"]
    EMPTY --> END1["收集结束，所有分片读锁已释放"]
    COPY --> END1
    END1 --> V["按原序展开，重复 key 复制首项结果"]
    V -->|"空行"| MISS["未命中"]
    V -->|"有桶号"| CACHE{"8 槽表中完整桶号相同？"}
    CACHE -->|"是"| USE["复用准入成败"]
    CACHE -->|"否"| TRY["AdmitRead 检查 ACTIVE 或 SEALED"]
    TRY --> TOUCH["获准的 Get 更新热度，释放准入，保存判定"]
    TOUCH --> USE
    USE -->|"拒绝"| MISS
    USE -->|"获准"| OK["按方法返回位置或存在标志"]
```

[ReadBatch](../../../include/moonindex/object_index.h)用两个层级的复用减少成本。

| 机制 | 作用范围 | 冲突时怎样处理 |
| --- | --- | --- |
| 完整 key 去重 | 单个 Server 子批 | 512 项以内用 1024 槽线性探测，更大批用映射。超过 128 项仅改变暂存行分配方式 |
| 桶准入判定 | 仅限已收集完成的该批值 | 索引为 `bucket_id & 7`。槽里桶号不同则重新判定，覆盖旧槽。成败均可缓存 |

**示例**　`[K1, K2, K1, K3, K4]` 分别属于桶 `[25, 25, 25, 9, 25]`。
假设首次均已提交，4 个唯一 key 需要 4 次查表。K2 复用桶 25 的准入，
第二个 K1 复用首项结果。桶 9 与桶 25 占用同一判定槽，K3 和 K4 各需重判，
合计 3 次实际准入。若桶 25 在 K3 处理期间退役，K4 可能未命中。
同一 RPC 的结果不构成所有 key 在同一时刻的原子快照。

### 7.3 直读文件及缺桶反馈

[BucketFiles](../../../client/src/bucket_files.cpp)使用创建者 UUID 和桶号定位文件。
读、写两个缓存独立。读默认 65,536 项，写默认 1,024 项，
空闲 60 秒到期，每 5 秒检查。淘汰缓存项不强行关闭在途任务使用的句柄。
同代、同桶且范围满足合并条件时才可合并。没有 DFE 扩展时可以逐项读取，
不能从 RPC 合批数推断物理 I/O 次数。

读预算从数据面准入后起算，同样三个大小档默认 90、150、230 秒。
RPC 和等待准入另计。读到文件级缺失时，Client 按创建者和桶号去重，
异步通知原属主。属主不能仅凭反馈退役，具体复核条件见[对账](#10-对账与退出)。


## 8 全局淘汰

### 8.1 注册和选主使用不同租约

etcd 键均位于 `/moonindex/{cluster}/` 下。`epochs/U` 和
`servers/地址` 绑定同一注册租约，`gc_leader` 绑定独立的选主租约。
[EtcdGcBackend](../../../src/etcd_gc_backend.cpp)将 Leader 地址和 UUID 写入键值，
用创建修订号作任期。每次续租之后还要确认键、值和租约仍匹配。

```mermaid
sequenceDiagram
    participant E as etcd
    participant L as Leader 续租线程
    participant S as 属主 Server
    participant C as 报告缓存
    participant D as Leader 决策线程
    participant P as 有界发送池
    par 选主与续租
        L->>E: 竞争独立租约或续租，再核对归属
        E-->>L: 任期与剩余 TTL
        L->>L: 检查旧截止点和新安全截止点
    and 每台机器独立上报
        S->>S: 冻结本机快照与序号
        S->>C: ReportBucketSummary，经控制处理器入缓存
        C-->>S: 确认收报，不附带策略
    and Leader 定期决策
        D->>E: 刷新 READY 成员
        D->>C: 取本轮有效摘要
        D->>D: 计算新增目标和边界
        D->>P: 按有效报告分别投递，不等整轮回包
        P->>S: ApplyEvictionPolicy，指定代际与快照
        S-->>P: 选中数、退役数、跳过数
    end
```

图中上报和策略的接收由控制处理器完成，决策线程读取共享报告缓存。
本机调用直接走处理逻辑。三个调度线程互不等待整轮完成。

- 默认 TTL 15 秒、每 5 秒续租、安全余量 3 秒。
  安全截止点为 `发出时刻 + min(确认 TTL, 请求 TTL) - 安全余量`。
  已跨过旧截止点的迟到成功不能恢复原任期。Leader 续租与归属复核各限 2 秒，
  申请和撤销租约各 2 秒，创建 Leader 键沿用 5 秒接口。
- 丢失 GC 领导权后停止该任期的新投递和离线删除，已退役任务仍可收尾。
  注册租约有效时继续普通读写、本机自保与在线对账。注册失效则停止本代服务。
- 未设置 `max_cluster_buckets` 时不计算全局淘汰目标，仍有选主、摘要上报和
  离线巡检。容量参数在线启用后可按需启动发送池，无需重选 Leader。

### 8.2 从本机桶表到等深摘要

```mermaid
flowchart TB
    SNAP["记录单调冻结时刻"] --> REF["逐片持桶表读锁收集桶引用"]
    REF --> VAL["释放分片锁，逐桶持状态锁拷值"]
    VAL --> COUNT["释放状态锁，按桶状态计数"]
    COUNT --> FILTER["选 SEALED，保护期已满且不在全局冷却中"]
    FILTER --> SORT["按命中秒、封存秒、桶号升序"]
    SORT --> AGE{"所有候选的年龄都可编码为 uint32？"}
    AGE -->|"否"| BAD["丢弃本次报告并计数"]
    AGE -->|"是"| GROUP["每 16 个取下中位项，尾组按实际长度"]
    GROUP --> LOCAL["在本机发布冻结快照，保留桶号和排名"]
    LOCAL --> LIMIT["按版本数和年龄移除过旧快照"]
    LIMIT --> SEND["发送状态计数、组代表年龄和快照身份"]
    SEND --> CACHE["Leader 对每个地址与代际只保留最新有效报告"]
```

[SnapshotAll](../../../src/local_bucket_table.cpp)先取得各桶的共享引用，
再分别读取元数据。采集不增加桶的在途准入计数。排序和发包时已释放桶表锁和桶状态锁。
[采样](../../../src/gc_policy.cpp)默认间隔 5 秒。冻结时刻取自扫描前的单调时钟，
报告秒取自扫描后的墙钟。代表年龄为 `report_time_s - last_hit_sec`。
任一候选命中秒在未来或年龄超出 32 位，整份报告作废。桶号只留在属主。

**版本数和有效期分别限制快照可用性**　[新快照发布](../../../src/gc_selection.cpp)时，
若保留量超过 8 份或最旧与最新版本的冻结时间差超过 15 秒，就从最旧版本开始移除。
两项都是可配置上限。即使版本仍在，执行时也要检查当前年龄。
例如将上报间隔改为 1 秒，其余保持默认，若从第 0 秒起每秒成功发布一份，
第 8 秒发布第 9 份时，第 1 份已被移除。此时引用第 1 份的策略会被拒绝。

例如 35 个候选分成 16、16、3 三组，代表的本地排名是 8、24、34，
权重分别为 16、16、3。在协议中发送 3 个年龄，Leader 可从候选数和组长重建权重。

[报告缓存](../../../src/gc_reports.cpp)按地址、代际与序号校验。
首次决策要等非空成员集合全部有有效报告。进入就绪后，
缺报或过期成员可不参与本轮，仍有效的旧报告可以复用。
换任期、改变组长或成员集合变空会重置首轮覆盖状态。同址换代不继承旧进程的报告。
Leader 按接收时间判定报告年龄，属主按更早的冻结时间判定快照年龄，
所以发送时看似有效的请求仍可能在执行端被拒绝。

### 8.3 先算新增退役目标，再算冷热边界

默认每 30 秒，Leader 从同一配置版本读取容量 C、高水位比例和每轮比例。
以下以默认比例说明。在线计数仅取本轮有效报告。离线残留使用巡检最近发布的
`offline_uncleaned_buckets`，该值可能漏计未能枚举的目录，详见第 10.2 节。
同一个数同时计入占用量 T 和待清理量 P。

```text
T = ACTIVE + SEALED + 未删盘的 RETIRING + 未删盘的 CLEANING + 离线残留
P = 未删盘的 RETIRING + 未删盘的 CLEANING + 离线残留
H = floor(C × 85 / 100)
R = ceil(C × 10 / 100)
M = 本轮有效报告里的合格候选总数
```

```mermaid
flowchart TB
    A{"是否已配置容量 C？"} -->|"否"| N["不下发全局策略"]
    A -->|"是"| B{"T 大于 0 且达到 H？"}
    B -->|"否"| N
    B -->|"是"| D["C 为 0 时取 T，否则取 R + min(T - H, R)"]
    D --> P["扣除 P，得到新增目标 D，最低为 0"]
    P --> K["K 取 D 和 M 的较小值"]
    K -->|"K 为 0"| N
    K -->|"K 等于 M 且大于 0"| ALL["ALL · 全部合格候选"]
    K -->|"K 在 0 与 M 之间"| CUTOFF["CUTOFF · 多路归并代表，选统一边界"]
```

**容量例子**　假设 C 为 1000，T 为 870，其中 20 个 RETIRING、
10 个 CLEANING 和 15 个离线残留。水位是 850，基础目标为 100，
超出水位的 20 桶也计入初始目标。扣除 45 后需要新增退役 75 个。
若只有 40 个候选，本轮发 ALL，缺额 35。若 T 不变且待清理数已达 120，
本轮不新增退役。超水位的追加量至多为 R，实际选中数受采样影响。
显式配置 C 为 0 会尽量回收全部可选桶，和省略配置的效果相反。

**边界例子**　假设两个属主的最冷组各有 16 个候选，甲的首组代表命中秒为
100，乙为 110，甲的第二组代表为 120。若 K 为 20，先消耗甲的权重 16，
再选乙的首组代表为边界。各机按实际候选与边界比较，并非每机固定淘汰 10 个。

[FindCutoff](../../../src/gc_policy.cpp)用小顶堆归并各机有序代表，
排序键为 `(last_hit_sec, server_epoch, local_rank)`。
累计权重首次覆盖 K 的代表给出边界。属主对自己的完整冻结列表做包含等号的
前缀选择。分组近似、并发命中和退役复核都会使实际数量偏离 K，
因此应分别看计算目标、选中数和成功退役数。

### 8.4 Push 和切主保护

[GcCoordinator](../../../src/gc_coordinator.cpp)只保留小型策略请求进入发送队列，
不把整轮直方图交给工作线程。队满直接拒绝。出队复核任期和报告时效，
远端建连与调用默认共用 2 秒。超时结果未知，不改投。下一轮重新计算。

[LocalEvictionState](../../../src/gc_selection.cpp)在属主执行以下检查。

1. 核对接收者 UUID、注册租约和任期。远端属主还会重读 Leader 键。
   这次查询只能确认当时的归属，执行中还要检查本机已观察到的任期。
2. 串行登记严格递增的轮次，再按 `report_seq` 找快照。已登记的轮次即便
   快照缺失也已消费。有效期取本地和报文上限中较小者，不能改用新快照。
3. 在指定快照上选前缀。每个桶关门前在状态锁内再查授权、保护期、
   冷却和命中秒。已变热的桶跳过并冷却一个摘要周期，不补选。
   如果任期失效或快照过期，停止尚未执行的部分。
4. 回包给出选中、退役和跳过数量。回包不会等清表或删盘结束。

## 9 本机退役与回收

### 9.1 四种触发，共用退役入口

| 触发原因 | 可选桶 | 关门前额外检查 |
| --- | --- | --- |
| 全局策略 | 合格 SEALED | 任期、轮次、快照时效、冷却、最新热度 |
| 本机低利用率回收 | 保护期已满、有效字节占比低于阈值的 SEALED | 复核低利用率类别。热度参与排序，单纯变热不阻止本路径退役 |
| 本机内存自保 | 保护期已满的 SEALED | 同时复核热度和利用率类别 |
| Client 反馈或本机对账确认缺桶 | ACTIVE 或 SEALED | 确认原共享路径可信、桶文件确实缺失，复核本代授权，跳过物理删除 |

[LocalMemoryGuard](../../../src/local_memory_guard.cpp)默认每秒评估
`max(进程 RSS, 活跃与缓存 Slab 字节 + 正向目录字节 + 固定开销)`。
Linux 从 `/proc/self/statm` 读取 RSS，读不到时按 0 处理。
低利用率和内存自保都在本机运行，不需要全局容量配置。

```mermaid
flowchart TB
    M["评估有效内存"] --> HARD["达到 95% 拒绝新 Start，低于 95% 解除"]
    HARD --> H["达到 85% 开始自保，降到 75% 及以下停止"]
    H --> SCAN{"本机自保中，或低利用率扫描到期？"}
    SCAN -->|"否"| WAIT["等待下轮评估"]
    SCAN -->|"是"| HEAP["扫描保护期已满的 SEALED，构建一份候选堆"]
    HEAP --> LOW["优先低利用率，默认低于 5%，最多退役 4 个"]
    LOW --> SELF{"仍处于本轮自保状态？"}
    SELF -->|"否"| WAIT
    SELF -->|"是"| MEM["清空闲 Slab 缓存，从剩余堆最多再退役 8 个"]
    MEM --> WAIT
```

低利用率阈值为 0 时关闭该路径。启用时首次评估可扫描，之后无内存压力时
默认至少相隔 30 秒。自保期间允许提前扫描。堆按低利用率优先、命中秒、
封存秒和桶号升序排列。两个批量上限分别统计成功退役数。
硬拒写只拦截新 Start，读和已有分配的终态仍能处理。

### 9.2 从逻辑失效到物理释放

```mermaid
flowchart TB
    C["取桶引用并进入状态锁"] --> V{"是否通过本路径复核？"}
    V -->|"否"| SKIP["保持原状态或跳过已退役桶"]
    V -->|"是"| R["置 RETIRING，停止新准入"]
    R --> D["释放授权，等在途桶准入清零，记录 retired_at"]
    D --> A["A · 清表线程按分片精确删除"]
    D --> MISS{"已确认文件缺失？"}
    MISS -->|"是"| B["B · 文件侧完成"]
    MISS -->|"否"| DELAY["以排空时刻计，默认等待 30 秒"]
    DELAY --> UNLINK["复核租约、挂载和目录，再 unlink"]
    UNLINK -->|"注册失效"| OFF["停止本代删盘，留给离线巡检"]
    UNLINK -->|"成功或文件已缺失"| B
    UNLINK -->|"可重试失败"| CLEAN["转 CLEANING，默认 5 秒至 300 秒指数退避"]
    CLEAN --> UNLINK
    A --> FREE["归还本桶的 Slab，标记内存侧完成"]
    FREE --> BOTH["两侧均完成后移出桶表"]
    B --> BOTH
```

[TryRetire](../../../src/local_bucket_table.cpp)对需要复核热度或类别的候选，
只在无在途准入时短暂置检查位，抢占失败便跳过。复查不通过时清检查位并唤醒等待者。
缺桶退役允许直接关闭新准入并等已有操作排空。
只有从 ACTIVE 退役才需要清除对应 Lane 的活跃桶引用。

[LocalReclaimExecutor](../../../src/local_reclaim_executor.cpp)按桶号去重提交。
两路可以任意顺序完成。普通删盘按本机到期堆和工作线程数控制。
本机注册失效后停止继续删盘，残留留给离线目录清理。

### 9.3 为什么清表要按分片分组

```mermaid
flowchart TB
    S["已排空的桶持有 Arena"] --> W{"能否准备分组工作区？"}
    W -->|"否"| FALL["逐条定位分片，逐条加锁"]
    W -->|"是"| LIST["遍历旧记录，按完整 key 哈希挂到分片链表"]
    LIST --> ONE["一次取一片的写锁，每段最多 64 条"]
    ONE --> CHECK["逐条检查正向指针是否仍等于旧槽位"]
    FALL --> CHECK
    CHECK -->|"相同"| DEL["摘除并后移填洞"]
    CHECK -->|"已替换或撤销"| KEEP["保留当前映射"]
    DEL --> NEXT["释放本段锁，继续其余记录"]
    KEEP --> NEXT
    NEXT -->|"所有记录完成"| END1["归还 Slab"]
```

[CleanupRetiredBucketImpl](../../../src/object_index.cpp)用分片头、触及分片列表和
旧记录链接组织临时工作区。触及分片少于总数的四分之一时只走触及列表，
否则按分片顺序检查非空链。若一个分片有 130 条待检查旧记录，正常分组路径
需分 3 段持锁。段间允许前台读写穿插，每条仍需核对旧指针。
归还空闲池与操作系统 RSS 下降是两个不同观测时刻。


## 10 对账与退出

### 10.1 在线目录由各属主独立核对

```mermaid
flowchart TB
    A["本机 READY 且注册有效"] --> SAFE{"原共享挂载、根标识和本代目录可信？"}
    SAFE -->|"否"| STOP["停止本轮，保留文件和索引"]
    SAFE -->|"是"| Q["先快照预建池取号边界与保护集合"]
    Q --> SCAN["完整枚举本代目录，再取得桶表快照"]
    SCAN -->|"读异常或扫描不完整"| STOP
    SCAN -->|"可信"| DIFF["排除创建中、待用、交接和回收中的桶"]
    DIFF -->|"有索引无文件"| STATE["只复核 ACTIVE 或 SEALED"]
    REPORT["Client 按创建者报告缺桶"] --> STATE
    STATE --> COOL{"同桶的缓存结果仍在冷却期？"}
    COOL -->|"是"| REUSE["复用结果，不再探测"]
    COOL -->|"否"| PROBE["移除本桶过期记录，再探测文件"]
    PROBE -->|"连续两次确认缺失且授权有效"| RET["本机退役并清索引，跳过删盘"]
    PROBE -->|"文件恢复或结果不确定"| KEEP["保留现状"]
    DIFF -->|"有文件无索引"| AGE["记录首次发现时刻"]
    AGE -->|"跨轮仍存在且至少 30 分钟"| CHECK["再查挂载、池保护、桶表和文件"]
    CHECK -->|"仍是可信孤儿"| DEL["只补删该文件"]
    CHECK -->|"不确定"| KEEP
```

[RunOnlineReconcileOnce](../../../src/directory_reconciler.cpp)默认每 30 分钟运行。
先快照预建池可以排除扫描期间新取的桶号。枚举时文件消失导致目录变化，
最多重扫两次。完整性无法确认时放弃本轮，不能拿不完整的文件清单清索引。
新 Leader 当选不重置其他进程本机的孤儿计时。

[MissingBucketVerifier](../../../src/missing_bucket_verifier.cpp)合并同桶在途探测，
对探测得到的文件存在或复核不可用结果默认冷却 10 秒。冷却期内复用结果，
到期后同一桶再次查缓存才清除过期记录。当前实现没有向到期队列添加记录，
未再访问的记录可能留在内存中。文件缺失须在同一次复核中连续确认，
与孤儿文件的跨轮等待不同。目录可信时不设差异比例熔断，也没有每轮修复数量上限。
例如本机 1000 个有效桶里缺 100 个，全部进入复核，最终只退役复核通过的桶。

### 10.2 离线目录由 Leader 复核

```mermaid
flowchart TB
    S["Leader 巡检规范的 epoch 目录"] --> L["线性一致读取 epochs 前缀"]
    L -->|"读取不可信或缺少自身"| STOP["停止清理，必要时复核自身注册"]
    L -->|"代际仍在线"| LIVE["保留目录，清除离线计时"]
    L -->|"离线候选"| WAIT{"按 UUID 计时已满保护期？"}
    WAIT -->|"未满或首次发现"| COUNT["保留首次观察时间，仅尝试统计"]
    WAIT -->|"已满"| WALK["本轮扫描文件，保留目录句柄和身份"]
    WALK -->|"失败"| RESET["清除该 UUID 计时，后续重新观察"]
    WALK -->|"成功"| AGAIN{"点查代际仍离线且任期有效？"}
    AGAIN -->|"键存在或查询失败"| RESET
    AGAIN -->|"确认仍离线"| DEL["逐个核对本轮目录与文件身份并限速删除"]
    DEL -->|"目录身份不符"| ABORT["中止本轮，清除该 UUID 计时"]
    DEL -->|"文件被替换或删除失败"| LEAVE["保留失败文件，下轮重扫"]
    DEL -->|"文件处理完成"| EMPTY{"再次确认离线、目录身份和空目录？"}
    EMPTY -->|"是"| REMOVE["移除同一个空目录"]
    EMPTY -->|"否"| HOLD["保留目录"]
```

Leader 默认每 30 秒巡检一次。必须查询 `epochs/`，
因为刚占用 UUID、正在建桶的进程还没有 READY 记录。

**跨轮按 UUID 等待，本轮按文件身份复核。**
[DirectoryReconciler](../../../include/moonindex/directory_reconciler.h)
只按 UUID 保存首次观察到离线的时间。切主后清空计时。某轮发现目录消失或代际重新上线，
也会移除对应记录。[ServerMount](../../../src/server_mount.cpp)在本轮扫描后
保留目录句柄，删除前核验名称、设备号和 inode。发现目录被替换时停止本轮删除并清除相应计时。

例如第 0 秒观察到 UUID 为 U 的离线目录，第 25 秒该目录被同名目录替换。
如果第 30 秒再次巡检时仍看到 U，且两轮之间没有观察到目录消失或代际上线，
新目录可能沿用第 0 秒的计时。此时仍须通过本轮的身份与代际检查，
但无法保证新目录本身已经存在 30 秒。

所有离线目录和相邻轮次共享最近一秒的删除尝试额度。默认并发 8，
每秒最多 2048 次，失败也计入，单轮不限文件数。
本代延迟删盘、在线孤儿补删和离线清理各有独立触发条件，
不要将离线限速套到另两条路径。详见[目录对账与异常矩阵](eviction.md)。

#### 离线计数何时更新

```mermaid
flowchart TB
    A["本轮从 0 开始累加残留桶"] --> B{"逐目录处理结果"}
    B -->|"保护期内扫描成功"| N["累加白名单内的桶文件数"]
    B -->|"保护期内扫描失败"| SKIP["不计该目录，完成标记不变"]
    B -->|"到期目录扫描或点查失败"| BAD["不计该目录，标记本轮不完整"]
    B -->|"删除需重试"| PART["累加待重试数，标记本轮不完整"]
    B -->|"文件已清理"| DONE["不增加残留数"]
    N --> NEXT["继续处理其余目录"]
    SKIP --> NEXT
    BAD --> NEXT
    PART --> NEXT
    DONE --> NEXT
    NEXT -->|"到达发布点且任期有效"| PUB["发布本轮累计值，可能只覆盖部分目录"]
    PUB -->|"完成标记仍为真"| T["更新最近成功时间"]
    PUB -->|"标记为不完整"| OLD["保留原成功时间"]
```

[离线巡检](../../../src/directory_reconciler.cpp)分别维护残留计数和成功时间。
中途整轮中止时不发布本轮累计值，失主时重置残留计数。
例如保护期内两个目录分别有 20 个和 30 个文件，后一个目录未能枚举，
且没有其他异常。本轮可能发布 20 并更新成功时间。GC 会用 20 计算 T 和 P，
不能仅凭成功时间推断目录已全部统计。

### 10.3 主动下线、失主和失租

| 事件 | 当下停止的动作 | 后续处理 |
| --- | --- | --- |
| 计划退出 | 关闭新业务准入，通知调度与巡检停止 | 发布 DRAINING，排空已接收的 Start，按剩余退出预算接收同代终态。预算充足时继续排空队列、复核注册、封桶、清理未交付的预建文件并条件注销 |
| 只丢失 GC 领导权 | 旧任期的新策略投递和离线清理 | 仍持有注册租约的属主继续本机读写和回收，下一任按新报告计算 |
| 确认注册失效或安全截止已到 | 停止本代服务和依赖该权限的文件操作 | 退出进程。重启使用新 UUID，旧目录由 Leader 延迟复核 |
| 共享挂载不可确认 | 新分配、查询和有误删风险的修复 | 按挂载保护处理。同代终态仍需校验注册租约和占位，不能从挂载异常推出缺桶 |

```mermaid
flowchart TB
    S["开始下线，设置总截止点，默认预算 45 秒"] --> D["发布 DRAINING，排空已接收的 Start"]
    D -->|"失败或失租"| FAIL["中止正常下线，关闭服务"]
    D -->|"完成"| B["计算剩余预算 B，配置宽限期 G 默认 30 秒"]
    B --> W["接收同代终态，等待 B 和 G 中较短的时长"]
    W -->|"失租、到达总截止点或 B 小于 G"| FAIL
    W -->|"等满 G 且仍有预算"| F["停止入队、排空并复核归属"]
    F -->|"失败"| FAIL
    F -->|"通过"| U["封桶、停止补桶、条件注销并撤租"]
```

[生产入口](../../../src/server.cpp)将正常退出预算设为终态宽限期加注册租约 TTL，
默认为 30 秒加 15 秒。[Drain](../../../src/server_lifecycle.cpp)
在 Start 排空后重新计算剩余预算。若此前已花费 20 秒，同代终态最多再接收 25 秒，
随后按超时处理。即使拿到了完整的 30 秒窗口，后续排空和注册复核也需要剩余时间。

封存保护、退役删盘等待和退出终态宽限分别计时，
默认值为 33、30、30 秒，都可能短于大批次 DFS I/O。
迟到的终态可能被拒绝，已拿到位置的读可能冷打开失败。
需要分别验证文件删除、句柄最终关闭以及 DFS 物理空间释放。

## 11 运行时核对入口

```bash
moonindex_server cli --command=list_params --pretty=true
curl -fsS http://127.0.0.1:9104/health
curl -fsS http://127.0.0.1:9104/metrics/summary
curl -fsS http://127.0.0.1:9104/metrics
```

- [jemalloc 启动检查](server-environment.md#jemalloc-构建与启动检查)只在启动时读取一次。
  Linux 下桶记录的 Slab 仍由 `mmap` 和 `munmap` 管理。
  本机内存自保继续取 RSS 与逻辑用量的较大值。
- [配置管理](server-config.md)可查询 77 项，其中 27 项可在线修改。
  在线更新按名称单项校验，仅发布本进程内存快照，不写启动 JSON，
  不向其他 Server 广播。省略 `--value` 即恢复内置默认值。
- HTTP 默认无令牌。关闭指标不会关闭管理接口。仅本机使用时可绑定回环地址，
  跨机采集应限制访问范围。完整接口包含 RPC、队列及索引等细节，
  摘要适合检查就绪、租约、内存、GC 和目录情况。
- [24 条告警规则](../../../monitoring/moonindex.rules.yml)与
  [指标导出](../../../src/prometheus_metrics.cpp)配套。RPC 成功反映批级状态，
  逐 key 结果单独查看 `moonindex_read_keys_total` 和 `moonindex_write_keys_total`。
  [撤销和覆盖空洞](write-path.md)按原占位对齐后的长度累计。Client 的
  [限流与读写句柄](client-modes.md#6-观察指标和联调范围)随本地快照导出。
  读写缓存分别在各自锁内更新数量，采集快照时无需遍历缓存。
  DFS 后端读写带宽、I/O 大小和延迟由[内嵌 Client 快照](client-modes.md#6-观察指标和联调范围)
  提供。读取量按后端完成结果累计，后续 CRC 失败单独计错。Server 只掌握元数据请求和桶分配情况。

### 完整指标和摘要的采集开销

```mermaid
flowchart TB
    A["HTTP 抓取"] --> B["读取已有计数与 GC 决策快照"]
    B -->|"摘要接口"| S["返回核心指标，跳过桶表遍历"]
    B -->|"完整接口"| F["补充 RPC 和资源明细"]
    F --> L["逐片尝试获取桶表读锁，遍历桶状态和 Arena 用量"]
    L -->|"全部成功"| OK["附带桶状态与 Arena 使用量样本"]
    L -->|"锁竞争或读到不一致的容量"| OMIT["本次省略这组样本，其余指标照常返回"]
```

[Server 概览](eviction.md#server-概览)直接读取本机原子计数。每批 Start 汇总成功分配的
对齐长度与批首间隙，返回前发生异常也保留已占用前缀。EndV2 汇总实际发布的有效字节。
[回收执行器](../../../src/local_reclaim_executor.cpp)只在桶表移除成功后扣减该桶使用量，
处理清表和删盘任意先后顺序。每 10 秒的概览日志复用同一采集函数，不在业务线程拼接文本。
关闭指标同时关闭周期概览，不影响参数和健康接口。

两个接口读取 GC 容量指标时都不重新计算淘汰目标，也不扫描 DFS 目录。
完整接口额外调用 [TryArenaUsage](../../../src/local_bucket_table.cpp)。
如果有分片拿不到读锁，或者某桶的已用字节大于采样到的分配字节，
本次不会导出 `moonindex_buckets`、`moonindex_arena_used_bytes` 和
`moonindex_arena_fragmentation_bytes`。缺样不能当成零值。

### 关键交错的代码与测试

| 要检查的问题 | 生产实现 | 对照用例 |
| --- | --- | --- |
| 批量读取发生桶号判定槽冲突，是否复用错误结果 | [读处理器](../../../src/data_handlers.cpp) | [数据处理测试](../../../tests/moonindex_data_handlers_test.cpp) |
| 槽位已被重写，旧桶清表会不会删掉新值 | [对象索引](../../../src/object_index.cpp) | [索引测试](../../../tests/moonindex_object_index_test.cpp) |
| 待删量覆盖本轮目标后是否继续淘汰 | [容量决策](../../../src/gc_policy.cpp) | [策略测试](../../../tests/gc_policy_test.cpp) |
| 慢节点、切主和快照过期如何处理 | [GC 调度](../../../src/gc_coordinator.cpp) | [调度测试](../../../tests/moonindex_gc_coordinator_test.cpp) |
| 低利用率和内存自保是否分别限量 | [内存保护](../../../src/local_memory_guard.cpp) | [本机回收测试](../../../tests/moonindex_local_memory_guard_test.cpp) |
| 目录更换、桶交接和限速如何处理 | [目录对账](../../../src/directory_reconciler.cpp) | [目录测试](../../../tests/moonindex_directory_reconciler_test.cpp) |
| 参数查询、修改和恢复是否一致 | [参数实现](../../../src/server_settings.cpp) | [配置测试](../../../tests/moonindex_settings_test.cpp) |
