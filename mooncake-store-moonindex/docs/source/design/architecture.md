# MoonIndex 单副本 · 整体架构设计

[返回文档目录](../../README.md)

MoonIndex 为推理引擎提供跨节点共享的 DFS 层 KV Cache。
每台 MoonIndex Server 在本机内存中独占管理自己创建桶的正反向索引，
Mooncake Client 直接读写共享 DFS 桶文件。
**Client 选址并直读写，Server 维护本代桶和内存索引。**
当前已接入注册、建桶、分配、提交、撤销、查询、缺桶复核及下线排空。
容量保护、回收和对账见第 5 节。跨模块实现和 L4 差异见[实现详设](implementation.md)。

本文描述各组件职责、启动顺序与正常请求路径。具体参数基线见
[设计基线](baseline.md)，启动配置、在线修改与回滚见[Server 参数管理](server-config.md)。

**与 Mooncake Store 的复用边界**　 MoonIndex Server 沿用 Store 的字段语义与错误码数值，
在 `mooncake::moonindex` 命名空间内独立定义协议与类型，
不链接 `mooncake-store/` 目录中的头文件、源码或库。
Client 在适配层将 MoonIndex 报文映射到既有对外接口，
复用统一 Buffer、批量文件 I/O 与副本描述符。L4 失败不回滚已发布的 L3 副本。

**多进程位置如何共用一次文件读写**。[PrepareDfsIo](../../../client/src/adapter.cpp)
先在本地检查 `file_path` 的创建进程 UUID 与副本 `master_epoch` 一致，
并检查分配代号非零。交给 Store 文件后端的描述符副本将 `master_epoch` 置为零，
保留路径、桶号和分配代号。专用后端绑定本地 DFS 根目录，可处理多个原进程的文件。
打开文件时不向 Server 再次确认代际。终态与缺桶反馈仍使用原进程身份。

## 1. 系统边界与设计目标

- **去外部数据库，单机内存自治。** 去掉 FDB/TiKV，面向百亿级存活 key，
  每台 Server 仅持有本进程当前 UUID 创建的桶及单份正反向索引。
  集群内不存在跨进程共享桶引用、异步复制或恢复窗口。
- **窗口局部性**。引擎可传入窗口首，Python 辅助函数以 128 项划窗。
  同窗项按同一路由键选址，同一目标子批由一条 Lane 顺序分配，空间不足时切桶。
- **缩短前台等待与单跳查询。** 隔离读写与后台资源。写入方完成本地 Buffer 拷贝与入队即返回；
  读取与存在性查询单跳查本机内存，未命中直接返回 `MISS`，无二次跳查放大。
- **容量控制**。GC Leader 汇总各机直方图，属主按本地快照选桶并复核。
  本地内存自保独立于全局选主。
- **适用语义。** 面向同一命名空间下不可变、可重算的 KV Cache。
  单台故障仅丢失该机负责的约 `1/N` 窗口命中，由上层推理引擎重算回填。

## 2. 当前集群架构

```mermaid
flowchart TB
    E["推理引擎 / CakeBox"] --> L3["Mooncake L3 内存池"]
    E -->|"完整 key 和可选窗口提示"| C["Mooncake Client"]
    C -->|"按目标拆批"| S1["Server 1 · 本代索引和 Lane"]
    C -->|"按目标拆批"| S2["Server 2 · 本代索引和 Lane"]
    C ==>|"按已分配位置读写"| DFS[("共享 DFS")]
    S1 -->|"预建本代桶文件"| DFS
    S2 -->|"预建本代桶文件"| DFS
    ETCD[("etcd")] -.->|"启动时及每 30 秒读取成员"| C
    S1 -.->|"注册和续租"| ETCD
    S2 -.->|"注册和续租"| ETCD
```

图中以两台 Server 为例。Client 只读 `servers/`，请求使用本地快照。
Server 维护本进程的注册租约，读写不依赖其他 Server 的索引。

### 2.1 组件与职责

| 组件 | 职责 |
| --- | --- |
| Mooncake Client | 按 WRH 选址、合批和回填，复用 Store 的 Buffer、文件 I/O 和预取 |
| ServerLifecycle / EtcdRegistration | 两步注册、续租复核、失租自停和下线排空 |
| Read Pool | 查本机索引，Get 命中更新热度，Exist 只查存在性 |
| AllocationLane / BucketPool | 预建、激活、分配、切桶及封存 |
| 终态队列 | 同代 EndV2 和 RevokeV2 共用处理器 |
| etcd | 保存进程身份和成员记录，两键绑定同一租约 |
| GC 和本地回收 | 选主、选桶、退役清表、延迟删盘、巡检和对账 |
| ParaStor（DFS） | 按 `root/epoch_{server_epoch}/bucket_{bucket_id:06d}.data` 存储共享不可变桶文件 |

下表区分 Client 对外接口与 MoonIndex 内部 RPC：

| Client 对外接口 / 内部动作 | MoonIndex RPC | 目标与职责 |
| --- | --- | --- |
| `BatchPut` 分配 | `BatchPutStart` | 对每个目标发一个子批，成功项占位 |
| 写入成功 | `BatchPutEndV2` | 定向原进程，按位置发布 |
| 写入失败或超期 | `BatchPutRevokeV2` | 定向原进程，撤销匹配的占位 |
| 查询位置、`BatchGet` | `BatchGetReplicaList` | 查已发布位置和可选校验值 |
| `BatchIsExist` | `BatchExistKey` | 只查存在性 |
| 缺桶反馈 | `BatchInvalidateDfsBuckets` | 定向原进程，按代际复核桶文件 |

控制面与业务报文见[单副本业务 RPC](rpc-protocol.md)。

### 2.2 单机并发模型与两档内存防线

- **队列隔离**。查询、分配、终态、缺桶反馈和控制请求各有独立的有界队列。
  每台 Server 的所有 `BatchPutStart` 共用一个队列，默认最多等待 2,048 个子批。
  队满时快速拒绝新 Start，EndV2 和 RevokeV2 仍从终态队列取出。
- **Lane 与共享预建桶池**。默认 8 个工作线程，各绑定一条 Lane，空闲时领取整个子批。
  每条 Lane 独占一个活跃桶，所有 Lane 共享 16 个预建桶。
  桶容量为启动必填项，基线取 4 GiB。详见[写入流程](write-path.md)。
- **两档本地内存自保**。内存保护独立于 GC 选主，切主期间继续运行。
  1. **高水位异步自保（默认 85%，即 170 GB）**。从封存满保护期的候选中，
     优先处理低利用率桶，同类优先较冷的桶，复用本机回收执行器释放内存与磁盘。
  2. **硬上限（95%，190 GB）**。只拒绝新 Start，保留读取和原分配终态。
     低水位配置为 75%。

### 2.3 启动顺序与身份注册

```mermaid
flowchart LR
    M["校验挂载和根标识"] --> D["各 Server 校验共享读探针，缺失时原子补建"]
    D --> U["生成 UUID，监听但不接收业务"]
    U --> E["申请租约并占用 UUID"]
    E --> H["续租，绑定共享 HTTP 端口"]
    H --> P["备齐共享池，激活首桶，再补满"]
    P --> R["发布 READY"]
    R --> V["复核保护条件，开放准入"]
    R --> C["Client 在成功轮询后纳入候选"]
```

[生产入口](../../../src/server.cpp)需要启用 etcd 支持，指定
`--cluster_id`、`--dfs_root`、`--etcd_endpoints`、`--bucket_capacity`
和可注册的 `--listen_address`。端口默认 50051，设为 0 时注册实际绑定端口。
`--check` 只检查配置，不创建探针、不连接 etcd、不建桶，不能用作启动成功的依据。

- **挂载检查**。[ServerMount](../../../src/server_mount.cpp)
  要求根目录和 `.mooncake_dfs_root_identity` 已存在且身份匹配。
  后台默认每秒探测，健康结果从探测开始最多有效 3 秒。
  失效时停止新分配和查询，暂停建桶及文件清理。同代终态仍按租约和占位检查。
- **共享读探针**。每台 Server 启动时都检查根目录下 `.health1`、`.health2`
  中各一份 1 MiB 的读探针，无需选主。仅补建缺失文件，并发创建时复核最终内容。
  文件损坏、身份不匹配或 I/O 失败时终止启动。详见[启动流程](implementation.md#41-启动时先准备什么)。
- **两步注册**。[ServerLifecycle](../../../src/server_lifecycle.cpp)
  先占用 `epochs/{uuid}`，再启动[共享 HTTP 服务](server-config.md)，默认监听 `0.0.0.0:9104`。
  激活各 Lane 的首桶并补满预建池后，才发布 `servers/{ip:port}`。
  事务结果未知时回查。冲突或无法确认归属时停止本次启动。
- **计划下线**。收到信号后关闭新业务，启动退出计时并通知后台停止。发布 DRAINING，等已接收的 Start 完成。
  终态接收窗口取配置宽限期（默认 30 秒）与剩余退出预算的较小值。
  总预算默认 45 秒，无法留足窗口时按超时处理。正常路径再关闭队列、排空、
  复核归属和封桶，只清理尚未移交的预建文件，最后条件注销并撤租。
- **失租自停**。默认租约 15 秒，安全截止点从最近成功确认对应的请求发出时算起，
  默认 12 秒。失效后停服退出，重启使用新 UUID，不接管旧目录。

### 2.4 服务发现与前缀窗口路由

Client 启动时读取 etcd `servers/`，之后每 30 秒全量刷新。只有查询结果能改变选址。
断连或网络超时后，对该进程每秒最多放行一个新的 Start、Get 或 Exist 子批，收到正常回包后恢复。
End 和 Revoke 仍向原进程尝试一次，故障期间可跳过缺桶反馈。
[慢节点写入保护](write-path.md#46-异步收尾与慢节点隔离)仅暂停对应目标的新写，不改变路由。

引擎可传逐项 `route_keys`，或在支持区间的入口传 `route_hints`。
两者互斥。窗口内按指定路由键选址，未覆盖项按完整 key 路由。
Client 对 READY 成员计算 WRH，内置注册默认等权。每个路由键只选一个目标。
同目标请求合并，Server 只见完整 key。详细示例见[服务发现与请求路由](routing.md)。

### 2.5 双机测试部署

编译机兼作 SSH 跳板。本机分别经编译机进入两台测试机的
`moonindex-test` 容器。三台机器共享 `/stortest`，编译机将同一份
wheel 放在共享目录，两台测试机校验后分别安装。跳板只用于运维连接，
业务 RPC 由 Client 直接发往 etcd 注册的 Server。

使用 `scripts/variant_build.sh --moonindex` 同时打包
`moonindex_server` 和 `mooncake_client`，自动启用 etcd 支持。
两台机器使用相同集群 ID、etcd 地址、桶容量、对齐值和专用 DFS 根目录。
部署时先初始化一次根标识，安装包和日志放在桶目录外。
首次创建探针要求 Server 能写入共享目录，文件系统支持同目录硬链接。
引擎和 Client 无需准备读探针。
待 Server 注册 READY 后，从一台机器写入，另一台等待发布后读回，
逐项核对长度和内容，再反向验证。纯 MoonIndex 模式无需启动 Master。

## 3. 写入路径

```mermaid
sequenceDiagram
    participant E as 推理引擎
    participant C as Mooncake Client
    participant S as 目标属主 Server
    participant F as ParaStor
    E->>C: BatchPut，窗口提示可选
    C->>S: BatchPutStart，按目标合批
    S->>S: Lane 查重，分配偏移，写入 PENDING
    S-->>C: 返回进程代际、逐项状态和已分配位置
    C->>C: 按待写字节设置预算，拷贝至统一 Buffer 并入队
    C-->>E: 返回已接收
    C->>F: 后台直写已有桶文件
    F-->>C: 返回写入结果
    C->>S: 按原进程和动作分别发 EndV2 和 RevokeV2
    alt 非空请求跨代
        S-->>C: 批级 INVALID_WRITE，Client 展开到各项
    else 同代且通过入口检查
        S->>S: 核对占位、位置和桶准入，发布或撤销
        S-->>C: 返回逐项结果
    end
```

1. **占位与切桶**。每个目标子批由一条 Lane 依次分配，写入 PENDING。
   放不下下一个完整对象时先封存再切桶。单个对象不跨桶，失败不回退尾指针。
2. **暂存与异步写入**。Start 返回后，Store 按待写有效字节计算 DFS 预算，
   包括暂存、排队和写入。默认按大小分为 110、230、390 秒。
   暂存失败时该子集不写盘。入队成功只表示已接收。
3. **原进程发布**。未超期时按写入结果区分成功和失败，超期时整个写上下文撤销。
   每个原进程的每种非空动作只尝试一次。接收端核对本代 UUID、完整 key、
   桶号、偏移和桶状态，只有仍匹配的 PENDING 可发布或撤销。
   详见[写入路径](write-path.md)与[内存索引](index-store.md)。

## 4. 单跳读取与本机热度

1. **单跳查本机内存**。Get 和 Exist 按同一选址规则查询目标 Server。
   只有 COMMITTED 且桶仍为 ACTIVE 或 SEALED 才命中。未命中不探测其他节点。
   RPC 失败返回错误。
2. **本机直接计热。** 只有 `BatchGetReplicaList` 命中时，Server 原子刷新本机桶表中该桶的 `last_hit_sec`；`BatchExistKey` 不计热、不读文件。无需跨机热度写回或数据库事务。
3. **读取和缺桶**。Client 用进程 UUID 和桶号定位分层路径，复用 Store 动态读超时，
   校验有效长度和可选 CRC-32C，按原下标回填。遇 `ENOENT` 或 `ESTALE` 时
   按原代际异步反馈，由 Server 复核桶文件。详见[读路径](read-path.md)。

## 5. 全局容量控制、本机回收与双层对账

选主续租、上报和决策独立调度。决策线程通过有界发送队列主动下发策略，
不等待整轮回包。在线目录由各 Server 独立核对。

```mermaid
flowchart TD
    REP["各 Server · 每 5 秒容量和等深摘要"] --> LDR["GC Leader"]
    LDR -->|"已配置容量，默认每 30 秒"| CMD["计算目标并扣除待清理桶"]
    CMD -->|"有候选且目标为正才 Push"| PICK["各属主按指定快照选桶"]
    LOW["本机低利用率回收"] --> RET
    SELF["本机 85% 自保"] --> RET
    PICK --> RET["锁内复核，置 RETIRING 并排空查表"]
    RET --> PA["异步扫 BucketArena 清理旧槽位"]
    RET --> PB["等满 30 秒并复核挂载后 unlink"]
    PB -->|"失败"| CLEAN["CLEANING 退避重试"]
    LDR -->|"每 30 秒"| OFF["离线目录巡检"]
    LOCAL["每台 READY Server"] -->|"默认每 30 分钟"| REC["本代文件与本机桶表对账"]
```

- **单轮统计与近似全局 LRU。** 水位包括 ACTIVE、全部 SEALED、未删盘的
  RETIRING 和 CLEANING，以及离线巡检最近发布的残留估计。扫描失败可能漏计。
  低利用率桶由本机独立回收。
  属主将封存满 33 秒且不在冷却中的全部候选按冷热排序，
  每 16 桶取第 8 个作代表，尾组按实长取下中位项。Leader 用各机最新有效报告
  按最大容量和配置比例计算基础目标。超出水位时按超出桶数追加，
  最多追加一份基础目标，再扣除待清理桶并计算加权分位点。
  各机查找指定版本的冻结快照，版本已被移除或过期时拒绝执行。
  常规策略不传桶号，不再请求临界区间明细。在线对账仍核对具体桶文件。
- **退役和回收**。转入 RETIRING 后拒绝新桶准入。批量读中已获准的结果仍可返回，
  DFS I/O 不计入在途准入。排空后，清表线程分组核对旧槽位指针，
  删盘线程按单调时钟默认等满 30 秒再复核并删除。失败转 CLEANING 退避重试。
  两路均完成才移出桶表。确认缺桶时只清表，不再执行删除。
- **双层目录对账**。Leader 独立巡检离线目录。首次可信确认离线后，
  按 UUID 默认至少再等 30 秒。目录和文件身份在本轮扫描后复核，跨轮不保存目录 inode。
  各 Server 在注册租约有效时独立核对本代目录，先确认原共享路径，
  再逐项处理所有差异。详见[淘汰与 GC](eviction.md)。

## 6. 评审边界

- **写入可见性**。Client 暂存入队即返回，原进程成功处理 EndV2 后才可查。
- **单副本故障**。20 台等权节点均匀分布时，单台重启预计影响约 5% 的路由键。
  成员视图短时不一致时允许不同节点重复回填同一不可变对象。
- **回收边界**。退役阻止新桶准入，已获准的读批仍可能返回原位置。清表与延迟删除分开执行。
  30 秒删除保护期可能短于慢读，33 秒封存保护期也可能短于慢写。
- **关键实测验证项。** 单节点（含最热节点）故障下的真实连续前缀截断与 TTFT P99 影响、单机 96 B 紧凑布局的实测 RSS 与碎片率、热点偏斜下 85%/95% 两档内存自保的收敛表现，以及 ParaStor 慢读跨过删盘时刻的结果与资源回收。
