# MoonIndex 单副本 · 整体架构设计

[返回文档目录](../../README.md)

MoonIndex 为推理引擎提供跨节点共享的 DFS 层 KV Cache。
每台 MoonIndex Server 在本机内存中独占管理自己创建桶的正反向索引，
Mooncake Client 直接读写共享 DFS 桶文件。
**对象按前缀窗口单点选址，索引由属主本机独占维护，空间按桶本机闭环回收。**

本文描述各组件职责、启动顺序与正常请求路径。具体参数基线见
[设计基线](baseline.md)，协议细节与异常恢复在各模块详设中展开。

**与 Mooncake Store 的复用边界。** MoonIndex Server 沿用 Store 的字段语义与错误码数值，
在 `mooncake::moonindex` 命名空间内独立定义协议与类型，
不链接 `mooncake-store/` 目录中的头文件、源码或库。
Client 在适配层将 MoonIndex 报文映射到既有对外接口，
复用统一 Buffer、批量文件 I/O 与副本描述符；L4 故障与限流均不阻塞或回滚 L3 内存副本。

## 1. 系统边界与设计目标

- **去外部数据库，单机内存自治。** 去掉 FDB/TiKV，面向百亿级存活 key，
  每台 Server 仅持有本进程当前 UUID 创建的桶及单份正反向索引。
  集群内不存在跨进程共享桶引用、异步复制或恢复窗口。
- **保留前缀窗口的 I/O 局部性。** 同一前缀窗口（默认 `W = 8`）路由至唯一目标节点，
  由单条 Allocation Lane 顺序追加到 4 GiB 桶的连续对齐区间，减少网络扇出与磁盘随机小 I/O。
- **缩短前台等待与单跳查询。** 隔离读写与后台资源。写入方完成本地 Buffer 拷贝与入队即返回；
  读取与存在性查询单跳查本机内存，未命中直接返回 `MISS`，无二次跳查放大。
- **可控容量与单机自保。** GC Leader 汇总各端轻量封存桶摘要并下发全局 LRU 淘汰指令，
  同时每台 Server 具备独立的两档本地内存防线，避免热点偏斜或切主期间触发 OOM。
- **适用语义。** 面向同一命名空间下不可变、可重算的 KV Cache。
  单台故障仅丢失该机负责的约 `1/N` 窗口命中，由上层推理引擎重算回填。

## 2. 集群架构

```mermaid
flowchart TB
    E["推理引擎 / CakeBox"] --> L3["Mooncake L3 内存池"]
    E --> C["Mooncake Client (窗口 HRW · 扁平合批 · 本地熔断)"]
    C -->|"扁平写入 / 单跳查询 / 缺失反馈"| S1["Server 1 (独占 UUID1 桶索引 · Lane · 本机回收)"]
    C -->|"其他窗口直达"| S2["Server 2 (独占 UUID2 桶索引 · Lane · 本机回收)"]
    C -->|"其他窗口直达"| S3["Server 3 (兼任 GC Leader · 亦服务本机窗口)"]
    C ==>|"直接读写授权区间"| DFS[("ParaStor (root/epoch_UUID/bucket_ID.data)")]
    S1 -.->|"5s 封存桶摘要"| S3
    S2 -.->|"5s 封存桶摘要"| S3
    S3 -->|"EvictBuckets(term, ids[])"| S1
    S3 -->|"EvictBuckets(term, ids[])"| S2
    S1 -->|"属主排空等满 30s unlink"| DFS
    S2 -->|"属主排空等满 30s unlink"| DFS
    S3 -->|"30s 离线 epoch 目录清理 · 30min 在线全量对账"| DFS
    ETCD[("etcd (仅成员租约与 GC 选主)")] -.->|"Watch + 30s 兜底 (仅 servers/)"| C
    ETCD -.->|"epochs/ + servers/ 注册租约"| S1
    ETCD -.->|"epochs/ + servers/ 注册租约"| S2
    ETCD -.->|"注册租约 + gc_leader 选主"| S3
```

图中 Server 3 兼任 GC Leader，同时继续处理前台读写与本机桶回收；任意 `READY` Server 均可当选。
etcd 彻底退出数据面与淘汰状态机，常态零业务事务写入。
Client 仅订阅 `servers/`，完全不感知或发现 `gc_leader`。

### 2.1 组件与职责

| 组件 | 职责 |
| --- | --- |
| Mooncake Client | Watch + 30 秒兜底刷新 `READY` 成员，按前缀窗口算无权 HRW 第一名并扁平合批，管理统一 Buffer 与 fd 缓存，直读写 DFS |
| MembershipManager | 两步原子注册 `epochs/{uuid}` 与 `servers/{ip:port}=READY`，维持 15 秒租约与 12 秒本地自停监控，处理 `DRAINING` 优雅撤租约 |
| Read Pool | 批查本机 `ObjectIndex`，原子刷新本机桶 `last_hit_sec`，单跳返回位置或 `MISS` |
| Write Pool | 按 Allocation Lane 分配 4 GiB 桶连续对齐区间并写本机 `PENDING`；独立保底池处理本代 `BatchPutEnd`（`END`/`REVOKE`） |
| Local Reclaim Executor | 接收 Leader 下发的 `EvictBuckets` 或本地内存自保触发，本机桶锁置 `RETIRING`、并行执行异步扫 `BucketArena` 清表与等满 30 秒 `unlink` |
| GC Leader | 一台 `READY` Server 兼任；接收 5 秒封存桶摘要、每 30 秒全局 LRU 选桶并单点下发属主；每 30 秒巡检离线 `epoch_*` 顶层目录，每 30 分钟执行在线桶全量对账 |
| etcd | 保存 `epochs/{uuid}`、`servers/{ip:port}` 注册租约及 `gc_leader` 选主租约，不存位图或淘汰任务 |
| ParaStor（DFS） | 按 `root/epoch_{server_epoch}/bucket_{bucket_id:06d}.data` 存储共享不可变桶文件 |

下表区分 Client 对外接口与 MoonIndex 内部 RPC：

| Client 对外接口 / 内部动作 | MoonIndex RPC | 目标与职责 |
| --- | --- | --- |
| `BatchPut` 前台占位 | `BatchPutStart` | 发往 HRW 第一名，扁平 key 列表分配位置并写入本机 `PENDING` |
| `BatchPut` 后台写盘完成 | `BatchPutEnd` | 固定发回原分配进程（核对同代 UUID），逐项执行 `END` 发布或 `REVOKE` 撤回 |
| `BatchQuery`、`BatchGet` | `BatchGetReplicaList` | 发往 HRW 第一名，单跳返回已发布位置与可选校验值，命中计热 |
| `BatchIsExist` | `BatchExistKey` | 发往 HRW 第一名，仅判断存在性，不读文件、不计热 |
| 读保护期内遇 `ENOENT`/`ESTALE` | `BatchInvalidateDfsBuckets` | 异步定向发回原返回位置的属主 Server，核验挂载与 `stat==ENOENT` 后本机置 `RETIRING` |
| GC 全局选桶下发 | `EvictBuckets` | GC Leader 定向发往桶属主（携带 `term` 与本地 `bucket_id` 列表） |

### 2.2 单机并发模型与两档内存防线

- **线程与队列隔离。** RPC I/O 线程只做轻量参数、目标 UUID 与本地租约校验及队列分发，不等待锁竞争、后台清表或文件 I/O。Read Pool、Write Pool（`BatchPutStart` Lane 与独立保底的 `BatchPutEnd` 队列）、摘要上报与本地回收 Executor 使用独立线程池与有界队列，队列饱和直接快速失败。
- **Lane 与共享预建桶池。** 每台 Server 默认配备 2 条 Allocation Lane（可配置），每条 Lane 独占 1 个 4 GiB `ACTIVE` 桶，共享单机预建桶池（默认 `2 × Lane = 4` 个预建桶）。每个目标子批进入一条 Lane 串行推进内存尾指针，不同 Lane 并行并通过 key 条带锁协调同 key 互斥。
- **两档本地内存自保防线。** 因任意桶无跨机外部引用，单台 Server 在热点偏斜或 Leader 切主期间可独立保护进程内存：
  1. **高水位异步自保（默认 85%，即 170 GB）**：触线后自主按本地 LRU 挑选 `SEALED ≥ 33 s` 冷桶置 `RETIRING`，复用同一套本机回收执行器释放内存与磁盘；
  2. **硬上限拒写保护（默认 95%，即 190 GB）**：若写入速率持续高于清表速度导致逼近硬线，立即拒绝新 `BatchPutStart` 快速失败防 OOM，但继续放行在途 `BatchPutEnd`、读请求与后台清表，待内存回落后自动恢复。

### 2.3 启动顺序与身份注册

```mermaid
flowchart LR
    INFRA["1. 基础服务就绪 (etcd 连通 · ParaStor 挂载校验)"] --> EPOCH["2. 生成 UUID v4 · 申请 15s Lease · 原子写 epochs/UUID"]
    EPOCH --> POOL["3. 创建 root/epoch_UUID/ · 各 Lane 激活 1 桶 + 4 预建桶"]
    POOL --> READY["4. 原子写 servers/IP:Port = READY (无 STARTING 态)"]
    READY --> CLIENT["5. Client 通过 Watch + 30s 兜底发现并开始路由"]
```

- **两步注册、无 `STARTING` 态。** Server 启动先申请 etcd Lease 并原子写入 `epochs/{uuid}`，使 GC Leader 的 30 秒顶层目录巡检立即识别该目录为在线代际，杜绝启动建桶较慢时被误判为离线孤儿。本地建好 `root/epoch_{uuid}/`、激活各 Lane 首桶并备齐共享预建桶池后，再原子写入 `servers/{ip:port} = {"server_epoch": uuid, "state": "READY"}` 对外放流。Client 只看 `servers/`，视图中不存在 `STARTING` 态。
- **优雅下线与租约自停。** 计划下线时先发布 `DRAINING` 关闭新入口、释放 GC 领导权并排空短时在途请求，随后主动注销双键并撤销 Lease，使 Client Watch 秒级切流。运行期本机单调时钟距上次成功确认续租满 12 秒（提前 3 秒安全余量）即停服退出，重启强制生成新 UUID 与新目录，永不接管旧桶尾指针。

### 2.4 服务发现与前缀窗口路由

Client 订阅 etcd `servers/` 前缀 Watch，并保留 30 秒全量轮询兜底；连接断开或收到拒绝时立即做本地快速熔断摘除，将故障感知压缩至秒级。

推理引擎从前缀链 root 起按固定窗口（默认 `W = 8`）提供窗口首 key；缺失首 key 的段仅对该段退化为逐 key 选址，其余段继续按窗口选址。Client 在单次调用内固定同一份 `READY` 快照，用 `XXH3_64` 无权 Rendezvous 哈希（HRW，首版不引入权重）对 `server_id`（规范化 `IP:Port`）打分，仅取第一名作为唯一目标，并将落到同一 Server 的多个窗口拍平为扁平 key 列表一次发出。业务 RPC 失败或超时均直接返回错误，不换节点重试。详见 [服务发现与请求路由](routing.md)。

## 3. 写入路径

```mermaid
sequenceDiagram
    participant E as 推理引擎
    participant C as Mooncake Client
    participant S as 目标属主 Server
    participant F as ParaStor
    E->>C: BatchPut (对象与窗口首 key)
    C->>S: BatchPutStart (按 HRW 第一名扁平合批)
    S->>S: Lane 查重 · 4 GiB ACTIVE 桶追加偏移 · 写入本机 PENDING
    S-->>C: 返回 (server_epoch, bucket_id, offset, aligned_size)
    C->>C: 拷贝至统一 Buffer 并入本地异步写盘队列
    C-->>E: 返回已接收 (不阻塞推理主线程)
    C->>F: 25s 窗口内按同桶连续区间合并直写 root/epoch_UUID/bucket_ID.data
    F-->>C: 返回写盘与跨客户端可见结果
    C->>S: BatchPutEnd (定向原分配进程 · 核对同代 UUID · END/REVOKE)
    S->>S: 条带锁内核对占位与桶状态 · 置 COMMITTED 或撤回
    S-->>C: 返回完成 (本机立即可查 · 写链路完结)
```

1. **扁平占位与切桶。** 一个目标子批进入一条 Lane，按输入顺序为新对象分配对齐区间并写入本机 `PENDING` 与 `BucketArena` 反向记录。当前 4 GiB 桶放不下下一个完整对象时，将旧桶封存为 `SEALED` 并从共享预建池切换新桶；单个对象不跨桶，预留失败或写盘放弃的区间不回退尾指针。
2. **本地暂存与异步写盘。** Client 仅暂存获得分配的项，入队后即向推理引擎返回已接收。后台在自 `BatchPutStart` 前起算的 25 秒写盘窗口内，按 `(server_epoch, bucket_id)` 合并同桶连续区间直写 DFS，开启 `MOONCAKE_STORE_CHECKSUM` 时仅对有效字节计算 CRC-32C。
3. **原进程发布即完结。** Client 按原分配进程汇总本批结果（成功项 `END`、失败或超期项 `REVOKE`），定向发送一次 `BatchPutEnd`。接收端核对本进程当前 `UUID`、完整 key、原 `(bucket_id, offset)` 及桶未进入 `RETIRING` 后，将 `PENDING` 翻转为 `COMMITTED` 或删除匹配占位。发布完成即立即可查，无后台异步复制。详见 [写入路径详细设计](write-path.md) 与 [内存索引与桶状态设计](index-store.md)。

## 4. 单跳读取与本机热度

1. **单跳查本机内存。** Client 按同一窗口 HRW 规则向目标 Server 发出扁平化的 `BatchGetReplicaList` 或 `BatchExistKey`。Server 在 Read Pool 中按完整 key 查询本机 `ObjectIndex`：仅当记录为 `COMMITTED` 且对应本机桶处于 `ACTIVE` 或 `SEALED` 时命中；缺失、`PENDING` 或桶已进入 `RETIRING` 均直接返回未命中（`MISS`），永不向其他节点二次跳查。
2. **本机直接计热。** 只有 `BatchGetReplicaList` 命中时，Server 原子刷新本机桶表中该桶的 `last_hit_sec`；`BatchExistKey` 不计热、不读文件。无需跨机热度写回或数据库事务。
3. **直读 DFS 与缺失反馈。** Client 收到 `file_path`（属主 UUID 文本）与 `shard_idx`（本地 `bucket_id`）后，在自首次查询前起算的 25 秒读保护窗口内，按 `root/epoch_{server_epoch}/bucket_{bucket_id:06d}.data` 合并同桶连续区间直读 ParaStor，校验读取长度与可选 CRC-32C，按原下标还原顺序返回。若保护期内遇 `ENOENT`/`ESTALE`，清理本地 fd 缓存后异步限流定向反馈给原属主 Server 复核。详见 [读路径详细设计](read-path.md)。

## 5. 全局容量控制、本机闭环回收与双层对账

```mermaid
flowchart TD
    REP["各 Server 每 5s 上报本机封存桶摘要 (全群 < 1 MB/s)"] --> LDR["GC Leader (一台 Server 兼任)"]
    LDR -->|"每 30s 精确全局 LRU (先低利用率, 再按最老访问时间)"| CMD["按属主单点下发 EvictBuckets(term, ids[])"]
    SELF["单机内存触及 85% 高水位 (独立本地 LRU)"] --> RET
    CMD --> RET["属主本机桶锁内置 RETIRING (一步关闭读写准入, 排空微秒级查表)"]
    RET --> PA["路径 A: 异步顺序扫 BucketArena 摘除仍指向本桶的正向索引"]
    RET --> PB["路径 B: 本机单调时钟等满 30s 复核挂载后直接 unlink 桶文件"]
    PB -->|"删盘失败"| CLEAN["转入本机 CLEANING 退避队列重试"]
    LDR -->|"每 30s 低成本扫顶层 epoch_* 目录"| OFF["离线 UUID 首次确认失租满 30s 整批删目录"]
    LDR -->|"每 30min 低频调度"| REC["在线桶文件全量对账 (补删残留 · 拦截缺失异常)"]
```

- **轻量摘要上报与精准选桶。** 百亿对象均摊至 20 台后，每台仅持有约 1.53 万个本机桶。各 Server 每 5 秒上报本机封存桶摘要（全群 < 1.0 MB/s，无需跨机取 `max` 合并）。GC Leader 每 30 秒筛选封存满 33 秒的 `SEALED` 桶，先退役全部合格低利用率桶，再按全局最老访问时间补足高水位差额，并按属主分组下发 `EvictBuckets(term, ids[])`。
- **一步逻辑失效与双路并行回收。** 因集群内无其他节点引用该桶，属主在本机桶锁内将桶置为 `RETIRING` 并等待微秒级在途查表退出即完成全群逻辑失效，无需两级位图或全员 ACK。随后两条本地路径并行推进：异步扫 `BucketArena` 清理仍指向 `(本桶, 原偏移)` 的正向记录（保护退役后重写到新桶的同名 key），以及自排空时刻起按本机单调时钟等满 30 秒直接 `unlink` 文件（覆盖已发出的 25 秒读窗口）。删盘失败留在本机 `CLEANING` 退避队列幂等重试。
- **双层目录对账。** 依托 `root/epoch_{server_epoch}/bucket_{bucket_id:06d}.data` 分层布局：每 30 秒随 GC 周期低成本扫描顶层 `epoch_*` 目录并线性一致核对 etcd `epochs/`，确认离线 UUID 满本机单调时钟 30 秒（叠加旧进程提前 3 秒自停）后整批删除目录；在线桶文件的残留与缺失核对独立按低频周期（默认 30 分钟，可配置）执行，并设挂载健康校验、根目录身份校验与差异熔断保护。详见 [淘汰与 GC 详细设计](eviction.md)。

## 6. 评审边界

- **两个写入可见性时点。** `BatchPut` 返回“已接收”（数据拷贝入 Client 统一 Buffer）与属主完成 `BatchPutEnd`（对其他 Client 可查）是两个不同时点；不存在备索引复制滞后窗口。
- **单副本故障取舍。** 单台宕机或重启直接丢失该机内存索引（约 5.0% 窗口），其余 95.0% 窗口无影响；成员视图短时不一致时允许不同节点重复回填同一不可变 key，旧记录按原位置清理或随冷桶自然淘汰。
- **逻辑失效与物理释放分离。** 桶置 `RETIRING` 立即停止发放旧位置，但内存归还依赖异步清表、磁盘释放需等满 30 秒保护期；系统须分别监控待清内存、待删桶积压与实际磁盘释放速率。
- **关键实测验证项。** 单节点（含最热节点）故障下的真实连续前缀截断与 TTFT P99 影响、单机 96 B 紧凑布局的实测 RSS 与碎片率、热点偏斜下 85%/95% 两档内存自保的收敛表现，以及 ParaStor 慢 I/O 下 `3 秒提前停服 + 30 秒删盘保护期` 的安全余量。
