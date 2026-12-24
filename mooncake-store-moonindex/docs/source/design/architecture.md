# MoonIndex 整体架构设计

MoonIndex 为推理引擎提供跨实例共享的 DFS 层 KV Cache。
每台 Server 独立管理自己的桶池，Mooncake Client 直接读写共享文件。
一个桶（Bucket）对应一份文件，可容纳多个不可变对象。
**写入按批次分配，查询按 key 定位，淘汰按桶执行。**

本文描述各组件的职责和正常请求路径。异常恢复与并发保护协议
在各模块的详细设计中展开。

**与 Mooncake Store 的复用边界。** MoonIndex Server 沿用 Store 的字段设计、
错误码数值和处理逻辑，在 `mooncake::moonindex` 命名空间内独立定义协议和类型。
文中提到的 Store 类和函数供实现时参考。Server 构建不依赖 `mooncake-store/`
目录中的头文件、源码或库。Client 在适配层将 MoonIndex 报文映射到已有接口。

## 1. 设计目标

- **扩展索引容量。** 面向百亿级存活 key，将全量索引放入事务数据库，
  使 DFS 容量增长与 Mooncake Master 的内存用量解耦。
- **保留批量 I/O 的局部性。** 一个批次由一台 Server 的一条通道分配，
  尽量让相邻对象在文件中连续，便于 Client 合并读写。
- **缩短前台等待。** 隔离读写线程。写入方完成本地复制和入队即可返回，
  由后台写文件。其他 Client 只能读到已发布的对象。
- **控制容量。** 在集群范围内按最近访问时间回收冷桶。
  元数据查询以正向记录为准。文件读完后，Client 始终核对长度。
  仅在开启 `MOONCAKE_STORE_CHECKSUM` 且对象带有校验值时验证 CRC32C。

## 2. 集群架构

![MoonIndex 集群架构](image/moonindex-cluster-overview.svg)

图 1　推理引擎通过 CakeBox 使用 Mooncake Client。左侧是 DFS 路径，
右侧是内存池和 Mooncake Master 路径。Client 自己做负载均衡，
每次元数据 RPC 整批随机选择一个可用候选。文件数据直接读写 ParaStor。

图中的 Server 2 兼任 GC Leader，负责调度。各 READY Server
（含 Leader 自身）分担文件回收和索引清理，同时继续处理前台请求。
数据库内的四张逻辑表见[数据库表与事务设计](index-store.md)。

### 2.1 组件与职责

| 名称 | 职责 |
| --- | --- |
| Mooncake Client | 在推理引擎内选路，管理 Buffer，直接读写桶文件 |
| MoonIndex Server | 接收批量请求，隔离读写执行资源，访问共享索引 |
| MembershipManager | 注册地址和进程 UUID，续租并由 LeaseWatchdog 监控失效退出 |
| Read Pool | 批量查询可读位置，按桶聚合最近一次 Get 命中时间 |
| Write Pool | 调度写批次，处理空间预留和元数据发布 |
| Allocation Lane | 独占一个激活桶，切桶时从本机共享预建池取桶 |
| GC Leader | 当选的 Server 兼任，定期扫描桶状态、选桶置 CLEANING 并分发给全集群 Server 并行回收 |
| IndexStore | 定义对象查询、索引发布和桶管理等业务操作 |
| IndexStoreAdapter | 向 IndexStore 提供统一的批量读写、范围扫描和事务接口 |
| FDB 或 TiKV | 共享正向索引、桶反向索引、桶状态和桶访问时间 |
| etcd | 保存地址与在线 UUID 映射，协调 GC 选举 |
| DFS | 保存共享桶文件，供 Client 按偏移和长度访问 |

下表区分 Client 对外接口和 MoonIndex RPC。文中用 Get 和 Exist 分别指查询副本和检查存在性。

| Client 对外接口 | MoonIndex RPC | 职责 |
| --- | --- | --- |
| `BatchPut` | `BatchPutStart` | 为可写项预留位置并写入 PENDING |
| `BatchPut` 后台写入完成 | `BatchPutEnd` | 一次汇报已分配项，逐项执行 `END` 发布或 `REVOKE` 撤回 |
| `BatchQuery`、`BatchGet` | `BatchGetReplicaList` | 返回已发布副本的位置、可选校验值和读保护信息 |
| `BatchIsExist` | `BatchExistKey` | 只判断是否存在，不读文件、不计热度 |

各 Server 内置 `IndexStoreAdapter`，按部署选择 FDB 或 TiKV。
读写共享同一份正向索引，后台把 Get 命中时间合并到独立的桶访问时间表。

![基础服务、Server 和 Client 的启动顺序](image/moonindex-startup.svg)

图 2　etcd、所选数据库和 ParaStor 全部就绪后才启动 Server。
注册成功先进入 STARTING。每条 Lane 激活一个桶、备足共享预建池后，
Server 才发布 READY。此后允许启动 Client，读写无需等待 GC 选主。

### 2.2 服务发现与路由

每次启动生成新的 UUID v4 作为 `server_epoch`。Server 在同一 etcd 事务中
注册 `servers/{IP:Port}` 和 `epochs/{UUID}`，两键共用一个 Lease。
地址冲突时等待，UUID 冲突时在注册成功前重新生成。注册成功后，进程
终生使用该 UUID。若确认失租或超过本地续租安全期限，停止准入、分配、
建桶和 GC，退出进程。外部管理器拉起新进程，新进程使用新 UUID 和新桶池。

Mooncake Client 启动时直接查询 etcd，随后每 30 秒全量刷新成员列表。
Client 从本地成员快照中筛选 `READY` 实例，排除本地已判定不可用的实例，
再从候选列表中随机选路。该快照无法保证目标实例在请求到达时仍然可用。
读写 RPC 遇到 Server 故障或超时直接返回失败，**不换 Server 重试**。
各 Server 通过 Range + Watch 跟踪成员变化。若 etcd 持续不可用，
所有 Server 都可能退出，L4 失败时上层回退重算，L3 独立运行。
详见[服务发现与请求路由](routing.md)。

- **写入。** Client 为整个 BatchPut 随机选择一个实例发起 `BatchPutStart`。
  文件写入结束后重新选路，整批至多发送一次 `BatchPutEnd`。跨桶也不拆 RPC。
  两次请求可以选中不同实例。每次请求由接收 Server 的数据库访问层
  独立切分事务，按顺序执行。
- **读取。** 每批 Get 或 Exist 随机选择目标实例。
  各实例共享权威索引，无需将读请求转发给原分配者。
  首版直接批查数据库，Server 在读路径只缓存桶访问时间。
- **维护。** 各 Server 通过 etcd 选出唯一的 GC Leader。
  各实例独立刷新桶热度，GC Leader 从数据库读取桶状态。
  前台请求无需等待热度写回或 GC 扫描。

### 2.3 单台 Server 的并发模型

RPC I/O 线程只做轻量校验和分发，不等待数据库事务或文件操作。
Read Pool 和 Write Pool 分别使用独立工作线程和有界队列。
建议分别限制读写数据库请求的并发数，并给提交操作保留额度，
防止新预留积压导致已写完的对象迟迟无法发布。

写线程池按分配通道（Allocation Lane）组织写并发。
每台 Server 默认有 **2 条独立通道**，并发数可配置；
每条通道独占 **1 个激活桶**，所有通道共享单机预创建桶池（目标数为
`2 × 通道数`）。默认稳态下，每台 Server 共维护 2 个激活桶和 4 个预创建桶。
预建桶不入库。激活事务同时创建 `BucketState` 和 `BucketAccess`，
初始访问时间为激活时间。桶容量和对齐粒度全群固定。

每个 `BatchPutStart` 批次只进入一条通道。同一通道依次处理批次的空间分配，
不同通道可并行。预留完成后即可分配下一批，无需等待 Client 写完文件。

## 3. 写入路径

![写入正反向索引、异步写文件与发布对象](image/moonindex-write-sequence.svg)

图 3　步骤 ④ 确认 Mooncake Client 已接收数据，调用方可复用源缓冲区。
Server A 在 `BatchPutStart` 事务中写入正向占位和反向成员。Client 写完文件后，
向随机选中的 Server B 发送 `BatchPutEnd`，由其串行执行事务。
对仍匹配的占位，`END` 将状态改为 COMMITTED，`REVOKE` 删除占位。
步骤 ⑦ 中，每个对象在其所属事务成功发布后才对其他 Client 可见。

### 3.1 整批分配与切桶

通道按输入顺序为新对象分配区间，按对齐后的长度推进内存尾指针。
尾指针不入库。分配事务结果未知时跳过对应区间，不能回退重用。
当前桶放不下下一个完整对象时，停止向旧桶分配，
从本机共享池取出一个预创建桶并激活，继续分配余下对象，后台异步补桶。
旧桶进入 SEALED 后停止新分配，已发出的有效分配仍可提交。
**单个 key 的数据不跨桶**，因此单个对象的上限受桶容量限制。

例如，激活桶还剩 6 MiB，三个对象对齐后依次占 2、3、4 MiB。
前两个对象连续占用 5 MiB。余下 1 MiB 放不下第三个对象，
第三个对象从下一个桶的起始位置分配。整个批次仍由同一条通道处理。

### 3.2 预留、异步写入与发布

1. **批量预留。** `BatchPutStart` 进入同一条 Lane。Server 进程内的 IndexStore
   按桶边界和事务预算串行执行多个事务，每个事务同时写入对应的正向
   PENDING 与反向成员。Server 汇总已确认的副本信息后一次返回。
   批内后续重复项由 Lane 跳过并返回 -703。仅向本代际的 ACTIVE 目标桶分配。
   排重不查原桶。COMMITTED 和不满 30 秒的 PENDING
   均返回 `OBJECT_ALREADY_EXISTS`（-705）。
   占位满 30 秒后，新 `BatchPutStart` 可以替换占位，旧物理区间不再使用。
2. **本地接收。** Client 将数据复制到自己的 Buffer，成功交给后台队列后，
   向引擎返回“已接收”。
3. **异步写文件。** Client 后台按桶合并相邻的授权区间，直接写入 DFS。
   Client 保留文件 I/O 正在使用的 Buffer 区间，直至写入完成。
4. **批量发布。** 对已分配项，Client 汇总可见的成功写入和放弃项，
   独立随机选路，至多发一次 `BatchPutEnd`。Server 串行分事务，只访问正向表。
   PENDING 且代际、桶号、偏移都匹配时，`END` 发布，`REVOKE` 删除。
   跳过项按成功处理。30 秒只约束覆盖，迟到提交仍可成功。
   不复核桶状态、占位时间或对象长度。出错不重发，已提交事务保留。
   写 fd 由 Client 按容量、空闲时间和 I/O 错误回收。

## 4. 读取与桶热度写回

1. Client 随机选择目标实例，发送整批 key。
   Read Pool 在同一快照中批查 `ObjectIndex`，仅 COMMITTED 命中。
   Get 和 Exist 都不查桶状态。正常清理期间，未删的已发布记录仍能命中。
2. 对于 Get，Server 返回位置、长度、可选校验值及读保护信息。
   `BatchPutStart` 和 `BatchGetReplicaList` 返回的副本中，`file_path` 仅填 `server_epoch` 的 UUID 文本，
   `shard_idx` 填本地 `bucket_id`。Client 打开文件时才按两者构造文件名。
   Client 合并同桶相邻区间，直接从 DFS 读取并校验，按原顺序返回。
   对于 Exist，Server 只返回存在性结果，Client 无需读取文件。
3. **只有 Get 命中才更新桶热度。** Exist 命中不更新访问时间。
   Server 在确认 Get 命中时记录时间，无需等待 Client 的文件读取结果。
   同一刷新周期内，同桶的多个 key 只保留最近一次访问时间。
4. **各 Server 定期批量写回。** 默认每 5 秒仅访问 `BucketAccess`。
   取本地和库中访问时间的最大值。行已删除时跳过，禁止补建。

![通过适配层写回桶热度与扫描桶状态](image/moonindex-bucket-eviction.svg)

图 4　Server A 和 B 对桶 B7 的最后一次 Get 命中分别发生在
10:01 和 10:00。B 在 10:03 的 Exist 命中不更新热度。
即使 B 后写，数据库中 B7 的最近访问时间仍为 10:01。
GC 先退役全部符合条件的低利用率封存桶。若桶数仍超过高水位，
再按 LRU 淘汰符合条件的冷桶，图中最久未访问的是 B2。

## 5. 全局容量与整桶淘汰

### 5.1 扫描与触发条件

GC Leader 默认每 30 秒分页扫完 `BucketState`，再线性一致读取
etcd `epochs/`。事务复核已离线代际的 ACTIVE 桶并封存。
确认文件缺失时走异常退役。查询失败或结果不可信时跳过孤儿判定。

先处理所有合格的低利用率桶，再以剩余 ACTIVE 与 SEALED 桶数之和
判断是否超过高水位。预建桶和 CLEANING 桶不计入水位。

例如，高水位为 90,000 个桶，当前有 40 个 ACTIVE、91,960 个 SEALED
和 500 个 CLEANING。计入水位的是 92,000 个桶，触发淘汰。
待清理文件仍可能占用 DFS 空间，需单独观察清理积压和实际剩余空间。

### 5.2 回收顺序

1. **选桶。** 仅选封存保护期已满的 SEALED 桶，默认 33 秒。
   先全部退役 `is_low_utilization` 为真的合格桶，判定方法待定。
   若仍超过高水位，按剩余候选桶的代际、桶号批查 `BucketAccess`，
   按 `last_access_s` 升序取超出数量的冷桶。候选不足时下轮重算。
2. **退役与派发。** 同一事务复核状态、改为 CLEANING、更新
   `state_changed_s` 并删除访问时间行。Leader 当轮向各 READY Server
   派发任务。不同桶可并行回收，同一桶按下述顺序执行。
3. **先清索引。** 按桶分页遍历 `BucketMember`。每批事务只删除
   代际和桶号都匹配的正向记录（含 PENDING），并删除本批反向记录。
4. **再等满 30 秒。** 确认全桶反向索引为空后开始本机单调计时。
   等待时释放执行名额，到期后重新申请。Client 的 25 秒读保护窗口从发起查询算起。重派后重新确认清空并等足 30 秒。
5. **删文件，再删状态。** 复核挂载和 CLEANING 后删除文件。
   确认文件已不存在，最终事务复核 CLEANING 和反向索引为空后删除
   `BucketState`。详见[整桶淘汰设计](eviction.md)。

## 6. 可行性与评审重点

该架构适合允许丢失回填、可以重新计算的共享缓存。
对象位置能从共享数据库按 key 查询，因此写入可以按批选择分配者，
提交和读取可以独立选路。分配通道在预留成功后即可处理下一批，
多个 Client 的文件写入可以同时进行。

下面三项需要用真实负载验证，才能判断是否达到设计目标。

| 设计取舍 | 建议验证的问题 |
| --- | --- |
| 批内连续分配 | 切桶频率多高？每批能合并为几次文件 I/O？ |
| 查询直接访问数据库 | 正常回填高峰时，读 RPC 平均延迟能否保持在 20 ms 以内？P99 和 P99.9 如何变化？ |
| 定期写回与全桶扫描 | 峰值下，一轮扫描耗时多久？热度最多滞后多久？ |

Server 写回和 GC 扫描各自按周期运行，尚未写回的访问不会出现在本轮扫描中。
评审时需同时考虑热度延迟、全桶扫描开销和前台请求延迟。

评审时对照 Get 命中率、实际文件读取量和单位时间回收的字节数。
单独观察只有 Exist 命中的桶，验证存在性查询不会推迟淘汰。
