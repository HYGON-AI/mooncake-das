# MoonIndex 数据库表与事务设计

每个 MoonIndex 集群使用一个事务数据库集群，部署时选择 TiKV TxnKV 或
FoundationDB（FDB）。所有 Server 共享四张逻辑表。每个 `BatchPutStart` 或 `BatchPutEnd`
只路由一次。Server 进程内的 `IndexStore` 按桶边界、对象数和字节预算切分
数据库事务，同一请求内串行执行。每笔 `BatchPutStart` 事务同时写正向占位和反向成员。
对象在对应发布事务成功后可读。**占位满 30 秒即可惰性覆盖。**

| 逻辑表 | 业务 Key | Value | 主要访问 |
| --- | --- | --- | --- |
| `ObjectIndex` | 完整 ObjectKey | 状态、代际、桶号、偏移、长度及占位开始时间或校验值 | 按 key 去重和读取 |
| `BucketMember` | `server_epoch`、`bucket_id`、完整 `ObjectKey` | 空（0 B） | 按桶前缀枚举和清理 |
| `BucketState` | `server_epoch`、`bucket_id` | 状态、状态变更时间、低利用率标志 | 分配、封存、水位、退役 |
| `BucketAccess` | `server_epoch`、`bucket_id` | 最后访问时间 | 后台热度写回和 LRU 选桶 |

![四张表如何处理同一个对象的超时重写](image/moonindex-index-layout.svg)

图 1　U1 和 U2 代表两个不同的完整 UUID，两者的本地桶号都是 1。
A 超时后在 U2 的桶中重新发布，B 仍指向 U1 的桶。
GC 清理 U1 的桶时保留 A，删除 B。仅检查桶号会误删 A。

## 1. 数据库适配层

`IndexStore` 定义 `BatchPutStart`、`BatchPutEnd`、查询和回收的事务边界。
每台 Server 内置的 `IndexStoreAdapter` 负责表名映射、编解码、
数据库连接、冲突检测和提交结果转换。同一事务可读写多张逻辑表。

| 业务接口 | 约束 |
| --- | --- |
| `BatchGet(table, keys)` | 用同一快照读取，区分缺失、空结果和错误 |
| `Put(table, key, value)` | 在当前事务内写入，不能独立提交 |
| `Delete(table, key)` | 先在事务内复核删除条件，再删除 |
| `Scan(table, range, limit)` | 只扫指定表和范围，按条数和编码字节分页 |
| `Commit()` | 区分明确成功、明确回滚和结果未知 |

`TablePrefix` 仅属于适配层的物理编码。业务方通过表名选择逻辑表，
无需拼接前缀。TiKV 适配器为四张表分配互不重叠的键前缀。
FDB 适配器使用同一数据库下的四个
[Subspace](https://apple.github.io/foundationdb/class-scheduling.html)。
不同集群共用后端时，适配器还要隔离集群命名空间。扫描到表边界即结束。

**并发校验。** 两个 Server 同时抢占同一个 key 时，双方必须在各自的
读写事务中先查再写同一条正向记录。冲突方明确回滚后重读并重新规划。
`BatchPutStart` 须保护目标桶的 ACTIVE 检查与分配写入，防止封桶后追加成员。
`END`、`REVOKE`、占位覆盖和 GC 在同一正向键上做条件更新或删除。
热度刷新只改已有访问时间行，桶退役在同一事务删除该行。

- [TiKV TxnKV 的快照隔离](https://tikv.org/docs/dev/concepts/explore-tikv-features/distributed-transaction/)
  能检测同键写冲突。只读桶状态、只写索引时，不能假定两者自动互斥。
  适配器需提供事务内锁定并复核桶状态，或等效的冲突保护。具体客户端
  支持和热点桶竞争成本是首轮验证项。
- [FDB 的事务冲突检测](https://apple.github.io/foundationdb/developer-guide.html)
  依赖读取冲突范围。写事务里的去重、桶状态校验和条件清理使用普通事务读，
  不使用跳过读取冲突检测的快照读。纯查询可以复用只读快照。

## 2. 对象与文件身份

`ObjectKey` 使用 Client 传入的完整字节串，保留配置前缀、Rank 和 K/V
后缀。业务 key 不按固定长度截断，也不以短哈希替代。下文长度按紧凑
二进制编码计算，不含物理前缀、格式版本和数据库内部开销。

### 2.1 代际和桶号独立存储

| KV 字段 | 编码 | 来源 |
| --- | --- | --- |
| `server_epoch` | UUID v4，16 B | 创建桶的 Server 本次启动并成功注册的 UUID |
| `bucket_id` | uint32，4 B | 该次注册内由各 Lane 和预建线程共享的本地自增序号 |

四张表分别保存 `server_epoch` 和 `bucket_id`，允许不同 UUID 使用相同桶号。
适配层按表列顺序编码，整数字段使用大端序，UUID 按规范文本从左至右解码为
16 字节，比较时逐字节比较。UUID 只标识身份，不能按大小推断启动先后。
下文 RPC 中 `ServerEpoch` 表示 `std::array<uint8_t, 16>`。

[路由层](routing.md)用 IP:Port 定位当前服务。`BatchPutStart`、`BatchGetReplicaList` 和 `BatchPutEnd`
使用原分配桶的 `server_epoch`，与处理请求的 Server 当前代际无关。

### 2.2 副本返回与文件定位

MoonIndex 沿用 `DistributedFSDescriptor` 的位置字段设计，独立定义 RPC 结构。
`BatchPutStart` 分配结果和 Get 命中结果
按相同规则填充副本字段。**`file_path` 只填创建桶的 `server_epoch`
的 UUID 文本，`shard_idx` 只填本地桶号。** 响应不携带文件名或挂载目录。

| 数据库字段 | 副本字段 | 示例 |
| --- | --- | --- |
| `server_epoch` | `file_path` | `"550e8400-e29b-41d4-a716-446655440000"` |
| `bucket_id` | `shard_idx` | `1` → `1` |
| `offset` | `offset` | `1048576` |
| `object_size` | `object_size` | `4096` |

现有 `shard_idx` 为有符号 32 位，限制桶号为 `1..INT32_MAX`，
耗尽时停止取号，禁止截断或回绕。MoonIndex 统一使用小写、带连字符的
36 字符 UUID v4 文本（8-4-4-4-12）。Client 校验格式、版本和变体，
拒绝非规范输入。提交和缺失桶上报将文本解析为 16 字节。

Client 打开文件时，按本地配置的 DFS 根目录和以下规则构造路径。
预创建、缺失桶复核和 GC 删除文件使用同一命名规则。所有桶位于同一目录。

```text
file_path = "550e8400-e29b-41d4-a716-446655440000"
shard_idx = 1
文件名模板   bucket_{server_epoch}_{bucket_id:06d}.data
实际文件名   bucket_550e8400-e29b-41d4-a716-446655440000_000001.data
```

FD 缓存、I/O 合并和副本比较都要同时核对两个字段。仅 `file_path` 相同
可能是同一代际的不同桶，仅 `shard_idx` 相同可能是不同代际的同号桶。
缺失桶上报分别携带代际和桶号。现有 `DfsReplicaData` 转换会丢弃
`file_path`，MoonIndex 路径须保留此字段。传统 DFS 模式沿用原有语义。

**分配身份不可复用。** 新进程使用新 UUID，不恢复旧桶尾指针。
etcd 的双键查重仅覆盖在线进程。DFS 排他创建遇到同名文件时保留原文件，
禁止截断、覆盖或删除，停用该 UUID 并退出。发现新桶与历史数据库记录冲突
也按身份冲突处理。仅[写入路径](write-path.md) §7.1 所述本 Lane
同一次激活结果未知时允许核对原记录继续。
etcd 或数据库回档时先暂停分配和孤儿清理，隔离旧进程并核对目录与索引。
UUID 不能证明恢复的元数据完整。

## 3. 四张逻辑表

### 3.1 ObjectIndex 对象正向表

**Key** 为完整 `ObjectKey`。同一 key 至多有一个当前位置。
Value 首字节区分两种编码，末尾字段随状态变化。

| 字段 | 编码 | PENDING | COMMITTED |
| --- | --- | --- | --- |
| `state` | uint8 | 0，`PENDING`（写入中） | 1，`COMMITTED`（已发布） |
| `server_epoch` | UUID v4，16 B | 创建桶的注册代际 | 保留原值 |
| `bucket_id` | uint32 | 本地桶号 | 保留原值 |
| `offset` | uint64 | 桶内字节偏移 | 同一偏移 |
| `object_size` | uint64 | 原始长度，字节 | 同一长度 |
| `put_start_time_s` | uint64 | 占位开始时间，Unix 秒 | 省略 |
| `crc32c` | 可选 uint32 | 省略 | 写入端开启校验时保存原始数据的 CRC32C |
| **Value 长度** | | **45 B** | **37 B**（无校验值）或 **41 B**（带校验值） |

已发布记录按长度区分是否包含末尾的 4 字节校验值。数值 0 是有效的 CRC32C。

`aligned_size` 根据集群固定对齐粒度向上取整，检查溢出和桶边界。
`file_path`、Lane、访问时间均不逐 key 持久化；`ObjectIndex` 仅包含
`PENDING`（0）和 `COMMITTED`（1）两种状态。MoonIndex 将这两个值定义在
自己的 `BucketEntryState`（`uint8_t`）中，与 Store 同名状态的数值一致。
`REVOKE` 直接删除匹配的占位。校验一次分配时逐项比较 `server_epoch`、`bucket_id` 和
`offset`，无需另存 `generation`。位置校验防止旧请求误发布，不能替代调用方身份认证。

**占位与覆盖。** RPC 和数据库的绝对时间统一编码为 `uint64` Unix 秒。
超时预算和经过时长按参数指定的单位计算。每笔 `BatchPutStart` 记录 `put_start_time_s`。

| 当前正向记录 | 新 `BatchPutStart` | 原分配的 `END` 或 `REVOKE` |
| --- | --- | --- |
| PENDING 未满 30 秒 | 跳过 | 位置匹配才执行 |
| PENDING 已满 30 秒 | 允许换新位置 | 原占位仍在且位置匹配就执行 |
| COMMITTED | 跳过，直到 GC 删掉该行 | 跳过 |
| 缺失 | 可插入 | 跳过，不重建 |

先判断 `now_s >= put_start_time_s` 再做无符号减法。时钟回退时不覆盖。
30 秒按秒级时间戳之差判断，边界受取整和时钟偏差影响，不依赖自动过期。
并发覆盖和迟到发布由同键事务冲突与位置复核决定。若旧 `BatchPutEnd` 先发布，
新 `BatchPutStart` 复核到 COMMITTED 必须跳过。若新 `BatchPutStart` 先覆盖，旧请求不得改动新位置。

### 3.2 BucketMember 桶反向表

采用**逐 key 空值**结构，每个分配到该桶的 `ObjectKey` 对应一行，无需在 Value
中打包子批列表。查询或清理时按 `(server_epoch, bucket_id)` 前缀扫描。

| Key 字段 | 编码 | 含义 |
| --- | --- | --- |
| `server_epoch` | UUID v4，16 B | 创建桶的注册代际 |
| `bucket_id` | uint32，4 B | 本地桶号 |
| `object_key` | bytes，变长 | 完整 `ObjectKey` 字节串 |

**Value** 为空（`0 B`）。不同 key 写不同的行，同一 key 在同一桶内超时重写
时自动覆盖同一行（天然去重，不产生同桶重复成员）。已存在、在途跳过和批内
重复项不写入。

在 **`BatchPutStart`** 事务中与正向占位一起写入，保证 Client 崩溃时仍可找到 `PENDING`。
`BatchPutEnd` 中两种动作均不写反向表。反向表记录曾分配到该桶的
历史成员，同一 key 跨桶超时重写后会分别出现在多个桶的反向表中，不能据此
判断对象当前是否命中。

由于 Value 为空，反向表不受后端单 Value 上限（如 FDB 100,000 B）约束，
仅受单 Key 上限（[FDB 限制](https://apple.github.io/foundationdb/known-limitations.html)
单个物理 Key 最多 10,000 B，适配器需计入前缀及 20 B 桶标识开销）与单事务
对象数/总字节预算约束（沿用最多 256 个对象、事务预算 256 KiB 的初始设置）。
Server 在下一项将超出预算时先提交本次事务；单个对象触发单 Key 上限时返回 `INVALID_PARAMS`，
不能截断 key。

### 3.3 BucketState 桶状态表

每个已激活且尚未清理完的桶对应一条记录。查询时分别指定以下两个字段。

| Key 字段 | 编码 | 含义 |
| --- | --- | --- |
| `server_epoch` | UUID v4，16 B | 创建桶的注册代际 |
| `bucket_id` | uint32 | 本地桶号 |

| Value 字段 | 编码 | 语义 |
| --- | --- | --- |
| `state` | uint8 | ACTIVE、SEALED 或 CLEANING |
| `state_changed_s` | uint64 | 进入当前状态的 Unix 秒，供 GC 判断封存保护期 |
| `is_low_utilization` | bool，1 B | 是否低利用率，判定、赋值时机与异常处理待定 |

Key 20 B，Value 10 B，共 30 B。每条 Lane 只在内存维护尾指针。
桶容量和对齐粒度为集群固定配置。预建桶不入库。首次发布 READY 前，
各 Lane 先激活一个桶并备足共享预建桶。运行中切桶也使用同一激活协议。

| 状态 | 允许新增分配 | 计入水位 | 访问时间行 |
| --- | --- | --- | --- |
| ACTIVE | 仅创建代际的所属 Lane | 是 | 存在 |
| SEALED | 否 | 是 | 存在 |
| CLEANING | 否 | 否 | 已删除 |

正常切桶或原进程下线时封存旧桶。确认文件缺失可直接退役。
状态表控制分配和回收。Get、Exist 和 `BatchPutEnd` 均不查该表。
直到索引被清理，CLEANING 桶内仍可能存在可命中的 COMMITTED 记录。

### 3.4 BucketAccess 桶访问时间表

| 位置 | 字段 | 编码 | 含义 |
| --- | --- | --- | --- |
| Key | `server_epoch` | UUID v4，16 B | 创建桶的进程代际 |
| Key | `bucket_id` | uint32，4 B | 同一代际内的桶号 |
| Value | `last_access_s` | uint64，8 B | 初值为激活时间，合并 Get 命中时间的最大值 |

每行 28 B。桶激活时，同一事务创建状态行与访问时间行。热度刷新
只更新已有的访问时间行，常规 `BatchPutStart` 不访问该表。封存保留访问时间。
进入 CLEANING 时，在修改状态的同一事务内删除访问时间行。
冲突后重读，行已消失就跳过。迟到的刷新不能重建记录。

## 4. 请求与事务边界

### 4.1 `BatchPutStart` 整批接收，按事务占位

Lane 按输入顺序去重，仅首次出现的项进入数据库排重。批内后续重复项
返回 `REPLICA_IS_NOT_READY`（-703）。对首次出现的项，Lane 结合内存
尾指针规划不重叠区间。Server 的 IndexStore
将分配计划切成一笔或多笔事务，上一笔明确提交后才继续下一笔。
事务切分对 Client 透明，Server 汇总已确认的位置，一次性返回。
每笔事务前检查[本地租约](routing.md)，事务内按下表逐 key 复核。
仅在目标桶为本次注册持有的 ACTIVE 桶时写入正向占位和逐 key 反向记录
`BucketMember(server_epoch, bucket_id, object_key) = ""`。

| 正向记录 | `BatchPutStart` 结果 |
| --- | --- |
| 缺失 | 分配新位置并插入 PENDING，返回 `OK` |
| PENDING 未满 30 秒 | 返回 `OBJECT_ALREADY_EXISTS`（-705） |
| PENDING 满 30 秒 | 分配新位置并覆盖旧占位，返回 `OK` |
| COMMITTED | 返回 `OBJECT_ALREADY_EXISTS`（-705），不得覆盖 |

两种状态均不查原桶。即使原桶在清理，COMMITTED 也必须等到 GC 删除
该正向行后才能重新分配。数据库查询错误不能按缺失处理。

例如输入 A、B、C 时，B 已存在。若 A、C 能放进同一事务，
它们在桶内相邻，反向记录只含 A、C。三项全部跳过时无需推进尾指针。
仅当事务明确提交成功且发放前租约仍有效，才向 Client 返回位置。若多个 Server 抢占同一 key，
失败方重读后只能跳过仍有效的占位，不能直接沿用旧计划。

| 事务结果 | Lane 的处理 |
| --- | --- |
| 成功 | 推进内存尾指针，租约有效时返回位置、长度和占位开始时间。失租时不发放位置 |
| 明确回滚 | 不发放位置，允许重读后重新规划 |
| 结果未知 | 跳过整个不确定区间，不回退、不发放，潜在占位按 30 秒规则处理 |

事务不包含 DFS I/O。写盘失败、放弃或超时的区间都不复用。
反向成员保留到整桶 GC，正向占位按下一节的条件发布或删除。

### 4.2 整批 `BatchPutEnd` 的逐项判定

Client 将写盘结果和每个对象的原分配位置放入一次 `BatchPutEnd`。
同一个请求可以涉及多个桶。每个对象的动作独立，成功写盘且满足可见性条件
的项使用 `END`，确定放弃的项使用 `REVOKE`。

接收实例按桶边界和事务预算串行处理，每笔事务只读写 `ObjectIndex`。
逐 key 比对旧占位的 `server_epoch`、`bucket_id` 和 `offset`。
仅当状态仍为 PENDING 且三项都一致时执行动作。
请求不传对象长度。沿用 `BatchPutStart` 写入的长度，不校验时间或桶状态。

| 动作与条件 | 对当前 key 的处理 |
| --- | --- |
| `END` 匹配 | 将状态改为 COMMITTED，移除占位时间，有 `object_checksum` 时写入 `crc32c` |
| `REVOKE` 匹配 | 删除正向占位，旧区间不复用 |
| 行缺失、非 PENDING 或位置不符 | 保持现状，跳过并按成功处理 |

两种动作都不改变反向成员。跳过项不阻断其余项，全部跳过也返回 `OK`。
响应只返回处理状态。Client 按容量、空闲 TTL 和 I/O 错误清理写文件句柄。
GC 已删的记录不能由迟到的 `BatchPutEnd` 重新创建。

例如 A、B、C 中 B 已有有效副本，A、C 仍符合条件，则发布 A、C 并保留 B。
若数据库查询失败、事务失败或结果未知，不能当作条件不匹配。停止后续事务，
返回系统错误，保留已完成事务。Client 不重试，也不对结果未知的项补发 `REVOKE`。

**同一个桶内的迟到提交。** 本例中 `server_epoch` 为图 1 的 U1，
`bucket_id = 7` 始终不变。时间为服务端统一时间，偏移单位为字节。

| 时间 | 事件 | 正向表 A |
| --- | --- | --- |
| 1700000000 | 第一次 `BatchPutStart` | PENDING，偏移 0 |
| 1700000029 | 占位未满 30 秒，新 `BatchPutStart` 返回 -705 | PENDING，偏移 0 |
| 1700000030 | 第二次 `BatchPutStart` 覆盖 | PENDING，偏移 1048576 |
| 1700000031 | 旧 `BatchPutEnd` 偏移不符，跳过 | 保持第二次占位 |
| 1700000032 | 第二次 `BatchPutEnd` 发布 | COMMITTED，偏移 1048576 |

### 4.3 `BatchGetReplicaList`、`BatchExistKey` 与热度

同一只读快照中按去重后的 key 批查 `ObjectIndex`。只有 COMMITTED 命中。
大批次可分片并发，仍为一轮。Get 返回位置、长度、校验值和读保护信息。
Exist 只返回是否命中。数据库错误使整次请求失败。

仅成功 Get 的命中桶按代际和桶号在本机聚合。后台默认每 5 秒批量更新
`BucketAccess.last_access_s`，仅当已有值小于本地时间时更新。
详见[读路径](read-path.md)。

### 4.4 按桶数触发 GC

1. Leader 默认每 30 秒先扫完整张 `BucketState`，再线性一致读取
   etcd 的 `epochs/`。复核离线代际并封存旧桶。只有已过保护期的
   SEALED 桶参与常规及低利用率淘汰，默认保护期 33 秒。
2. 先退役全部低利用率候选桶，更新计数。若 ACTIVE 和 SEALED 的
   合计桶数仍超过高水位，批查剩余候选的 `BucketAccess`。
   按 `last_access_s` 升序取超出数量的桶，候选不足下轮重算。
3. 逐桶复核状态，原子写 CLEANING 和 `state_changed_s`，删除对应的
   `BucketAccess` 行。将清理任务分发给各 READY Server。
4. 每批复核 CLEANING，按桶前缀扫描 `BucketMember`，回查 `ObjectIndex`。
   同一事务只删除仍指向本桶的正向记录（含 PENDING）并删除本批反向行。
   事务结果未知时重扫本批。
5. 确认反向表中该桶前缀为空后，以本机单调时钟等足 30 秒，保护在途读取。
   等待时释放执行名额，重派后重新确认并重新计时。
   到期重新申请名额，复核挂载和状态后删桶文件。
   文件删除成功或确认不存在时，在最终事务复核 CLEANING 和反向索引为空，
   再删 `BucketState`。详见[回收协议](eviction.md)。

## 5. 评审与验收

按[设计基线](baseline.md)分别评估读、写和混合负载，观测各 RPC 的均值、
P99、P99.9、超时率，以及数据库带宽、IOPS 和事务重试次数。
正常读写 RPC 均值上限分别为 20 ms 和 100 ms。下列为待验证项。

| 场景 | 验收要点 |
| --- | --- |
| 同 key 跨 Server 并发 `BatchPutStart` | 仅一个当前位置，回滚方不发放区间 |
| 30 秒边界、同桶重新分配 | 旧分配的 `END` 和 `REVOKE` 都不能改变新位置 |
| 跨桶整批提交 | 一次 RPC，Server 串行分事务，跳过不匹配的项 |
| 切桶并发 `BatchPutStart`、`BatchPutEnd` 与异常退役 | 拒绝旧桶新增分配，允许正常迟到发布，清理后无新增成员 |
| 热度刷新与退役并发 | 旧刷新不能撤销退役或复活桶 |
| GC 中断、旧 key 在新桶重填 | 故障后继续清理，保留新桶中的对象 |
| 相同桶号、不同代际 | `file_path` 分别为 U1 和 U2 的完整 UUID 文本，不共用 FD |
| 相同代际、不同桶号 | `file_path` 相同，按 `shard_idx` 区分文件、上报和热度 |
| 百亿级容量与持续回填 | 计入变长 key、未清理占位和历史反向成员，实测放大与回收速度 |

以容量估算为例。假设完整 key 固定为 64 B，没有未清理的旧分配。
每条反向记录为 `16 + 4 + 64 = 84 B`。下表按百亿个已发布对象计算，
容量为十进制单份逻辑量。

| 写入配置 | 每条正向记录 | 每个对象两类索引合计 | 百亿对象合计 |
| --- | ---: | ---: | ---: |
| 默认关闭校验 | 64 + 37 = 101 B | 185 B | 1.85 TB |
| 开启 CRC32C | 64 + 41 = 105 B | 189 B | 1.89 TB |

每个退役前的桶另计 `30 + 28 = 58 B`，
进入 CLEANING 后仅保留 30 B 的桶状态行，直到清理结束。
磁盘预算还要计算适配层编码、副本、历史版本、日志和后台压缩峰值。

实现前需验证各后端的桶状态事务保护、跨节点时钟误差上界、在途文件
I/O 排空条件和预建孤儿文件回收策略。四张表不提供独立的历史提交结果
查询，幂等识别限于仍可核对的当前位置。
