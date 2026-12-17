# MoonIndex 数据库表与事务设计

每个 MoonIndex 集群使用一个事务数据库集群，部署时选择 TiKV TxnKV 或
FoundationDB（FDB）。所有 Server 共享三张逻辑表。每个 Begin 或 Commit
只路由一次。Server 进程内的 `IndexStore` 按桶边界、对象数和字节预算切分
数据库事务，同一请求内串行执行。每笔 Begin 事务同时写正向占位和反向成员。
对象在对应发布事务成功后可读。**占位满 30 秒即可惰性覆盖。**

| 逻辑表 | 业务 Key | Value | 主要访问 |
| --- | --- | --- | --- |
| `ObjectIndex` | 完整 ObjectKey | 状态、代际、桶号、偏移、长度及占位开始时间或校验值 | 按 key 去重和读取 |
| `BucketMember` | `server_epoch`、`bucket_id`、完整 `ObjectKey` | 空（0 B） | 按桶前缀枚举和清理 |
| `BucketState` | `server_epoch`、`bucket_id` | 状态、最近访问时间、状态变更时间、封桶已分配字节数 | 水位、利用率与淘汰 |

![三张表如何处理同一个对象的超时重写](image/moonindex-index-layout.svg)

图 1　U1 和 U2 代表两个不同的完整 UUID，两者的本地桶号都是 1。
A 超时后在 U2 的桶中重新发布，B 仍指向 U1 的桶。
GC 清理 U1 的桶时保留 A，删除 B。仅检查桶号会误删 A。

## 1. 数据库适配层

`IndexStore` 定义 Begin、Commit、查询和回收的事务边界。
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
无需拼接前缀。TiKV 适配器为三张表分配互不重叠的键前缀。
FDB 适配器使用同一数据库下的三个
[Subspace](https://apple.github.io/foundationdb/class-scheduling.html)。
不同集群共用后端时，适配器还要隔离集群命名空间。扫描到表边界即结束。

**并发校验。** 两个 Server 同时抢占同一个 key 时，双方必须在各自的
读写事务中先查再写同一条正向记录。冲突方明确回滚后重读并重新规划。
桶状态变化与 Begin、Commit 的互斥还需保护读到的桶状态，否则可能在
GC 清理完成后插入新成员。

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

三张表分别保存 `server_epoch` 和 `bucket_id`，允许不同 UUID 使用相同桶号。
适配层按表列顺序编码，整数字段使用大端序，UUID 按规范文本从左至右解码为
16 字节，比较时逐字节比较。UUID 只标识身份，不能按大小推断启动先后。
下文 RPC 中 `ServerEpoch` 表示 `std::array<uint8_t, 16>`。

[路由层](routing.md)用 IP:Port 定位当前服务。Begin、Get 和 Commit
使用原分配桶的 `server_epoch`，与处理请求的 Server 当前代际无关。

### 2.2 副本返回与文件定位

MoonIndex 复用 `DistributedFSDescriptor`。Begin 分配结果和 Get 命中结果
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

## 3. 三张逻辑表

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
| `put_start_time_ms` | uint64 | 占位开始时间，毫秒 | 省略 |
| `crc32c` | uint32 | 省略 | 原始数据的 CRC-32C |
| **Value 长度** | | **45 B** | **41 B** |

`aligned_size` 根据集群固定对齐粒度向上取整，检查溢出和桶边界。
`file_path`、Lane、访问时间均不逐 key 持久化；`ObjectIndex` 仅包含
`PENDING`（0）和 `COMMITTED`（1）两种状态（对齐代码库 `BucketEntryState`），
无 `ABORTED` 状态。校验一次分配时逐项比较 `server_epoch`、`bucket_id` 和
`offset`，无需另存 `generation`。位置校验防止旧请求误发布，不能替代调用方身份认证。

**占位期限。** RPC 和数据库的绝对时间统一使用 `uint64` Unix 毫秒时间戳。
每笔 Begin 事务记录 `put_start_time_ms`。Server 在每笔事务内以当前时间
复核，对同一位置使用以下互斥条件。

| 占位年龄 | 原位置的 Commit | 新 Begin |
| --- | --- | --- |
| 不足 30,000 ms | 其他条件也满足时发布 | 占位仍在就跳过，不查原桶 |
| 达到或超过 30,000 ms | 跳过，按成功处理 | 可分配新位置并覆盖旧占位 |

先比较时间戳再做无符号减法。若 `now_ms < put_start_time_ms`，记录时钟异常，
本次不据此接管，跳过时间无法确认的发布项。占位覆盖不额外等待时钟偏差。
并发请求依靠同一正向记录的事务冲突检测和位置复核保护新分配。
GC 的封桶保护期独立计算。无人重写的旧记录随整桶 GC 清理。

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

在 **Begin** 事务中与正向占位一起写入，保证 Client 崩溃时仍可找到 `PENDING`。
`CommitBatchPut` 中两种动作均不写反向表。反向表记录曾分配到该桶的
历史成员，同一 key 跨桶超时重写后会分别出现在多个桶的反向表中，不能据此
判断对象当前是否命中。

由于 Value 为空，反向表不再受后端单 Value 上限（如 FDB 100,000 B）约束，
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
| `last_access_ms` | uint64 | 初值为激活时间，之后只合并 Get 命中时间的最大值 |
| `state_changed_ms` | uint64 | 进入当前状态的时间，热度刷新时保持不变 |
| `allocated_bytes` | uint64 | 封桶时固化的已分配字节数（用于低利用率淘汰；`ACTIVE` 初值 0，未知时记 `UINT64_MAX`） |

Key（20 B）和 Value（25 B）合计 45 B。桶容量和对齐粒度为集群固定配置，
所有读写方须一致。Lane 只在内存维护尾指针，不随每次 Begin 更新 `allocated_bytes`；
正常切桶或优雅下线置 `SEALED` 时将内存尾指针一次性固化写入 `allocated_bytes`，
宕机孤儿 `ACTIVE` 桶被 GC 接管置 `SEALED` 时按 `stat().st_blocks * 512` 估算
（无法估算时记 `UINT64_MAX`，跳过低利用率淘汰走常规 LRU）。预创建桶由本机共享池管理，
激活前没有数据库记录。清理完成后删除记录，不保留第四种终态。

| 状态 | 新分配 | 发布 | Get / Exist | 计入水位 |
| --- | --- | --- | --- | --- |
| `ACTIVE` | 仅原分配者 | 未过期且位置匹配 | 仅已发布 | 是 |
| `SEALED` | 禁止 | 允许此前有效分配提交 | 仅已发布 | 是 |
| `CLEANING` | 禁止 | 禁止 | 未命中 | 否 |

正常切桶或原 Server 下线时，旧桶进入 SEALED。异常丢失的文件经健康
挂载点复核后，对应的 ACTIVE 或 SEALED 桶直接进入 CLEANING。
状态变更和热度写回都要读改写当前行，冲突时重读。禁止旧热度覆盖新状态
或重建已删除的桶。

## 4. 请求与事务边界

### 4.1 Begin 整批接收，按事务占位

Lane 按输入顺序去重，结合内存尾指针规划不重叠区间。Server 的 IndexStore
将分配计划切成一笔或多笔事务，上一笔明确提交后才继续下一笔。
事务切分对 Client 透明，Server 汇总已确认的位置，一次性返回。
每笔事务前检查[本地租约](routing.md)，事务内按下表逐 key 复核。
仅在目标桶为本次注册持有的 ACTIVE 桶时写入正向占位和逐 key 反向记录
`BucketMember(server_epoch, bucket_id, object_key) = ""`。

| 正向记录 | Begin 排重时是否查询原桶 | Begin 结果 |
| --- | --- | --- |
| 缺失 | 否 | 分配新位置，写入 PENDING，返回 `OK` |
| PENDING 未满 30 秒 | 否 | 返回 `REPLICA_IS_NOT_READY`，跳过该 key |
| PENDING 已满 30 秒 | 否 | 分配新位置并覆盖旧占位，返回 `OK` |
| COMMITTED | 是，原桶为 ACTIVE 或 SEALED | 保留原位置，返回 `OBJECT_ALREADY_EXISTS` |
| COMMITTED | 是，原桶为 CLEANING 或确认不存在 | 分配新位置，写入 PENDING，返回 `OK` |

原桶退役不会缩短现存 PENDING 的期限。若 GC 或 ABORT 已删除占位，
下一次 Begin 按缺失处理。上述规则仅用于排重，分配目标桶仍须通过
ACTIVE 校验。任一必要查询失败都返回错误，不能视为记录缺失。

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

### 4.2 整批 Commit 的逐项判定

Client 将写盘结果和每个对象的原分配位置放入一次 `CommitBatchPut`。
同一个请求可以涉及多个桶。每个对象的动作独立，成功写盘且满足可见性条件
的项使用 COMMIT，确定放弃的项使用 ABORT。

接收 Server 交给 IndexStore 按桶边界和事务预算串行处理。每笔事务读改写
相应的正向记录，对待发布的项锁定复核桶状态或采用等效冲突保护。两种动作
均不读写 `BucketMember`。下表中的位置指 UUID、桶号和偏移，按 key 查找。

| 动作与事务内检查结果 | 对该 key 的处理 |
| --- | --- |
| COMMIT，桶为 ACTIVE 或 SEALED，当前为 PENDING，位置和长度匹配，未满 30 秒 | 改为 COMMITTED，用 CRC 替换占位时间 |
| COMMIT，已发布且位置、长度和 CRC 一致 | 幂等成功，不重复写 |
| COMMIT，已有其他已发布记录、已超时、缺失或位置不匹配 | 跳过并保留现状，绝不改写新分配 |
| COMMIT，原桶为 CLEANING 或已确认不存在 | 跳过，将 UUID 和桶号加入去重后的退役桶列表 |
| ABORT，仍为 PENDING 且位置匹配 | 条件删除该正向记录 |
| ABORT，其他情况 | 跳过，不删除已发布项或已被接管的新占位 |

所有业务条件不匹配都按成功处理，包括同一位置已发布但 CRC 不同的情况。
发生校验值冲突时保留原记录并告警。跳过不影响同一事务或后续事务中的其他项。
全部处理完成返回 `OK`，即使没有任何新发布的 key。发布是否可读由查询流程判断。

例如 A、B、C 中 B 已有有效副本，A、C 仍符合条件，则发布 A、C 并保留 B。
若数据库查询失败、事务失败或结果未知，不能当作条件不匹配。停止后续事务，
返回系统错误，保留已完成事务。Client 不重试，也不对结果未知的项补发 ABORT。

**同一个桶内的迟到提交。** 本例中 `server_epoch` 为图 1 的 U1，
`bucket_id = 7` 始终不变。时间为服务端统一时间，偏移单位为字节。

| 时间 | 事件 | 正向表 A |
| --- | --- | --- |
| 10:00:00 | 第一次 Begin（`put_start_time_ms = 10:00:00`） | PENDING，偏移 0 |
| 10:00:29.999 | 占位未满 30 秒，新 Begin 跳过 | PENDING，偏移 0 |
| 10:00:30.000 | 恰好满 30 秒，第二次 Begin 覆盖 | PENDING，偏移 1048576 |
| 10:00:31 | 旧 Commit 到达，偏移不符 | 跳过并返回 OK，保持第二次占位 |
| 10:00:32 | 第二次 Commit 发布 | COMMITTED，偏移 1048576 |

### 4.3 Get、Exist 与热度

同一只读快照先批查正向表，只有 `server_epoch` 和 `bucket_id` 分别相同
才视为同一桶。按此规则去重后批查桶状态，热度聚合使用相同规则。
仅 COMMITTED 且桶处于 ACTIVE 或 SEALED 时命中。Get 返回位置、
长度、CRC 和读保护信息。Exist 只返回存在性。任一批查失败按请求失败
处理，不能伪装成整批未命中。

只有成功的 Get 命中才更新本机热度。后台按桶写入
`max(last_access_ms, local_access_ms)`，跳过 CLEANING 和缺失记录。
热度刷新不得修改 `state_changed_ms`。

### 4.4 按桶数触发 GC

1. GC Leader 每轮先扫完 `BucketState`，再线性一致读取 etcd `epochs/`。
   对离线 UUID 的 ACTIVE 桶，在事务中重查状态后封存，已确认文件缺失的桶直接退役。无法确认 UUID
   集合时跳过孤儿处理。封存后仍受提交保护期约束。
   优先执行**低利用率桶淘汰**（独立于高水位，每轮限速，
   筛选已过提交保护期且 `allocated_bytes != UINT64_MAX` 且
   `allocated_bytes / bucket_capacity < 5%` 的 `SEALED` 桶）；随后仅当
   `ACTIVE 桶数 + SEALED 桶数 > 高水位桶数` 时触发常规 LRU 淘汰。
   预创建桶、CLEANING 桶均不计入高水位。单独观察清理积压和 DFS 实际剩余空间。
   详细策略及双向对账见[淘汰与 GC 详细设计](eviction.md)。
2. 仅对已过提交保护期的 SEALED 桶按 `last_access_ms` 从早到晚排序。
   封桶阻止新的 Begin。按统一 30 秒占位期限，从封桶起至少等待 30 秒并
   留出时钟偏差保护，再做低利用率或常规淘汰。若候选不足，继续等待，不能淘汰 ACTIVE。
3. 条件更新为 CLEANING，记录状态变更时间。新读取未命中，迟到发布项跳过，并以此
   时间启动 30 秒读保护延迟计时。GC Leader 无需干等宽限期，当轮直接通过
   Server 间定向 RPC 将回收任务均匀分发给集群内所有健康 `READY` Server
   并行执行。
4. 被分配的 Server 并行执行两项清理：**① 立刻删元数据**：按
   `(server_epoch, bucket_id)` 前缀分页扫描 `BucketMember`（每事务固定
   `limit`，如 256 行），直接从 Key 提取 `object_key`（天然无同桶重复，
   无需解码 Value），在事务内重查桶状态和正向位置，仅删除代际与桶号均匹配
   的正向记录（包括过期 `PENDING`），同时删除本批 `BucketMember` 行（结果
   未知时从本批起点重新扫描，不跨过未确认完成的成员）；**② 延迟 30 秒删文件**：
   **提交期限届满不能证明在途读与 DFS I/O 已排空**，物理桶文件必须延迟等满
   30 秒读保护宽限期且校验挂载健康与 `CLEANING` 状态后再执行 `unlink`
   （仅已确认物理缺失的桶跳过等待）。
5. 只有当**桶文件确认 `unlink` 成功（或 `ENOENT`）**且**在同一事务内确认
   `Scan(BucketMember, prefix, limit=1)` 为空、状态仍为 `CLEANING`** 时，
   才删除 `BucketState`。任一分支未完成前 `BucketState` 均保持 `CLEANING`；
   Worker 宕机、挂载异常或切主后，未完成的 `CLEANING` 桶均由 Leader 重新
   分发，幂等续做（重复 `unlink` 遇 `ENOENT` 视作成功）。预创建文件未入库，
   单独对账；仅凭数据库查无此桶不能判定文件可删，尤其要排除活跃预建池和
   数据库回档。

## 5. 评审与验收

按[设计基线](baseline.md)分别评估读、写和混合负载，观测各 RPC 的均值、
P99、P99.9、超时率，以及数据库带宽、IOPS 和事务重试次数。
正常读写 RPC 均值上限分别为 20 ms 和 100 ms。下列为待验证项。

| 场景 | 验收要点 |
| --- | --- |
| 同 key 跨 Server 并发 Begin | 同一有效期只有一份授权，回滚方不发放区间 |
| 30 秒边界、同桶重新分配 | 旧 Commit 和 ABORT 都不能改变新位置 |
| 跨桶整批提交 | 一次 RPC，Server 串行执行事务，失效项跳过不影响其他项 |
| 切桶并发 Begin、Commit 与异常退役 | 拒绝旧桶新增分配，允许正常迟到发布，清理后无新增成员 |
| 热度刷新与退役并发 | 旧刷新不能撤销退役或复活桶 |
| GC 中断、旧 key 在新桶重填 | 故障后继续清理，保留新桶中的对象 |
| 相同桶号、不同代际 | `file_path` 分别为 U1 和 U2 的完整 UUID 文本，不共用 FD |
| 相同代际、不同桶号 | `file_path` 相同，按 `shard_idx` 区分文件、上报和热度 |
| 百亿级容量与持续回填 | 计入变长 key、过期占位和历史反向成员，实测放大与回收速度 |

以容量估算为例。假设完整 key 固定为 64 B，没有未清理的旧分配。
单个已发布对象的正向记录为 `64 + 41 = 105 B`，逐 key 空值反向记录为
`16 + 4 + 64 = 84 B`，两者合计 189 B。百亿对象的两类索引合计约为
**1.89 TB**（十进制单份逻辑量），另加每桶 45 B。
磁盘预算还要计算适配层编码、副本、历史版本、日志和后台压缩峰值。

实现前需验证各后端的桶状态事务保护、跨节点时钟误差上界、在途文件
I/O 排空条件和预建孤儿文件回收策略。三张表不提供独立的历史提交结果
查询，幂等识别限于仍可核对的当前位置。
