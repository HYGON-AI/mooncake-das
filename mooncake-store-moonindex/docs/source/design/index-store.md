# MoonIndex 数据库表与事务设计

每个 MoonIndex 集群使用一个事务数据库集群，部署时选择 TiKV TxnKV 或
FoundationDB（FDB）。所有 Server 共享三张逻辑表。Begin 在同一事务内写入
正向占位和反向成员，Commit 成功后对象才可读。**占位有效期统一为 30 秒。**
超时后，下次 Put 可以分配新位置覆盖占位。无人重写的记录随整桶清理回收。

| 逻辑表 | 业务 Key | Value | 主要访问 |
| --- | --- | --- | --- |
| `ObjectIndex` | 完整 ObjectKey | 状态、代际、桶号、偏移、长度及占位开始时间或校验值 | 按 key 去重和读取 |
| `BucketMember` | `server_epoch`、`bucket_id`、完整 `ObjectKey` | 空（0 B） | 按桶前缀枚举和清理 |
| `BucketState` | `server_epoch`、`bucket_id` | 状态、最近访问时间、状态变更时间、封桶已分配字节数 | 水位、利用率与淘汰 |

![三张表如何处理同一个对象的超时重写](image/moonindex-index-layout.svg)

图 1　两个 Server 都分配了本地 1 号桶。A 超时后在代际 10087 的桶中重新发布，
B 仍指向代际 10086 的桶。GC 清理旧桶时分别核对代际和桶号，保留 A，
删除 B。仅检查桶号会误删 A。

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
| `server_epoch` | uint64，8 B | 创建桶的 Server 注册键的 CreateRevision |
| `bucket_id` | uint32，4 B | 该次注册内由各 Lane 和预建线程共享的本地自增序号 |

`bucket_id` 只表示本地桶号（原称 `bucket_seq`）。不同注册代际可以使用
相同桶号。三张表都将两个字段分别编码、分别解码，不将代际打包进桶号。
数值字段采用大端序。适配层按表中列出的字段顺序编码物理 Key。

[路由层](routing.md)用 IP:Port 定位当前服务。Begin、Get 和 Commit
使用原分配桶的 `server_epoch`，与处理请求的 Server 当前代际无关。

### 2.2 副本返回与文件定位

MoonIndex 复用 `DistributedFSDescriptor`。Begin 分配结果和 Get 命中结果
按相同规则填充副本字段。**`file_path` 只填创建桶的 `server_epoch`
的十进制字符串，`shard_idx` 只填本地桶号。** 响应不携带文件名或挂载目录。

| 数据库字段 | 副本字段 | 示例 |
| --- | --- | --- |
| `server_epoch` | `file_path` | `10086` → `"10086"` |
| `bucket_id` | `shard_idx` | `1` → `1` |
| `offset` | `offset` | `1048576` |
| `object_size` | `object_size` | `4096` |

现有 `shard_idx` 为有符号 32 位，限制桶号为 `1..INT32_MAX`，
耗尽时停止取号，禁止截断或回绕。Client 只在 MoonIndex 模式下将
`file_path` 解析为无符号十进制代际，拒绝空值、非数字及越界值。

Client 打开文件时，按本地配置的 DFS 根目录和以下规则构造路径。
预创建、缺失桶复核和 GC 删除文件使用同一命名规则。所有桶位于同一目录。

```text
副本字段     file_path = "10086"    shard_idx = 1
本地文件名   bucket_{server_epoch}_{bucket_id:06d}.data
实际路径     /mnt/parastor/moonindex/bucket_10086_000001.data
```

FD 缓存、I/O 合并和副本比较都要同时核对两个字段。仅 `file_path` 相同
可能是同一代际的不同桶，仅 `shard_idx` 相同可能是不同代际的同号桶。
缺失桶上报分别携带代际和桶号。现有 `DfsReplicaData` 转换会丢弃
`file_path`，MoonIndex 路径须保留此字段。传统 DFS 模式沿用原有语义。

**分配身份不可复用。** 桶文件排他创建。重启使用新的注册代际和新桶，
不恢复旧桶的尾指针。若 etcd 回档或集群重建，须先隔离旧写入者，
确认新代际与历史文件不会冲突，无法确认时启用隔离的新数据目录。
元数据库回档也不得让旧进程按回滚后的视图继续分配。

## 3. 三张逻辑表

### 3.1 ObjectIndex 对象正向表

**Key** 为完整 `ObjectKey`。同一 key 至多有一个当前位置。
Value 首字节区分两种编码，末尾字段随状态变化。

| 字段 | 编码 | PENDING | COMMITTED |
| --- | --- | --- | --- |
| `state` | uint8 | 0，`PENDING`（写入中） | 1，`COMMITTED`（已发布） |
| `server_epoch` | uint64 | 创建桶的注册代际 | 保留原值 |
| `bucket_id` | uint32 | 本地桶号 | 保留原值 |
| `offset` | uint64 | 桶内字节偏移 | 同一偏移 |
| `object_size` | uint64 | 原始长度，字节 | 同一长度 |
| `put_start_time_ms` | uint64 | 占位开始时间，毫秒 | 省略 |
| `crc32c` | uint32 | 省略 | 原始数据的 CRC-32C |
| **Value 长度** | | **37 B** | **33 B** |

`aligned_size` 根据集群固定对齐粒度向上取整，检查溢出和桶边界。
`file_path`、Lane、访问时间均不逐 key 持久化；`ObjectIndex` 仅包含
`PENDING`（0）和 `COMMITTED`（1）两种状态（对齐代码库 `BucketEntryState`），
无 `ABORTED` 状态。校验一次分配时逐项比较 `server_epoch`、`bucket_id` 和
`offset`，无需另存 `generation`。位置校验防止旧请求误发布，不能替代调用方身份认证。

**30 秒统一超时与惰性覆盖。** Begin 使用服务端时间记录
`put_start_time_ms = now_ms`，统一采用 **30 秒**占位期限（对齐代码库
`DEFAULT_PUT_START_DISCARD_TIMEOUT = 30`）：超过 30 秒即使未被接管也拒绝
旧 Commit；超过 `30 秒 + 时钟偏差` 后，下一次 Put 可在事务内分配新物理位置
并惰性覆盖旧 `PENDING`（无法确认到期时暂不接管）。没有后续 Put 时由整桶
GC 清理。不创建预留明细表、过期索引或定时删除任务。

### 3.2 BucketMember 桶反向表

采用**逐 key 空值**结构，每个分配到该桶的 `ObjectKey` 对应一行，无需在 Value
中打包子批列表。查询或清理时按 `(server_epoch, bucket_id)` 前缀扫描。

| Key 字段 | 编码 | 含义 |
| --- | --- | --- |
| `server_epoch` | uint64，8 B | 创建桶的注册代际 |
| `bucket_id` | uint32，4 B | 本地桶号 |
| `object_key` | bytes，变长 | 完整 `ObjectKey` 字节串 |

**Value** 为空（`0 B`）。不同 key 写不同的行，同一 key 在同一桶内超时重写
时自动覆盖同一行（天然去重，不产生同桶重复成员）。已存在、在途跳过和批内
重复项不写入。

在 **Begin** 事务中与正向占位一起写入，保证 Client 崩溃时仍可找到 `PENDING`。
`CommitBatchPut(COMMIT / ABORT)` 均不写反向表。反向表记录曾分配到该桶的
历史成员，同一 key 跨桶超时重写后会分别出现在多个桶的反向表中，不能据此
判断对象当前是否命中。

由于 Value 为空，反向表不再受后端单 Value 上限（如 FDB 100,000 B）约束，
仅受单 Key 上限（[FDB 限制](https://apple.github.io/foundationdb/known-limitations.html)
单个物理 Key 最多 10,000 B，适配器需计入前缀及 12 B 桶标识开销）与单事务
对象数/总字节预算约束（沿用最多 256 个对象、事务预算 256 KiB 的初始设置）。
预计超事务预算前先拆子批；单个对象触发单 Key 上限时返回 `INVALID_PARAMS`，
不能截断 key。

### 3.3 BucketState 桶状态表

每个已激活且尚未清理完的桶对应一条记录。查询时分别指定以下两个字段。

| Key 字段 | 编码 | 含义 |
| --- | --- | --- |
| `server_epoch` | uint64 | 创建桶的注册代际 |
| `bucket_id` | uint32 | 本地桶号 |

| Value 字段 | 编码 | 语义 |
| --- | --- | --- |
| `state` | uint8 | ACTIVE、SEALED 或 CLEANING |
| `last_access_ms` | uint64 | 初值为激活时间，之后只合并 Get 命中时间的最大值 |
| `state_changed_ms` | uint64 | 进入当前状态的时间，热度刷新时保持不变 |
| `allocated_bytes` | uint64 | 封桶时固化的已分配字节数（用于低利用率淘汰；`ACTIVE` 初值 0，未知时记 `UINT64_MAX`） |

Key（12 B）和 Value（25 B）合计 37 B。桶容量和对齐粒度为集群固定配置，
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

### 4.1 Begin 按子批占位

Lane 先按输入顺序去重，结合内存尾指针规划不重叠区间。
按下表逐 key 判定，在每个子批的写事务内复核。仅当目标桶仍为本次注册
持有的 ACTIVE 桶时，才能同时为本次实际分配的每个 key 写入正向占位和
对应的逐 key 反向记录 `BucketMember(server_epoch, bucket_id, object_key) = ""`。

| 正向记录及所在桶 | Begin 结果 |
| --- | --- |
| 缺失，或原桶已确认退役 | 分配新位置，写 `PENDING`（记录 `put_start_time_ms = now_ms`），返回 `OK` |
| `PENDING` 且未过 30 秒 + 时钟偏差 | 返回 `REPLICA_IS_NOT_READY`，跳过该 key |
| `PENDING` 已过 30 秒 + 时钟偏差 | 分配新位置，覆盖旧占位，返回 `OK` |
| `COMMITTED` 且原桶可读（`ACTIVE` / `SEALED`） | 直接返回 `OBJECT_ALREADY_EXISTS`，保留原位置（同 key 同内容及长度由上层保证） |
| 数据库查询失败 | 返回错误，不能当作 key 不存在 |

例如输入 A、B、C 时，B 已存在。若 A、C 能放进同一子批，
它们在桶内相邻，反向记录只含 A、C。三项全部跳过时无需推进尾指针。
只有明确提交成功才向 Client 发放位置。若多个 Server 抢占同一 key，
失败方重读后只能跳过仍有效的占位，不能直接沿用旧计划。

| 事务结果 | Lane 的处理 |
| --- | --- |
| 成功 | 推进内存尾指针，返回位置、长度和开始时间 |
| 明确回滚 | 不发放位置，允许重读后重新规划 |
| 结果未知 | 跳过整个不确定区间，不回退、不发放，潜在占位按 30 秒规则处理 |

以上事务不包含任何 DFS I/O。文件写入失败、主动放弃或占位超时都
不会复用原空间。当本地暂存或 DFS 写盘失败时，Client 可通过
`CommitBatchPut` 的 `ABORT` 分支按原始 key 和 `(server_epoch, bucket_id, offset)`
条件删除匹配的 `PENDING`（绝不删除 `COMMITTED` 或其他新分配，无 `ABORTED`
状态）；反向记录留待整桶回收。

### 4.2 任意 Server 处理 Commit（含 ABORT 分支）

Client 写完并确认跨客户端可见后，带回原分配的完整位置、key、长度和
CRC，通过 `CommitBatchPut(COMMIT)` 发布；若本地暂存或写盘失败，可通过
`CommitBatchPut(ABORT)` 触发条件删除。接收方在同一事务内处理整个子批，
**两条分支均不读写 `BucketMember`**。

- **`COMMIT` 分支**：
  1. Client 从原分配的 `file_path` 取得 `server_epoch`，从 `shard_idx`
     取得 `bucket_id`，分别随 `CommitBatchPut(COMMIT)` 发送（不读取
     `BucketMember`）。接收方读取并锁定复核 `BucketState(server_epoch, bucket_id)`，
     确认桶处于 `ACTIVE` 或 `SEALED`。
  2. 批读 `ObjectIndex(keys)`，逐项核对 `PENDING` 的代际、桶号、偏移、
     长度及期限。仅在 `now_ms - put_start_time_ms < 30000` 时可发布；超过
     30 秒即使未被接管也拒绝提交。缺失、超时或位置不符都不能覆盖现有记录。
     其他可读位置已有有效 `COMMITTED` 时保留原记录，同一事务中发布其余匹配
     项。遇到其他分配的 `PENDING`、缺失、超时或位置不符时，整个子批不发布。
  3. 对匹配项一次性将 `PENDING` 改为 `COMMITTED`，用 CRC 替换 `put_start_time_ms`。
     同代际、桶号、偏移、长度和 CRC 完全一致的已发布项视为幂等成功。结果未知
     或 RPC 超时时，Client 不换 Server 重试，不重新分配，也不凭一次超时发起
     `ABORT` 撤销可能已发布的数据；若事务未落库，原占位在 30 秒后到期并随整桶 GC 清理。
- **`ABORT` 分支**：
  1. 接收方按请求携带的 `server_epoch` 和 `bucket_id`，事务内批读 `ObjectIndex`，
     **仅对 `state == PENDING && server_epoch == req.server_epoch && bucket_id == req.bucket_id && offset == item.offset`
     的记录执行条件删除**（不写 `ABORTED` 状态，绝不删除 `COMMITTED` 或已接管
     的新 `PENDING`），不删除 `BucketMember`。

**同一个桶内的迟到提交。** 本例中 `server_epoch = 10086`、
`bucket_id = 7` 始终不变。时间为服务端统一时间，偏移单位为字节。

| 时间 | 事件 | 正向表 A |
| --- | --- | --- |
| 10:00:00 | 第一次 Begin（`put_start_time_ms = 10:00:00`） | PENDING，偏移 0 |
| 10:00:30 | 满 30 秒到期，旧 Commit 不可再提交 | 旧行仍在，读取未命中 |
| 10:00:35 | 超过 30 秒 + 时钟偏差，第二次 Begin 覆盖 | PENDING，偏移 1048576 |
| 10:00:36 | 旧 Commit 到达，超时且偏移不符 | 拒绝，保持第二次占位 |
| 10:00:37 | 第二次 Commit 成功 | COMMITTED，偏移 1048576 |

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

1. 定期扫描桶状态表。优先执行**低利用率桶淘汰**（独立于高水位，每轮限速，
   筛选已过提交保护期且 `allocated_bytes != UINT64_MAX` 且
   `allocated_bytes / bucket_capacity < 5%` 的 `SEALED` 桶）；随后仅当
   `ACTIVE 桶数 + SEALED 桶数 > 高水位桶数` 时触发常规 LRU 淘汰。
   预创建桶、CLEANING 桶均不计入高水位。单独观察清理积压和 DFS 实际剩余空间。
   详细策略及双向对账见[淘汰与 GC 详细设计](eviction.md)。
2. 仅对已过提交保护期的 SEALED 桶按 `last_access_ms` 从早到晚排序。
   封桶阻止新的 Begin。按统一 30 秒占位期限，从封桶起至少等待 30 秒并
   留出时钟偏差保护，再做低利用率或常规淘汰。若候选不足，继续等待，不能淘汰 ACTIVE。
3. 条件更新为 CLEANING，记录状态变更时间。从此拒绝新读取和提交，并以此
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
| 切桶并发 Begin、Commit 与异常退役 | 拒绝旧桶新增分配，允许正常迟到发布，清理后无新增成员 |
| 热度刷新与退役并发 | 旧刷新不能撤销退役或复活桶 |
| GC 中断、旧 key 在新桶重填 | 故障后继续清理，保留新桶中的对象 |
| 相同桶号、不同代际 | `file_path` 分别为 `"10086"` 和 `"10087"`，不共用 FD |
| 相同代际、不同桶号 | `file_path` 相同，按 `shard_idx` 区分文件、上报和热度 |
| 百亿级容量与持续回填 | 计入变长 key、过期占位和历史反向成员，实测放大与回收速度 |

以容量估算为例。假设完整 key 固定为 64 B，没有未清理的旧分配。
单个已发布对象的正向记录为 `64 + 33 = 97 B`，逐 key 空值反向记录为
`12 + 64 = 76 B`（`12 B` 桶标识 + `key_len`，Value 为 `0 B`）。
百亿对象的两类索引合计约为 **1.73 TB**（十进制单份逻辑量），另加每桶 37 B。
磁盘预算还要计算适配层编码、副本、历史版本、日志和后台压缩峰值。

实现前需验证各后端的桶状态事务保护、跨节点时钟误差上界、在途文件
I/O 排空条件和预建孤儿文件回收策略。三张表不提供独立的历史提交结果
查询，幂等识别限于仍可核对的当前位置。
