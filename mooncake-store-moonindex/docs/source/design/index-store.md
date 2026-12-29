# MoonIndex 单副本 · 内存索引与桶状态设计

[返回文档目录](../../README.md)

[整体架构](architecture.md) · [设计基线](baseline.md) · [服务发现与路由](routing.md) · [写入路径](write-path.md) · [读路径](read-path.md) · [淘汰与 GC](eviction.md)

单副本架构彻底移除外部事务数据库（FDB / TiKV）与跨机备索引。
每台 MoonIndex Server 在本机内存中独占维护**本进程当前 `server_epoch` 创建的桶**及其正反向索引，
不保存远端桶描述符、不维护两级退役位图、不做索引落盘或扫描数据文件重建。
[路由层](routing.md)决定请求到达哪台 Server，本机始终按完整对象 key 判等。
窗口首和区间不进入索引。两种 V2 终态通过同一个内部处理器核对原位置。

## 1. 本机内存结构与所有权

```mermaid
flowchart LR
    OI["ObjectIndex · 分片目录与条带锁"] -->|"指向当前槽位"| ARENA
    LB["local_buckets 本机桶表 (按 bucket_id 索引 · ~1.53 万桶 < 20 MB)"] -->|"持有 Arena 引用 · 状态 · 热度"| ARENA

    subgraph ARENA["本机 BucketArena · 默认按 2 MiB Slab 追加"]
        R1["槽位 1: 32B 紧凑头 + 完整 K3 (有效)"]
        R2["槽位 2: 32B 紧凑头 + 完整 K4 (已被新桶覆盖)"]
        R3["槽位 3: 32B 紧凑头 + 完整 K5 (有效)"]
    end

    LANE["默认 8 条 Lane · 各独占 1 个活跃桶"] -->|"推进 64 位 tail · 追加槽位"| LB
    POOL["共享 BucketPool (默认 16 个 PRECREATED 桶)"] -.->|"切桶弹出"| LANE
    LB -.->|"删盘失败入队"| CQ["本机 CLEANING 退避重试队列"]
```

| 内存结构 | 键或组织形式 | 保存内容与规模 |
| --- | --- | --- |
| `ObjectIndex` | 分片并发哈希目录 | 每槽一个指针和一个字节标签，按完整 key 判等 |
| `BucketArena` | 按桶顺序追加 | 32 B 紧凑头和变长完整 key，由正反向索引共享 |
| `local_buckets` | 按本地 `bucket_id` 索引 | 桶状态、`append_tail`、`valid_bytes`、封存时间、低利用率标记、原子 `last_hit_sec`、准入控制与 `BucketArena` 引用；单机约 1.53 万桶，不足 **20 MB** |
| `Allocation Lane` | 默认 8 条 | 每条绑定一个 Start 工作线程，独占一个活跃桶，共享预建池 |
| `CLEANING` 退避队列 | 本机待删列表 | 延迟删除失败后重试 |

> 现有 [types.h](../../../include/moonindex/types.h) 保留旧逻辑结构。
> 单副本复用 `ServerEpoch`、`BucketEntryState` 与 `IsValidBucketId`。
> 等深直方图与本机快照的关系见[GC 详设](eviction.md) §4。

## 2. 对象身份与分层桶目录路径

### 2.1 完整 Key、本进程代际与本地桶号

- **`ObjectKey`**：使用 Client 传入的完整字节串（保留命名空间、模型、租户、布局、Rank 及 K/V 后缀），不可截断，也不以短哈希替代相等判断。单条 key 字节长度受紧凑头 `uint16_t key_len` 约束（上限 65,535 B，可按需配置更小上限），超限返回 `INVALID_PARAMS`。窗口路由 key 仅用于前端选址，不参与本机索引判等。
- **`server_epoch`**：创建桶的进程启动时生成的规范 UUID v4（16 B 二进制 / 36 字符小写带连字符文本）。因本机内存只服务本进程自己创建的桶，`server_epoch` 只需作为进程级常量 `local_epoch` 保存一份，**不再逐条存入 `BucketArena` 记录头**。
- **`bucket_id`**：本进程内由各 Lane 与预建线程共享原子递增的 `uint32_t` 序号，受现有有符号 `shard_idx` 约束，有效范围为 `1..INT32_MAX`；耗尽时停止取号并返回 `NO_AVAILABLE_HANDLE`，严禁截断或回绕。

### 2.2 副本返回字段与分层路径规则

MoonIndex 沿用 `DistributedFSDescriptor` 的字段语义，在 `mooncake::moonindex` 中独立定义 RPC 结构。`BatchPutStart` 分配结果与 `BatchGetReplicaList` 命中结果均按统一规则填充：
**`file_path` 仅填本进程 `server_epoch` 的 36 字符规范 UUID v4 文本，`shard_idx` 仅填本地 `bucket_id`**，响应不携带挂载根目录或文件名。

| 原生字段 | RpcChannel 转成的 Store 描述符字段 | 示例 |
| --- | --- | --- |
| `local_epoch`（进程级常量） | `file_path` | `"550e8400-e29b-41d4-a716-446655440000"` |
| `bucket_id` | `shard_idx` | `1` → `1` |
| `offset` | `offset` | `1048576` |
| `object_size` | `object_size` | `4096` |
| 进程级 `local_epoch` | `master_epoch` | 同一 UUID 的大端整数对 |
| 桶号和对齐块号 | `allocation_generation` | 4 KiB 对齐时为 `4294967552` |

Client 与 Server 均按本地配置的 DFS 根目录和如下**两级目录模板**拼接物理路径（Server 预建、Client 直读写、缺失桶 `stat` 复核及 GC 删盘/对账使用同一规则）：

```text
file_path = "550e8400-e29b-41d4-a716-446655440000"
shard_idx = 1
路径模板   {root}/epoch_{server_epoch}/bucket_{bucket_id:06d}.data
实际路径   {root}/epoch_550e8400-e29b-41d4-a716-446655440000/bucket_000001.data
```

- **目录隔离**。每个进程只在本代目录创建文件。重启不接管旧文件，
  由 GC Leader 核实代际离线后清理原目录中的白名单桶文件。
- **排他创建与防串桶**：Server 启动先在 etcd 占住 `epochs/{uuid}` 后创建 `{root}/epoch_{local_epoch}/` 目录，再以 `O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC` + `ftruncate(bucket_capacity)` 排他创建桶文件。遇 `EEXIST` 同名冲突必须保留原文件并触发致命退出。Client 的 FD 缓存、I/O 区间合并与缺失上报均须同时核对 `file_path` 与 `shard_idx`，禁止仅凭 `shard_idx` 合并访问。
- [服务端](../../../src/bucket_path.cpp)和[客户端](../../../client/src/bucket_files.cpp)
  只使用上述分层路径。Client 按副本中的创建进程 UUID 和桶号打开已有文件，
  不向当前在线进程确认代际。冷打开时目录或文件缺失均返回 `FILE_NOT_FOUND`，
  不尝试根目录下的平铺文件，也不创建目录或文件。

### 2.3 由位置计算 V2 分配代号

一个进程内，每个有效位置只分配一次。桶号单调递增且不回绕，桶内只追加，
撤销、超时覆盖、退役和清表都不能把旧位置重新交给新占位。
同代内 alignment 固定。由此可以在现有字段上计算一一对应的 64 位代号。

```cpp
const uint64_t block = offset / alignment;
const uint64_t generation = (uint64_t{bucket_id} << 32) | block;
```

[公共实现](../../../include/moonindex/dfs_generation.h) 在编码前检查以下约束。

- 高 32 位为桶号，取值 1～INT32_MAX。低 32 位为从 0 开始的块号。
  offset 必须对齐且小于桶容量。即使 offset 为 0，代号也非零。
- 单桶最多包含 2³² 个对齐块。4 KiB 对齐时容量上限为 16 TiB。
  上限对应的最后一个块号为 UINT32_MAX。超限配置在启动时拒绝，禁止截断。
- 代号只在进程代际内唯一。同址重启后相同位置可以产生相同代号，
  因此必须先校验原进程 dfs_epoch，再核对完整 key 和当前占位。

例如，同一 key 的旧位置为桶 7、偏移 0，代号为 30064771072。
满 30 秒后若换到桶 7、偏移 4096，代号为 30064771073。
若换到桶 8、偏移 0，代号为 34359738368。上述示例均按 4096 B 对齐。
两个新位置都必须拒绝旧代号的 End 和 Revoke。

Start 和 Get 返回实际位置。RpcChannel 在客户端计算代号并填入 Store 描述符。
两个 V2 终态方法独立发送。客户端还原桶号和字节偏移，服务端在 key 条带锁内
调用 item.CheckPending 直接核对当前槽位，校验和修改共用一次加锁。
代号不进入 MoonIndex 网络报文。32 B 紧凑头保持原样，
正向目录、反向记录和已提交对象都不增加代号字段，也不维护额外映射或计数器。
若未来允许同代位置复用，需先重新设计分配身份。

## 3. 紧凑记录布局与操作语义

### 3.1 `BucketArena` 32 B 紧凑自然对齐记录头

因去掉了 16 B 外部创建者 UUID，`BucketArena` 中每条记录采用 **32 B 自然对齐紧凑头**（零隐式填充浪费），紧随变长完整 `ObjectKey` 字节串（按平均 64 B key 计算合计 **96 B/条**）：

| 字节偏移 | 字段 | 类型 | 大小 | 语义 |
| --- | --- | --- | ---: | --- |
| `0..7` | `offset` | `uint64_t` | 8 B | 桶内对齐字节偏移（64 位预留单桶超过 4 GiB 扩展） |
| `8..15` | `time_or_crc` | `union` | 8 B | `PENDING` 时存 `uint64_t put_start_time_s`（Unix 秒）；`COMMITTED` 时低 32 位存 `uint32_t crc32c` |
| `16..19` | `bucket_id` | `uint32_t` | 4 B | 所属本机桶号（`1..INT32_MAX`） |
| `20..23` | `object_size` | `uint32_t` | 4 B | 原始有效字节数（上限 `4 GiB − 1`；`aligned_size` 由全群固定对齐粒度推导） |
| `24..25` | `key_len` | `uint16_t` | 2 B | 紧随头部的完整 `ObjectKey` 长度（支持后台顺序遍历 `BucketArena`） |
| `26` | `state` | `uint8_t` | 1 B | `BucketEntryState`：`0 = PENDING`，`1 = COMMITTED` |
| `27` | `flags` | `uint8_t` | 1 B | bit0 = `has_checksum`（开启 `MOONCAKE_STORE_CHECKSUM` 时置 1，确保 CRC 值为 0 合法） |
| `28..31` | `hash_tag` | `uint32_t` | 4 B | 完整 key 的 32 位哈希摘要，用于目录查找与清表快速预过滤 |
| `32..` | `key_bytes` | `char[key_len]` | 变长 | 完整 `ObjectKey` 原始字节（正反向索引共用此份内存） |

- `aligned_size` 不落内存，由 `align_up(object_size, alignment)` 实时按 64 位计算（校验无溢出且不越过 `bucket_capacity`）。
- 记录按 8 B 对齐，步长为 `align_up(32 + key_len, 8)`。
  96 B 对应 64 B 的 key，其他长度要单独计算填充。
- [BucketSlabPool](../../../include/moonindex/bucket_arena.h)
  默认每块 2 MiB，按需分配，最多缓存 64 块空闲 Slab。

### 3.2 各类操作对索引与桶记录的影响

| 操作 | `ObjectIndex`（正向目录） | `BucketArena`（桶内记录） | `local_buckets`（本机桶表） |
| --- | --- | --- | --- |
| `BatchPutStart` | 条带锁内判重：缺失、满 30 秒 `PENDING` 或旧桶已 `RETIRING` 时，将指针指向新槽位 | 在当前 Lane `ACTIVE` 桶追加一条 `PENDING` 记录（含 `put_start_time_s`） | 推进该 Lane `ACTIVE` 桶 64 位 `append_tail` |
| `BatchPutEndV2` | 锁内核对完整 key、PENDING、桶号和偏移 | 原地翻转为 `COMMITTED`，写入可选 `crc32c` 与 `has_checksum` | 确认桶非 `RETIRING`；累加该桶 `valid_bytes += object_size` |
| `BatchPutRevokeV2` | 同样核对位置与 PENDING 后摘除正向映射 | 原槽位留在 Arena 中随整桶清表释放（物理偏移不回退） | 确认桶非 `RETIRING` |
| `BatchGetReplicaList` | 条带锁内匹配完整 key 与 `COMMITTED` | 锁内读取槽位并拷出位置、长度与可选校验值 | 核验桶为 `ACTIVE`/`SEALED`；原子刷新 `last_hit_sec = max(last_hit_sec, now_s)` |
| `BatchExistKey` | 条带锁内匹配完整 key 与 `COMMITTED` | 仅判存在，不拷位置 | 核验桶为 `ACTIVE`/`SEALED`；**不更新热度** |
| 后台清表（路径 A） | 逐条拿 key 条带锁，**仅当正向指针仍指向当前旧槽位指针**时摘除 | 顺序遍历全部 Slab，遍历结束整块归还内存池 | 清表前已置不可逆 `RETIRING`，清表期间不持桶锁 |

**同名 Key 覆盖与保护示例**：对象 `K3` 原位于本机桶 9 偏移 0。桶 9 进入 `RETIRING` 后，新一次 `BatchPutStart` 将 `K3` 分配并发布到新桶 15 偏移 4096，`ObjectIndex[K3]` 指向桶 15 的新槽位。随后后台清表扫描桶 9 的 `BucketArena` 遇到旧 `K3` 槽位，在条带锁内发现正向目录已指向桶 15，安全跳过不摘除，确保新写入零误删。

## 4. 本机桶状态机与无死锁并发协议

### 4.1 桶状态机与权限边界

[桶表](../../../src/local_bucket_table.cpp)已实现激活、封存、
`TryRetire` 排空及两条回收路径的完成标记。
[对象索引](../../../include/moonindex/object_index.h)已提供
`CleanupRetiredBucket` 清表接口。当前生产读写会推进到 SEALED。
封存保护期结束后，摘要采集和内存自保按有效字节占比更新利用率类别。
全局策略、本机自保与确认缺桶共用退役和清表路径。缺桶已确认时跳过删盘。

```mermaid
stateDiagram-v2
    [*] --> PRECREATED : 排他创建 epoch_UUID/bucket_ID.data
    PRECREATED --> ACTIVE : Lane 弹出激活 (初始化 last_hit_sec)
    ACTIVE --> SEALED : 下一项放不下时切桶，或计划下线封存
    SEALED --> RETIRING : 全局或本机回收且封存满 33 秒，或确认文件缺失
    ACTIVE --> RETIRING : 缺失桶复核确认 ENOENT
    RETIRING --> CLEANING : 路径 B 等满 30s unlink 失败转入本机退避队列
    RETIRING --> [*] : 路径 A 清表释 Arena 且路径 B 删盘成功
    CLEANING --> [*] : 后台退避重试 unlink 成功
```

| 桶状态 | 新分配 | 读已发布 | 在途终态 | 5 秒等深摘要 |
| --- | --- | --- | --- | --- |
| `PRECREATED` | 否 | 否 | 否 | 只报预建数 |
| `ACTIVE` | 所属 Lane | 是 | 是 | 计入水位，不参与分组 |
| `SEALED` | 否 | 是 | 是 | 全部计入水位，合格后统一参与分组 |
| `RETIRING` | 否 | 否 | 否 | 未删盘时计入水位，排除已转入 CLEANING 的桶 |
| `CLEANING` | 否 | 否 | 否 | 未删盘时计入水位，不与退役积压重复 |

**属主保留排名与桶号的映射。** 按本代报告序号冻结合格候选的值拷贝。
低利用率回收由本机独立执行。全局候选按 `(last_hit_sec, sealed_at_s, bucket_id)` 升序，
本机排名从 1 开始。每 16 桶上报一个代表的时间偏移，桶 ID 和列表只留在本地。
收到策略后按指定快照找回桶号，再检查当前桶表。快照不能延长桶或 Arena 的寿命，
不允许用新排名解释旧边界。各 Server 独立对照本代目录、预建池和本机桶表，保护创建及交接中的桶。

### 4.2 条带锁内值拷贝与单向无死锁协议

`ObjectIndex` 按完整 key 哈希分片，启动参数 `--object_index_shards`
默认 16,384，必须为 1 到 131,072 之间的 2 的幂。启动后分片数固定，
启动时可用 `--object_index_initial_slots_per_shard` 预留每片槽位，默认 0 表示按需分配。
每片使用独立读写锁，片内目录按需扩缩。桶使用原子状态和在途计数控制准入。

1. **条带锁内值拷贝，`BucketArena` 指针绝不逃逸。**
   - Get、Exist、Start 与两个 V2 终态持有对应 key 的条带锁才能读写槽位。
     所需位置、大小及校验值按值拷贝，禁止把原始槽位指针带出临界区。
   - 因此，只要后台清表线程（路径 A）顺序扫完该桶 `BucketArena` 中的全部记录、并在各自 `key 条带锁` 内摘除所有仍指向该 Arena 的正向指针，就从结构上保证全进程已无任何线程持有该 Arena 的引用，**扫完即可直接整块归还 Slab 内存池**，无需引入复杂的 Epoch-Based Reclamation（EBR）或无锁 RCU 延迟回收。

2. **不可逆 `RETIRING` 排空 + 单向锁序，结构上杜绝死锁。**
   - **前台路径**。Get、Exist 和两个 V2 终态先取得 key 条带锁，
     再通过 `BucketAdmissionGuard` 原子检查桶状态并增加在途计数。
     锁内拷贝位置或处理终态，Get 命中更新热度。离开前释放准入和条带锁。
   - **退役入口**。`TryRetire` 持有桶状态锁，不持 key 条带锁。
     按调用参数检查是否允许退役 ACTIVE 桶、是否检查封存保护期及热度上限。
     进入 RETIRING 后不再接受新准入，等待在途计数归零并记录单调时间。
     全局策略在锁内复核任期和快照时效。全局淘汰和本机自保只在无在途准入时
     短暂设置最终检查位，复查热度和有效字节类别。此时新准入等检查完成后重判；
     桶被跳过时恢复准入，不会因为检查本身产生未命中。只有从 ACTIVE 退役才清除 Lane 引用。
   - **双路回收**。以排空后的 `retired_at` 为起点。
     - **路径 A（异步清表）**：后台清表线程顺序遍历该桶 `BucketArena`，逐条（或按条带分组）获取 `key 条带锁` 核对指针匹配并摘除，**全程不再持有桶锁**；遍历结束立即归还全部 Arena Slab。
     - **路径 B（30 秒延迟删盘）**：将 `(bucket_id, retired_at + 30s)` 投入定时器队列（不占用清表线程），到期复核挂载健康后直接 `unlink` `{root}/epoch_{local_epoch}/bucket_{bucket_id:06d}.data`，失败转入 `CLEANING` 退避队列。
   - **死锁免疫证明**：前台仅按 `key 条带锁 → 桶共享准入` 方向嵌套；退役关门仅持桶独占锁、不拿任何条带锁；清表仅拿单条 `key 条带锁`、不拿任何桶锁。三者之间不存在环路等待，死锁在结构上不可能发生。

### 4.3 单机内存计量与两档防线

[配置](../../../include/moonindex/config.h)已有 75%、85%、95% 三个阈值。
生产入口通过本机内存监控触发自保和新写入拒绝，独立于 GC 选主。

为避免逻辑计数忽略堆碎片或延迟反映 Arena Slab 释放，单机内存监控采用**双口径取较大值**：

```text
effective_mem = max(
    process_active_memory_rss,                  // /proc/self/statm 或 allocator 活跃内存
    arena_slab_bytes + index_dir_bytes + base_overhead_bytes
)
```

- **第一档（默认高水位 85% / 170 GB）**：触发本机异步 LRU 自保淘汰，按本机 `local_buckets` 中 `SEALED ≥ 33 s` 桶的 `last_hit_sec` 升序置 `RETIRING`，直接复用上述双路回收执行器释放内存与磁盘。
- **第二档（默认硬上限 95% / 190 GB）**。新 Start 返回 `NO_AVAILABLE_HANDLE`。
  在途终态、读查询与后台清表继续，内存回落后恢复新写入。

## 5. 内存核算与验收要点

[当前索引](../../../include/moonindex/object_index.h)分开保存槽位指针和标签。
64 位进程每个目录槽位使用 8 B 指针和 1 B 标签，32 位 `hash_tag` 保存在记录头内。
[分片扩容](../../../src/object_index.cpp)从 16 个槽位开始，插入后若将超过
75% 负载则先将该分片容量翻倍。删除后负载低于 1/8 时尝试缩容，保留启动时预分配的槽位下限。

以[设计基线](baseline.md)中最忙节点的 6 亿活跃映射为例，
每个分片平均约 36,621 项，超过 32,768 个槽位的负载上限，
在 65,536 个槽位的分片内可容纳 49,152 项。若各分片均落在这一档，
则目录数组共 `16,384 × 65,536 × 9 = 9,663,676,416 B`，约 9.66 GB。
19 台重新填充后平均每分片约 38,549 项，在相同假设下仍落在这一档。

目录只计仍有映射的对象。被覆盖或撤销的旧记录仍占用桶内空间。
按 8 亿条记录、每条 96 B 估算，记录区为 76.80 GB。
验收时采集 `DirectoryBytes()`（含分片结构）、Slab 活跃与缓存字节数、进程峰值 RSS，
核对分片偏斜、扩容时新旧数组共存、未用空间及回收滞后造成的差异。

**核心验收矩阵：**

| 验证场景 | 验收要点 |
| --- | --- |
| 同代旧终态隔离 | 分别换偏移和换桶，旧 End、Revoke 返回 -700，新占位保持不变 |
| 32 B 紧凑头与边界值 | 验证 `sizeof(BucketRecordHeader) == 32`、零校验值与超长 key |
| 分层路径与同号跨代隔离 | 验证两进程同为 `bucket_id = 1` 时分别位于不同 `epoch_{uuid}/` 子目录，Client FD 缓存与缺失上报互不串桶 |
| 并发退役、读取与同名重写 | 交错查表、分配、终态与退役。验证无死锁、无悬空引用、清表不误删新记录 |
| Slab 整块归还与碎片率 | 持续满载写满并淘汰多轮，验证清表结束后 Arena Slab 整块释放且进程 RSS 稳定回落，无长期单调上涨 |
| 85% / 95% 防线 | 注入偏斜写入并放慢清表，验证高水位回收、硬上限只拒绝新 Start |
