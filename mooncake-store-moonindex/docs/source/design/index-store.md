# MoonIndex 单副本 · 内存索引与桶状态设计

[返回文档目录](../../README.md)

[整体架构](architecture.md) · [设计基线](baseline.md) · [服务发现与路由](routing.md) · [写入路径](write-path.md) · [读路径](read-path.md) · [淘汰与 GC](eviction.md)

单副本架构彻底移除外部事务数据库（FDB / TiKV）与跨机备索引。
每台 MoonIndex Server 在本机内存中独占维护**本进程当前 `server_epoch` 创建的桶**及其正反向索引，
不保存远端桶描述符、不维护两级退役位图、不做索引落盘或扫描数据文件重建。
[路由层](routing.md)决定请求到达哪台 Server，本机内存索引始终以完整 `ObjectKey` 判等定位。

## 1. 本机内存结构与所有权

```mermaid
flowchart LR
    OI["ObjectIndex (分片并发哈希目录 · 条带锁 · ~5 GB)"] -->|"指向当前槽位 (锁内值拷贝)"| ARENA
    LB["local_buckets 本机桶表 (按 bucket_id 索引 · ~1.53 万桶 < 20 MB)"] -->|"持有 Arena 引用 · 状态 · 热度"| ARENA

    subgraph ARENA["本机 BucketArena (按桶 2~4 MiB Slab 顺序追加)"]
        R1["槽位 1: 32B 紧凑头 + 完整 K3 (有效)"]
        R2["槽位 2: 32B 紧凑头 + 完整 K4 (已被新桶覆盖)"]
        R3["槽位 3: 32B 紧凑头 + 完整 K5 (有效)"]
    end

    LANE["Allocation Lanes (默认 2 条 · 各独占 1 ACTIVE 桶)"] -->|"推进 64 位 tail · 追加槽位"| LB
    POOL["共享 BucketPool (默认 4 个 PRECREATED 桶)"] -.->|"切桶弹出"| LANE
    LB -.->|"删盘失败入队"| CQ["本机 CLEANING 退避重试队列"]
```

| 内存结构 | 键或组织形式 | 保存内容与规模 |
| --- | --- | --- |
| `ObjectIndex` | 分片并发哈希目录（完整 `ObjectKey`） | `hash_tag` 与指向 `BucketArena` 槽位的稳定指针；单机承载约 5 亿条存活对象，目录与条带锁约 **5 GB** |
| `BucketArena` | 按本地桶分 Slab（2～4 MiB）顺序追加 | 32 B 紧凑头 + 变长完整 `ObjectKey`（正反向共享同一份 key 字节）；桶退役清表完成后整块归还内存池 |
| `local_buckets` | 按本地 `bucket_id` 索引 | 桶状态、`append_tail`、`valid_bytes`、封存时间、低利用率标记、原子 `last_hit_sec`、准入控制与 `BucketArena` 引用；单机约 1.53 万桶，不足 **20 MB** |
| `Allocation Lane` | 本机通道（默认 2 条） | 独占 1 个 4 GiB `ACTIVE` 桶及其 64 位追加尾指针，共享访问本机 `BucketPool` |
| `CLEANING` 退避队列 | 本机待删列表 | 仅存放等满 30 秒后 `unlink` 报错的本地桶路径，用于后台幂等重试 |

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

- **目录隔离收益**：单个 `epoch_{server_epoch}/` 子目录下仅含本进程创建的桶文件（稳态约 1.53 万个），避免 30 万级文件平铺在单一根目录，且使 GC Leader 每 30 秒扫描顶层目录即可毫秒级识别并整批清理崩溃节点的离线目录。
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
- 下一条记录按 8 B 对齐追加（若 `key_len` 非 8 B 倍数，平均多占 0～7 B 填充，整体仍远低于 112 B 保守上界）。
- **Slab 分块管理**：每个本机桶的 `BucketArena` 按固定 Slab（建议 2～4 MiB）按需分配并链式追加，桶激活时不一次性预占满桶内存；整桶后台清表完成后，将全部 Slab 整块归还本机 Slab 内存池（或 allocator），从根源抑制 100 GB 级运行时的堆碎片。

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

```mermaid
stateDiagram-v2
    [*] --> PRECREATED : 排他创建 epoch_UUID/bucket_ID.data
    PRECREATED --> ACTIVE : Lane 弹出激活 (初始化 last_hit_sec)
    ACTIVE --> SEALED : 桶满切桶或优雅下线封存 (记录 sealed_at_s)
    SEALED --> RETIRING : 阈值策略或本机自保且封存满 33 秒，或确认文件缺失
    ACTIVE --> RETIRING : 缺失桶复核确认 ENOENT
    RETIRING --> CLEANING : 路径 B 等满 30s unlink 失败转入本机退避队列
    RETIRING --> [*] : 路径 A 清表释 Arena 且路径 B 删盘成功
    CLEANING --> [*] : 后台退避重试 unlink 成功
```

| 桶状态 | 新分配 | 读已发布 | 在途 `END` | 5 秒等深摘要中的处理 |
| --- | --- | --- | --- | --- |
| `PRECREATED` | 否 | 否 | 否 | 只报预建数 |
| `ACTIVE` | 所属 Lane | 是 | 是 | 计入水位，不参与分组 |
| `SEALED` | 否 | 是 | 是 | 全部计入水位，合格后分为低利用率与普通候选 |
| `RETIRING` | 否 | 否 | 否 | 只报退役积压数 |
| `CLEANING` | 否 | 否 | 否 | 只报删盘重试数，不与退役积压重复 |

**属主保留排名与桶号的映射。** 按本代报告序号冻结合格候选的值拷贝。
低利用率桶单列，普通桶按 `(last_hit_sec, sealed_at_s, bucket_id)` 升序，
本机排名从 1 开始。每 16 桶上报一个代表的时间偏移，桶 ID 和列表只留在本地。
收到策略后按指定快照找回桶号，再检查当前桶表。快照不能延长桶或 Arena 的寿命，
不允许用新排名解释旧边界。在线全量对账另按当前桶表提供文件清单。

### 4.2 条带锁内值拷贝与单向无死锁协议

`ObjectIndex` 按完整 key 哈希分片，分片数支持通过启动参数配置调整（如 `object_index_shards`，默认 16,384，须为 2 的幂且满足 `1 <= object_index_shards <= 131,072`；进程启动初始化后运行期保持固定，不做动态扩缩分片），每分片配独立条带锁；`local_buckets` 中每个桶维护独立桶准入控制（轻量桶读写锁或原子 `state` + `in_flight` 计数）。所有并发交互遵守两条铁律：

1. **条带锁内值拷贝，`BucketArena` 指针绝不逃逸。**
   - `Get`、`Exist`、`BatchPutStart` 与 `BatchPutEnd` 都在持有对应 `key 条带锁` 期间读取或修改 `BucketArena` 槽位，并将所需位置元数据（`bucket_id`、`offset`、`object_size`、`crc32c`、`has_checksum`，约 28 B）按值拷贝到栈/响应缓冲后即刻解锁，**绝不将 `BucketArena` 原始指针带出条带锁**。
   - 因此，只要后台清表线程（路径 A）顺序扫完该桶 `BucketArena` 中的全部记录、并在各自 `key 条带锁` 内摘除所有仍指向该 Arena 的正向指针，就从结构上保证全进程已无任何线程持有该 Arena 的引用，**扫完即可直接整块归还 Slab 内存池**，无需引入复杂的 Epoch-Based Reclamation（EBR）或无锁 RCU 延迟回收。

2. **不可逆 `RETIRING` 排空 + 单向锁序，结构上杜绝死锁。**
   - **前台路径（`Get` / `Exist` / `BatchPutEnd`）**：先加 `key 条带锁` 查 `ObjectIndex` 拿到目标 `bucket_id` → 获取该桶的共享准入（读锁或原子检查 `state` 并递增 `in_flight`）→ 确认桶处于 `ACTIVE`/`SEALED` → 锁内完成值拷贝或 `PENDING→COMMITTED` 状态翻转（`Get` 命中同时原子更新 `last_hit_sec`）→ 立即释放桶准入与 `key 条带锁`（微秒级临界区，锁内严禁做 RPC、网络发送或 DFS I/O）。
   - **退役关门。** 不持 key 条带锁，独占桶锁。全局策略和本机自保都要确认
     桶仍为 SEALED、封存满 33 秒且未变热。策略路径还需复核任期和指定快照。
     缺失文件复核允许 ACTIVE 或 SEALED 直接退役。将桶不可逆置为 RETIRING，
     等待本机 `in_flight` 查表和发布临界区退出后释放桶锁。
   - **双路并行回收**：排空完成的瞬间记录本机单调时钟 `retired_at` 并同时推进：
     - **路径 A（异步清表）**：后台清表线程顺序遍历该桶 `BucketArena`，逐条（或按条带分组）获取 `key 条带锁` 核对指针匹配并摘除，**全程不再持有桶锁**；遍历结束立即归还全部 Arena Slab。
     - **路径 B（30 秒延迟删盘）**：将 `(bucket_id, retired_at + 30s)` 投入定时器队列（不占用清表线程），到期复核挂载健康后直接 `unlink` `{root}/epoch_{local_epoch}/bucket_{bucket_id:06d}.data`，失败转入 `CLEANING` 退避队列。
   - **死锁免疫证明**：前台仅按 `key 条带锁 → 桶共享准入` 方向嵌套；退役关门仅持桶独占锁、不拿任何条带锁；清表仅拿单条 `key 条带锁`、不拿任何桶锁。三者之间不存在环路等待，死锁在结构上不可能发生。

### 4.3 单机内存计量与两档防线

为避免逻辑计数忽略堆碎片或延迟反映 Arena Slab 释放，单机内存监控采用**双口径取较大值**：

```text
effective_mem = max(
    process_active_memory_rss,                  // /proc/self/statm 或 allocator 活跃内存
    arena_slab_bytes + index_dir_bytes + base_overhead_bytes
)
```

- **第一档（默认高水位 85% / 170 GB）**：触发本机异步 LRU 自保淘汰，按本机 `local_buckets` 中 `SEALED ≥ 33 s` 桶的 `last_hit_sec` 升序置 `RETIRING`，直接复用上述双路回收执行器释放内存与磁盘。
- **第二档（默认硬上限 95% / 190 GB）**：若写入洪峰快于清表速度导致逼近硬上限，入口立即拒绝新的 `BatchPutStart`（返回 `NO_AVAILABLE_HANDLE` 快速失败防 OOM），同时继续放行在途 `BatchPutEnd`、读查询与后台清表，待 `effective_mem` 回落到安全线以下后自动恢复写入。

## 5. 内存核算与验收要点

按 [设计基线](baseline.md) 的 100 亿存活对象、20 台等权 Server（单机平均 5 亿对象、约 1.53 万本机桶；最忙节点按 `1.2 偏斜 × 1.2 驻留 ÷ 90% 填充 = 8 亿槽位` 核算）：

| 内存组成部分 | 96 B 精简布局（主口径） | 112 B 兼容基线（保守上界） |
| --- | ---: | ---: |
| `BucketArena` 记录区（8 亿槽位） | **76.8 GB**（32 B 头 + 64 B key） | 89.6 GB（48 B 头 + 64 B key） |
| `ObjectIndex` 并发哈希目录与条带锁 | **~5.0 GB** | ~10.0 GB |
| `local_buckets` 本机桶表（~1.53 万桶） | **< 20 MB** | < 20 MB |
| 进程栈、RPC 缓冲、Slab 池与运行余量 | **~20.0 GB** | ~24.0 GB |
| **最忙节点总计（20 台 / 19 台故障稳态）** | **101.8 GB / 105.8 GB** | **123.6 GB / 128.3 GB** |

**核心验收矩阵：**

| 验证场景 | 验收要点 |
| --- | --- |
| 同代旧终态隔离 | 分别换偏移和换桶，旧 End、Revoke 返回 -700，新占位保持不变 |
| 32 B 紧凑头与边界值 | 静态断言 `sizeof(RecordHeader) == 32`；验证 `crc32c == 0` 且 `has_checksum == true` 正常校验；验证单对象 `4 GiB − 1` 及超 `key_len` 拦截 |
| 分层路径与同号跨代隔离 | 验证两进程同为 `bucket_id = 1` 时分别位于不同 `epoch_{uuid}/` 子目录，Client FD 缓存与缺失上报互不串桶 |
| 并发退役、读取与同名重写 | 高并发压测 `Get` + `BatchPutStart` + `BatchPutEnd` + `RETIRING` 交错，验证无死锁、无 UAF（ASAN/TSAN）、旧桶清表零误删新桶同名 key |
| Slab 整块归还与碎片率 | 持续满载写满并淘汰多轮，验证清表结束后 Arena Slab 整块释放且进程 RSS 稳定回落，无长期单调上涨 |
| 85% / 95% 双口径防线 | 注入 1.3× 偏斜写洪峰并人为放慢清表，验证 85% 准时触发本地 LRU、95% 拒写新 `BatchPutStart` 但不阻断 `BatchPutEnd` 和读查询，全程无 OOM |
