# MoonIndex 全局容量管理与整桶淘汰（GC）详细设计

本文是 [MoonIndex 整体架构设计](architecture.md) 的淘汰与垃圾回收（GC）子系统详细设计，以
[设计基线](baseline.md)、[服务发现与请求路由](routing.md)、[数据库表与事务设计](index-store.md)、
[写入路径详细设计](write-path.md) 和 [读路径详细设计](read-path.md) 为前置约束，
覆盖 GC Leader 选举、低利用率桶优先淘汰、按桶数高水位 LRU 淘汰、宕机孤儿桶封存、
`CLEANING` 桶索引与文件回收、DFS 与数据库双向集合对账，以及全量异常恢复协议。

## 1. 设计范围与系统边界

### 1.1 核心设计决策

1. 每个桶由 `server_epoch` 和 `bucket_id` 共同定位。
   由一台 Server 兼任 GC Leader。默认每 30 秒扫完整张桶状态表，
   无需全局桶号发号器或持久化计数器。
2. 先退役全部符合条件的低利用率封存桶，再按更新后的桶数判断水位。
   超出多少，按 LRU 选择多少合格冷桶。候选不足时只处理合格桶。
3. 退役时原子更新状态并删除访问时间行。前台 Get 和 Exist 只查正向索引。
   进入 CLEANING 后未删除的 COMMITTED 仍可命中。
4. Leader 分发任务，各 READY Server 并行回收不同的桶。Worker 先清空
   索引，再等足 30 秒删文件，最后删状态。等待时释放执行名额。
5. **对账。** 每 30 分钟先扫 DFS，再扫数据库，最后线性一致读取 etcd `epochs/`。
   排除在线 UUID 的预建文件，离线文件须经过冷静期和删除前复核（§7）。

### 1.2 现有代码复用边界

| 能力 | 复用现有 `mooncake-store` 组件 | 说明 |
| --- | --- | --- |
| GC Leader 选举与租约监控 | `EtcdLeaderCoordinator`（`ha/leadership/backends/etcd/`） | 使用独立 etcd 选举目录 `/moonindex/{cluster}/gc_leader`，复用 Lease 续租与失主回调 |
| 回收任务选路 | `ServiceDiscovery` | Range + Watch 跟踪 `servers/`，仅用于选择 READY Worker |
| 孤儿判定 | `EtcdConnection` | 每轮扫桶后线性一致读取 `epochs/`，保留全部已注册 UUID |
| 挂载点健康检查 | `CheckDfsMount`（`dfs_mount_health.h`） | 每次 `unlink`、孤儿桶 `stat` 与双向对账前实时检查 `/proc/mounts` 与 `/proc/storage` |
| DFS 根目录身份校验 | `ParseDfsRootIdentity` / `.mooncake_dfs_root_identity`（`dfs_root_identity.h`） | 双向对账前校验挂载目录仍属于当前集群与同一存储代际 |
| POSIX 文件操作 | `PosixFsAdapter` | 执行 `stat`、`unlink`、`readdir` |

---

## 2. 核心安全不变量

GC 与淘汰模块的所有状态跃迁、清理与对账逻辑必须严格满足以下 **7 条安全不变量**：

| 编号 | 不变量 | 含义与保障手段 |
| --- | --- | --- |
| **G1** | 唯一调度与脑裂安全 | 任一时刻至多 1 台 GC Leader 当选；所有状态跃迁与清理均经由 `IndexStoreAdapter` 事务条件校验（TiKV 需对 `BucketState` 事务内加锁复核，防 Snapshot Isolation 写偏序），即便发生短暂切主或脑裂也绝不破坏状态机或误删活跃数据。 |
| **G2** | 桶数统计唯一真值零漂移 | 不维护全局桶数计数器，每轮 GC 直接扫描 `BucketState` 汇总 `ACTIVE`/`SEALED`/`CLEANING` 桶数，异常退役、宕机与重放均不会造成计数漂移。 |
| **G3** | 候选资格 | 低利用率与 LRU 仅选 SEALED 且封存保护期已满的桶 |
| **G4** | 保护在途读 | 索引清空后本机等待 30 秒，重派重新确认并计时 |
| **G5** | 保护新副本 | 事务复核 CLEANING。仅删代际和桶号均匹配的正向行，同批移除旧桶反向行 |
| **G6** | 删除桶状态 | 文件确认已删后，事务复核 CLEANING 和反向索引为空才删除状态 |
| **G7** | 挂载健康、活跃预建池排除与差异熔断 | `unlink` 与双向对账前必须校验 `CheckDfsMount == kPresent`（对账同时校验 `.mooncake_dfs_root_identity`）；对账遇 `D_dfs_only` 严禁删除 `server_epoch` 仍在线的活跃预建文件；单轮总差异超阈值立即熔断只告警不删。 |

---

## 3. 数据模型衔接与桶状态机

四张逻辑表的编码见[数据库设计](index-store.md)。绝对时间戳使用 Unix 秒，
超时和定时器使用单调时钟，按各配置单位计量。

### 3.1 桶状态、访问时间和索引

- `BucketState` 每行 30 B。`state` 决定是否允许追加和是否计入水位，
  `state_changed_s` 记录状态变更时间，`is_low_utilization` 标识低利用率。
  标志的判定方法、赋值时机和异常处理待定。
- `BucketAccess` 每行 28 B。激活时在创建状态行的同一事务写入
  `last_access_s`，初值为激活时间。封存保留该行，退役时原子删除。
  后台热度刷新只更新已有行。预建桶未激活时两表均无记录。
- `BucketMember` 按桶前缀枚举历史成员。`ObjectIndex` 保存当前位置。
  GC 比对代际和桶号，只删仍指向本桶的记录，保留其他桶的同名 key。

### 3.2 桶生命周期

```mermaid
stateDiagram-v2
    [*] --> ACTIVE : 激活并创建状态行和访问时间行
    ACTIVE --> SEALED : 切桶、计划下线或发现离线代际
    SEALED --> CLEANING : 低利用率或 LRU 选中，删除访问时间行
    ACTIVE --> CLEANING : 确认文件缺失，删除访问时间行
    SEALED --> CLEANING : 确认文件缺失，删除访问时间行
    CLEANING --> [*] : 清索引、等满 30 秒、删文件、删状态
```

首批桶在 Server 发布 READY 前激活，运行中切桶再从共享预建池取桶。
CLEANING 禁止追加。清理进度由反向记录和文件是否存在体现，
不增加数据库状态或清空时间戳。

---

## 4. GC Leader 选举与分布式并行回收架构

### 4.1 选主、初始化、失主与全集群分工

1. **选举机制**：集群内全部 `READY` Server（≤ 20 台）复用 `EtcdLeaderCoordinator`，在独立 etcd 目录 `/moonindex/{cluster}/gc_leader` 上竞争唯一 Leader 锁（租约 TTL 默认 `15s`，每 `5s` 续租）。
2. **职责解耦（Leader 调度 + 全 Server 执行）**：
   - **GC Leader（1 台）**。扫描桶状态，封存离线代际的 ACTIVE 桶，
     退役低利用率桶并按水位执行 LRU 淘汰。维护在途任务并处理退避与重派。
     每 30 分钟执行双向集合对账。
   - **所有可用 READY Server**（含 Leader 自身）接收
     [定向调用](routing.md) `ReclaimBucket`。本机任务直接入后台池。
     按桶并行执行，每个桶按第 6 节的顺序清理。
3. **当选初始化**：确认注册租约和选主租约有效，等待 Discovery 完成初始同步
   后再分发任务。每轮按 §5.1 获取在线 UUID，不根据 Watch 快照缺项封桶或删文件。
4. **失主与优雅退出**：
   - 失去 GC 领导权时立即停止选桶、分发和对账，清空本地分发账本。
     本机注册租约仍有效时可继续提供普通服务。若注册租约失效，立即停止
     所有新任务并按[路由设计](routing.md) §4.4 退出，无需等待选主租约到期。
   - 各 Worker 上已在途的 `unlink` 与单批 CAS 清理事务因均针对 `CLEANING` 桶且具备条件校验与幂等性，自然收尾或安全退出，绝不破坏数据一致性；
   - Server 进入 `DRAINING` 优雅下线时主动调用 `ReleaseLeadership` 触发快速切主，同时拒绝接收新的 `ReclaimBucket` 派发。
5. **前后台资源隔离**：所有 Server（含 GC Leader）均继续处理前台读写 RPC，GC 调度、文件删除、索引清理与对账全部运行在独立低优先级线程池与独立后台 DB 并发配额中，**绝不挤压 20 ms 读 / 100 ms 写均值与 P99/P99.9 尾延迟基线**。

### 4.2 GC Leader 调度分发与 Worker 并发执行架构

```mermaid
flowchart TD
    E["etcd 选出一台 READY Server"] --> L["GC Leader"]
    L --> S["每 30 秒扫描 BucketState"]
    S --> V["复核在线代际，封存离线桶"]
    V --> LOW["退役所有合格的低利用率桶"]
    LOW --> H{"剩余计数超过高水位？"}
    H -->|是| A["批查 BucketAccess，按差额退役冷桶"]
    H -->|否| D["汇总待分发的 CLEANING 桶"]
    A --> D
    D --> W1["Server 1 回收池"]
    D --> W2["Server 2 回收池"]
    D --> WN["Server N 回收池"]
    L --> R["每 30 分钟双向对账"]
```

---

## 5. 周期扫描与淘汰策略

默认每 30 秒执行一轮（`eviction_check_interval_ms = 30000`），依次执行 A、B、C、D。

### 5.1 阶段 A：全桶扫描与离线代际的 ACTIVE 桶封存

1. **先扫桶。** 分页扫完 `BucketState` 并按状态计数，保留本轮看到的
   ACTIVE 桶及创建者 UUID。每行 30 B，10 万桶状态约 3 MB（单份逻辑量）。
   扫描不完整时跳过本轮判定，不使用部分计数触发淘汰。
2. **再查在线 UUID。** 通过 `EtcdConnection` 对本集群 `epochs/` 发起一次
   线性一致的前缀 Range，得到集合 `E_live`。使用最新版本，禁用陈旧读。
   STARTING、READY、DRAINING 都保留 UUID。注册先于激活，因而新进程即使
   尚未出现在本地 Watch 快照中，也能在本轮查到。只处理本轮已扫描的桶。
   统一批查，无需逐桶访问 etcd。默认每 30 秒一轮，约 0.033 次/秒。
3. **检查结果。** 超时、查询失败、响应不完整、格式非法、空集合或缺少
   Leader 自身 UUID 时跳过孤儿处理并告警，禁止把失败当作全员离线。
   发现自身注册丢失、归属变化或租约失效时停止调度并退出。
   若仅本轮查询失败，且注册和选主租约均有效，常规淘汰仍按已有封存桶执行。
4. **逐桶复核。** 创建者 UUID 在集合内则保留 ACTIVE。否则即使相同
   IP:Port 已有新进程，旧 UUID 的桶仍按离线处理。仅当本机注册、领导权
   仍有效时执行条件事务，复核原 UUID、桶号和 `state == ACTIVE`。
   状态已变或记录已删除则跳过。只封存旧桶，不接管尾指针。
   - 正常封存时更新 `state_changed_s`，保留 `BucketAccess`。
     不恢复尾指针，不按文件大小推导低利用率标志。封存后等待保护期满。
   - 挂载健康且确认文件缺失时，按异常退役事务进入 CLEANING 并删除
     访问时间行，优先清理索引。
   - 旧进程失租前发出的事务可能晚于扫描落库。下轮重新扫描，封存新发现的
     离线代际激活桶。对未入库预建文件另按 §7 处理。

### 5.2 阶段 B：退役全部合格的低利用率桶

两种选桶策略共用一个候选条件。桶必须为 SEALED，且
`now_s >= state_changed_s`，两者之差达到封存保护期。
默认 33 秒包含占位覆盖阈值 30 秒和 3 秒时钟偏差余量。
比较前将毫秒配置向上取整到秒，避免与 Unix 秒直接混算。
遇到时钟回退跳过该桶。此保护期不限制 `BatchPutEnd`。

本轮先选出所有 `is_low_utilization == true` 的合格桶。
低利用率退役独立于高水位。每次退役成功后更新本轮计数，
减少 SEALED、增加 CLEANING，并将该桶移出候选集合。

### 5.3 阶段 C：按差额选择 LRU 桶

1. `count = active_count + sealed_count`。预建桶和 CLEANING 桶不计入水位。
   当 `count <= high_watermark_buckets` 时直接转阶段 D。
2. 计算 `N = count - high_watermark_buckets`。
   按代际和桶号批查剩余候选的 `BucketAccess.last_access_s`。
   由早到晚选取 N 个桶。相同访问时间依次按 `state_changed_s`、
   `server_epoch`、`bucket_id` 排序。读取失败不能当作时间为零。
3. 逐桶执行下述退役事务。仅成功退役才扣减差额。候选不足则等待下轮
   重新扫描，绝不选取 ACTIVE 或保护期内的桶。
   例如当前 1,080 桶，高水位 1,000，先退役 30 个低利用率桶，
   还应选出 50 个合格冷桶。

**统一退役事务。** 复核代际、桶号、SEALED 和候选条件，更新
`BucketState.state = CLEANING`、`state_changed_s = now_s`，
同时删除对应 `BucketAccess` 行。异常退役允许从 ACTIVE 或 SEALED
进入 CLEANING，同样删除访问时间行。冲突后重读，已退役则不重复扣数。
热度刷新只更新已有行。`BatchPutEnd` 只改仍匹配的正向占位。
新 `BatchPutStart` 仍须检查目标桶，不能向旧桶追加。

**选桶量与执行并发独立。** 不设单轮退役数量上限。已退役的桶不再计入水位，
但文件仍占用物理空间。单独监控待清理桶数、实际释放速度和 DFS 剩余空间。

## 6. 阶段 D：分发与回收

本轮合并扫描到的和新退役的 CLEANING 桶，立即按负载分发。
切主或重派后接手方从数据库确认剩余工作。

### 6.1 Server 间分发协议（`ReclaimBucket`）与调度规则

复用 [routing.md](routing.md) §4.3 的 Server 间定向调用机制（指定目标 `server_id` 与 `epoch`，禁止随机改投）：

```cpp
struct ReclaimBucketRequest {
    ServerEpoch target_epoch;  // 接收任务的 Worker UUID，16 B
    ServerEpoch server_epoch;  // 创建桶的进程 UUID，16 B
    uint32_t bucket_id;
    uint64_t state_changed_s;  // 进入 CLEANING 的时间，不用于删文件倒计时
};

struct ReclaimBucketResponse {
    ErrorCode status;  // 已受理、暂不可用或内部错误
    std::string detail;
};
```

**分发规则**

- Leader 以 `(server_epoch, bucket_id)` 为键维护在途任务，记录目标地址、
  目标代际和派发时间。同一桶同时只派给一台 Worker。优先选在途任务较少、
  有执行名额的 READY 实例。本机直接入队，远端调用前复核目标代际。
- 每台 Worker 默认最多同时执行 4 个任务。满载时排队或退避，
  保留 CLEANING 供后续继续。排队和并发限制不改变本轮退役目标数。
- 等待删文件时，Worker 释放工作线程和执行名额，任务仍在 Leader 的
  在途表内。定时器到期后重新申请执行名额，不提前执行删除。
  统计正在执行与延迟等待的任务数，等待任务不得占用数据库事务或执行配额。
- 任务完成后回报，或由下轮扫描确认状态行已消失。挂载故障、删除失败、
  池满时退避重派，退避从 5 秒起，最大 300 秒。避开已知挂载故障节点。
  目标下线、代际变化或任务超时（默认 180 秒）时，若仍为 CLEANING，
  清理旧的在途记录，下一轮重派。

### 6.2 单桶顺序清理

```mermaid
flowchart TD
    IN["Worker 校验 READY、租约与任务代际"] --> T["事务复核 CLEANING"]
    T --> M{"按桶前缀扫描 BucketMember 为空？"}
    M -->|否| CAS["删除仍匹配的正向记录和本批反向行"]
    CAS --> C{"提交结果"}
    C -->|成功| T
    C -->|失败| STOP
    C -->|未知| R["从本批起点重扫"]
    R --> T
    M -->|是| WAIT["释放执行名额，单调时钟等待 30 秒"]
    WAIT --> SLOT["重新获取执行名额"]
    SLOT --> CHECK{"挂载健康且仍是 CLEANING？"}
    CHECK -->|否| STOP["停止本次清理并回报 Leader"]
    CHECK -->|是| FILE{"删除文件成功或确认不存在？"}
    FILE -->|否| STOP
    FILE -->|是| LAST{"最终事务复核 CLEANING 且反向前缀为空？"}
    LAST -->|是| DONE["删除 BucketState"]
    LAST -->|否| KEEP["不删除状态行"]
```

**第一步，清空索引。** Worker 按 `(server_epoch, bucket_id)` 前缀分页，
每批默认最多 256 行，受事务字节预算约束。每笔事务检查桶仍为 CLEANING，
从反向键提取 `object_key`，批读 `ObjectIndex`。只有正向记录的代际和桶号
均匹配时才删除，包括 COMMITTED 和 PENDING。已换桶则保留新位置。
无论正向记录是否匹配，都在同一事务删除本批旧桶反向行。
结果未知不得推进游标，重新读取该批。确认已清空须检查整个桶前缀。
正向写入和反向成员在 `BatchPutStart` 中原子创建，清理时禁止向该桶新增成员。

**第二步，等足 30 秒再删文件。** 清理期间仍可能查询到最后一条旧位置。
确认反向前缀为空后，才以本机单调时钟计时，进入延迟队列。
例如清理耗时 10 秒，最早第 40 秒才能删文件。
读取保护窗口默认从 Client 发起请求算起 25 秒。不得用进入 CLEANING 的
时间抵扣等待。重派后，即使接手时索引已空，也要重新确认并等满 30 秒。

重新获得执行名额后，检查目标身份、挂载健康和 CLEANING 状态。
按完整代际和桶号定位文件，执行 `unlink`。健康挂载下确认 `ENOENT`
视为已删。其他 I/O 错误保留桶状态并回报，供 Leader 重派。

**第三步，删状态。** 仅在文件删除成功或已确认不存在后，开启最终事务，
复核 `BucketState.state == CLEANING` 且扫描反向前缀（limit 1）为空，
再删除状态行。状态行已不存在时幂等结束。未完成前保留 CLEANING。
Worker 宕机或 Leader 换届后，接手方按以上顺序执行，不能继承旧计时。

---

## 7. 双向集合对账（每 30 分钟）

预创建桶未入库，加上极端进程强杀、存储异常或运维误操作，仍可能产生无主孤儿文件或缺失物理文件的死桶记录。GC Leader 每 **30 分钟**执行一次低优先级双向集合对账（**不做“先比总数”跳过**，防 1 多 1 少互相抵消）。

### 7.1 对账流程与活跃预建池排除

```mermaid
flowchart TD
    START["GC Leader 每 30 分钟对账"]
    START --> PRE{"挂载正常、根目录身份匹配且 Discovery 就绪？"}
    PRE -->|"否"| ABORT["立即中止对账并触发 P0 告警（绝不删文件或改库）"]
    PRE -->|"是"| S1["1. 扫描 DFS，按文件名白名单得到 S_dfs"]
    S1 --> S2["2. 扫描全部 BucketState 得到 S_db"]
    S2 --> S3{"3. 线性一致读取 etcd epochs/，结果可信？"}
    S3 -->|"否"| ABORT
    S3 -->|"是"| FLT["从 DFS 独有文件中剔除在线 UUID，得到 D_dfs_orphan"]
    FLT --> DIFF["计算 D_db_only = S_db - S_dfs，合计两类差异数量"]
    DIFF --> FUSE{"总异常差异 > max(50, ceil(0.05 * |S_db|))？"}
    FUSE -->|"是"| TRIP["触发对账熔断：只告警打点，本轮不执行任何删除或退役"]
    FUSE -->|"否"| ACT["按单轮限速（默认 32 个/轮）分别处置"]

    ACT --> DFSONLY["离线预建文件：冷静期后二次复核"]
    DFSONLY --> SAFE{"确认旧写已隔离、挂载和领导权有效、UUID 仍离线且库中无桶？"}
    SAFE -->|"是"| DELETE["删除孤儿文件"]
    SAFE -->|"否或未知"| KEEP["保留文件，记录原因"]
    ACT --> DBONLY["D_db_only 排除 CLEANING，健康挂载下再次确认 ENOENT"]
    DBONLY -->|"ACTIVE / SEALED"| TOCLEAN["退役并删除访问时间，优先清索引"]
```

### 7.2 对账期间的并发变化

1. **在线预建池**。从规范文件名解析出 UUID。按 §5.1 校验本轮 `epochs/`
   结果，失败则中止本轮对账。任何 `server_epoch ∈ E_live` 的文件都从
   DFS 独有文件候选中剔除。若 etcd 或数据库发生回档、集群身份不匹配，
   暂停孤儿清理，待运维确认旧写隔离和元数据恢复完成。
2. **并发激活与删除**。
   - 文件在 DFS 扫描后创建并激活会造成暂时的 DB 单边记录，按 §7.3 再次
     检查文件。反过来，失租前的激活事务也可能在扫描完成后才落库，
     冷静期和单点复查不能单独证明旧写已排空。
   - 扫描期间正在清理的桶可能已删文件但未删状态，跳过 CLEANING，
     由回收任务收尾。若先看到文件、随后状态已删，按孤儿规则二次复核。

### 7.3 白名单、冷静期与二次复核细节

- **严格白名单**：仅处理常规文件 `bucket_{server_epoch}_{bucket_id:06d}.data`。
  UUID 必须为小写、带连字符的规范 v4 文本，桶号在 `1..INT32_MAX` 内，
  十进制至少六位。按[文件定位规则](index-store.md) §2.2 重新格式化后与原名
  逐字节比较，跳过非规范名、旧数字代际文件、链接、目录和探测文件。
- **`D_dfs_orphan`（DFS 有、DB 无且 `server_epoch ∉ E_live`）**：
  - 记录首次观测时间 `first_seen_at_s`，等待默认 30 分钟的冷静期
    （`reconcile_orphan_file_cooldown_ms`），跨轮复核，不依赖文件修改时间。
  - 确认旧进程已退出且激活事务已排空，或旧写已被可靠隔离。
    仅凭租约消失、等待满 30 分钟或数据库暂时查不到记录都不足以证明这一点。
    无法确认时保留文件并告警，等待人工核实。
  - 删除前再次检查注册租约、领导权、挂载和根目录身份，线性一致点查
    `epochs/{uuid}` 确认仍不存在，再读取最新 `BucketState` 确认仍无记录。
    任一步失败或不确定都跳过。满足全部条件才执行 `unlink`，`ENOENT` 视作已清理。
- **`D_db_only`（DB 有、DFS 无）**：
  - 跳过 CLEANING。对 ACTIVE 或 SEALED 桶，在健康挂载下二次复核。
    两次均确认 ENOENT 才执行统一异常退役事务，优先清理索引。
    其他错误跳过并告警。

---

## 8. 异常失败场景与恢复设计

### 8.1 全量异常场景汇总矩阵

| 分类 | # | 异常场景 | 检测手段 | 处理与恢复动作 | 最终状态与不变量保障 |
| --- | --- | --- | --- | --- | --- |
| **选主与脑裂** | 1 | 选主空窗或 etcd 长时间不可用 | 分别检查选主和注册租约 | 无主时暂停新调度。注册有效时可读写，注册失效则停服退出 | L4 不可用时回退重算 |
| | 2 | GC Leader 宕机 / 优雅下线（`DRAINING`） | etcd Lease 过期 / `ReleaseLeadership` | 新 Leader 当选，先等 `ServiceDiscovery` 就绪再扫描 `BucketState` 幂等续做 | 守住 G1、G2，断点无状态续删 |
| | 3 | 僵尸 GC Leader（STW / 网络分区脑裂） | `on_leadership_lost` 回调 + 事务条件校验 | 回调置 `is_leader_ = false` 停调度；迟到事务因条件校验失败回滚或幂等 | 守住 G1，绝不破坏活跃桶 |
| | 4 | Watch 延迟或 UUID 查询不可信 | 先扫桶，再线性一致读 `epochs/` | 查询异常跳过孤儿封存和对账删除 | 不从本地快照推断离线 |
| **孤儿桶封存** | 5 | 遗留未入库预建文件 | UUID 离线且库中无桶 | 按 §7.3 复核，旧写隔离不明则保留 | 防止与迟到激活竞争 |
| | 6 | 进程宕机 | UUID 离线 | 条件封存 ACTIVE，保留热度 | 不接管旧桶 |
| | 7 | 桶文件缺失 | 挂载正常并确认 ENOENT | 异常退役，删除热度，优先清索引 | 禁止追加 |
| **水位与淘汰** | 8 | 封存时间不足 | 未满保护期 | 跳过 | G3 |
| | 9 | 候选不足 | 超高水位 | 下轮重算并告警 | 不淘汰 ACTIVE |
| | 10 | 写入快于回收 | 监控积压和磁盘余量 | 告警，ENOSPC 时按写入路径退避 | 区分退役与释放 |
| | 11 | 退役与热度写回冲突 | 访问时间行变化 | 重读，行消失后跳过 | 不重建 |
| | 12 | `BatchPutStart` 与封桶并发 | 保护目标桶的 ACTIVE 检查 | 禁止封存后新增成员 | G1 |
| **索引与文件回收** | 13 | 超大 `CLEANING` 桶清理触发事务大小/超时上限 | 按 `(server_epoch, bucket_id)` 前缀分页（`limit = 256` 行/批） | 严格低于 FDB 10 MB / 5s 硬限；超限自动缩减单批行数重试 | 绝不触发大事务失败 |
| | 14 | 清理事务返回 `COMMIT_RESULT_UNKNOWN` | 适配器返回结果未知 | 不推进游标，从本批起点重扫重做（幂等） | 守住 G6，绝不漏删正向/反向索引 |
| | 15 | CAS 删 `ObjectIndex` 时同 key 已被新桶 `B2` 接管 | 正向记录的代际或桶号与 B1 不同 | 跳过删除 `ObjectIndex`，仅删除已处理的 `BucketMember` 行 | 守住 G5，零误删新对象 |
| | 16 | 残留 PENDING | 代际与桶号均匹配 | 与 COMMITTED 一样按条件删除 | G5 |
| | 17 | Worker 宕机或切主 | 任务重派 | 重查索引，确认空后重新等 30 秒 | G4 |
| | 18 | 挂载异常 | `CheckDfsMount` | 停止删除并改派，保留 CLEANING | G6、G7 |
| | 19 | `unlink` 持续报错 | EIO 或 EACCES | 保留 CLEANING，退避改派并告警 | 监测实际空间 |
| | 20 | 重复派发 | 原任务未结束 | 接手方重新确认索引为空并等足 30 秒，幂等删文件，最终事务再复核 | G5、G6 |
| | 21 | 已删文件的 fd 仍打开 | 缓存持有 | 按容量、空闲 TTL 及 I/O 错误回收 | 监控空间滞留 |
| **双向对账** | 22 | 挂载点被切换为新目录或误连其他集群 | `.mooncake_dfs_root_identity` 校验失败 | 立即中止对账并触发 P0 告警，不删任何文件或记录 | 守住 G7 |
| | 23 | 批量丢失或回档 | 异常差异总数超过熔断阈值 | 本轮对账只告警，不删除、不退役 | G7 |
| | 24 | 对账扫描到在线 Server 尚未激活入库的预建桶文件 | `file.server_epoch ∈ E_live` | 直接剔除不纳入 `D_dfs_orphan` | 100% 保护活跃预建桶池 |
| | 25 | 对账与并发激活/删除桶竞态 | 先扫 DFS 再扫 DB + 冷静期 + 二次复核 | `CLEANING` 跳过（含已 `unlink` 正在删元数据的窗口），`D_db_only` 二次 `stat == ENOENT`，`D_dfs_orphan` 删前单点查 DB | 零并发误删 |

---

## 9. 关键配置参数、可观测性与测试验证

### 9.1 推荐默认配置参数

| 模块 | 参数名 | 推荐默认值 | 说明与硬约束 |
| --- | --- | --- | --- |
| 选主 | `gc_leader_lease_ttl_ms` / `renew_ms` | `15000 ms` / `5000 ms` | etcd 选主租约 TTL 与续租周期 |
| 扫描与水位 | `high_watermark_buckets` | 按集群配额与单桶容量配置（如 `floor(0.90 * quota / bucket_capacity)`） | `ACTIVE + SEALED > high_watermark_buckets` 触发常规 LRU 淘汰 |
| 扫描与水位 | `eviction_check_interval_ms` | 30000 ms | 扫桶周期 30 秒 |
| 保护期 | `pending_ttl_ms` | 30000 ms | `BatchPutStart` 覆盖阈值 |
| 保护期 | `clock_skew_grace_ms` | `3000 ms` | 跨节点时钟偏移保护窗 |
| 保护期 | `submission_protection_ms` | `>= pending_ttl_ms + clock_skew_grace_ms`（默认 `33000 ms`） | `SEALED` 桶进入低利用率/常规 LRU 淘汰前的最小封存提交保护期 |
| 保护期 | `gc_retire_grace_period_ms` | 30000 ms | 索引清空后等待，覆盖读窗口和安全余量 |
| 分发与并发 | `worker_reclaim_concurrency` | 4 | 单机执行名额，等待删文件时释放 |
| 分发与并发 | `reclaim_dispatch_timeout_ms` | `180000 ms`（3 分钟） | GC Leader 派发给 Worker 后的超时重派阈值 |
| 分发与并发 | `gc_index_delete_batch_keys` | `256` | 单次清理事务按 `(server_epoch, bucket_id)` 前缀扫描的最大 `BucketMember` 行数 |
| 双向对账 | `reconcile_interval_ms` | `1800000 ms`（30 分钟） | 双向集合对账周期 |
| 双向对账 | `reconcile_diff_circuit_breaker` | `max(50, ⌈5% × 桶数⌉)` | 超限只告警 |
| 双向对账 | `reconcile_max_actions_per_round` | `32` | 单轮对账最多执行的清理/退役动作数 |
| 双向对账 | `reconcile_orphan_file_cooldown_ms` | `1800000 ms`（30 分钟） | 离线 `server_epoch` 无主文件首次观测后的冷静期 |

### 9.2 核心可观测性指标

统一使用 `moonindex_*` 前缀：

- **选主与扫描**：`moonindex_gc_is_leader`、`moonindex_gc_tick_duration_ms`、`moonindex_gc_bucket_scan_duration_ms`。
- **集群桶数与水位**：`moonindex_cluster_buckets{state=active|sealed|cleaning}`、`moonindex_cluster_high_watermark_buckets`、`moonindex_gc_orphan_buckets_adopted_total`、`moonindex_gc_insufficient_candidates_total`。
- **分发、淘汰与回收**：`moonindex_gc_buckets_retired_total{reason=low_utilization|lru_watermark|physical_file_missing}`、`moonindex_gc_reclaim_dispatched_total{target_server, result=ok|rejected|timeout}`、`moonindex_gc_worker_inflight_reclaims`、`moonindex_gc_index_entries_deleted_total{outcome=deleted|skipped_superseded}`、`moonindex_gc_member_rows_deleted_total`、`moonindex_gc_buckets_reclaimed_total`、`moonindex_gc_delete_failures_total{stage=mount|unlink|db}`、`moonindex_gc_delete_failure_backlog`。
- **双向对账**：`moonindex_reconcile_duration_ms`、`moonindex_reconcile_diff_total{side=dfs_orphan|db_only}`、`moonindex_reconcile_skipped_live_precreated_total`、`moonindex_reconcile_circuit_breaker_tripped_total`、`moonindex_reconcile_actions_total{action=unlink_orphan|clean_missing}`。

### 9.3 故障注入与验证矩阵

1. **高水位**。验证等于阈值不触发 LRU。构造差额 50，验证按访问时间
   取最冷的 50 个合格桶，候选不足时不选 ACTIVE 或保护期未满的桶。
2. **低利用率**。显式设置多个合格封存桶的低利用率标志，验证全部退役，
   即使低于高水位也生效。验证每次退役同时删访问时间行。
3. **顺序清理**。清理期间旧位置仍可命中。跨桶重写后只删旧成员，保留新位置。
   验证从确认清空开始等待 30 秒，期间执行名额可供其他桶使用。
4. **故障重派**。分别在清索引、等待和删文件后注入故障。
   接手方重新确认清空并等待。验证重派、重复删除和文件已不存在的情况。
5. **孤儿判定**。延迟 Watch 并启动新实例，验证扫描后读取的 `epochs/`
   保护新桶。注入 Range 失败、空集合和部分结果，验证不封存、不删孤儿文件。
   同地址重启后仅封存旧 UUID 的 ACTIVE 桶，旧有效提交仍可完成。
   注入迟到激活，下轮应发现并处理。
6. **挂载异常与积压**。注入挂载失败和 EIO，验证保留 CLEANING，
   退避改派并告警。让每台 Worker 的 4 个执行名额全部占满，验证仍按差额
   退役。任务进入等待时释放名额，到期重新申请，同时执行数不超过 4。
7. **双向对账与在线预建池保护**：
   - 在线 Server 的预建池空文件（DB 无记录但 `server_epoch ∈ E_live`）验证 100% 跳过不删；
   - 模拟离线 UUID 仍有未决激活事务，验证不删除。确认旧写已隔离且两次
     复核通过后，仅删除符合命名规则的孤儿文件，保留 `notes.txt` 和旧格式文件。
   - 手动删除 1 个 `SEALED` 桶文件，验证二次 `stat == ENOENT` 后置 `CLEANING` 并完成 CAS 清理；
   - 构造超过 `max(50, 5% * |S_db|)` 的差异或篡改 `.mooncake_dfs_root_identity`，验证触发熔断/中止只告警不删。
