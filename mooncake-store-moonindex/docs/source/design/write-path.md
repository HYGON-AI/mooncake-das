# MoonIndex 单副本 · 写入路径详细设计

[返回文档目录](../../README.md)

[整体架构](architecture.md) · [设计基线](baseline.md) · [服务发现与路由](routing.md) · [内存索引与桶状态](index-store.md) · [淘汰与 GC](eviction.md)

本文定义单副本架构下从 Mooncake Client 发起 `BatchPut`、按前缀窗口无权 HRW 扁平合批 `BatchPutStart`、属主 Server 本机 Lane 内存占位、Client 异步直写共享 DFS，到回原分配进程分别完成提交或撤销的端到端流程、并发隔离与全量异常处理。

## 1. 设计范围与两个可见性时点

单副本架构取消了外部数据库事务与写后异步复制，写入链路仅有**两个可见性时点**：

| 时点 | 已完成 | 仍可能发生 |
| --- | --- | --- |
| **Client 返回已接收** | 数据拷贝至统一 Buffer 并入本地异步写盘队列，调用方可复用源显存/内存 | Client 崩溃、后台写盘超期或失败 |
| **原分配进程 `BatchPutEndV2` 提交成功** | 数据完整落盘且跨客户端可见，属主本机 `ObjectIndex` 翻转为 `COMMITTED`、立即可查 | 属主崩溃重启导致本机内存索引丢失，交由上层重算回填 |

```mermaid
sequenceDiagram
    participant E as 推理引擎
    participant C as Mooncake Client
    participant S as 目标属主 Server
    participant F as ParaStor
    E->>C: BatchPut (对象与窗口首 key)
    C->>S: BatchPutStart (无权 HRW 第 1 名 · 扁平 key 列表)
    S->>S: 95% 内存检查 · 最短排队 Lane 判重 · 4 GiB ACTIVE 桶追加 · 写本机 PENDING
    S-->>C: 返回逐项状态和稀疏位置
    C->>C: RpcChannel 生成 DFS 描述符、进程代际和分配代号
    C->>C: 仅暂存已分配项至统一 Buffer 并入队
    C-->>E: 返回已接收 (不阻塞推理主线程)
    opt 有已分配项
        C->>F: 25s 窗口内按同桶连续区间合并直写 root/epoch_UUID/bucket_ID.data
        F-->>C: 返回写盘与跨客户端可见结果
        C->>S: BatchPutEndV2 / BatchPutRevokeV2 (按原进程和动作分别合批)
        S->>S: 条带锁内核对 PENDING、桶号和偏移与桶非 RETIRING · 置 COMMITTED 或撤回
        S-->>C: 返回完成 (本机立即可查 · 写链路完结)
    end
```

**与现有 Mooncake Client 的复用边界：**
1. **对外 API 完全兼容**：不破坏现有 `mooncake-store` 的 `Put`/`BatchPut` 签名与返回语义。
2. **数据面能力复用**：复用 `ClientBufferAllocator`（4 KiB 及以上对齐暂存，支持 GPU D2H 与 Host 拷贝）、`BucketEntryLayout`（`[value bytes][zero padding]` 对齐布局，不写 key 头）及 `PosixFsAdapter` 的 `O_DIRECT` + `pwritev` 区间合并能力。
3. **L3 内存缓存解耦**：MoonIndex L4 写入运行在独立异步通道，分配拒绝、95% 内存拒写、子批截断或写盘超时**均不得阻塞或回滚 L3 内存副本发布**。

## 2. 核心语义与安全不变量

写入路径所有协议、内存锁与异常分支必须满足以下 **8 条安全不变量**：

| 编号 | 不变量 | 含义与保障手段 |
| --- | --- | --- |
| **I1** | 绝不暴露未发布或未落盘数据 | `PENDING` 槽位读路径严格不命中；仅当 DFS 完整写入、满足跨客户端可见性且原分配进程 `END` 翻转 `COMMITTED` 后才可读。 |
| **I2** | 物理文件区间绝不重叠写串 | 单 Lane 64 位 `append_tail` 严格单调递增，任何响应丢失、写盘失败、撤回或覆盖均**绝不回退尾指针**；进程重启换新 UUID 与新 `epoch_{uuid}/` 目录。 |
| **I3** | 单对象绝不跨桶 | 每个对象完整落入单个 4 GiB 桶；`object_size == 0`、`object_size > 4 GiB − 1`、`aligned_size > bucket_capacity` 或 `key_len > 65,535 B` 直接拦截拒绝。 |
| **I4** | 本机排重边界 | 批内后续重复项返回 `-703`；本机非 `RETIRING` 桶的 `COMMITTED` 或未满 30 秒的 `PENDING` 返回 `-705`；满 30 秒 `PENDING` 或旧桶已 `RETIRING` 允许重新分配新位置。 |
| **I5** | 子批前缀截断与跨目标独立透传 | 单个目标子批内遇真实分配错误（非法参数、预建池耗尽、95% 内存硬上限）立即截断同子批后续项，保留已分配前缀；多目标并发子批互不回滚，外层按原下标如实透传。 |
| **I6** | 扁平合批、原进程提交、失败不重试 | 同目标多窗口拍平发往 HRW 第一名；按原进程和动作分别合批，每组只发一次。所有写 RPC 固定单次直发，绝不换节点重试。 |
| **I7** | 废弃区间与槽位随整桶回收 | 写失败、撤回或被覆盖留下的文件空洞与旧 `BucketArena` 槽位均不原地复用，随整桶退役一并释放。 |
| **I8** | 严守代际与桶准入边界 | `BatchPutStart` 仅向本代 `ACTIVE` 桶追加；两个终态方法均核对批次代际和逐项位置，仅对非 `RETIRING` 桶中匹配的 `PENDING` 执行发布或撤回。 |

### 2.1 单 Key 内存状态机与同 Key 冲突决策表

```mermaid
stateDiagram-v2
    [*] --> PENDING : 缺失或旧桶已 RETIRING · BatchPutStart 分配新偏移
    PENDING --> PENDING : 满 30s 后新 BatchPutStart 覆盖新偏移 (旧区间不复用)
    PENDING --> COMMITTED : 同代原进程 END 匹配 (bucket_id, offset) 且桶非 RETIRING
    PENDING --> [*] : 同代原进程 REVOKE 匹配 或 整桶退役清表
    COMMITTED --> [*] : 整桶退役清表 (旧桶 RETIRING 后允许新 Put 写入新桶)
```

| 锁内检查条件 | Server 处理动作 | 单项 `key_status` |
| --- | --- | --- |
| 同子批内后续重复 key | Lane 仅处理首次出现项，不消耗空间 | `REPLICA_IS_NOT_READY`（-703） |
| 正向记录缺失，或旧记录所在桶已 `RETIRING` | 分配新偏移，追加 `BucketArena` 槽位并指向新 `PENDING` | `OK` |
| 非 `RETIRING` 桶的 `PENDING` 且未满 30 秒 | 保留现有占位，不消耗空间 | `OBJECT_ALREADY_EXISTS`（-705） |
| 非 `RETIRING` 桶的 `PENDING` 且已满 30 秒 | 分配新偏移覆盖正向指针，旧区间与旧槽位随旧桶回收 | `OK` |
| 非 `RETIRING` 桶的 `COMMITTED` | 保留当前位置，不消耗空间 | `OBJECT_ALREADY_EXISTS`（-705） |

比较 `now_s` 与 `put_start_time_s` 前先检查 `now_s >= put_start_time_s`，遇到时钟回退不触发覆盖，防止无符号下溢。
同批跳过项（`-703` / `-705`）不推进尾指针，也不触发前缀截断；全部跳过时 Lane 的 `allocated_items` 为空，RPC 逐项返回跳过原因。

## 3. RPC 协议与选路边界

网络方法、字段与内部处理器约定见[单副本业务 RPC](rpc-protocol.md)。
本文的 BatchPutEnd 队列和指标合计两个 V2 终态方法。

- RpcChannel 发送 client_id、逐项 key 和总长度、rpc_timeout_ms。
  收到批级状态、对齐粒度、逐项 key_status 和稀疏 allocated_items 后，
  校验每个成功项的 input_index、大小、对齐、容量与文件 UUID。
  客户端按原顺序生成唯一 PROCESSING DFS 副本并补齐进程代际和分配代号。
- Client 按原进程和动作分别调用 V2 方法。RpcChannel 从 dfs_generation
  恢复桶号和偏移，网络传输原代际及每个 key 的实际位置，提交可附带校验值。
  收到超时或未知结果时不重发、不换节点，也不补发相反动作。

## 4. 端到端写入流程

### 4.1 阶段一：Client 窗口选址与扁平 `BatchPutStart`

1. **入口校验**：校验空批、`keys.size() == lengths.size()`、长度求和无溢出且对象大于 0 字节；仅在获得分配后申请暂存 Buffer，跳过项不占暂存空间。
2. **快照选址与拆分子批**：在调用入口锁定一份 `READY` 成员快照（候选为空直接返回 `DFS_SERVICE_UNAVAILABLE`）。按前缀窗口（默认 `W = 8`，缺窗口首 key 仅对该段退化逐 key）计算无权 `XXH3_64` HRW 第一名，将落到同一目标 Server 的对象拍平为扁平子批并记录原下标映射。
3. **并发发送与独立透传**：向各目标 Server 并发直发 `BatchPutStart`（绝不重试），并记住每个成功分配项所属的原分配进程 `(server_id, server_epoch)`。若某目标子批失败或前缀截断，仅按原下标标记该子批对应项失败，**不回滚或撤回其他已成功目标子批的分配结果**。

### 4.2 阶段二：Server Write Pool、Lane 调度与本机内存占位

1. **入口守门**：`RpcDispatcher` 在 I/O 线程核验本机处于 `READY`、未超 12 秒本地租约安全截止点及报文合法性。随后检查两道本地过载保护：
   - 若单机双口径内存达到 **95% 硬上限（默认 190 GB）**，立即返回 `NO_AVAILABLE_HANDLE` 快速失败防 OOM，不影响 Client 的选址与网络状态；
   - 所有 Lane 队列饱和返回 -1010。按请求中的 rpc_timeout_ms 检查排队预算，出队过期返回 -1600。
2. **最短排队 Lane 调度**：整个目标子批交给**当前排队最短的 1 条 Allocation Lane**（Least-Queued，相同时轮询兜底），确保同子批连续对象顺序落入同一 `ACTIVE` 桶的连续偏移；不同 Lane 并行执行，通过 `ObjectIndex` 的 key 条带锁协调同 key 互斥。
3. **排重、空间布局与切桶**：
   - 先做批内去重（后续重复标 `-703`）；
   - 对首次出现的项，校验 `0 < object_size <= 4 GiB − 1`、`key_len <= 65,535` 与 `aligned_size = align_up(object_size, alignment) <= bucket_capacity`（64 位算术防溢出）；遇非法参数立即前缀截断后续项；
   - 在 `key 条带锁` 内查 `ObjectIndex` 并通过本机桶共享准入核对旧桶非 `RETIRING`，按第 2.1 节决策表排重；
   - 对需分配的项检查当前 Lane 独占桶余量：若 `bucket_capacity - append_tail < aligned_size`，先将旧桶原子置为 `SEALED`（记录 `sealed_at_s = now_s` 与低利用率评估，禁止重开），再从本机共享 `BucketPool::Acquire` 弹出新桶激活为 `ACTIVE`（初始化 `last_hit_sec = now_s`）并更新 Lane 引用；若等待预建桶超期或耗尽，执行子批前缀截断并返回 `NO_AVAILABLE_HANDLE`；
   - 在条带锁保护下：推进 64 位 `append_tail += aligned_size`，向本机桶 `BucketArena` 追加 32 B 紧凑头（`state = PENDING`，`put_start_time_s = now_s`）+ 完整 key，同时将 `ObjectIndex[key]` 指向该新槽位，确保正反向索引原子可见。
   - Lane 返回实际桶号和字节偏移。RpcChannel 按[位置编码](index-store.md#23-由位置计算-v2-分配代号)
     计算 allocation_generation。槽位仅保留现有位置字段，发布后 Get 仍可重算。
4. **发放前复核租约**：整子批规划完成后再次检查本地 12 秒租约截止点；已超期则放弃返回位置并按租约失效流程退出，有效则按原顺序返回各项描述符或错误。

### 4.3 阶段三：Client 暂存统一 Buffer 与前台返回

1. 仅为 `BatchPutStart` 返回 `OK` 的已分配项，通过 `ClientBufferAllocator` 申请 4 KiB 及以上对齐的暂存区，等待上限取 `min(dfs_write_arena_wait_ms, 剩余前台预算)`；无任何分配项时直接结束，不写盘、不发 `BatchPutEnd`。
2. 按原下标顺序执行 GPU D2H 或 Host `memcpy` 拷贝，并将 `[object_size, aligned_size)` 填充字节清零。遇 Buffer 耗尽或拷贝失败时停止后续暂存，保留已完成的前缀，未暂存成功的已分配项记为 `REVOKE`。
3. 将异步写盘上下文入队并记录 `enqueued_at`，入队成功立即向推理引擎返回“已接收”，调用方可立即复用源缓冲区；无法入队时释放未使用 Buffer，无法发起后台提交的占位留给 30 秒覆盖或整桶 GC 清理。

### 4.4 阶段四：Client 后台合并直写 DFS 与可见性保障

1. **25 秒写盘预算**：从 Client 发起 `BatchPutStart` 前记录本地单调时钟 `t_start`，默认 25 秒（`batch_write_deadline_ms = 25000`）覆盖 RPC、暂存、排队与文件写入。到期后停止启动新 DFS I/O，未完成项统一标为 `REVOKE`。
2. **可选 CRC-32C**：仅当开启 `MOONCAKE_STORE_CHECKSUM` 时，在暂存 Host Buffer 上对每个对象的 `object_size` 有效字节（不含对齐填充）计算 32 位 CRC-32C；关闭时 `object_checksum` 置 `std::nullopt`。
3. **分层路径打开与写 fd 缓存**：按 `(file_path, shard_idx)` 索引独立的写句柄 LRU。冷打开时按 `{root}/epoch_{server_epoch}/bucket_{bucket_id:06d}.data` 打开**已有文件，严禁携带 `O_CREAT`**。
4. **相邻区间合并与跨客户端可见性**：
   - 按同 `(server_epoch, bucket_id)` 且 `offset` 连续合并对齐写段（遵守 `IOV_MAX = 1024`），循环处理 `EINTR` 与合法短写；
   - **默认强制 `O_DIRECT` + `pwritev` 直写，严禁静默降级为 Buffered**（遇到未对齐或 `EINVAL`/`EOPNOTSUPP` 直接放弃受影响项并告警）；仅当部署配置显式关闭 `direct_write_enabled` 时才允许走 Buffered 写入并强制执行 `fdatasync` 保证跨节点可见（注：当前 [client/src/bucket_files.cpp](../../../client/src/bucket_files.cpp) 仅开放 `direct_write_enabled = true`，后续按需放开配置）；
   - 仅完整写入且确认跨客户端可见的项标为 `END`；写盘报错、异常短写、刷盘失败或无法界定受影响范围的写段全部标为 `REVOKE`，不影响同一批中其他独立成功的写段。
5. **缓冲生命周期**：每个对象仅定稿一次状态，超期后迟到完成的 I/O 不得改为 `END`；暂存 Buffer 必须保留至对应在途 I/O 实际返回后才释放（无需等待 `BatchPutEnd` 应答）。

### 4.5 阶段五　按原分配进程提交与撤销

1. 每个原进程的成功项调用一次 BatchPutEndV2，失败或放弃项调用一次
   BatchPutRevokeV2，跳过空组。两组分别按输入顺序接收回执。
2. 接收端检查 READY 或 DRAINING 状态及有效租约，校验批次代际。
   跨代逐项返回 INVALID_WRITE。两个方法共用终态线程池。
3. RpcChannel 拒绝非法编码，终态队列复核桶号和字节偏移，非法项返回 INVALID_PARAMS。
   处理器按完整 key 加条带锁，直接比较当前占位和请求的桶号、偏移。
   持锁到桶准入及索引修改完成。重复终态的幂等结果另行确认。

   ```text
   for item in request.items:
       with key_stripe(item.key):
           slot = ObjectIndex.find(item.key)
           if !slot or slot.state != PENDING:
               record_terminal_state(item)
               continue
           code = item.CheckPending(slot.state, slot.bucket_id, slot.offset)
           if code != OK:
               record(code)
               continue
           with bucket_shared_admission(slot.bucket_id):
               if bucket.state == RETIRING:
                   record_retired(item)
               elif item.action == END:
                   publish(slot, item.object_checksum)
                   bucket.valid_bytes.fetch_add(slot.object_size, relaxed)
                   record(OK)
               else:
                   ObjectIndex.erase_if_matches(item.key, slot)
                   record(OK)
   return results
   ```
   - 不复核占位年龄（30 秒只约束新 `BatchPutStart` 覆盖；只要原占位未被覆盖且桶未 `RETIRING`，迟到 `END` 仍可发布）；
   - `SEALED` 桶允许在途 `BatchPutEnd` 正常完成发布（靠 33 秒封存保护期收敛）；
   - 各项分别确认，发布成功的项立即可查。

## 5. 并发隔离、共享 `BucketPool` 与耗尽降级

```mermaid
flowchart LR
    RPC["RpcDispatcher (验 READY 与 12s 截止点)"] --> MEM{"双口径内存 >= 95%?"}
    MEM -->|"是 (仅拦截 Start)"| REJ["BatchPutStart 返 NO_AVAILABLE_HANDLE"]
    MEM -->|"否"| SCHED["最短排队 Lane 调度"]
    SCHED --> L0["Lane 0 有界队列 · 独占 ACTIVE 桶 0"]
    SCHED --> L1["Lane 1 有界队列 · 独占 ACTIVE 桶 1"]
    RPC --> QEND["独立保底 BatchPutEnd 队列 (核对同代 UUID)"]

    POOL["共享 BucketPool (目标 2×Lane = 4 · 排他建桶并发 2)"] -.切桶弹出.-> L0
    POOL -.切桶弹出.-> L1
    L0 --> IDX["本机 ObjectIndex + BucketArena + local_buckets"]
    L1 --> IDX
    QEND --> IDX
```

[AllocationLane](../../../src/allocation_lane.cpp) 可直接绑定本代共享的
[BucketPool](../../../src/bucket_pool.cpp)、本机桶表和对象索引。
所有 Lane 使用池的配置、代际和本地租约检查。首桶激活与切桶沿用同一取桶入口，
原样传入截止时间。取桶成功即转移文件归属，激活失败也不还池，未确认归属的文件保留待核对。
池、桶表和索引须比 Lane 存活更久。

桶恰好写满时保留当前桶，下一次需要分配且空间不足时才封桶。
切桶失败后旧桶保持封存，已分配项仍可提交或撤销。后续请求可以再取新桶。
若发放位置前失租，整批不返回位置。即使活动桶仍有空间，也须复查本代是否有效。
相关用例见[写入通道与真实桶池组合测试](../../../tests/moonindex_pooled_lane_test.cpp)。

1. **目录与排他预建**：启动先在 etcd 占住 `epochs/{local_epoch}` 并创建 `{root}/epoch_{local_epoch}/` 目录后启动 `BucketPool`。后台线程（默认并发 2）原子递增本机 `bucket_id`（上限 `INT32_MAX`），以 `O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC` + `ftruncate(bucket_capacity)` 创建 `bucket_{bucket_id:06d}.data`，保持目标储备 `ready_bucket_target = 2 × write_lanes_per_server`（默认 4）。每条 Lane 激活首桶并备足共享预建池后才写入 `servers/{ip:port} = READY`。
2. **致命错误与指数退避**：
   - `O_EXCL` 返回 `EEXIST` 视为路径冲突，触发 `FatalError::NameCollision`，保留原文件并退出进程；
   - 启动、创建目录、排他打开、定长、入池和交付前检查挂载健康及本地租约安全截止点。
     `mount_healthy` 在池锁外读取原挂载和根身份的健康快照，实际探测由外部完成。
     挂载异常时不建桶、不交付、不删除，等待就绪或取桶返回 `UNAVAILABLE_IN_CURRENT_STATUS`。
     启动被拒后可在恢复时重试，运行中恢复后继续补池。状态不明的创建结果留给对账，桶号不复用。
   - 等待线程与空闲工作线程按 `lease_watchdog_interval_ms`（默认 100 ms）复查本地状态。
     所有工作线程都阻塞在 DFS 时，外部租约监控可调用 [BucketPool::NotifyLeaseLost](../../../include/moonindex/bucket_pool.h)。
     失租触发一次 `FatalError::LeaseLost`，唤醒等待者并永久停用该代。正在执行的系统调用可返回，结果不得入池。
     进程退出仍由 Server 负责，致命回调只通知，不能在建桶线程内等待自身退出。
   - 其他 I/O 错误（如 `ENOSPC`）按 1、2、4、8、16、30 秒退避，30 秒封顶。退避结束后只允许一个试建，较早发起的建桶迟到成功不能取消新退避。
     对于半成品和未交付的空桶，先核对租约与挂载，使用 `fstatat` 核对普通文件及 `st_dev`、`st_ino`，在 `unlinkat` 前再核对租约与挂载。
3. **切桶耗尽有界等待与前缀截断**：Lane 切桶调用 `BucketPool::Acquire` 时，若共享池为空且无在途建桶（处于失败退避期或桶号耗尽），立即快速失败返回 `NO_AVAILABLE_HANDLE`；否则最多等待 `min(bucket_rollover_wait_ms, 剩余 RPC 预算)`（默认 200 ms），超时仍无可用桶则保留旧桶已分配前缀，触发切桶的对象及同子批后续项全部截断。
4. **启动与下线**由 [ServerLifecycle](../../../src/server_lifecycle.cpp)
   协调，注册事务见[服务发现](routing.md)。
   - 先监听并关闭业务准入。占代确认后启动预建池，先等共享储备建好，再逐条激活
     Lane，最后等共享储备重新补满。确认注册为 `READY` 并复核保护条件后才开放准入。
     写注册结果不明时只回查归属，不重发。激活失败或无法确认归属时停止本次启动。
   - 正常下线先确认 `DRAINING`，拒绝新分配和读取。等已接收的 Start 完成后，
     给仍在写 DFS 的客户端保留终态提交窗口。即使队列暂时为空，也不能提前关闭
     EndV2 和 RevokeV2。窗口结束后关闭入队，排空已接收的终态，复核注册归属。
   - 封存活动桶，停止补桶，只清理身份相符且未移交的预建文件，按归属注销双键再撤租。
     确认失租或无法确认归属时停止服务，保留文件，不以旧身份注销。
     运行中的文件系统调用可能阻塞，失租强制退出由进程级监控负责。

## 6. 异常场景汇总矩阵

| 分类 | # | 异常场景 | 检测手段 | 处理与恢复动作 | 最终状态与不变量 |
| --- | --- | --- | --- | --- | --- |
| **Client 前台与多目标** | 1 | 非法入参（空批、0 字节、单对象 > 4 GiB−1 或超 `key_len`） | Client / Server 校验 | 拦截或子批前缀截断返回 `INVALID_PARAMS` | 守住 I3、I5 |
| | 2 | 同目标子批内重复 key | Lane 预去重 | 首次项正常处理，后续重复项返回 `-703` | 守住 I4 |
| | 3 | 跨多目标并发 `BatchPutStart` 时某中间目标失败 | 各子批独立结果 | 失败目标对应下标返错，其余成功目标正常写盘与 `End` | 守住 I5、I6 |
| | 4 | Buffer 耗尽或 D2H 拷贝失败 | 暂存等待超时 / 拷贝错 | 保留已暂存前缀，失败及未暂存项标 `REVOKE` | 守住 I1 |
| | 5 | Client 崩溃或无法入队 | 无显式通知 / 队列满 | 释放未用 Buffer；未提交占位满 30 秒可覆盖或随整桶回收 | 守住 I1、I7 |
| **网络与路由** | 6 | 无可用 `READY` 候选 | `ServerRouter` 候选为空 | 立即返回 `DFS_SERVICE_UNAVAILABLE`，不阻塞等 etcd | 保护前台延迟 |
| | 7 | `BatchPutStart` 断连、超时或返回 `UNAVAILABLE_IN_CURRENT_STATUS` | RPC 结果 | 当次直返不重试，仅断连或网络超时触发限流，End 和 Revoke 仍向原进程尝试一次 | 守住 I6，防重试风暴 |
| | 8 | `BatchPutEnd` 目标已崩溃、断连或重启换代 | RPC 失败或服务端代际拒收 | 不重试、不改投其他节点；崩溃节点旧目录 30 秒后整批清理 | 守住 I6、I8 |
| | 9 | `BatchPutEnd` 超时（结果未知） | RPC 超时 | 不重发、不补发 `REVOKE`；已翻转项生效，未翻转项满 30 秒可覆盖 | 守住 I6 |
| **Server 与内存防线** | 10 | 两条 Lane 并发写同 key | `key 条带锁` 互斥 | 本机最多一个有效占位，后到项返回 `-705` | 守住 I4 |
| | 11 | 单机内存触及 85% 高水位 | 双口径内存监控 | 异步触发本机 LRU 淘汰 `SEALED ≥ 33 s` 冷桶，正常写入不中断 | 自动收敛防 OOM |
| | 12 | 单机内存触及 95% 硬上限 | 双口径内存监控 | 拒写新 `BatchPutStart` 返回 `NO_AVAILABLE_HANDLE`，放行 `BatchPutEnd` 与读 | 防 OOM 且不误摘节点 |
| | 13 | 预建池耗尽、退避中或桶号耗尽 | `BucketPool::Acquire` | 快速失败或等满 200 ms 后子批前缀截断返 `NO_AVAILABLE_HANDLE` | 守住 I5 |
| | 14 | `O_EXCL` 遇 `EEXIST` 或失租满 12 秒 | `BucketPool` / `LeaseWatchdog` | 保留原文件，立即停服退出，新进程换新 UUID 与新目录 | 守住 I2、I8 |
| | 15 | 占位满 30 秒被新写覆盖后旧 `End` 晚到 | 核对完整 key、桶号和偏移 | 位置不匹配返回 INVALID_WRITE，保护新占位 | 守住 I4、I8 |
| | 16 | 桶置 `RETIRING` 后迟到 `BatchPutEnd` 到达 | 桶共享准入校验 | 见 `RETIRING` 跳过不发布，避免向已失效桶发布新可读项 | 守住 I8 |
| | 17 | 跨节点或本机墙钟回退 | `now_s >= put_start_time_s` 预检 | 负时间差不触发 30 秒覆盖，防止无符号下溢 | 守住 I4 |
| **DFS 文件系统** | 18 | 冷打开遇 `ENOENT` / `ESTALE` | `open` 报错 | 相关项标 `REVOKE`，严禁 `O_CREAT`，不清理并发打开的句柄 | 守住 I1 |
| | 19 | `O_DIRECT` 遇 `EINVAL`/`EOPNOTSUPP` | `pwritev` 报错 | 放弃受影响写段标 `REVOKE` 并告警，禁止静默降级 Buffered | 守住 I1 |
| | 20 | 写入报错、异常短写、刷盘失败或超 25 秒预算 | I/O 结果 / 单调时钟 | 受影响项标 `REVOKE`，迟到完成不改状态，其他独立成功写段照常 `END` | 守住 I1、I7 |

## 7. 关键配置参数、可观测性与故障注入验证

### 7.1 推荐默认配置参数

| 模块 | 参数名 | 推荐默认值 | 说明与约束 |
| --- | --- | --- | --- |
| 桶与通道 | `bucket_capacity` / `alignment` | `4 GiB` / `4096 B` | 全群统一，对齐为 ≥ 4 KiB 的 2 的幂，容量为其整数倍 |
| 桶与通道 | `write_lanes_per_server` | `2`（可配至 4～8） | 每条 Lane 独占 1 个 `ACTIVE` 桶，最短排队调度 |
| 预建池 | `ready_bucket_target` / `bucket_create_concurrency` | `2 × Lane`（4）/ `2` | 排他创建 `{root}/epoch_{uuid}/bucket_{id:06d}.data` |
| 预建池 | `bucket_rollover_wait_ms` | `200 ms` | 切桶等待上限（受 RPC 剩余预算截断） |
| 内存防线 | `local_mem_evict_watermark` / `hard_reject_watermark` | `85%`（170 GB）/ `95%`（190 GB） | 双口径取大值；95% 仅拒新 `BatchPutStart` |
| 占位与写盘 | `pending_ttl_ms` / `batch_write_deadline_ms` | `30000 ms` / `25000 ms` | 30 秒允许覆盖；25 秒单调时钟写盘预算 |
| 数据面 | `direct_write_enabled` / `MOONCAKE_STORE_CHECKSUM` | `true` / 可选 | 默认 `O_DIRECT` 禁静默降级；CRC-32C 0 值合法 |
| Client 写句柄 | `MOONCAKE_MOONINDEX_FD_WRITE_CAPACITY` | 1024 项 | 新写集中在 ACTIVE 桶。容量不足时仅淘汰写句柄，不影响读缓存 |
| 空闲超时 | `MOONCAKE_MOONINDEX_FD_IDLE_TIMEOUT_MS` | 60000 ms | 从实际取用写句柄开始计时，独立于写入超时 |

Client 不查询封桶状态。换桶后，旧写句柄仍按本地 LRU 和空闲时间淘汰。
已开始的写入持有自己的引用，淘汰缓存不会中断写入或触发撤销。
直接写或 DFE 合并写遇到 `ENOENT` 或 `ESTALE`，仅移除仍指向本次失败对象的写缓存项。
对外保留写失败和原分配撤销语义。普通写失败、超时和对齐错误不触发句柄失效。
配置校验与清理周期见[读路径第 7.1 节](read-path.md)。

### 7.2 核心可观测性指标

按 [设计基线](baseline.md) 分开统计写 RPC 延迟（`BatchPutStart` / `BatchPutEnd` 正常均值各 ≤ 100 ms，报告 P99/P99.9 与超时率）与 Client 异步写文件耗时：

- **Server 写与桶池**：`moonindex_batch_put_start_latency_us`、`moonindex_batch_put_start_keys_total{outcome=ok|exists|dup|truncated|rejected}`、`moonindex_lane_queue_depth`、`moonindex_bucket_rollover_total`、`moonindex_bucket_pool_ready_count`、`moonindex_bucket_pool_exhausted_total`、`moonindex_local_mem_hard_reject_total`、`moonindex_batch_put_end_latency_us`、`moonindex_batch_put_end_items_total{action=end|revoke|skipped}`、`moonindex_batch_put_end_epoch_mismatch_total`、`moonindex_bucket_hole_bytes_total`。
- **Client 数据面**：`moonindex_client_staging_wait_us`、`moonindex_client_dfs_write_latency_us`、`moonindex_client_merged_write_runs_per_batch`、`moonindex_client_write_deadline_expired_total`。

### 7.3 故障注入与验证矩阵

1. **多目标拆批与独立透传（I5）**：构造跨 Server A、B 的多窗口批次，注入 B 超时或预建池耗尽，验证 B 对应下标返回失败，而 A 已分配段照常写盘发布且可读。
2. **双 Lane 同 Key 并发与最短排队（I4）**：高并发写入相同 key 及不同窗口，验证同 key 仅一份有效占位（冲突项 `-705`），且多子批均匀分布到各 Lane。
3. **30 秒覆盖边界与迟到 `End`（I4、I8）**：占位 29 秒新写返 `-705`，满 30 秒新写换新偏移后注入旧 `End` 和旧 `Revoke`，验证均被安全跳过不改变新占位。
4. **切桶、封存提交与预建池耗尽（I2、I5）**：切桶时让已发放在途 `End` 落到 `SEALED` 桶验证发布成功；注入 `ENOSPC` 耗尽预建池验证前桶前缀可读、后续截断返 `NO_AVAILABLE_HANDLE`。
5. **同址重启与代际拒收（I8）**：`BatchPutStart` 后重启同址 Server，验证旧代提交和撤销均被新进程以 `INVALID_WRITE` 逐项拒绝，绝不污染新代际索引。
6. **95% 内存硬上限与不误摘节点**：构造 95% 内存水位，验证新 `BatchPutStart` 快速返回 `NO_AVAILABLE_HANDLE` 且 Client 不限流、不调整选址，同时该节点在途 `BatchPutEnd` 与 `BatchGet` 保持正常。
7. **退役并发与可选 CRC-32C**：在 `BatchPutEnd` 到达瞬间将目标桶置 `RETIRING`，验证跳过不发布且无死锁/UAF；分别验证 `MOONCAKE_STORE_CHECKSUM` 开启（含 `crc32c == 0` 边界）与关闭场景。
8. **100 ms 写基线压测**：模拟 4,000 Client 并发混合读写回填，分别验收 `BatchPutStart`、`BatchPutEnd` 均值 ≤ 100 ms 及 P99/P99.9，并与 Client 异步写 DFS 耗时分开统计。
