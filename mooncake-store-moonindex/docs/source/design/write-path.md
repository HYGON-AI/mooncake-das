# MoonIndex 单副本 · 写入路径详细设计

[返回文档目录](../../README.md)

[整体架构](architecture.md) · [设计基线](baseline.md) · [服务发现与路由](routing.md) · [内存索引与桶状态](index-store.md) · [淘汰与 GC](eviction.md)

本文说明 MoonIndex 的异步 BatchPut。Client 按[路由规则](routing.md)拆批，
由目标 Server 分配位置，再由 Store 暂存和直写 DFS，最后定向提交或撤销。
内存水位与自动淘汰见[淘汰与 GC](eviction.md)，配置方法见[Server 参数管理](server-config.md)。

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
    E->>C: BatchPut，窗口提示可选
    C->>C: 按目标检查写入状态并预留收尾容量
    C->>S: 对通过检查的目标并发 BatchPutStart
    S->>S: Lane 判重，计算批首和对象偏移，按需切桶并占位
    S-->>C: 逐项状态和稀疏位置
    C->>C: 汇总待写有效字节，设置 DFS 截止时间
    alt 暂存前发现属主变慢，或暂存、入队失败
        C-)S: 对已分配项异步尝试 BatchPutRevokeV2
        C-->>E: 返回写入失败
    else 暂存并入队成功
        C-->>E: 返回已接收
        opt 未超期且复查后有可写项
            C->>F: 仅直写可写项
            F-->>C: 返回写入结果
        end
        C->>C: 检查整批超时，再按项决定提交或撤销
        C-)S: 按原进程异步提交 End 或 Revoke，写线程返回
        alt 非空请求跨代
            S-->>C: 整批 INVALID_WRITE，逐项数组为空
            C->>C: 按发送下标展开批错误
        else 同代且通过入口检查
            S->>S: 逐项核对 PENDING、位置和桶准入
            S-->>C: 返回逐项结果
        end
    end
```

**与现有 Mooncake Client 的复用边界：**
1. **对外 API 完全兼容**：不破坏现有 `mooncake-store` 的 `Put`/`BatchPut` 签名与返回语义。
2. **数据面复用**。沿用 Store 的对齐暂存、GPU D2H 或主机拷贝和桶文件 I/O。
   写入格式为 `[有效数据][零填充]`，不写入对象 key。合并条件见第 4.4 节。
3. **L3 独立发布**。L4 分配拒绝、子批截断或异步写入失败不回滚已发布的 L3 副本。

## 2. 核心语义与安全不变量

写入路径所有协议、内存锁与异常分支必须满足以下 **8 条安全不变量**：

| 编号 | 不变量 | 含义与保障手段 |
| --- | --- | --- |
| **I1** | 绝不暴露未发布或未落盘数据 | `PENDING` 槽位读路径严格不命中；仅当 DFS 完整写入、满足跨客户端可见性且原分配进程 `END` 翻转 `COMMITTED` 后才可读。 |
| **I2** | 物理文件区间绝不重叠写串 | 同一桶的 64 位 `append_tail` 严格单调递增，任何响应丢失、写盘失败、撤回或覆盖均**绝不回退尾指针**；进程重启换新 UUID 与新 `epoch_{uuid}/` 目录。 |
| **I3** | 单个对象不跨桶 | 对象非空，大小和 key 长度在编码范围内，对齐后不得超过桶容量 |
| **I4** | 本机排重边界 | 同批后续重复项返回 -703。旧桶可取得 ACTIVE 或 SEALED 准入时，已提交或未到覆盖阈值的占位返回 -705。占位到期或旧桶已退役时可另分配位置。 |
| **I5** | 分配阶段按目标截断 | 分配失败保留已分配前缀，不回滚其他目标。暂存失败另见第 4.3 节 |
| **I6** | 定向单发 | WRH 选址，同目标合批。终态按原进程和动作各发一次 |
| **I7** | 废弃区间与槽位随整桶回收 | 写失败、撤回或被覆盖留下的文件空洞与旧 `BucketArena` 槽位均不原地复用，随整桶退役一并释放。 |
| **I8** | 代际与桶准入 | Start 只向本代 ACTIVE 桶追加。两个终态方法先核对批次代际，再逐项核对位置。仅当占位匹配且取得 ACTIVE 或 SEALED 准入时才发布或撤销。 |

### 2.1 单 Key 内存状态机与同 Key 冲突决策表

```mermaid
stateDiagram-v2
    [*] --> PENDING : 缺失或旧桶已退役，Start 分配新偏移
    PENDING --> PENDING : 满 30s 后新 BatchPutStart 覆盖新偏移 (旧区间不复用)
    PENDING --> COMMITTED : 同代 End 位置匹配且获 ACTIVE 或 SEALED 准入
    PENDING --> [*] : 同代 Revoke 匹配且准入成功，或整桶清表
    COMMITTED --> [*] : 整桶退役清表或退役后同名重写
```

| 锁内检查条件 | Server 处理动作 | 单项 `key_status` |
| --- | --- | --- |
| 同子批内后续重复 key | Lane 仅处理首次出现项，不消耗空间 | `REPLICA_IS_NOT_READY`（-703） |
| 正向记录缺失，或旧桶已进入 `RETIRING` 或 `CLEANING` | 分配新偏移，追加 `BucketArena` 槽位并指向新 `PENDING` | `OK` |
| `ACTIVE` 或 `SEALED` 桶的 `PENDING` 且未满 30 秒 | 保留现有占位，不消耗空间 | `OBJECT_ALREADY_EXISTS`（-705） |
| `ACTIVE` 或 `SEALED` 桶的 `PENDING` 且已满 30 秒 | 分配新偏移覆盖正向指针，旧区间与旧槽位随旧桶回收 | `OK` |
| `ACTIVE` 或 `SEALED` 桶的 `COMMITTED` | 保留当前位置，不消耗空间 | `OBJECT_ALREADY_EXISTS`（-705） |

比较 `now_s` 与 `put_start_time_s` 前先检查 `now_s >= put_start_time_s`，遇到时钟回退不触发覆盖，防止无符号下溢。
同批跳过项（`-703` / `-705`）不推进尾指针，也不触发前缀截断；全部跳过时 Lane 的 `allocated_items` 为空，RPC 逐项返回跳过原因。

## 3. RPC 协议与选路边界

网络方法、字段与内部处理器约定见[单副本业务 RPC](rpc-protocol.md)。
两个 V2 终态方法共用 BatchPutEnd 队列。Prometheus 分别导出两个方法的计数和延迟。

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
2. **选址与拆批**。固定 READY 快照。按窗口首或未覆盖项的完整 key 选址，
   同目标合批并保存原下标。候选为空返回 `DFS_SERVICE_UNAVAILABLE`。
   Python 辅助函数以 128 项划窗，窗口信息只在 Client 使用。
   MoonIndex 在 Start 前检查[慢节点状态](routing.md)并按目标
   [预留收尾容量](#461-写入容量预留)。已暂停的目标返回
   `DFS_SERVICE_UNAVAILABLE`。未获得额度时返回 `NO_AVAILABLE_HANDLE`。
   两种情况均不发送该子批、不占暂存区，也不改投其他目标。
3. **并发发送与独立透传**：向各目标 Server 并发直发 `BatchPutStart`（绝不重试），并记住每个成功分配项所属的原分配进程 `(server_id, server_epoch)`。若某目标子批失败或前缀截断，仅按原下标标记该子批对应项失败，**不回滚或撤回其他已成功目标子批的分配结果**。

### 4.2 阶段二：Server Write Pool、Lane 调度与本机内存占位

1. **入口检查与排队**。[分发器](../../../src/rpc_dispatcher.cpp) 检查 READY、租约、
   内存硬上限和非空请求。每个目标子批只入一次共享 Start 队列。
   队满时整批返回 `UNAVAILABLE_IN_CURRENT_STATUS`，不分配位置。
2. **Lane 调度**。空闲工作线程从队首领取一个完整子批。出队时复核租约和截止时间，
   超出请求预算返回 `DFS_NETWORK_TIMEOUT`。[处理器](../../../src/data_handlers.cpp)
   检查挂载健康后，将子批交给该线程固定绑定的 Lane，按原序分配。
   不同 Lane 可并行，通过对象索引的分片写锁协调同 key 互斥。
3. **排重、空间布局与切桶**：
   - 先做批内去重（后续重复标 `-703`）；
   - 对首次出现的项，校验 `0 < object_size <= 4 GiB − 1`、`key_len <= 65,535` 与 `aligned_size = align_up(object_size, alignment) <= bucket_capacity`（64 位算术防溢出）；遇非法参数立即前缀截断后续项；
   - 在 `key 条带锁` 内查 `ObjectIndex` 并通过本机桶共享准入核对旧桶为 ACTIVE 或 SEALED，按第 2.1 节决策表排重。
   - 每个 `BatchPutStart` 子批在每个桶中首次实际分配时，复用原 Master 的
     [DFE 批首策略](../../../../mooncake-common/include/ext/dfe_loader.h)。
     传入当前桶尾、桶容量和首个待分配对象的 `aligned_size`。
     重复项不占用批首，整批重复不推进桶尾。批内后续对象按 `alignment`
     （默认 4 KiB）紧接上一对象的对齐末端。
   - 当前桶连紧凑布局都放不下，或有效的批首策略返回放不下时，
     先封存旧桶，再从共享池取桶并激活。封存时记录时间，
     此时已退出 `ReservePending`，等待桶池不会占用 key 分片锁。
     激活后重试当前项，重新判重并计算新桶批首。另一 Lane 可能已经占位。
     封存时 `low_utilization` 初值为 `false`。本机扫描在保护期后按有效字节占比
     分类，本机回收前复核类别。全局策略只按热度选桶，不按利用率分类。
     取桶失败保留已分配前缀，封存桶不重新打开。
   - [ReservePending](../../../src/object_index.cpp) 在分片写锁和目标桶准入下，
     先保证目录容量，再向 Arena 追加 PENDING 记录和完整 key，
     推进 64 位 `append_tail` 到对齐后的末端，最后更新目录指针。
     目录扩容失败不会消耗桶内偏移。
   - Lane 返回实际桶号和字节偏移。RpcChannel 按[位置编码](index-store.md#23-由位置计算-v2-分配代号)
     计算 allocation_generation。槽位仅保留现有位置字段，发布后 Get 仍可重算。
4. **发放前复核租约**：整子批规划完成后再次检查本地 12 秒租约截止点；已超期则放弃返回位置并按租约失效流程退出，有效则按原顺序返回各项描述符或错误。

**批首与对象对齐示例**。桶尾为 4 KiB，DFE 批首边界为 512 KiB。
本次子批跳过一个已存在的 key 后，先写 4097 B，再写 1 B。
两个对象分别从 512 KiB 和 520 KiB 开始，新桶尾为 524 KiB。
前面跳过的 508 KiB 只占用桶内地址空间，Client 不写这段间隙，
它也不计入 `aligned_size`、校验和或桶的有效字节。小批次频繁写入时，
间隙可能降低桶利用率。插件不可用或关闭批首对齐时，同一示例的
两个起点为 4 KiB 和 12 KiB。配置见[服务端环境变量](server-environment.md)。

### 4.3 阶段三：Client 暂存统一 Buffer 与前台返回

1. [SubmitDfsWrites](../../../../mooncake-store/src/client_service.cpp)
   在 Start 返回后，只累加仍需写 DFS、且其他传输成功的对象有效字节，不计对齐填充。
   此时用单调时钟设置截止时间，覆盖暂存、排队和写入。Start 和终态 RPC 单独计时。
   没有待写项时不启动 DFS 写入。
2. [MoonIndex 适配器](../../../client/src/adapter.cpp)设置 `split_writes = false`。
   暂存前按实际属主代际复核写入许可。许可失效的项返回失败，原位置只撤销一次。
   其余待写项共用一个异步写上下文，可以跨多个 Server。申请对齐 Buffer，
   等待受暂存区上限和剩余预算约束。按原下标复制有效数据并清零对齐填充。
3. 暂存区分配、拷贝或入队失败时，不把已暂存的前缀单独送去写盘。
   对本次无法写入的分配尝试撤销。无法通知时占位保留，满 30 秒后新写可覆盖。
   入队成功后调用方可复用源缓冲区，此时对象尚未发布。

### 4.4 阶段四：Client 后台合并直写 DFS 与可见性保障

1. **动态写入预算**。复用 Store 的 `DfsBatchPutTimeoutMs`，
   见[计时规则和系数](baseline.md)。
   默认固定时间 70 秒，加写入基础时间 10 秒乘以大小系数。
   写入量不超过 1 GiB、超过 1 GiB 至 4 GiB、超过 4 GiB 时系数依次为 4、16、32，
   对应 110、230、390 秒。写入基础时间为 0 时关闭该计时，不取消暂存区等待上限。
2. **可选 CRC-32C**：仅当开启 `MOONCAKE_STORE_CHECKSUM` 时，在暂存 Host Buffer 上对每个对象的 `object_size` 有效字节（不含对齐填充）计算 32 位 CRC-32C；关闭时 `object_checksum` 置 `std::nullopt`。
3. **分层路径打开与写 fd 缓存**：按 `(file_path, shard_idx)` 索引独立的写句柄 LRU。冷打开时按 `{root}/epoch_{server_epoch}/bucket_{bucket_id:06d}.data` 打开**已有文件，严禁携带 `O_CREAT`**。
4. **直写与结果判定**。[文件适配器](../../../client/src/bucket_files.cpp)
   只打开已有桶。POSIX 写使用 `O_DIRECT`，失败不自动改用缓冲写。
   DFE 扩展可用时尝试合并相邻区间。基础路径逐对象写入。
   合并效果和跨节点可见性需在目标 DFS 验证。
   [RunAsyncDfsWrite](../../../../mooncake-store/src/l4/client_service_l4.cpp)
   发起 I/O 前发现超期则跳过写入。未超期时按原属主复查许可，只提交仍可写的项，
   全部被拦截则不调用 DFS。校验值与后端结果按原下标配对。跳过项异步撤销，
   不计作物理写入，也不追改已返回的前台结果。已发起的系统调用等待实际返回。
   - 结果判定时整个上下文超期，统一按 `DFS_BATCH_PUT_TIMEOUT` 处理，
     即使个别写入已成功也不提交。回包数量不符时整批按失败处理。
   - 未超期且结果完整时，成功项提交，失败项撤销。同一批可同时有两个动作。
5. **缓冲生命周期**。在途 I/O 实际结束后释放暂存区，无需等待终态 RPC 返回。

### 4.5 阶段五　按原分配进程提交与撤销

1. [PutCompletion](../../../client/src/client.cpp)收集 Store 每 128 项给出的动作，
   按原进程与动作合批。每个非空组异步发一次 `BatchPutEndV2` 或 `BatchPutRevokeV2`。
   暂存或入队失败的项由前台单独交给异步撤销，已入队项只由写线程收尾。
   写线程提交后即可处理下一批。同步入口按原下标回填。后台逐组统计逐项结果，
   及时释放该组元数据，只保留汇总计数，最后一组完成时确定收尾时间。
   `completion_us` 包含实际等待回包的时间。若开启跟踪，沿用写线程输出计时，
   关停时补齐剩余日志。每个 Client 最多暂存 1,024 条待输出日志，
   超限丢弃诊断行并告警，不影响写入结果。输出等待不计入 RPC 耗时。
2. 接收端检查租约有效、终态入口仍然开放且状态为 READY 或 DRAINING，校验批次代际。
   对携带有效身份的非空请求，若代际不匹配，[分发器](../../../src/rpc_dispatcher.cpp)
   直接返回批级 `INVALID_WRITE`（-700），`key_status` 为空，不进入终态队列。
   [RpcChannel](../../../client/src/rpc_channel.cpp)把批错误展开到本次发送的各项。
   同代 EndV2 与 RevokeV2 共用终态线程池。
3. RpcChannel 拒绝非法编码，终态队列复核桶号和字节偏移，非法项返回 INVALID_PARAMS。
   处理器按完整 key 加条带锁，直接比较当前占位和请求的桶号、偏移。
   当前占位匹配且获得 ACTIVE 或 SEALED 准入才执行。缺失、已提交、已撤销、被覆盖或桶已退役时，
   合法格式的迟到或重复请求返回 `INVALID_WRITE`（-700），不重试。

   ```text
   for item in request.items:
       with key_stripe(item.key):
           slot = ObjectIndex.find(item.key)
           if !slot or slot.state != PENDING:
               record(INVALID_WRITE)
               continue
           code = item.CheckPending(slot.state, slot.bucket_id, slot.offset)
           if code != OK:
               record(code)
               continue
           with active_or_sealed_admission(slot.bucket_id):
               if admission_failed:
                   record(INVALID_WRITE)
               elif item.action == END:
                   publish(slot, item.object_checksum)
                   bucket.valid_bytes.fetch_add(slot.object_size, relaxed)
                   record(OK)
               else:
                   ObjectIndex.erase_if_matches(item.key, slot)
                   record(OK)
   return results
   ```
   占位满 30 秒只允许后续写入覆盖，原占位仍匹配时，即使已封桶也可发布。
   封存保护期默认 33 秒。计划下线为终态预留最多 30 秒（默认配置），还受剩余退出预算限制。
   两者都可能短于 Client 写入预算。慢写如遇覆盖、退役或原进程退出，可能无法发布。

### 4.6 异步收尾与慢节点隔离

同一 Client 默认有 8 个 DFS 写线程。原来的同步流程中，如果这些线程都在等
Server A 的 End 或 Revoke 回包，发往 B、C 的写入也会排队。
暂存失败时发起的撤销和缺桶反馈也会占用这个线程池。

[MoonIndex 适配器](../../../client/src/adapter.cpp)将收尾所需的元数据和回调交给
[异步通道](../../../client/src/rpc_channel.cpp)。各原分配进程的 End、Revoke 独立发送，
[缺桶反馈](read-path.md#42-缺失桶定向反馈与属主复核)也按原进程逐组异步发送。
等待回包时挂起协程，写线程可以继续处理其他目标。后台请求复用 Store RPC I/O 线程池。

Start、Get、Exist 仍同步返回。旧 Master 管理的 DFS、Upsert、直接调用的三个 V2
同步入口和只提供同步接口的自定义通道保留原行为。线上报文和引擎接口保持不变。
同一进程中的 Master 和 MoonIndex 仍共享网络线程、CPU 和带宽。
下列限额只约束未完成的子批数和元数据占用。

#### 4.6.1 写入容量预留

[WriteBatch](../../../client/src/write_gate.cpp)在每个目标的 Start 前预留收尾容量。
按地址计费，按进程代际判断健康。未分配到位置时释放预留。已分配项的发布和撤销
共用原预留，无需排队等新额度。额度不足时，只拒绝该次无法预留的子批，
返回 `NO_AVAILABLE_HANDLE`，不将目标标记为慢节点。

| 写入预留范围 | 未完成的目标子批数 | 估算的元数据上限 |
| --- | ---: | ---: |
| 单个 Client 对一个地址 | 128 | 32 MiB |
| 单个 Client 合计 | 1,024 | 128 MiB |
| 同进程对一个地址 | 512 | 128 MiB |
| 同进程合计 | 4,096 | 512 MiB |

这些值来自 [Client 默认值](../../../client/include/moonindex/write_gate.h)
和进程内预留逻辑。每个子批按 1,024 字节加每项 `512 + 4 × key 字节数` 估算，
不含 KV 数据。计数单位为子批，同一子批可同时有发布项和撤销项。
恢复 Ping 单独计数，进程内每地址最多 4 个、合计 64 个在途，不占写入预留。

#### 4.6.2 暂停写入与关停

- A 被[暂停写入](routing.md#31-候选列表连接隔离与网络故障恢复)后，发往 A 的新写在申请位置前失败。
  已分配但尚未交给 DFS 的项跳过写盘，按原代际尝试一次撤销。
  后台失败不改变已返回的前台接收结果。
- 关闭单个 Client 时先停新反馈，等前台和 DFS 写线程交出已接收的终态任务。
  再停止新探测，等待终态与在途反馈回调，最多 30 秒，另按 RPC 预算排空 Ping。
  超时后由在途任务持有所需状态。其他 Client 可继续使用共享 Router。

隔离用例与现场验证范围见[第 7.4 节](#74-异步收尾与慢节点隔离验证)。

## 5. 并发隔离、共享 `BucketPool` 与耗尽降级

```mermaid
flowchart LR
    RPC["RpcDispatcher"] --> NEW{"新写准入通过"}
    NEW -->|"否"| REJ["快速失败"]
    NEW -->|"是"| FULL{"Start 队列已满"}
    FULL -->|"是"| REJ
    FULL -->|"否"| START["共享队列 · 默认最多等待 2,048 个子批"]
    START -->|"空闲线程领取整个子批"| LANES["默认 8 条 Lane · 各独占 1 个活跃桶"]
    RPC --> QEND["独立终态队列 · 同代 EndV2 / RevokeV2"]

    POOL["共享预建池 · 默认 16 个桶"] -.切桶弹出.-> LANES
    LANES --> IDX["本机 ObjectIndex + BucketArena + local_buckets"]
    QEND --> IDX
```

[AllocationLane](../../../src/allocation_lane.cpp) 已绑定本代共享的
[BucketPool](../../../src/bucket_pool.cpp)、本机桶表和对象索引。
所有 Lane 使用池的配置、代际和本地租约检查。首桶激活与切桶沿用同一取桶入口，
原样传入截止时间。取桶成功即转移文件归属，激活失败也不还池，未确认归属的文件保留待核对。
池、桶表和索引须比 Lane 存活更久。

桶恰好写满时保留当前桶，下次分配时若对齐后空间不足才封桶。
切桶失败后旧桶保持封存，已分配项仍可提交或撤销。后续请求可以再取新桶。
若发放位置前失租，整批不返回位置。即使活动桶仍有空间，也须复查本代是否有效。
相关用例见[写入通道与真实桶池组合测试](../../../tests/moonindex_pooled_lane_test.cpp)。

1. **目录与排他预建**。启动先在 etcd 占住 `epochs/{local_epoch}`，创建
   `{root}/epoch_{local_epoch}/` 目录后启动 `BucketPool`。后台建桶线程默认有 2 个，
   在池锁内分配本机递增的 `bucket_id`（上限 `INT32_MAX`），在锁外以
   `O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC` 打开 `bucket_{bucket_id:06d}.data`，
   再调用 `ftruncate(bucket_capacity)`。共享预建池目标为 Lane 数乘以 `ready_buckets_per_lane`，默认每条 2 个。
   每条 Lane 激活首桶并补满预建池后才写入 `servers/{ip:port} = READY`。
   默认每台有 8 个活跃桶、16 个预建桶。按每桶 4 GiB 计算，三台启动时共需预留
   288 GiB 的逻辑容量，写入切桶需要另留空间。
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
   - 其他 I/O 错误（如 `ENOSPC`）默认按 1、2、4、8、16、30 秒退避。上下限由 `bucket_create_retry_min_ms` 与 `bucket_create_retry_max_ms` 控制，修改后下次安排重试时生效。退避结束后只允许一个试建，较早发起的建桶迟到成功不能取消新退避。
     对于半成品和未交付的空桶，先核对租约与挂载，使用 `fstatat` 核对普通文件及 `st_dev`、`st_ino`，在 `unlinkat` 前再核对租约与挂载。
3. **切桶耗尽有界等待与前缀截断**：Lane 切桶调用 `BucketPool::Acquire` 时，若共享池为空且无在途建桶（处于失败退避期或桶号耗尽），立即快速失败返回 `NO_AVAILABLE_HANDLE`；否则最多等待 `min(bucket_rollover_wait_ms, 剩余 RPC 预算)`（默认 200 ms），超时仍无可用桶则保留旧桶已分配前缀，触发切桶的对象及同子批后续项全部截断。
4. **启动与下线**由 [ServerLifecycle](../../../src/server_lifecycle.cpp)
   协调，注册事务见[服务发现](routing.md)。
   - 先监听并关闭业务准入。占代确认后启动预建池，先等共享储备建好，再逐条激活
     Lane，最后等共享储备重新补满。确认注册为 `READY` 并复核保护条件后才开放准入。
     写注册结果不明时只回查归属，不重发。激活失败或无法确认归属时停止本次启动。
   - 退出信号阻止新分配和读取。发布 `DRAINING` 并排空已接收的 Start 后，
     终态接收窗口取 `terminal_grace_ms` 与剩余退出预算的较小值。队列暂时为空不缩短窗口。
     预算不足或失租时中止正常下线。预算充足时关闭入队并排空终态，复核注册归属。
   - 封存活动桶，停止补桶，只清理身份相符且未移交的预建文件，按归属注销双键再撤租。
     确认失租或无法确认归属时停止服务，保留文件，不以旧身份注销。
     运行中的文件系统调用可能阻塞，失租强制退出由进程级监控负责。

## 6. 异常场景汇总矩阵

| 分类 | # | 异常场景 | 检测手段 | 处理与恢复动作 | 最终状态与不变量 |
| --- | --- | --- | --- | --- | --- |
| **Client 前台与多目标** | 1 | 非法入参（空批、0 字节、单对象 > 4 GiB−1 或超 `key_len`） | Client / Server 校验 | 拦截或子批前缀截断返回 `INVALID_PARAMS` | 守住 I3、I5 |
| | 2 | 同目标子批内重复 key | Lane 预去重 | 首次项正常处理，后续重复项返回 `-703` | 守住 I4 |
| | 3 | 跨多目标并发 `BatchPutStart` 时某中间目标失败 | 各子批独立结果 | 失败目标对应下标返错，其余成功目标正常写盘与 `End` | 守住 I5、I6 |
| | 4 | 暂存或入队失败 | Buffer、拷贝、队列错误 | 待写子集不写盘，尝试撤销 | I1 |
| | 5 | Client 崩溃 | 无终态 | 占位满 30 秒后新写可覆盖 | I1、I7 |
| **网络与路由** | 6 | 无可用 `READY` 候选 | `ServerRouter` 候选为空 | 立即返回 `DFS_SERVICE_UNAVAILABLE`，不阻塞等 etcd | 保护前台延迟 |
| | 7 | `BatchPutStart` 断连、超时或返回 `UNAVAILABLE_IN_CURRENT_STATUS` | RPC 结果 | 当次直返不重试，仅断连或网络超时触发限流，End 和 Revoke 仍向原进程尝试一次 | 守住 I6，防重试风暴 |
| | 8 | 原进程失联或换代 | RPC 错误或代际拒收 | 不重试，旧目录待 GC 处理 | I6、I8 |
| | 9 | EndV2 超时 | 结果未知 | 不重发、不补发撤销，已提交项生效 | I6 |
| **Server 与内存防线** | 10 | 两条 Lane 并发写同 key | `key 条带锁` 互斥 | 本机最多一个有效占位，后到项返回 `-705` | 守住 I4 |
| | 11 | 内存高水位 | 85% | 触发本机冷桶淘汰 | 降到 75% 停止 |
| | 12 | 内存硬上限 | 95% | 拒绝新 Start，保留终态和读取 | 返回 NO_AVAILABLE_HANDLE |
| | 13 | 预建池耗尽、退避中或桶号耗尽 | `BucketPool::Acquire` | 快速失败或等满 200 ms 后子批前缀截断返 `NO_AVAILABLE_HANDLE` | 守住 I5 |
| | 14 | `O_EXCL` 遇 `EEXIST` 或失租满 12 秒 | `BucketPool` / `LeaseWatchdog` | 保留原文件，立即停服退出，新进程换新 UUID 与新目录 | 守住 I2、I8 |
| | 15 | 占位满 30 秒被新写覆盖后旧 `End` 晚到 | 核对完整 key、桶号和偏移 | 位置不匹配返回 INVALID_WRITE，保护新占位 | 守住 I4、I8 |
| | 16 | 退役后终态到达 | 桶准入校验 | 返回 `INVALID_WRITE`，不发布 | I8 |
| | 17 | 跨节点或本机墙钟回退 | `now_s >= put_start_time_s` 预检 | 负时间差不触发 30 秒覆盖，防止无符号下溢 | 守住 I4 |
| **DFS 文件系统** | 18 | 冷打开遇 `ENOENT` / `ESTALE` | `open` 报错 | 相关项标 `REVOKE`，严禁 `O_CREAT`，不清理并发打开的句柄 | 守住 I1 |
| | 19 | `O_DIRECT` 遇 `EINVAL`/`EOPNOTSUPP` | `pwritev` 报错 | 放弃受影响写段标 `REVOKE` 并告警，禁止静默降级 Buffered | 守住 I1 |
| | 20 | 写错误或超期 | I/O 结果和单调时钟 | 及时返回则逐项处理，超期则整个上下文撤销 | I1、I7 |

## 7. 关键配置参数、可观测性与故障注入验证

### 7.1 推荐默认配置参数

| 模块 | 参数名 | 推荐默认值 | 说明与约束 |
| --- | --- | --- | --- |
| 桶与通道 | `bucket_capacity` / `alignment` | 容量必填 / 4096 B | 基线取 4 GiB |
| 桶与通道 | `--write_lanes` | 8 | 对应 `write_lanes_per_server`，每条 Lane 独占一个活跃桶 |
| Start 队列 | `--write_lane_queue_size` | 2048 | 整台 Server 等待的子批上限，执行中的子批另计 |
| 终态队列 | `--write_end_queue_size` | 2048 | EndV2 与 RevokeV2 共用，独立于 Start |
| 预建池 | `ready_buckets_per_lane` | 2 | 乘以 Lane 数得到共享池目标，默认 16 个 |
| 预建池 | `bucket_create_concurrency` | 2 | 排他建桶线程数 |
| 预建池 | `bucket_rollover_wait_ms` | `200 ms` | 切桶等待上限（受 RPC 剩余预算截断） |
| 内存防线 | 本地淘汰 / 硬拒绝 | 85% / 95% | RSS 和逻辑内存取较大值 |
| Server 占位 | `pending_ttl_ms` | 30000 ms | 允许新写覆盖的最小年龄 |
| Client 写入 | `dfs_batch_put_timeout_ms` | 10000 ms | 按大小乘系数 |
| Client 读写 | `dfs_batch_timeout_fixed_ms` | 70000 ms | 共用固定时间 |
| 数据面 | `direct_write_enabled` / `MOONCAKE_STORE_CHECKSUM` | `true` / 可选 | 默认 `O_DIRECT` 禁静默降级；CRC-32C 0 值合法 |
| Client 写句柄 | `MOONCAKE_MOONINDEX_FD_WRITE_CAPACITY` | 1024 项 | 新写集中在 ACTIVE 桶。容量不足时仅淘汰写句柄，不影响读缓存 |
| 空闲超时 | `MOONCAKE_MOONINDEX_FD_IDLE_TIMEOUT_MS` | 60000 ms | 从实际取用写句柄开始计时，独立于写入超时 |

Client 不查询封桶状态。换桶后，旧写句柄仍按本地 LRU 和空闲时间淘汰。
已开始的写入持有自己的引用，淘汰缓存不会中断写入或触发撤销。
直接写或 DFE 合并写遇到 `ENOENT` 或 `ESTALE`，仅移除仍指向本次失败对象的写缓存项。
对外保留写失败和原分配撤销语义。普通写失败、超时和对齐错误不触发句柄失效。
配置校验与清理周期见[读路径第 7.1 节](read-path.md)。

### 7.2 目标观测指标

按[设计基线](baseline.md)分别统计 Start、EndV2 和 RevokeV2 的 RPC 延迟。
正常均值目标各不超过 100 ms，同时报告 P99、P99.9 与超时率。Client 异步写耗时单独统计。

[Prometheus 指标](eviction.md) 中，`moonindex_rpc_write_start_queue_depth` 是等待数，
`moonindex_rpc_write_start_in_flight` 是执行中的总数，
`moonindex_rpc_write_lane_in_flight` 按 Lane 记录忙闲（1 或 0）。
各字段独立采样，忙闲之和与总数可能短暂不同。判断队满应查看 Start 方法的
`moonindex_rpc_rejected_queue_full_total{method="BatchPutStart"}` 增量，瞬时深度只能说明采样当时的排队情况。

[M13 报告](../../../client/benchmarks/M13.md) 保留旧版 `write_lane_queue_depths`，
先按采样时刻合计各 Lane 等待数，再计算峰值。缺少忙闲数据时，利用率保持未知。
旧版每条 Lane 独立限额，新版仅有共享限额，即使通道数和配置值相同也要分开对照。

- **Server 写与桶池**。当前从 `moonindex_rpc_latency_microseconds` 按方法和阶段查看耗时。
  用 `moonindex_precreated_pool_buckets` 查看待用桶数，
  用 `moonindex_rpc_rejected_mem_hard_limit_total` 查看内存拒写次数。
  全局策略、主动自保和缺桶清表的指标见[回收设计](eviction.md) §8.2。
  完整 `/metrics` 还提供以下计数，均按本机累计。
  - `moonindex_write_keys_total{method,outcome}` 记录进入逐项处理后的结果。
    Start 区分 `allocated`、`duplicate`（批内重复）、`existing`（已有有效记录）
    和 `failed`（含被截断项）。EndV2 区分 `published` 与 `failed`，
    RevokeV2 区分 `revoked` 与 `failed`。入口拒绝只计入 RPC 指标。
  - `moonindex_bucket_rollovers_total` 统计因空间不足封存旧桶后成功激活新桶的次数。
    取桶超时或激活失败时保留待切桶状态。跨批次重试、期间只遇到重复 key，
    都要等新桶激活后才累计一次。首次激活、缺桶退役后的补桶和退出封桶均不计。
    `moonindex_batch_alignment_gap_bytes_total` 只累计批首跳过的空间，
    `moonindex_object_padding_bytes_total` 统计对象尾部对齐填充。
    二者在分配时累计，失租、超时或撤销都不退回，均不包括封桶时未用的尾部。
  - `moonindex_write_hole_bytes_total{reason}` 记录已确认无法再发布的占位区间。
    `revoke` 只在撤销匹配原占位且确实摘除索引时累计。
    `expired_overwrite` 只在旧桶仍可准入、旧占位已满覆盖时间且新占位成功替换时累计。
    计入原对象按本机对象粒度补齐后的长度，包含该对象的尾部填充，不含批首间隙。
    例如 4097 B 的占位按 4 KiB 对齐，成功撤销计入 8192 B，重复撤销不增加。
    仅达到覆盖时间、换桶重试失败、旧请求迟到、整个桶退役都不增加计数。
    该累计值不随删桶减少，不代表当前在盘空洞，也不能和对象填充量直接相加。
- **Client 数据面**见[指标口径和查询示例](client-modes.md#6-观察指标和联调范围)。
  区分暂存区等待、拷贝、后台排队、DFS 写入和异步终态。
  写盘字节不等于成功发布的字节。写句柄缓存单独查看
  `mooncake_dfs_moonindex_write_fd_cache_size`。写入前的慢节点保护和收尾额度
  拒绝查看 `mooncake_dfs_moonindex_throttled_total` 的 `reason`。
  每批合并写段数留给后续 DFE 优化。本版本不导出该指标，
  适配器请求数受拆分和短传输续接影响，不能代替 DFE 的实际合并段数。

### 7.3 故障注入与验证矩阵

1. **多目标拆批与独立透传（I5）**：构造跨 Server A、B 的多窗口批次，注入 B 超时或预建池耗尽，验证 B 对应下标返回失败，而 A 已分配段照常写盘发布且可读。
2. **多 Lane 并发与队满（I4）**。不同子批并发写同一新 key 时最多一个有效占位，
   冲突项返回 `-705`。按[共享队列测试](../../../tests/moonindex_rpc_server_test.cpp)
   配置 2 条 Lane、队列容量 1。两个线程都忙时只允许一个子批等待，再来一个立即拒绝。
   仅释放一个线程，确认它能领取排队子批并继续处理后续请求。
3. **30 秒覆盖边界与迟到 `End`（I4、I8）**：占位 29 秒新写返 `-705`，满 30 秒新写换新偏移后注入旧 `End` 和旧 `Revoke`，验证均被安全跳过不改变新占位。
4. **切桶、封存提交与预建池耗尽（I2、I5）**：切桶时让已发放在途 `End` 落到 `SEALED` 桶验证发布成功；注入 `ENOSPC` 耗尽预建池验证前桶前缀可读、后续截断返 `NO_AVAILABLE_HANDLE`。
5. **同址重启与代际拒收（I8）**：`BatchPutStart` 后重启同址 Server，验证新进程对旧代提交和撤销返回批级 `INVALID_WRITE` 和空逐项数组，Client 展开后各项均失败，新代际索引保持不变。
6. **内存硬上限**。达到 95% 时只拒绝新 Start，终态和读取正常，不改变路由。
7. **退役并发与可选 CRC-32C**。验证退役后到达的 EndV2 不再发布。
   覆盖校验关闭、开启及 `crc32c == 0` 三种情况。
8. **延迟压测**。分别统计 Start、EndV2 和 RevokeV2 的 RPC 延迟及异步 DFS 写耗时。
9. **暂存与结果边界**。注入暂存中途失败，验证无前缀写出。
   注入同批成功与失败，验证未超期时按动作分组，超期时全部撤销。
10. **动态预算与迟到提交**。覆盖 1 GiB、4 GiB 两侧和关闭计时。
    分别验证超过 30 秒但占位仍匹配、已被覆盖和下线窗口已关闭三个场景。
11. **批首对齐**。[分配测试](../../../tests/moonindex_allocation_lane_test.cpp)
    覆盖重复项、批内连续追加、切桶重算、无可用桶及无效偏移回退。

### 7.4 异步收尾与慢节点隔离验证

以下隔离用例和 TCP 回环均已通过。

- [DFS 读写测试](../../../client/tests/io_test.cpp)按同一组输入对比同步与异步通道。
  只设一个写线程，暂停 A 的发布、写后撤销或暂存失败撤销，B、C 在 A 放行前仍能写盘并发布。
  另测 A 挂起 8 个 End，以及关停等待最后一个回包。
- [准入测试](../../../client/tests/write_gate_test.cpp)覆盖超龄、配额、并发恢复和同址换代。
  [反馈测试](../../../client/tests/route_plan_test.cpp)覆盖去重、过载和停止后跳过后续属主。
- [TCP 回环](../../../client/tests/rpc_channel_test.cpp)在单 RPC I/O 线程下验证
  跨进程独立完成、晚回不重发和关停排空。

现场故障压测和限额调优仍待完成。需观察在途量、内存占用、B、C 与旧 Master
的尾延迟，以及故障恢复时间。
