# MoonIndex 按窗口备份 · 写入路径详细设计

[返回方案目录](README.md)

[整体架构](architecture.md) · [窗口路由](routing.md) · [内存索引](index-store.md)

## 1. 三个可见性时点

![Client 入队、DFS 写入、原进程发布及异步复制](image/moonindex-write-sequence.svg)

| 时点 | 已完成 | 仍可能发生 |
| --- | --- | --- |
| Client 返回已接收 | 拷贝到统一 Buffer 并入队 | 进程退出、后台写入失败 |
| 主索引可读 | 文件可见，原进程 END 已发布 | 异步复制落后，主故障丢命中 |
| 备索引可读 | 备端已安装同一位置 | 排名变化后新备缺少历史项 |

L4 的排队、拒绝、部分失败与 L3 内存副本发布独立。
只传输索引到备端，不复制 DFS 文件。服务端不经过数据字节。

## 2. 请求与响应

[当前报文](../../../include/moonindex/rpc_types.h)定义基础字段。
目标设计增加每个窗口的路由信息及进程身份校验，具体封装待实现。
RPC 按目标进程拆分，下面的“批”指发给同一目标的子批。

| 方法 | 请求信息 | 响应约束 |
| --- | --- | --- |
| `BatchPutStart` | client_id、完整 key、大小、超时、段边界与路由信息 | 逐项状态和已分配位置 |
| `BatchPutEnd` | 原 key 与位置、END 或 REVOKE、可选校验值 | RPC 状态，条件不符的项跳过 |

Start 返回 `alignment`、逐项 `key_status` 与稀疏的 `allocated_items`。
每个成功项包含 `input_index`、`file_path`、`shard_idx`、`offset`、
`object_size`、`aligned_size` 和 `put_start_time_s`。
Client 校验数量、唯一合法下标、原始长度与对齐边界，再映射回外层批次。
批错误不能解释为授予部分位置。部分分配时 RPC 返回 OK，逐项结果为准。

## 3. 目标与 Lane

1. 引擎提供从 root 计算的窗口首 key，缺失时对该段逐项路由。
   Client 固定本次快照，按主节点分组，保留原下标、段边界和备端身份。
2. 子批进入目标进程 Write Pool。RPC I/O 线程不做索引更新或文件操作。
   一个子批只进入一条 Allocation Lane。同一 Lane 按输入顺序串行分配。
   不同 Lane 并行，通过 key 条带锁协调相同 key。
3. 首次发放时记住分配进程的 IP:Port 和 UUID。不同窗口即使主相同，
   备端仍可能不同。End 固定回分配进程，不能按最新 WRH 重算目标。
4. 入口、出队、创建或切换桶、分配及返回位置前检查本代服务期限。
   失租、退出指令、DRAINING 或队列饱和时拒绝新 Start。

### 3.1 批内排重与原子占位

先判批内重复，再在本机锁内复核正向记录及桶准入。
跨进程成员视图不同时允许重复回填。一条 key 必须代表不可变内容。

| 锁内条件 | 动作 | 单项状态 |
| --- | --- | --- |
| 批内后续重复项 | 只处理首次出现项 | REPLICA_IS_NOT_READY（-703） |
| 缺失或旧桶为 TOMBSTONE | 分配新位置，插入占位 | OK |
| 有效 PENDING 不足 30 秒 | 保留占位 | OBJECT_ALREADY_EXISTS（-705） |
| PENDING 已满 30 秒 | 换位置，旧区间不复用 | OK |
| 有效 COMMITTED | 保留当前位置 | OBJECT_ALREADY_EXISTS（-705） |

比较 Unix 秒前先处理时钟回退，禁止无符号下溢。
占位时间只决定下一次 Start 能否覆盖。后续重复项与已存在项不消耗空间，
全部跳过时返回空分配列表。入口参数非法、容量不足等真正的分配失败
停止当前子批后续分配，保留成功前缀。其他目标子批按各自结果处理。

### 3.2 空间布局

```text
aligned = align_up(object_size, alignment)
if aligned > bucket_capacity: reject
if aligned > bucket_capacity - tail: seal_and_switch()
offset = tail
tail += aligned
install_pending_and_reverse_member(key, bucket, offset, object_size)
```

检查零长度、上溢、尾指针边界和对齐，按 64 位计算。
只向本代 ACTIVE 桶追加，对象不跨桶。假设剩 6 MiB，依次写入
2、3、4 MiB 三个对象，前两个留在旧桶，第三个切换到新桶。
同一次分配的返回位置不可重用，响应丢失、撤回、覆盖或写失败均不回退尾指针。
在同一受保护的操作内发布占位和反向成员。失败时不暴露半条索引。

## 4. 预建、激活与封存

| 配置 | 示例或默认 | 含义 |
| --- | --- | --- |
| `write_lanes_per_server` | 2 | 单进程分配并发，每条 Lane 独占一桶 |
| `ready_bucket_target` | 2 × Lane 数 | 单机共享，默认共 4 个预建桶 |
| `bucket_create_concurrency` | 2 | 后台建桶并发 |
| `bucket_rollover_wait_ms` | 200 | 同时受 RPC 剩余预算限制 |
| `bucket_capacity` | 4 GiB | 本设计评估规格，全群统一 |
| `alignment` | 4096 B | 至少 4 KiB 的二次幂，容量为其整数倍 |

1. 共享取号器生成本地正序桶号。先登记创建中，再排他建文件。
   成功标记 PRECREATED，进入共享池。取号耗尽或发生同名冲突，禁止
   回绕、覆盖旧文件或继续以冲突身份分配。
2. Lane 独占取出预建桶，核验当前 UUID、状态和服务期限，激活并设置
   初始时间。每条 Lane 激活一桶，补齐共享池后才发布 READY。
3. 桶剩余空间不足，停止该桶新分配，记录 SEALED、封存时间和低利用率标记。
   选择下一桶，后台补池。禁止重开旧桶。等待预建超时则截断未分配的后缀。
4. 完整报告包括创建中的桶、空预建桶及激活桶。仅封存满 33 秒的桶
   进入正常淘汰候选。低利用率判定规则待定。

## 5. 暂存、合并写入与提交

### 5.1 统一 Buffer

Client 只暂存成功分配的项。使用 `ClientBufferAllocator` 申请对齐空间，
等待不超过剩余前台预算。D2H 或 Host 拷贝完成后将填充区清零。
入队成功后调用方可复用源缓冲区。无分配则不发 End。
申请或入队失败的项尽可能汇总为 REVOKE。若连后台任务都无法安排，
占位留给后续 Start 覆盖或 GC。

### 5.2 数据 I/O

从首次 Start 前记录本地单调时间，默认 25 秒内发起 I/O，包含 RPC、
暂存和排队。超期停止新 I/O。缓冲区保留到对应的在途操作实际结束。
按原 UUID、桶号和连续偏移合并写段，遵守向量长度限制。
只打开已有文件，按 `[value][zero padding]` 布局写入，不在数据前加 key 头。

只有完整写入且满足跨客户端可见性才发送 END。可处理的短写继续推进，
无法确定结果时撤回受影响的项，不影响独立成功的写段。
开启 `MOONCAKE_STORE_CHECKSUM` 时对有效字节计算 CRC32C，不含填充。

### 5.3 原分配进程处理 End

Client 按原分配进程汇总跨桶结果，至多发送一次 End。
每项包含完整 key、原 UUID、桶号、偏移、动作和可选校验值。
不传对象大小，不重新计算路由。校验顺序如下。

```text
if target_uuid != local_uuid: reject_rpc
for item in items:
    lock_and_recheck(item.key, item.bucket)
    if tombstone or not matching_pending(key, uuid, id, offset):
        skip
    elif action == END:
        publish_committed_with_original_size()
    elif action == REVOKE:
        detach_matching_pending()
```

不复核占位年龄和请求长度。SEALED 可以完成在途提交。
被更新的占位、已发布记录和已逻辑失效的位置均跳过。
所有项都跳过也可返回 OK。批级错误仍应报告失败。
失效进程的 End 不发给其他 Server。超时未知不重发，也不补发撤回。

## 6. 异步复制与 GC 竞争

- 仅在本机发布后复制 COMMITTED 记录，按窗口备端合批。发送完整 key、
  原位置、长度和可选校验值。PENDING、尾指针和分配权不复制。
- 复制流按源 UUID、目标 UUID 与原桶区分，维护连续序号和有界队列。
  同一会话内允许对缺口有限补传，重复位置幂等。队列溢出记录缺口，
  不向新备回放历史队列。备端不可用不阻塞主发布。
- 接收端先复核目标和会话，再按[分片锁规则](index-store.md)
  检查 TOMBSTONE、建立只读桶并安装正反向记录。不得覆盖有效位置。
  跨节点调用和数据 I/O 在锁外进行。
- GC 先写墓碑时拒绝安装。复制先完成时 GC 随后使旧位置失效。
  墓碑按本地时长释放。迟到导致的残留由 Get 反馈和对账清理。
  复制进度不抵扣退役 RPC 响应。

## 7. 故障验证

| 场景 | 期望 |
| --- | --- |
| 两条 Lane 并发写同一 key | 本机最多一个有效占位，冲突项 -705 |
| 占位满 30 秒后新写，旧 End 晚到 | 旧调用跳过，不能发布或撤回新占位 |
| 封桶时已发放部分位置 | 可以完成旧位置，不能再次向旧桶分配 |
| 切桶失败、响应丢失或进程退出 | 不复用已授予的区间，重启换 UUID |
| 主发布成功后立即故障 | 只读到已复制项，允许丢命中 |
| GC 与 End、补传或恢复并发 | 正向引用和墓碑在锁内复核，不误删新位置 |

记录 Lane 队列、桶池深度、切桶延迟、空洞字节、暂存等待、合并段数、
End 跳过原因和复制积压。正常 Start / End 分别验证均值及尾延迟。
详见[性能基线](baseline.md)。
