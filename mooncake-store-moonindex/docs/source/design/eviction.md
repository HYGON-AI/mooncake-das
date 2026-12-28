# MoonIndex 单副本 · 全局容量管理与整桶淘汰（GC）详细设计

[返回文档目录](../../README.md)

[整体架构](architecture.md) · [设计基线](baseline.md) · [服务发现与路由](routing.md) · [内存索引与桶状态](index-store.md) · [写入路径](write-path.md) · [读路径](read-path.md)

## 当前实现与后续目标

- **已接入**。Server 校验 DFS 挂载与根目录身份，维护本代注册租约。
  预建池创建桶，Lane 激活和封存，Get 命中更新桶热度。
  池在异常或退出时可清理确认属于本代且未交付的文件。
- **已有基础接口**。[桶表](../../../src/local_bucket_table.cpp)
  支持退役、排空和回收完成标记，索引可以有条件地清除旧槽位。
  配置包含封存保护期、延迟删除、冷却和内存水位，生产进程尚未自动执行回收。
- **待接入**。属主缺桶复核、低利用率判定、内存监控、选主与摘要上报、
  淘汰调度、后台清表、延迟删除及失败重试、在线对账和离线目录清理。
  控制面 RPC 已迁移，生产进程尚未绑定策略回调。

**时间边界**。配置要求封存保护期至少为占位覆盖阈值加租约安全余量，默认 33 秒。
这只是常规淘汰的资格门槛。[Store 的 DFS 写入预算](baseline.md)默认可达 390 秒。
退役先于终态到达时，服务端拒绝迟到的发布。删盘前等待 30 秒也不能覆盖所有慢读。
后续联调需分别验证慢写、慢读、退役和同名重写交错的结果。

以下章节描述目标设计与验收要求。**GC Leader 算全局阈值，Server 在本地选桶。**
每台 Server 每 5 秒上报容量计数
和等深直方图，默认每 16 个普通候选桶取一个代表。Leader 每 30 秒用每台最新的
一份报告计算近似全局 LRU 边界，单轮统计即可决策，无须再请求临界区间明细。
属主复核后退役，按本机状态并行清表和延迟删盘。

## 1. 设计范围与核心决策

### 1.1 五项核心设计决策

1. **彻底移除跨机淘汰共识**：单副本下任意桶只被唯一属主进程引用，取消两级退役 Bitmap、etcd 持久化批次任务、全员 ACK 汇总及 `exit/{UUID}` 驱逐指令；etcd 仅承担注册租约与 GC Leader 选主，常态零业务写。
2. **低利用率优先，普通桶按等深直方图选取。** 各属主单独统计合格低利用率桶，
   对其余合格桶排序采样。Leader 合并带权代表，通过 `ApplyEvictionPolicy`
   下发同一复合边界。常规淘汰不传桶号，在线文件对账仍核对桶号清单。
3. **单机内存两档自保防线**：因无外部引用，单台 Server 内存（双口径取大值）触及 **85%（170 GB）** 时独立按本地 LRU 淘汰冷桶，触及 **95%（190 GB）** 时拒写新 `BatchPutStart` 防 OOM，即使 Leader 切主或上报断连仍独立自保。
4. **一步逻辑失效 + 双路并行回收**：属主在桶独占锁内将状态不可逆置为 `RETIRING` 并排空微秒级查表即完成全群逻辑失效；随后**路径 A（异步扫 `BucketArena` 释放内存）**与**路径 B（本机单调时钟等满 30 秒直接 `unlink`）**并行推进，删盘失败留本机 `CLEANING` 退避队列重试。
5. **双层目录对账与分开设防**：
   - **第一层（每 30 秒随 GC 周期）· 离线 `epoch_*` 顶层目录巡检**：低成本扫顶层目录并线性一致核对 etcd `epochs/`，确认离线 UUID 满本机单调时钟 30 秒后限速整批删除目录，**不套用 5% 文件数熔断**（支持单机崩溃 ~1.53 万文件与全群重启 ~30.5 万文件自动回收）；
   - **第二层（默认每 30 分钟，可配置）· 在线桶文件全量对账**：核对在线 `epoch_{uuid}/` 子目录与属主桶清单，100% 保护在线预建池，并保留 `max(50, ceil(5% × 在线桶数))` 差异熔断。

### 1.2 现有代码复用边界

| 能力 | Store 参考实现 | MoonIndex Server 实现要求 |
| --- | --- | --- |
| GC Leader 选举与租约监控 | `EtcdLeaderCoordinator` | 使用独立 etcd 目录 `/moonindex/{cluster}/gc_leader`（15 s TTL / 5 s 续租）与失主回调 |
| 属主发现与策略下发 | `ServiceDiscovery` | Watch 在线代际，向对应属主下发策略 |
| 离线代际判定 | `EtcdConnection` | 顶层目录扫描后线性一致读取 `epochs/`，保留全部在线 UUID（含两步注册刚占位的新进程） |
| 挂载点健康检查 | `CheckDfsMount`（`dfs_mount_health.h`） | 每次 `unlink`、缺失桶 `stat` 与双层对账前实时校验 `/proc/mounts` 与 `/proc/storage` |
| DFS 根目录身份校验 | `ParseDfsRootIdentity` / `.mooncake_dfs_root_identity` | 第一层离线目录清理与第二层在线全量对账前必须校验当前挂载仍属本集群与同存储代际 |
| POSIX 文件与目录操作 | `PosixFsAdapter` | 执行 `readdir`、`stat`/`lstat`、`unlink`、`rmdir` |

## 2. 核心安全不变量

GC 与淘汰子系统的所有状态跃迁、清理与对账逻辑必须严格满足以下 **7 条安全不变量**：

| 编号 | 不变量 | 含义与保障手段 |
| --- | --- | --- |
| **G1** | 任期与快照 | 核验任期及目标 UUID。策略只执行一次，只引用指定版本的属主快照 |
| **G2** | 本机桶表为准 | Leader 只保存可重建的统计。属主锁内复核，禁止淘汰活动桶和预建桶 |
| **G3** | 封存保护期 | 低利用率、阈值淘汰及本地自保均只选已封存满 33 秒的桶 |
| **G4** | 排空后 30 秒删盘保护 | 属主置 `RETIRING` 并排空微秒级 `in_flight` 查表临界区后，按本机单调时钟等满 30 秒才 `unlink`，慢读可能仍在进行，客户端按实际结果处理并保持缓冲区有效。 |
| **G5** | 保护同名新副本 | 路径 A 扫 `BucketArena` 逐条在 `key 条带锁` 内核对 `ObjectIndex[key] == 当前旧槽位指针` 才摘除，零误删退役后重写至新桶的同名 key。 |
| **G6** | 离线目录删除四重防线 | 第一层离线 `epoch_{uuid}/` 清理必须同时通过：挂载健康 + 根目录身份匹配 + 线性一致 `epochs/` 可信（非空且含 Leader 自身 UUID）+ Leader 本机单调时钟确认失租满 30 秒（叠加旧进程 12 秒提前自停）；切主不继承旧计时。 |
| **G7** | 在线对账预建排除与差异熔断 | 第二层在线桶全量对账严格排除属主在线预建池 `PRECREATED` 桶与正在回收的 `RETIRING`/`CLEANING` 桶；异常差异超过 `max(50, ceil(5% × 在线桶数))` 立即熔断只告警不删。 |

## 3. GC Leader 选举与全局 + 单机双层触发架构

### 3.1 选主、失主与资源隔离

1. **选举机制**：所有 `READY` Server（≤ 20 台）在 `/moonindex/{cluster}/gc_leader` 上竞争唯一 Leader 锁（租约 TTL 默认 `15 s`，每 `5 s` 续租）。
2. **职责边界**：
   - **GC Leader** 同时处理前台请求和本机回收。每 30 秒计算统一策略并巡检
     离线目录，每 30 分钟核对在线文件。常规调度仅保存各实例最新报告和轮次。
   - **所有 READY Server**（含 Leader）独占计热，每 5 秒报告一次。
     本机可独立触发内存自保，和全局策略共用回收执行器。
3. **切主。** 新主从新任期的报告重建统计，按 §6.2 重新计离线保护时间。
   旧主立即停止决策、下发与对账，清空调度状态。注册租约仍有效时继续服务。
   属主停止用失效策略发起新退役，已进入 RETIRING 的任务由属主收尾。
   DRAINING 主动释放领导权。
4. **隔离。** 快照排序、归并、清表、删盘与对账放入低优先级后台线程池。
   前台读写不等待上报、选桶或跨节点确认。

### 3.2 全局 + 单机双层淘汰与双层对账架构

```mermaid
flowchart TD
    S1["Server A · 容量和等深摘要"] -->|"每 5 秒"| LDR
    S2["Server B · 容量和等深摘要"] -->|"每 5 秒"| LDR
    LDR["GC Leader · 合并带权代表"] -->|"每 30 秒"| EV["统一策略"]
    EV --> A["A 按指定快照选桶"]
    EV --> B["B 按指定快照选桶"]
    A --> EXEC["各自锁内复核并退役"]
    B --> EXEC
    SELF["本机 85% 自保"] --> EXEC
    EXEC --> MEM["异步清表"]
    EXEC --> DISK["排空后等待 30 秒删盘"]
    LDR -->|"每 30 秒"| OFF["离线目录巡检"]
    LDR -->|"每 30 分钟"| ONLINE["在线文件全量对账"]
```

## 4. 等深直方图与统一淘汰阈值

### M12 计算模块与接入边界

[计算库](../../../include/moonindex/gc_policy.h)提供采样、汇总和阈值计算。
[报告缓存](../../../include/moonindex/gc_reports.h)只接受当前成员和任期的有效报告。
[属主状态](../../../include/moonindex/gc_selection.h)按指定版本选桶并防止重复执行。
[控制面报文](../../../include/moonindex/gc_types.h)由两个 RPC 和计算库共用。
当前生产入口仍需提供选主、定时调度、租约复核和实际桶回收回调。

1. 属主使用 `SnapshotAll()` 的值拷贝和冷却集合构建摘要。
   `unregistered_precreated_count` 只补充池内未登记到桶表的预建桶。
   采样和上报使用同一份进程身份、任期和序号。先保存冻结快照再发报告。
2. Leader 在控制队列串行更新在线成员和报告缓存。
   仅当 `ComputeRound` 成功、`ready` 和 `policy.ShouldSend()`
   都为真时，用这次返回的报告生成各属主请求。缺报、复用和缺额分别记录。
   同任期变更组长时须通知属主清空快照，保留轮次和序号下界。
3. 属主在 `try_retire` 回调里持桶锁复核时效、任期、身份、保护期、类别和热度。
   变热或已退役时跳过。失主或超时则中止尚未执行的部分，不能把未知结果记为零。

组长默认 16，快照年龄上限默认 15 秒，报告和决策周期默认 5 秒和 30 秒。
`high_watermark_buckets` 单位为桶，必须区分未提供配额和显式传入 0。
未指定配额时不要调度全局淘汰。组长与快照年龄必须为正。

### 4.1 属主每 5 秒上报一个快照（`ReportBucketSummary`）

**全量统计，分组上报。** 每台 Server 在后台按桶读取本代桶表，
每个桶在一份快照中只计一次。只复制值，释放桶准入后再排序和发包。
同一桶多次 Get 只取最新的 `last_hit_sec`，保留从激活起未命中桶的初值。
Leader 本机走同一接口。每次报告独立替换上一份，不能累加多个周期的计数。

| 桶集合 | 计入全局水位 | 本轮处理 |
| --- | --- | --- |
| ACTIVE | 是 | 只报总数 |
| SEALED 未满 33 秒或仍在冷却 | 是 | 只计入封存总数 |
| 合格且低利用率的 SEALED | 是 | 另报数量，本地留清单，优先退役 |
| 其余合格 SEALED | 是 | 全部参与等深分组 |
| PRECREATED、RETIRING、CLEANING | 否 | 分别报告数量，监控储备和积压 |

合格要求已封存满 33 秒，且不在本机回收或冷却中。低利用率由属主按集群统一规则
判定，具体阈值待压测。它与普通候选互斥。即使没有候选也要发完整计数和空数组。

#### 4.1.1 采样与同秒决胜

1. 把普通候选按 `(last_hit_sec, sealed_at_s, bucket_id)` 升序排序，
   本机排名 `r` 从 1 开始。冻结本轮排序和低利用率清单，桶号只留在属主。
2. 默认组大小 `B = 16`，从最冷端连续分组。每组取下中位项，权重为实际组长。
   对本机 `n` 个普通候选，第 `j` 组（从 0 开始）的代表排名如下。
   计算时先扩展到 64 位，避免上溢。

   ```text
   groups = ceil(n / B)
   w[j]   = min(B, n - j * B)
   r[j]   = j * B + floor((w[j] + 1) / 2)
   ```

   例如 36 个候选分为 16、16、4 三组，代表为第 8、24、34 项，权重为 16、16、4。
   单项尾组权重为 1。各机分组独立，不能按数组下标把不同节点的代表直接相加。
3. 采集完成时记录 `report_time_s`。每组仅传 4 B 的时间偏移
   `report_time_s - last_hit_sec`。Leader 用各自
   报告的基准秒还原绝对时间，按组号推导排名和权重。比较前统一使用 Unix 秒，
   禁止直接比较来自不同时刻的偏移。若时钟回拨使差值为负或超出 `uint32_t`，
   本轮报告作废并告警，禁止截断、回绕或钳位后继续选桶。
4. 全局排序键为 **`(last_hit_sec, server_epoch, r)`**，依次升序。
   UUID 按规范的 16 字节字典序比较，排名仅在同一属主的指定快照内有效。
   同秒跨机先比较 UUID，机内再按冻结排名决胜。封存时间只参与本机排序。
   这样即使全部桶同秒命中，也能在同一秒内部划出边界。大量并列可能让部分属主
   承担更多回收，需观察各机分布。

#### 4.1.2 报文与快照寿命

下文报文示例沿用 `mooncake::moonindex` 的 `ServerEpoch` 和 `ErrorCode`，
使用 `<cstdint>`、`<optional>`、`<string>` 和 `<vector>`。

```cpp
struct ReportBucketSummaryRequest {
    uint64_t leader_term;
    ServerEpoch target_epoch;  // 当前 Leader 的 UUID
    std::string server_id;
    ServerEpoch server_epoch;  // 上报者的 UUID
    uint64_t report_seq;       // 本进程单调递增
    uint64_t report_time_s;    // 本轮时间偏移的基准
    uint32_t group_size;       // 默认 16
    uint32_t active_count;
    uint32_t sealed_count;     // 包含未满保护期的封存桶
    uint32_t precreated_count;
    uint32_t retiring_count;   // 不含已转入 CLEANING 的桶
    uint32_t cleaning_count;
    uint32_t low_utilization_count;
    uint32_t eligible_count;   // 仅普通候选
    std::vector<uint32_t> heat_samples;
};
```

- **校验与替换。** Leader 核对任期、目标 UUID、上报者的地址和在线代际。
  同代只接受更新的 `report_seq`。校验组大小与配置一致、样本数等于
  `ceil(eligible_count / B)`、偏移可还原且非递增、两类候选数之和不超过
  `sealed_count`。无效报告不替换旧快照，空候选的有效报告必须覆盖旧值。
- **绑定本地快照。** 属主按 `(leader_term, server_epoch, report_seq)`
  保存有界多版本快照，包含候选桶号、原热度、类别和本地冻结时刻。禁止保存会随
  清表失效的裸指针。新报告不能改写旧排名。保留期覆盖策略允许的最大快照年龄，
  到期或内存不足淘汰快照时，引用它的策略必须拒绝。
- **新主和缺报。** 新任期先收齐在线属主新报告，正常约一个上报周期。
  运行中短暂缺报可沿用仍新鲜的最近报告并告警。Leader 以本地收报时间限制缓存年龄，
  属主以冻结时间独立限制执行年龄，两端各用本地单调时钟。超龄节点本轮不参与
  汇总和下发，记录覆盖缺口。部分报告只反映参与节点的占用，不能据此推算
  DFS 剩余空间。确认失租后移出在线集，残留交给 §6.2 处理。

### 4.2 Leader 每 30 秒计算统一策略（`ApplyEvictionPolicy`）

#### 4.2.1 计算缺口和加权分位数

每轮固定成员与报告版本，每台只取一份有效快照。全局水位沿用在线
`ACTIVE + SEALED`。以下各项在同一组快照上用 64 位整数求和。

```text
T = sum(active_count + sealed_count)
H = high_watermark_buckets
L = sum(low_utilization_count)
M = sum(eligible_count)
D = max(0, T - L - H)
K = min(M, D)
```

先选全部 `L` 个合格低利用率桶，即使未超水位也执行。再从普通候选近似选出
`K` 个。先比较再做无符号减法。若 `D > M`，记录尚缺的 `D - M` 并告警。
计划量 `L + K` 不代表实际退役数或物理释放量，后续报告按真实状态重新计算。
已进入 RETIRING 的桶已经退出水位，不再重复扣减。

| 普通候选条件 | 模式 | 属主处理 |
| --- | --- | --- |
| `M = 0` 或 `K = 0` | `NONE` | 不选普通桶，低利用率分支仍可执行 |
| `0 < K < M` | `CUTOFF` | 只选冻结复合键小于等于统一边界的普通桶 |
| `0 < K = M` | `ALL` | 选快照中全部合格普通桶，包括尾组 |

在 `CUTOFF` 模式下，目标分位为 `p = K / M`，10% 只是常见输入。
Leader 对各机有序代表做多路归并，按复合键从小到大累加权重，
取**累计权重首次达到或超过 K 的代表键**。不平均各机 P10，不二次压缩，
也不请求第二轮细分。若 `L + K = 0` 则无需发起新策略。

属主对 n 个普通候选排序耗时为 O(n log n)，本地快照空间为 O(n)。
Leader 可以用最小堆归并 S 份有序数组。若全群共 R 个代表，最坏耗时
O(R log S)，除报告缓存外只需 O(S) 额外空间，达到目标权重即可停止。

例如 `T=1080, H=1000, L=30, M=500`，先选低利用率 30 个，
还需普通 50 个，目标正好是 P10。若 T 改为 1050，其余不变，普通目标只有 20 个。

#### 4.2.2 同秒算例与静态误差

假设 A 的 UUID 小于 B。A 有 20 个普通桶，B 有 16 个。A 的前 16 桶与
B 的 16 桶的最后访问秒均为 100，A 的后 4 桶为 110。两机的报告时刻不同。

| 属主 | 基准秒 | 上报偏移 | 还原的代表键与权重 |
| --- | ---: | --- | --- |
| A | 120 | [20, 10] | (100,A,8) × 16，(110,A,18) × 4 |
| B | 125 | [25] | (100,B,8) × 16 |

归并后的累计权重为 16、32、36。若 K=24，边界为 `(100,B,8)`。
A 选前 16 桶，B 选前 8 桶。若仅按时间 ≤100 将误选 32 桶。
若 K=25，仍选 24 桶，体现近似误差。若 K=36 必须走 ALL，避免遗漏末组后半段。

**误差边界。** 对任意切点，每台至多一组跨越切点，代表集中该组权重引入的
计数偏差最多 `floor(B/2)`。分别取边界之前和包含边界的累计数，
由复合键唯一且加权累计首次跨过 K，得普通桶的静态数量误差
`abs(selected - K) ≤ S × floor(B/2)`，其中 S 是普通候选非空的节点数。
20 台、B=16 时最多偏 160 桶，小缺口也可能超选。必须单列多选与少选的绝对量。
该界只针对同一组冻结快照，不能用于承诺执行时数量、命中损失或物理释放量。

**离线验证。** 以 20 台各 15,300 个普通候选，分别生成均匀、节点冷热偏斜、
有序、30 秒突发和大量同秒命中五类输入，每类 100 份。对时间偏移解码后，
用冻结排名还原复合边界，逐机核对该边界下实际选中的前缀长度。

| 目标比例 | 目标桶数 | 绝对数量误差 P95 | 本次最大误差 |
| ---: | ---: | ---: | ---: |
| 8% | 24,480 | 48 | 81 |
| 10% | 30,600 | 43 | 69 |
| 12% | 36,720 | 47 | 64 |

以上是合成快照上的观测值。生产验收还需按真实报告时差、执行延迟和热度变化回放。

#### 4.2.3 下发与属主复核

```cpp
enum class OrdinaryMode : uint8_t { NONE, CUTOFF, ALL };

struct EvictionCutoff {
    uint64_t last_hit_sec;
    ServerEpoch boundary_epoch;  // 边界代表所属进程，可能并非接收者
    uint32_t local_rank;         // 该代表的本机排名，从 1 开始
};

struct ApplyEvictionPolicyRequest {
    uint64_t leader_term;
    uint64_t round_id;           // 本任期单调递增
    ServerEpoch target_epoch;    // 接收者 UUID
    uint64_t report_seq;         // 接收者参与本轮计算的快照
    uint32_t max_snapshot_age_ms;
    bool evict_low_utilization;
    OrdinaryMode mode;
    std::optional<EvictionCutoff> cutoff;  // 仅 CUTOFF 时有值
};

struct ApplyEvictionPolicyResponse {
    ErrorCode status;
    uint32_t selected_count;     // 冻结快照中选出的总数
    uint32_t retired_count;      // 本轮实际转为 RETIRING
    uint32_t skipped_count;      // 被复核跳过的数量
};
```

1. **同一轮共用边界。** 对每个参与的属主定向发送同一模式、阈值、轮次和低利用率
   开关（`L > 0` 时打开）。仅目标代际与引用的报告序号按收件人填写。
   常规 GC 的上下行均不带桶 ID。§6.3 在线全量对账另行拉取桶清单。
2. **先验证再选桶。** 复核注册租约、当前 Leader 身份与任期、目标 UUID、模式、
   快照和有效期。最大年龄取本地配置与报文值的较小者，自快照冻结起算，
   收到策略不会续期。按任期串行登记递增轮次，同轮重复不重复执行，
   旧轮次、旧任期、快照缺失或过期均拒绝。禁止用最新快照替换指定版本。
3. **本地选桶。** 先取该快照的低利用率清单，再按模式取普通候选。
   对 CUTOFF 用本机 `(last_hit_sec, server_epoch, r)` 与边界做包含等号的
   字典序比较，可二分查找本机前缀。保留原排名，跳过的项不引起重排。
4. **逐桶关门。** 在本机桶独占锁下复核租约、任期、轮次、有效期、本代桶身份、
   SEALED 状态、33 秒保护期、冷却、类别及最新热度。命中时间较快照推进、
   已被本地自保退役或已不合格的桶均跳过，不临时拿更热的桶填补。
   通过者按 §5 转为 RETIRING。失主或超期后停止尚未执行的部分。
5. **按实际状态收敛。** 回复只统计选中、退役和跳过，不等清表或删盘。
   策略丢失、拒绝或回包不明时不改投、不发第二轮统计请求。下个周期从更新的
   报告重算，已经退役的桶不会再次成为候选。单机自保与已退役任务可独立继续。

### 4.3 单机内存两档自保防线

热点偏斜或 Leader 切主期间，属主按[内存索引设计](index-store.md) §4.3 的
双口径内存 `effective_mem` 独立自保，无须等待全局策略。

1. **高水位异步本地 LRU（默认 85% / 170 GB）**：后台自保线程按本机 `local_buckets` 中 `SEALED ≥ 33 s` 桶的 `last_hit_sec` 升序分批挑出冷桶，直接送入本机回收 Executor 置 `RETIRING`，直至 `effective_mem` 回落到低水位（建议默认 75% / 150 GB，可配置）。
2. **硬上限拒写保护（默认 95% / 190 GB）**。达到硬上限后拒绝新 Start，
   返回 `NO_AVAILABLE_HANDLE`。读取、在途终态和后台清表继续。
   内存回落后恢复新写入，Client 选址不变。

## 5. 属主一步逻辑失效与双路并行回收

```mermaid
flowchart TD
    TRIG["统一策略选中的本地候选"] --> CHK{"策略与快照仍有效？"}
    CHK -->|"无效"| REJ["停止本轮新增退役"]
    CHK -->|"有效"| LOCK["独占桶锁，复核资格与热度"]
    SELF["本机自保候选"] --> LOCK
    LOCK -->|"不再合格或已变热"| SKIP["跳过"]
    LOCK -->|"合格"| RET["置 RETIRING，排空查表后释放桶锁"]
    RET --> PA["路径 A · 清表并归还 Slab"]
    RET --> PB["路径 B · 等满 30 秒"]
    PB --> MNT{"挂载健康？"}
    MNT -->|"否"| CLQ["CLEANING 退避重试"]
    MNT -->|"是"| UNL["限速 unlink"]
    UNL -->|"成功或 ENOENT"| DISK["删盘完成"]
    UNL -->|"其他错误"| CLQ
    CLQ --> MNT
    PA --> DONE["两路均完成后销毁桶描述符"]
    DISK --> DONE
```

- **逻辑失效**。进入 RETIRING 后不再发放新位置，也拒绝迟到的 EndV2。
  本机排空查表和终态后记录单调时间 `retired_at`，作为延迟删除的起点。
- **路径 A（无锁冲突清表）**：后台清表线程顺序遍历该桶 `BucketArena` 全部 Slab，逐条（或按条带分组）获取 `key 条带锁`（全程不持桶锁），仅当 `ObjectIndex[key]` 仍指向当前旧槽位指针时摘除；同名 key 在旧桶 `RETIRING` 后若已被重写至新桶，新记录 100% 保留。遍历完成后因条带锁内值拷贝保证零悬空指针，直接整块归还所有 Arena Slab 给内存池。
- **路径 B（30 秒延迟并行删盘）**：以 `retired_at + 30 s` 入延迟定时器队列（不占用工作线程与并发名额）。到期获取删盘名额（默认单机并发 `4`），复核挂载健康后直接 `unlink` `{root}/epoch_{local_epoch}/bucket_{bucket_id:06d}.data`，`ENOENT` 视作已删；报错转入本机 `CLEANING` 退避队列按 `5 s → 300 s` 指数退避重试。若属主在等待删盘或退避期间崩溃，残留文件由 GC Leader 第一层 30 秒离线目录巡检接管清理。

## 6. 双层目录对账

依托 `{root}/epoch_{server_epoch}/bucket_{bucket_id:06d}.data` 分层布局，对账拆分为**高频低成本的第一层离线目录回收**与**低频全量的第二层在线桶核对**，两层采用不同设防边界：

```mermaid
flowchart TD
    PRE["前置检查: CheckDfsMount == kPresent 且 .mooncake_dfs_root_identity 匹配"] -->|"失败"| ABORT["立即中止并触发 P0 告警 (绝不删文件)"]
    PRE -->|"通过"| L1["第一层 (每 30s 随 GC): 扫顶层 epoch_* 目录 + 线性一致读 etcd epochs/"]
    PRE -->|"通过"| L2["第二层 (每 30min 低频): 限速扫在线 epoch_*/ 子目录对比属主桶表"]

    L1 --> ECHK{"epochs/ 查询可信且含 Leader 自身 UUID?"}
    ECHK -->|"否"| ABORT
    ECHK -->|"是"| OFF["筛选 uuid 不在 E_live 的离线目录 (不套用 5% 熔断)"]
    OFF --> WAIT{"Leader 本机单调时钟首次确认失租满 30s?"}
    WAIT -->|"否"| KEEP1["记录 first_seen_offline, 下轮复查"]
    WAIT -->|"是"| RECHK["删除前复核任期、挂载、身份且点查 epochs/uuid 仍不存在"]
    RECHK -->|"通过"| DELDIR["限速并发删除白名单桶文件并 rmdir 离线目录"]

    L2 --> FLT["剔除属主 PRECREATED 预建池与 RETIRING/CLEANING 桶"]
    FLT --> FUSE{"异常差异总数 > max(50, ceil(5% * 在线总桶数))?"}
    FUSE -->|"是"| TRIP["触发在线对账熔断: 只告警不删不改"]
    FUSE -->|"否"| ACT["按单轮限速 (32 个/轮) 补删冷静期残留文件或通知属主置 RETIRING"]
```

### 6.1 严格命名白名单

- **顶层目录白名单**：仅处理规范目录名 `epoch_{server_epoch}`，其中 `server_epoch` 必须为小写带连字符 36 字符 UUID v4，经 `FormatServerEpoch` 重格式化后与原目录名逐字节相等；跳过任意非规范目录、普通文件、符号链接与探测文件。
- **桶文件白名单**：仅处理 `epoch_{server_epoch}/` 下的常规文件 `bucket_{bucket_id:06d}.data`（`bucket_id ∈ 1..INT32_MAX`，十进制至少六位，重格式化逐字节比对一致）。

### 6.2 第一层：每 30 秒离线 `epoch_*` 顶层目录巡检与整批回收

1. **毫秒级顶层扫描**：顶层仅含在线及刚离线实例的 `epoch_*` 目录（通常仅数十个条目），随 30 秒 GC 周期扫描开销极低。先扫顶层目录得到 `S_epochs`，**再**对 etcd `epochs/` 发起线性一致前缀 Range 得到 `E_live`（禁用陈旧读）。
2. **强可信检查**：若 `epochs/` 查询超时、失败、返回空集合或**不包含 Leader 自身 UUID**，立即中止本轮清理并触发 P0 告警（发现自身注册丢失则按租约失效退出），绝不因 etcd 异常把在线实例误判为离线。两步注册先占 `epochs/{uuid}` 的设计保证正在启动建桶的新进程必然落入 `E_live`。
3. **30 秒保护期与二次复核**：对 `uuid ∈ S_epochs − E_live` 的离线目录，在 Leader 内存中记录首次观测到失租的本机单调时钟 `first_seen_offline`（不依赖文件 `mtime`，切主后由新主重新起算 30 秒）。满 30 秒后（叠加旧进程 12 秒提前 3 秒自停，旧位置可能仍被在途读取使用），执行删除前再次复核 Leader 任期、挂载健康、根目录身份并线性一致点查 `epochs/{uuid}` 确认仍不存在。
4. **不套用 5% 文件数熔断，限速平滑回收**：单机崩溃即产生约 1.53 万个离线文件、全群冷重启则产生全部历史目录（可达 30.5 万文件），因此第一层**不套用 5% 文件数熔断**；由 Leader 离线清理线程池按可配置并发与限速（如每轮并发删盘上限 `worker_reclaim_concurrency` × 限流）逐目录删除白名单桶文件并在目录清空后 `rmdir` 移除离线目录，避免一次性打爆 ParaStor 元数据 IOPS。

### 6.3 第二层：每 30 分钟在线桶文件全量对账

针对仍在线的 `epoch_{uuid}/` 子目录，默认每 30 分钟（`online_reconcile_interval_ms = 1800000`，可配置）执行低优先级全量核对：

1. **采集与预建池保护**：先校验挂载健康与根目录身份，限速扫描各在线 `epoch_{uuid}/` 下的白名单桶文件，再拉取对应属主当前本机桶清单（包含 `PRECREATED` 共享预建池、`ACTIVE`、`SEALED`、`RETIRING` 与 `CLEANING`），**100% 剔除 `PRECREATED` 预建桶与正在回收的 `RETIRING`/`CLEANING` 桶**。
2. **两类异常与 5% 差异熔断**：
   - `D_online_orphan`（文件存在但属主桶表已无记录）：记录首次观测时刻，等待冷静期（默认 30 分钟）跨轮二次核对属主仍无该桶且挂载健康后，幂等补删残留文件；
   - `D_missing`（属主为 `ACTIVE`/`SEALED` 但扫描缺失文件）：在健康挂载下二次 `stat` 均确认 `ENOENT` 后，定向通知属主将该桶置 `RETIRING` 摘除悬空索引；
   - **差异熔断**：若 `|D_online_orphan| + |D_missing| > max(50, ceil(0.05 × 在线总桶数))`，立即触发熔断，**本轮只告警不执行任何删除或退役**；未熔断时按单轮限速（默认 32 个/轮）温和修复。

## 7. 异常失败场景与恢复矩阵

| 分类 | # | 异常场景 | 检测手段 | 处理与恢复动作 | 最终状态与不变量 |
| --- | --- | --- | --- | --- | --- |
| **选主与切主** | 1 | GC Leader 退出 | 选主变更 | 新任期重收摘要，离线计时重置 | 已退役任务继续 |
| | 2 | 旧主迟到策略 | 任期变化 | 拒绝旧策略，注册失租按 12 秒截止点退出 | G1 |
| **上报与自保** | 3 | 短暂漏报 | 监测快照年龄 | 仅沿用有效版本，超龄排除并告警 | §4.1.2 |
| | 4 | 热点偏斜 + Leader 切主暂停选桶 60 秒 | 单机双口径内存达 85% / 95% | 85% 自主触发本地 LRU 淘汰冷桶；95% 拒写 `BatchPutStart` 保进程不 OOM | 零 OOM，零依赖 Leader |
| | 5 | 候选不足（全是 `ACTIVE` 或封存未满 33 秒） | 候选数 < 超水位差额 | 仅退役全部合格桶并告警，下轮重算；绝不选 `ACTIVE` 或保护期内桶 | 守住 G3 |
| **本机双路回收** | 6 | 策略 RPC 超时 | 结果未知 | 不改投，下一周期按更新后的报告重算 | G1、G2 |
| | 7 | 清表期间同名 key 在新桶重写 | `key 条带锁` 内指针比对 | 正向指针已指向新槽位，旧桶清表跳过摘除，仅释放旧 Arena Slab | 守住 G5，零误删新对象 |
| | 8 | 删盘前挂载异常或 `unlink` 返 `EIO`/`EACCES` | `CheckDfsMount` / `unlink` 报错 | 转入本机 `CLEANING` 退避队列（5 s～300 s）幂等重试并告警；属主若崩溃由离线目录清理兜底 | 守住 G4，防漏删 |
| | 9 | 换代、缺快照或乱序 | UUID、序号、轮次 | 拒绝，禁止套用其他快照 | G1、G2 |
| **第一层离线清理** | 10 | 单机崩溃（~1.53 万文件）或全群重启（~30.5 万文件） | 30 秒顶层扫 `epoch_*` + 线性一致 `epochs/` | 失租满本机单调时钟 30 秒后二次点查确认离线，绕开 5% 熔断限速并发整批清空目录并 `rmdir` | 彻底回收崩溃/重启旧空间 |
| | 11 | 新进程启动建桶慢超过 30 秒 | 两步注册先占 `epochs/{uuid}` | 新进程 UUID 已在线存在于 `E_live`，顶层巡检 100% 识别为在线目录绝不误删 | 零启动竞态误删 |
| | 12 | etcd `epochs/` 查询失败、空集合或缺失 Leader 自身 UUID | 强可信检查 | 立即中止本轮离线清理并 P0 告警，绝不把查询失败当成全员离线 | 守住 G6 |
| **第二层在线对账** | 13 | 挂载切错目录或误连其他集群 | `.mooncake_dfs_root_identity` 校验失败 | 立即中止两层对账并 P0 告警，零删除、零改状态 | 守住 G6、G7 |
| | 14 | 扫描到在线属主尚未激活的预建桶文件 | 比对属主 `PRECREATED` 列表 | 100% 剔除不计入异常差异 | 守住 G7，保护预建池 |
| | 15 | 在线目录异常差异突增（存储抖动或误删） | 异常总数 > `max(50, 5% × 在线桶数)` | 触发在线对账熔断，只告警不删不退役 | 守住 G7 |

## 8. 关键配置参数、可观测性与故障注入验证

### 8.1 推荐默认配置参数

| 模块 | 参数名 | 推荐默认值 | 说明与硬约束 |
| --- | --- | --- | --- |
| 选主 | `gc_leader_lease_ttl_ms` / `renew_ms` | `15000 ms` / `5000 ms` | etcd 选主租约 TTL 与续租间隔 |
| 等深摘要 | `summary_report_interval_ms` | 5000 | 每台只保留最新有效报告参与汇总 |
| 等深摘要 | `group_size` | 16 | 集群统一正整数，变更后收齐同配置报告再决策 |
| 快照 | `max_snapshot_age_ms` | 建议 15000 | 自冻结起算，覆盖上报抖动，待实测 |
| 全局策略 | `eviction_check_interval_ms` | 30000 | 决策与离线巡检周期 |
| 全局策略 | `high_watermark_buckets` | 按配额配置 | 低利用率优先后，超出部分算普通目标 |
| 保护期 | `submission_protection_ms` | 33000 ms | SEALED 桶参加常规淘汰的时间门槛 |
| 保护期 | `gc_retire_grace_period_ms` | `30000 ms`（30 秒） | 属主置 `RETIRING` 排空后删盘等待期 |
| 保护期 | `offline_epoch_grace_period_ms` | `30000 ms`（30 秒） | Leader 首次确认失租后删除离线 `epoch_*` 目录前的保护期 |
| 单机自保 | `local_mem_evict_watermark` / `low` / `hard` | `85%` / `75%` / `95%` | 双口径内存触发异步自保、停止自保与拒写 `BatchPutStart` |
| 删盘并发 | `worker_reclaim_concurrency` | `4` | 单机/Leader 并行 `unlink` 限速并发度 |
| 退避重试 | `cleaning_retry_min_ms` / `max_ms` | `5000 ms` / `300000 ms` | 本机 `CLEANING` 删盘失败退避队列间隔 |
| 在线对账 | `online_reconcile_interval_ms` | `1800000 ms`（30 分钟） | 第二层在线桶全量对账周期（可配置） |
| 在线对账 | `online_reconcile_circuit_breaker` | `max(50, ceil(5% × 在线桶数))` | 超限仅告警不删（仅作用于第二层在线对账） |
| 在线对账 | `online_reconcile_max_actions_per_round` | `32` | 第二层单轮最多执行的补删/退役动作数 |
| 在线对账 | `online_reconcile_orphan_cooldown_ms` | `1800000 ms`（30 分钟） | 第二层在线残留文件首次观测后的冷静期 |

### 8.2 核心可观测性指标

统一使用 `moonindex_*` 前缀：

- **选主与上报**　`moonindex_gc_is_leader`、`moonindex_gc_tick_duration_ms`、
  `moonindex_gc_summary_report_bytes`、`moonindex_gc_summary_report_lag_s`、
  `moonindex_gc_summary_missing_servers`。单列候选数、代表数、排序时间和缓存大小。
- **策略与执行**　记录 T、H、L、M、K、各机选中数、实际退役数、变热跳过数、
  超龄与重复策略拒绝数。用 `moonindex_gc_policy_rpc_total` 统计下发结果。
  对照实验把采样偏差、执行期变化和未回包分别统计。
- **水位与本地自保**　`moonindex_cluster_buckets` 分状态统计，
  `moonindex_gc_buckets_evicted_total` 区分低利用率、阈值、自保和缺失复核，
  另记 `moonindex_local_mem_effective_bytes` 与
  `moonindex_local_mem_self_evict_active`。
- **属主双路回收**：`moonindex_reclaim_arena_cleanup_duration_ms`、`moonindex_reclaim_index_entries_removed_total{outcome=deleted|skipped_superseded}`、`moonindex_reclaim_slab_reclaimed_bytes_total`、`moonindex_reclaim_unlink_failures_total{reason=mount|eio|eacces}`、`moonindex_reclaim_cleaning_backlog`。
- **双层对账**：`moonindex_offline_epoch_scan_duration_ms`、`moonindex_offline_epochs_cleaned_total`、`moonindex_offline_files_unlinked_total`、`moonindex_online_reconcile_duration_ms`、`moonindex_online_reconcile_diff_total{side=online_orphan|missing}`、`moonindex_online_reconcile_circuit_breaker_tripped_total`。

### 8.3 故障注入与验证矩阵

1. **单轮采样与阈值（G1～G3）。**
   - 覆盖普通候选数 0、1、15、16、17、36，验证下中位、尾组权重与权重总和。
     复现 §4.2 的缺口及同秒算例。低利用率未超水位也优先退役。
   - 20 台各 15,300 个普通候选，每台 957 个代表。检查常规报文无桶号、
     无二次补报。核对代表载荷和实际线上字节数，分别报告排序、归并和快照内存。
   - 在 8%、10%、12% 和实际缺口下，回放均匀、偏斜、同秒集中及全部同秒数据。
     对照相同复合键的精确排序，静态误差不超过 160 桶。记录偏差的 P95 与最大值。
   - 注入空报告、乱序、版本淘汰、重复策略、换代和上一任期消息，
     确认不会错用排名或重复退役。报告后变热或刚被自保回收的桶须跳过。
2. **一步失效与双路并行回收（G4、G5）。** 在统一策略执行期间并发读与重写同名 key。
   验证旧槽位清理不误删新记录，Slab 归还后 RSS 回落，排空后满 30 秒才允许删盘。
3. **单机内存两档自保**。暂停全局选桶 60 秒，注入 1.3 倍偏斜的写入流量。
   验证 85% 时自主回收，95% 时只拒绝新 Start。检查现有终态、读取和成员列表。
4. **单机崩溃与全群冷重启（G6）**：强杀 1 台 Server（含 1.53 万桶）及全群 20 台同时重启换新 UUID，验证第一层 30 秒巡检不触发 5% 熔断，在确认失租满 30 秒后限速清空全部离线 `epoch_*` 目录并 `rmdir`，新代际零误删；同时注入 etcd 查询失败/空集合与慢启动建桶（> 40 秒），验证 100% 保护在线目录。
5. **切主不继承计时（G1、G6）**：在某离线目录观测满 20 秒时强杀 GC Leader，验证新主当选后 5 秒收齐摘要，且对该离线目录**重新计满 30 秒**后才开始删除。
6. **删盘故障与在线全量对账熔断（G7）**：注入挂载异常与 `EIO` 验证留在本机 `CLEANING` 退避队列重试；验证第二层对账 100% 跳过在线 `PRECREATED` 预建池；篡改 `.mooncake_dfs_root_identity` 或构造超 5% 在线差异，验证立即中止/熔断只告警不删。
