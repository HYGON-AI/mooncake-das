# MoonIndex 服务端参数

[设计目录](../../README.md) · [服务端环境变量](server-environment.md) ·
[CLI 和管理接口](server-config.md) · [Client 参数](client-parameters.md)

本文的服务端指 MoonIndex 元数据服务 `moonindex_server`，也称 Index Master。
这里仅列 MoonIndex 使用的配置。普通 Mooncake Master 有独立的参数体系。

[参数清单](../../../src/server_parameters.inc)共 77 项。表中列出命令行名称。
配置文件的键、列表中的 `name` 和修改命令中的 `--name` 均去掉开头的 `--`。
例如启动选项 `--offline_delete_concurrency=8` 对应 `--name=offline_delete_concurrency`。
27 项可在线修改，其他 50 项修改启动配置后重启生效。
`""` 表示空字符串，`null` 表示未设置。

默认先应用显式命令行，再加载 `--config_file` 指向的 JSON。
共享 HTTP 的 `metrics_host` 和 `metrics_port` 与 Master 一致，显式命令行优先于文件。
`--config_file` 本身只能从命令行指定。启动必填项包括具体监听 IP、
集群标识、共享目录、etcd 地址和有效桶容量。完整校验见
[配置解析](../../../src/server_settings.cpp)与[跨项校验](../../../src/config.cpp)。

## 1. 实例、服务发现与挂载

| 参数 | 类型 | 默认值 | 单位 | 可动态修改 | 说明 |
| --- | --- | --- | --- | --- | --- |
| `--listen_address` | string | `0.0.0.0` | — | 否 | 对外注册的 RPC 监听 IP，正式启动须指定具体地址 |
| `--listen_port` | int32 | `50051` | 端口 | 否 | 业务 RPC 端口，0 表示由系统分配 |
| `--cluster_id` | string | `""` | — | 否 | 集群标识，与 Client 和共享根目录标记一致 |
| `--etcd_endpoints` | string | `""` | — | 否 | etcd 端点列表，逗号分隔，列表中脱敏 |
| `--dfs_root` | string | `""` | — | 否 | Server 侧共享桶文件根目录，列表中脱敏 |
| `--startup_timeout_ms` | uint32 | `60000` | ms | 否 | 挂载、注册、建桶及就绪的总启动预算 |
| `--terminal_grace_ms` | uint32 | `30000` | ms | 否 | Start 排空后的终态接收窗口上限，受剩余退出预算限制 |
| `--registration_timeout_ms` | uint32 | `1500` | ms | 否 | Server 注册租约操作和注册归属事务的单次超时上限 |
| `--mount_check_interval_ms` | uint32 | `1000` | ms | 否 | 后台检查共享挂载的周期 |
| `--mount_max_age_ms` | uint32 | `3000` | ms | 否 | 挂载健康结果从探测开始算起的有效时长 |

## 2. 桶布局、预建与索引

| 参数 | 类型 | 默认值 | 单位 | 可动态修改 | 说明 |
| --- | --- | --- | --- | --- | --- |
| `--bucket_capacity` | uint64 | `0` | 字节 | 否 | 单桶容量。必须显式设置并与 Client 一致 |
| `--alignment` | uint64 | `4096` | 字节 | 否 | 单个对象起点和长度的对齐粒度。[DFE 批首对齐](server-environment.md)单独生效 |
| `--write_lanes` | uint32 | `8` | 个 | 否 | 每台 Server 的写入通道数，每条通道持有一个活跃桶 |
| `--ready_buckets_per_lane` | uint32 | `2` | 个 | 否 | 每条通道对应的预建桶数，按通道总数计算共享池目标 |
| `--bucket_create_concurrency` | uint32 | `2` | 个 | 否 | 预建桶工作线程数 |
| `--bucket_create_retry_min_ms` | uint32 | `1000` | ms | 是 | 建桶失败后的初始重试间隔 |
| `--bucket_create_retry_max_ms` | uint32 | `30000` | ms | 是 | 建桶失败后指数退避的上限 |
| `--bucket_rollover_wait_ms` | uint32 | `200` | ms | 是 | 切桶时等待预建桶的时长上限，仍受请求剩余预算限制 |
| `--object_index_shards` | uint32 | `16384` | 个 | 否 | 对象索引分片数 |
| `--object_index_initial_slots_per_shard` | uint32 | `0` | 个 | 否 | 每片预留槽数，0 表示按需扩容。非零值须为 16 至 2³⁰ 内的 2 的幂，总预留空间与固定开销之和须低于拒写水位 |
| `--bucket_table_shards` | uint32 | `64` | 个 | 否 | 本机桶表分片数 |
| `--slab_size` | uint32 | `2097152` | 字节 | 否 | 桶记录内存块大小，按系统页对齐且可容纳最大记录 |
| `--max_cached_slabs` | uint32 | `64` | 个 | 否 | 允许缓存的空闲桶记录内存块数，0 表示不缓存 |

## 3. RPC 线程与等待队列

| 参数 | 类型 | 默认值 | 单位 | 可动态修改 | 说明 |
| --- | --- | --- | --- | --- | --- |
| `--rpc_io_threads` | uint32 | `8` | 个 | 否 | 原生 RPC 网络线程数 |
| `--read_pool_threads` | uint32 | `32` | 个 | 否 | Get 和 Exist 的工作线程数 |
| `--read_pool_queue_size` | uint32 | `2048` | 个 | 否 | 读取队列可等待的子批数 |
| `--write_lane_queue_size` | uint32 | `2048` | 个 | 否 | 所有写入通道共享的 Start 等待队列容量 |
| `--write_end_pool_threads` | uint32 | `4` | 个 | 否 | 处理发布和撤销的工作线程数 |
| `--write_end_queue_size` | uint32 | `2048` | 个 | 否 | 发布和撤销共享的等待队列容量 |
| `--invalidate_queue_size` | uint32 | `512` | 个 | 否 | 待处理的缺桶反馈批次数 |
| `--control_queue_size` | uint32 | `256` | 个 | 否 | 等待处理的 GC 控制请求数 |

## 4. 租约与读写保护

| 参数 | 类型 | 默认值 | 单位 | 可动态修改 | 说明 |
| --- | --- | --- | --- | --- | --- |
| `--server_lease_ttl_ms` | uint32 | `15000` | ms | 否 | 注册和 GC 选主分别申请的租约时长 |
| `--keepalive_interval_ms` | uint32 | `5000` | ms | 否 | 租约续期和归属复核周期 |
| `--lease_safety_margin_ms` | uint32 | `3000` | ms | 否 | 在租约过期前停止服务所留的时间 |
| `--lease_watchdog_interval_ms` | uint32 | `100` | ms | 否 | 本机检查租约状态的间隔 |
| `--server_exit_timeout_ms` | uint32 | `2000` | ms | 否 | 失租后允许进程收尾的最长时间 |
| `--pending_ttl_ms` | uint32 | `30000` | ms | 否 | 未提交占位允许被新写覆盖的最小年龄 |
| `--read_protection_window_ms` | uint32 | `25000` | ms | 否 | 查询返回的读保护窗口 |
| `--submission_protection_ms` | uint32 | `33000` | ms | 否 | 桶封存后禁止常规淘汰的时长 |
| `--gc_retire_grace_period_ms` | uint32 | `30000` | ms | 否 | 本机桶退役排空后等待删盘的时长 |
| `--offline_epoch_grace_period_ms` | uint32 | `30000` | ms | 否 | 确认代际离线后再次复核并清理前的等待时长 |

## 5. 内存自保与低利用率

| 参数 | 类型 | 默认值 | 单位 | 可动态修改 | 说明 |
| --- | --- | --- | --- | --- | --- |
| `--memory_budget_bytes` | uint64 | `200000000000` | 字节 | 是 | 本机内存预算，按字节计算 |
| `--local_mem_base_overhead_bytes` | uint64 | `0` | 字节 | 是 | 计入逻辑内存的固定开销 |
| `--local_mem_low_watermark_pct` | uint32 | `75` | % | 是 | 内存回落到此比例时停止自保淘汰 |
| `--local_mem_evict_watermark_pct` | uint32 | `85` | % | 是 | 达到此比例时启动本机自保淘汰 |
| `--local_mem_hard_reject_watermark_pct` | uint32 | `95` | % | 是 | 达到此比例时拒绝新 Start，保留读取和终态处理 |
| `--local_mem_check_interval_ms` | uint32 | `1000` | ms | 是 | 本机内存检查周期，至少 100 ms |
| `--local_mem_self_evict_batch_size` | uint32 | `8` | 个 | 是 | 每轮本机自保最多退役的桶数 |
| `--low_utilization_threshold_pct` | uint32 | `5` | % | 是 | 低于该有效字节占比时本机主动回收，0 关闭该机制 |
| `--low_utilization_evict_batch_size` | uint32 | `4` | 个 | 是 | 每次低利用率扫描最多主动退役的桶数，必须大于 0 |
| `--low_utilization_check_interval_ms` | uint32 | `30000` | ms | 是 | 无内存压力时两次低利用率扫描的最短间隔，至少 1000 ms。内存自保期间可提前扫描 |

## 6. GC 上报、决策与下发

| 参数 | 类型 | 默认值 | 单位 | 可动态修改 | 说明 |
| --- | --- | --- | --- | --- | --- |
| `--summary_report_interval_ms` | uint32 | `5000` | ms | 是 | 各 Server 上报热度摘要的周期，须小于快照有效期 |
| `--eviction_check_interval_ms` | uint32 | `30000` | ms | 是 | Leader 执行全局淘汰决策和离线巡检的周期 |
| `--group_size` | uint32 | `16` | 个 | 否 | 每个热度样本代表的普通候选桶数，集群统一 |
| `--max_snapshot_age_ms` | uint32 | `15000` | ms | 否 | GC 快照从冻结开始计算的最长有效时间 |
| `--max_snapshot_versions` | uint32 | `8` | 个 | 否 | 本机保留的 GC 冻结快照版本数上限，超出时可提前移除尚未超龄的旧版本 |
| `--max_cluster_buckets` | uint64 | `null` | 个 | 是 | 集群最大桶数，未配置则关闭全局淘汰，显式设为 0 表示零桶目标 |
| `--gc_high_watermark_pct` | uint32 | `85` | % | 是 | 全局淘汰触发水位占最大桶数的比例，范围 1～100，桶数向下取整 |
| `--gc_eviction_ratio_pct` | uint32 | `10` | % | 是 | 每轮基础目标占最大桶数的比例，范围 1～100，桶数向上取整。超水位最多追加一份基础目标，再扣减待清理桶 |
| `--gc_push_threads` | uint32 | `4` | 个 | 否 | Leader 并发下发策略的线程数 |
| `--gc_push_queue_size` | uint32 | `32` | 个 | 否 | 策略发送等待队列容量 |
| `--gc_peer_timeout_ms` | uint32 | `2000` | ms | 是 | 节点间摘要或策略请求的总预算，包含建连，至少 2 ms |
| `--gc_lease_renew_timeout_ms` | uint32 | `2000` | ms | 否 | GC Leader 续租及随后归属复核的单次 RPC 超时，两次分别计时 |
| `--discovery_retry_ms` | uint32 | `1000` | ms | 是 | 未知属主触发成员刷新时的最短重试间隔 |

## 7. 属主回收、在线对账与离线清理

| 参数 | 类型 | 默认值 | 单位 | 可动态修改 | 说明 |
| --- | --- | --- | --- | --- | --- |
| `--worker_reclaim_concurrency` | uint32 | `4` | 个 | 否 | 属主处理退役桶文件的删盘线程数 |
| `--cleaning_retry_min_ms` | uint32 | `5000` | ms | 是 | 本地删盘失败后的初始重试间隔 |
| `--cleaning_retry_max_ms` | uint32 | `300000` | ms | 是 | 本地删盘重试的退避上限 |
| `--online_reconcile_interval_ms` | uint32 | `1800000` | ms | 是 | 本机在线目录对账周期 |
| `--online_reconcile_orphan_cooldown_ms` | uint32 | `1800000` | ms | 是 | 在线孤儿文件首次发现后等待跨轮复核的时长 |
| `--server_missing_bucket_cooldown_ms` | uint32 | `10000` | ms | 是 | 同一个缺桶反馈的复核冷却时间 |
| `--offline_delete_concurrency` | uint32 | `8` | 个 | 是 | Leader 同时执行离线删除的任务上限 |
| `--offline_deletes_per_second` | uint32 | `2048` | 次/秒 | 是 | 全部离线目录共享的每秒删除尝试次数，失败也计入 |

## 8. 监控与参数管理

| 参数 | 类型 | 默认值 | 单位 | 可动态修改 | 说明 |
| --- | --- | --- | --- | --- | --- |
| `--enable_metrics` | bool | `true` | — | 否 | 是否提供 Prometheus 指标并每 10 秒打印概览，关闭后保留健康检查和参数管理 |
| `--metrics_host` | string | `0.0.0.0` | — | 否 | 共享 HTTP 监听 IP，默认监听所有 IPv4 网卡 |
| `--metrics_port` | int32 | `9104` | 端口 | 否 | CLI、健康检查与指标共用端口，0 表示由系统分配 |
| `--metrics_threads` | uint32 | `2` | 个 | 否 | 共享 HTTP 工作线程数 |
| `--config_file` | string | `""` | — | 否 | 启动时读取的 JSON 文件路径，仅命令行指定，列表中脱敏，在线修改不回写 |

指标、健康检查与参数管理使用同一组 `metrics_host` 和 `metrics_port`。
如需仅限本机访问，可在启动时指定 `--metrics_host=127.0.0.1`。
参数修改接口没有鉴权，部署时须限制可访问该端口的来源。

## 9. 约束与检查

- 桶对齐至少 4096 字节且为 2 的幂。容量须为对齐值的正整数倍，最多 2³² 个对齐块。
  两项均须与 Client 一致。预建桶数加活跃桶数不得超过 2147483647。
- 分片数为 1～131072 之间的 2 的幂。配置的建桶和清理重试上限分别不得小于各自下限。
- GC 续租超时须为正，且
  `keepalive_interval_ms + 2 × gc_lease_renew_timeout_ms < server_lease_ttl_ms − lease_safety_margin_ms`。
  其他参数均取默认值时，允许范围为 1～3499 ms，3500 ms 恰好达到截止点，启动校验会拒绝。
  申请和撤销 GC 租约固定使用 2 秒，创建 Leader 键沿用公共接口的 5 秒超时。
  详见[选主和续租超时](eviction.md#选主和续租超时)。
- 看门狗检查周期加失租后的退出预算 `server_exit_timeout_ms` 须小于安全余量。
  计划下线使用另一套总预算 `terminal_grace_ms + server_lease_ttl_ms`，默认 45 秒。
  发布 DRAINING 和排空 Start 也消耗这段时间，详见[计划下线](routing.md)。
  封存保护期至少 33000 ms，且须覆盖占位 TTL 加安全余量。
- 内存水位满足 `0 < low < evict < hard <= 100`。离线删除并发范围 1～256，
  每秒尝试次数范围 1～1000000。列表的 `range` 给出单项范围，修改还要满足跨项约束。
- 内存检查和配置校验使用同一水位算法，按预算乘百分比向下取整到字节。
  索引预留空间等于分片数乘每片预留槽数，再乘每槽字节数（指针大小加 1）。
  预留空间与固定开销之和达到拒写水位时拒绝配置，达到自保水位时告警。
  校验覆盖启动、动态更新和恢复默认值。运行中的实际占用仍由内存自保线程检查。
- 摘要上报周期必须小于快照有效期。若上报周期加节点 RPC 超时达到快照有效期，
  可能因网络延迟复用或丢弃摘要，配置检查会提示风险。
  版本数与快照年龄分别限制保留范围。缩短上报周期时要同时考虑 `max_snapshot_versions`，
  通过校验不保证每份快照都能保留到年龄上限。
  开启全局淘汰时，决策周期短于退役删盘等待期也会提示风险。提示不改变淘汰策略。
- `--check` 将风险提示输出到标准错误。正常运行时提示写入日志，
  参数查询和修改的 JSON 结果中也会包含 `warnings` 数组。
- `--check` 仅检查配置并退出，允许省略部署必填项。旧的 `--max_read_batch_keys`
  仅为兼容保留，已忽略。二者均不会成为运行参数。
