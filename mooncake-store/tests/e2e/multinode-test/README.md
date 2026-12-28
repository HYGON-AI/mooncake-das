# mooncake-store-multinode-test (toolkit)

Mooncake Store 多机测试 toolkit，纯 Python 包，版本跟随 mooncake-store（当前 `0.3.14`）。

## 组成

标准 Python 项目布局（项目目录 + 包目录，与仓库里 `mooncake-wheel/` → `mooncake/` 一致）：

```text
multinode-test/                       # 项目目录
├── pyproject.toml
├── build_toolkit.py                   # 构建入口：拷 skill + 从产品仓库拷 bench → 打 wheel
├── README.md
├── .gitignore
└── mooncake_store_multinode_test/     # Python 包（import 名）
    ├── __init__.py                    # __version__ = "0.3.14"
    ├── __main__.py                    # python3 -m mooncake_store_multinode_test
    ├── driver/mcs_ctl.py              编排入口（console script: mcs-ctl）
    ├── runtime/                       holder / metrics_sampler / env.py / env.sh
    └── data/                          cases / presets / conf 模板（纯数据，无 __init__.py）
```

`skill/` 和 `bench/` 不在源码树里保留副本：

- `skill/` 的唯一事实来源是仓库的 `.claude/skills/mooncake-store-multinode-test/`；
- `bench/store_kv_bench.py` 的唯一事实来源是产品仓库的 `mooncake-store/benchmarks/store_kv_bench.py`
  （在原有负载引擎上扩展，不再在包目录里维护一份源码副本）。

`build_toolkit.py` 在构建时把两者临时拷进 `mooncake_store_multinode_test/` 并打进 wheel；
其中 `bench/` 在 wheel 构建结束后立即从源码树清理（`skill/`、`bench/` 均已 gitignore）。

## 用例与文档

套件当前包含 40 条 `.case`（function / stress / reliability 三个方向），完整说明见：

- `mooncake_store_multinode_test/data/cases/README.md`：用例清单、domain tags、shared keyspace、
  `[fault.N]` / `at_sync` 同步触发故障、bench scenario 说明；
- `mooncake_store_multinode_test/data/cases/CHECKS.md`：每个 check 的参数、判断逻辑与示例。

holder/client 进程级故障用例：`RT004` 使用 `write_perf`（`--write-wrap` + `--post-audit`）
在持续写入中途按时间注入 holder-b SIGKILL 并做 replica 巡检；`RT005` / `RT006` / `RT007` /
`RT008` 使用 `[fault.N] at_sync = written` 配合 `write_verify_after_fault`；`RT009`
使用 `put_crash_after_rdma`（`at_sync = during_rdma`，设置
`put_crash_phase = mid_rdma` 在 RDMA 传输进行中 SIGKILL writer）。`RT010` 使用
`[fault.N] action = grace_close`：driver 只向 client-3 发送 SIGUSR1 并等待其优雅退出，bench
收到信号后在安全点停止 lanes、显式调用 `store.close()` 卸载 8GiB 自段并写出 normal summary，
其它 client 与 holder 不受影响；`mixed_rw` 共享 keyspace 为每个 client 分配互不重叠的 id
区间，并由 `post_audit` 在全量范围巡检 PROCESSING/无效副本残留。

网络分区与恢复：

- `RT011_holder_control_plane_partition`：仅 holder-b（node3，无 client）做 40s
  `network_partition`；`write_verify_after_fault` 在 `written` 触发故障，fault worker 恢复
  qdisc 后才放行 barrier；校验 `capacity_drop`（holder-b 64GiB）、`capacity_recovered`
  （128GiB/60s）、`post_fault_read`、`replica_audit`（仅 holder-a 1 COMPLETE）、
  `key_count_final = 64`、`fault_survived`、`master_alive`。
- `RT012_client_control_plane_partition`：仅 client-3（node3，自挂 8GiB，`segment_clients =
  client-3`）做 40s `network_partition`；共享 `mixed_rw` + `post_audit`，并用
  `put_start_discard_timeout_sec = 10` / `put_start_release_timeout_sec = 15` 让分区期间
  残留的 PROCESSING 副本及时被 reaper 清理，使 master offboarding 能完成、client-3 恢复后
  可重挂自段；校验 error_budget、`capacity_drop`（仅 client-3 的 8GiB，基线 136GiB ->
  128GiB）、`capacity_recovered`（136GiB/60s，无重复容量）、`max_latency`、`replica_audit`
  （无 PROCESSING/stale，<=3 端点，`match_key_count`）、`fault_survived`、`master_alive`。
- `RT013_lease_network_partition`：新增 scenario `lease_network_partition`、sync 点
  `key_written/lease_acquired/lease_removed` 与 check `lease_partition`；client-3 持读租约
  （`lease_ttl_ms = 45000`，为慢 SSH 下 tc 注入/barrier 放行留余量）后在 `lease_acquired`
  触发 `network_partition`（55s，`barrier_wait = inject` 在 tc 安装完成后立即放行
  barrier）；TTL 内 client-1 非强制 remove 返回 `-706` 且 key 仍可读，TTL 过期后 remove
  成功、key 不存在（`key_count_final = 0`），恢复后 client-3 读取返回 `MISS/-704` 而非
  旧值；校验 `zero_error`、`lease_partition`、`fault_survived`、`master_alive`。

新增扩容/缩容（elasticity）用例：

- `RT015_scale_out_under_capacity_pressure`：两个 2GiB holder + `write_perf --write-wrap`
  （1 副本、3×25000×64KiB 有界 key 池）先把内存写到真实 eviction；25s 时 `scale_start
  holder-c`（2GiB）扩容到 6GiB。校验 `capacity_rise`、新 check `eviction_pressure_relief`
  （扩容前有 `master_evicted_key_count` 增长且 allocated/capacity 高位，扩容后晚段 eviction
  速率不超过前段 25%）、`replica_audit`、`post_verify`（write_perf 扩容后抽样读回逐字节校验）、
  `capacity_final`、`error_budget`、`max_latency`、`master_alive`。
- `RT016_scale_churn_repeated`：共享 `mixed_rw`（2 副本、99% 读、`verify = true` +
  `post_audit`，`duration_sec=330`）运行中对同一 holder-c（node2:17801）重复 3 轮
  start/stop（10/30/110/130/210/230s；stop 后留 80s 再下一轮 start）。
  `capacity_rise` / `capacity_drop` 已扩展为逐个校验目标上的每个事件，且 `scale_stop` 会等待
  进程退出和 master 容量回落后再返回；`capacity_final = 128GiB` 校验无重复段/容量泄漏，
  `replica_audit` 校验无 PROCESSING/stale 副本、COMPLETE 端点 <=2（无旧 holder-c）、
  `match_key_count`。新增 RDMA 资源回收验证：driver 为每个 client/holder 注入
  `MC_TE_METRIC=1 MC_TE_METRIC_HTTP_HOST=127.0.0.1 MC_TE_METRIC_HTTP_PORT=19100+idx`，每节点
  sampler 额外抓取各进程 TransferEngine `/metrics` 的 `mooncake_te_endpoints_active` /
  `mooncake_te_qps_active` / `mooncake_te_endpoints_waiting`（写入 `rec["te"][proc]`，收集为
  `<node>-metrics.jsonl` 并记录在 `node_metrics_local`）；`runtime/env.sh` 默认
  `MC_ENDPOINT_IDLE_TIMEOUT=${MC_ENDPOINT_IDLE_TIMEOUT:-15}` 开启 endpoint keepalive，新 check
  `qp_reclaim` 在每次 `scale_stop` 后 `settle_sec=65s` 的窗口内比较存活进程
  （client-1/2/3、holder-a/b）的峰值与抖动前基线（`max(baseline + tol_abs, baseline * (1 + tol_ratio))`，
  `tol_ratio=0.15`、`tol_abs=1`），3 轮都必须回到基线附近且不得单调增长。
- `RT017_scale_in_offload_client`：新增 scenario `offload_scale_in`（3 个 client 各自 8GiB
  内存段 + 本地 SSD offload 目录，master `--enable_offload=true --allocation_strategy=local_first`）。
  先写各自共享区间初始 key 并等全部产生 LOCAL_DISK replica，过 `offloaded` barrier 后持续
  mixed_rw 并 announce `running`，`[fault.1] at_sync = running, action = grace_close` 仅对
  client-3 发 SIGUSR1；client-3 安全点停止 lanes 并显式 `store.close()`。校验 `capacity_drop`
  （20s 内 8GiB 内存段卸载）、新 check `offload_scale_in`（关闭前确有 LOCAL_DISK/offload 文件；
  关闭后 master 无该端 LOCAL_DISK 元数据/副本、client-3 key 全部 MISS/-704 且探测不挂死、
  存活 client key 逐字节可读、`master_total_file_capacity_bytes` 按 1/3 下降（±15%）、
  `master_allocated_file_size_bytes` 在 within（RT017 取 45s，等待 master 约 30s 的 client
  liveness offboarding）内至少下降 victim offloaded bytes 的一半且轮末仍至少下降 25%；若无法暴露 LOCAL_DISK-only key 则记录边界而非伪造）、`error_budget`、
  `max_latency`、`master_alive`。`running` announce 改为所有 lane 至少完成一次真实读写后才上报，
  写池按 lane 连续切片；`master_key_count` 校验改为检查 stop 后窗口内存在等于 survivor
  own_present 的采样（避免 survivor 退出与采样竞态误报）。metrics sampler 同步新增采样
  `master_total_file_capacity_bytes` / `master_allocated_file_size_bytes`。

新增/调整 stress 用例：

- `ST005_byte_watermark_eviction`：新增 `byte_watermark_eviction` scenario 与按角色错误预算/
  `reader_activity` check。node1=master+专用 readers client-5/client-6（不挂段），
  node2=holder-a1/a2（各 32GiB）+ writers client-1/client-2，
  node3=holder-b1（32GiB）+ writers client-3/client-4；3 个 holder 共 96GiB。keyspace=shared，
  1MiB zcopy，四个 writer 合计尝试写入 200000 个 key（约 195GiB，远超 96GiB 容量）。六个
  client 在 `start` barrier 对齐后并发执行：writer 用非严格写，写满水位后的容量压力
  `-200 NO_AVAILABLE_HANDLE` 属预期；reader 用 `is_exist` + `get_into`（zcopy 注册 buffer）
  持续扫全区间，读到 key 逐字节校验，返回 `MISS/-704` 允许；任何
  `-901/-600/-601/-703/-801`（含 RPC 超时）立即失败。writer 全部退出后 driver 在 reader
  节点创建 `writers.done` stop file（`MCS_STOP_FILE`）让 reader 结束（超时上限
  `reader_timeout_sec=1200`）。校验 writer `eviction_rounds >= 3`、按角色 `error_budget`
  （`allow_writer=-200`、`allow_reader=MISS,-704`、公共 forbid）、`reader_activity`（探测
  次数/成功或 MISS/活跃时长/逐字节校验/p99）、`rss_limit`、`max_latency`、`master_alive`。
- `ST008_eviction_with_offload_tiering`：新增 scenario `eviction_with_offload_tiering`；
  node1=master+client-1，node2=client-2，node3=client-3，每个 client 自挂 64MiB 内存段 + 本地
  SSD offload 目录并各写 2048×64KiB（128MiB/client，合计 384MiB 写入 192MiB 内存），两轮：
  round-1 `put_end`（默认 PutEnd 即入 offload 队列）、round-2 `eviction`
  （`master_args=--offload_on_evict=true`）。bench 对瞬时容量压力 -200 做有限重试，并把每次
  尝试都记入 error_counts/error_budget；等待条件为「全部 key 有 offload 副本 + eviction 模式
  下 LOCAL_DISK-only 比例 >= `--eviction-min-disk-only-ratio`（0.1）+ 无 PROCESSING/other」
  （`--eviction-write-timeout-sec 180`）。`eviction_tiering` check 校验每端每 key 可读且
  memory/disk-only 副本统计守恒（`complete_counts`/`local_disk_counts`/`processing_counts`
  直方图与 replica 总数一致且不超过 `memory_replica_num`）、所有 key 与 LOCAL_DISK-only key
  逐字节可读、LOCAL_DISK 数量与比例阈值、offload 文件存在、master offload 计数器（enqueued/
  completed 覆盖、failed/rejected/cancelled=0）、`master_allocated_file_size_bytes` 峰值匹配
  期望 offloaded bytes（±tolerance=0.1）且不超过 `master_total_file_capacity_bytes`、
  `master_key_count == objects`，并断言两轮覆盖 `put_end` + `eviction` 两种模式；另配
  `error_budget`、`max_latency <= 10000ms`、`master_alive`。
- `ST004_object_count_ceiling`：原 ST004 与 ST007 合并为小 key 容量上限用例。node1 仅 master，
  node2/node3 各挂 3 个 64GiB holder（共 6 个、384GiB）并各起 3 个 client（共 6 个、各 32 lane），
  64B plain `fill` 每 client 写 85M key（合计 510M 次），一直写到对象数理论上限
  （6×64GiB / 1KiB = 402,653,184）后继续驱逐；校验 `key_count_ceiling`、`eviction_rounds`
  （至少 3 轮）、`rss_limit`、`max_latency <= 5000ms`（驱逐期挂死检测）与 `master_alive`。
  原 `ST007_key_scale_80m` 已删除（并入 ST004）。
- `ST010_session_liveness`：6 个 client（node2/node3 各 3 个）各自挂 8GiB 段，6 个 64GiB
  holder（node2/node3 各 3 个）服务集群；在缩短的 master 会话活性 TTL
  （`--client_active_ttl_sec=5 --client_suspicion_ttl_sec=5`）下跑 30s、每 client 32 lane 的
  `steady_rw`（plain、4KiB、50% 读）。新增 check `session_liveness`：校验 `master_client_liveness_*`
  的 suspected/offline 峰值与转换计数、recoveries、`master_remount_segment_requests_total` /
  failures 均为 0，活跃 liveness 记录峰值覆盖全部 client+holder，master.log 无
  suspected/offline/recovered 记录；并配合 `zero_error`、`max_latency`、`master_alive`。真正失联后的
  清理仍由 RT001/RT011/RT012 覆盖。

driver 同时支持参数 `segment_clients`（只让列出的 client 挂载 `global_segment_size`）、
`verify`（透传 bench `--verify`）、`write_objects`、`post_verify_keys`（`write_perf` 抽样读回
校验）与 `[fault.N] barrier_wait = restore|inject`（默认 `restore`，保持现有用例语义不变）。
`capacity_rise`/`capacity_drop` 多事件校验保持单事件详情结构向后兼容。

## 安装

每个节点容器里安装 wheel（需要 `python3` 和已安装的 `mooncake`）：

```bash
pip install mooncake_store_multinode_test-0.3.14-py3-none-any.whl
```

宿主机不安装包，把包目录拷出来即可：

```bash
mkdir -p ~/.local/share/mooncake/multinode_test
docker cp <容器>:<site-packages>/mooncake_store_multinode_test \
  ~/.local/share/mooncake/multinode_test/
export PYTHONPATH=~/.local/share/mooncake/multinode_test
```

宿主机最终结构：

```text
~/.local/share/mooncake/multinode_test/
└── mooncake_store_multinode_test/
```

## 使用

宿主机（或通过 ssh）用模块形式：

```bash
python3 -m mooncake_store_multinode_test conf ensure \
  --nodes 10.0.0.1,10.0.0.2,10.0.0.3 \
  --container mooncake_test_ctr
python3 -m mooncake_store_multinode_test check
python3 -m mooncake_store_multinode_test run --preset smoke --dry-run
python3 -m mooncake_store_multinode_test run --preset smoke --run-id smoke-001 --detach
python3 -m mooncake_store_multinode_test report smoke-001
```

容器内安装 wheel 后也可以用 `mcs-ctl <cmd>`。

默认路径与覆盖：

| 用途 | 默认 | 覆盖 |
|---|---|---|
| 节点清单 | `~/.config/mooncake/multinode_test/nodes.conf` | `--nodes-file` / `MCS_CONF_DIR` |
| 容器内运行目录 | `/tmp/mcs-multinode-test/<run_id>/...`（`[env] container_work_dir`，可单节点覆盖） | `nodes.conf` 的 `container_work_dir` |
| 宿主机结果目录 | `~/multinode_test/runs/<run_id>/`（`[env] driver_work_dir`） | `--out` > `MCS_OUT` > `driver_work_dir` > 默认 |

`nodes.conf` 不再有 `repo` 字段：toolkit 以 Python 包安装、所有业务路径为绝对路径，driver 生成的
`docker exec` 命令不带 `-w`，由容器默认 `WorkingDir` 决定（镜像未设置时为 `/`）。
`container_work_dir` 必须是容器内绝对路径；`driver_work_dir` 仅写在 `[env]`，支持 `~` 展开。
`conf ensure` 可用 `--container-work-dir` / `--driver-work-dir` 指定这两个默认值。

## 构建

```bash
python3 build_toolkit.py                    # 在产品仓库布局中自动定位 mooncake-store/benchmarks/store_kv_bench.py
python3 build_toolkit.py --bench-file /path/to/store_kv_bench.py   # 非产品仓库检出时手工指定
```

- `--skill-dir` / `--bench-file` 分别覆盖 skill 和 bench 源文件路径。
- `bench` 源文件来自产品仓库 `mooncake-store/benchmarks/store_kv_bench.py`，构建时临时放进包内随 wheel 打包，
  构建后自动清理源码树中的 `mooncake_store_multinode_test/bench/`。

产物：`dist/mooncake_store_multinode_test-0.3.14-py3-none-any.whl`
