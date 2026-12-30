# MoonIndex 单副本回放与 RPC 统计

用于 M08 单机首测和 M13 同条件复测。默认只检查计划。单机运行使用独立的
etcd、一个单 Lane Server 和默认两个客户端进程。使用共享 DFS、CPU 主机缓冲及
Store 真实读写路径，启用校验，关闭 DFE 和自动淘汰。未接入生产流量或真实引擎。

[M13 复测和集群回放](M13.md)说明三机默认 8 Lane、显式 2 Lane 对照、
新旧写队列指标与比较条件。单机 A/B 仍固定 1 Lane。

## 编译和离线检查

Linux 下使用启用 WITH_STORE、WITH_MOONINDEX、STORE_USE_ETCD、
BUILD_UNIT_TESTS 或 BUILD_BENCHMARK 的构建目录。Python 3.10 及以上。
基准测试 Client 启动时向标准错误打印一次[分配器状态](../../docs/source/design/server-environment.md#jemalloc-构建与启动检查)。
对比延迟和内存占用时，应同时记录 `STORE_USE_JEMALLOC` 和衰减设置。
内嵌 Client 使用宿主进程的分配器，可能与基准测试进程不同。
在仓库根执行，以下示例只生成少量输入和检查预算。

```sh
BUILD=/path/to/build
B=mooncake-store-moonindex/client/benchmarks
cmake --build "$BUILD" --target moonindex_server moonindex_benchmark_client
python3 "$B/workload.py" generate plan --scenario mixed --seed 1 \
  --batch-size 32 --value-bytes 131072 --prepare-batches 2 \
  --warmup-batches 2 --batches 16 --clients 2 --workers 1 \
  --interval-us 1000 --read-pct 70 --exist-pct 50 --window 128
python3 "$B/workload.py" check plan
python3 "$B/run_benchmark.py" plan
```

- 每个计划目录保存 `manifest.json` 和 `requests.jsonl`。批数是全局总数。
  按阶段记录相对发起时间、进程、线程、操作、完整 key、窗口三元组与命中预期。
  所有进程共用三个阶段屏障。每线程保持顺序，前一批未完成时顺延，报告记录偏差。
- `read` 读预填充数据，`write` 写新 key，`mixed` 按配置比例混合。
  `--exist-pct` 是读请求中 Exist 的比例，`--miss-pct` 为每个读 key 的未命中概率。
  `--window 0` 关闭路由提示。数值为抽样概率，实际请求以文件为准。
- `revoke` 单独为新 key 申请位置再按原进程撤销。正常写入故障的撤销另计。
- `start_full` 与 `read_full` 将进程 0 分别用于持续写或持续读，
  其他进程走相反方向。命令行生成器默认使用 8 个线程和零间隔，
  对应压力侧队列默认容量 1。需以测量期间的真实队满拒绝确认是否饱和。
- 对照运行请直接复用原计划。写入预算同时包括预填充、预热、测量和合法撤销，
  按 4 KiB 对齐。设置 `--max-write-bytes` 时生成和执行两端都要满足限额。
  `--max-dfs-bytes` 额外检查两个预建桶及每桶末尾无法使用的空间。
  默认写入预算 1 GiB，逻辑总容量上限 16 GiB，每桶 4 GiB。
  较长计划应同时考虑单机可用内存、独立进程数、统一缓冲和运行时长。
  原始请求及阶段样本在内存中保存。模拟输入不代表任何性能结果。

## 执行与对照

以下命令会启动进程并在 DFS 上写入。仅在安排实测时使用。指定独立、已存在的
空测试父目录。每轮新建临时根、独占集群和输出目录，结束后只清理该轮临时数据。
使用支持直接 I/O 的真实挂载。二进制须来自同一个兼容构建。

```sh
export MOONINDEX_TEST_DFS_PARENT=/path/to/empty/test-parent
python3 "$B/run_benchmark.py" plan --execute --output run-A \
  --etcd "$(command -v etcd)" \
  --server "$BUILD/mooncake-store-moonindex/src/moonindex_server" \
  --client "$BUILD/$B/moonindex_benchmark_client"
python3 "$B/benchmark_report.py" run-A --json result-A.json
# 用同一计划和另一版本独立生成 run-B 后再比较
python3 "$B/benchmark_report.py" run-B --baseline run-A --json diff.json
```

可指定 `--client-version` 和 `--server-version`。运行记录另含二进制摘要、
服务配置、主机信息和相关环境。未手动填写版本时使用对应文件的 SHA256。
`--timeout-ms` 是 RPC 预算，`--run-timeout-s` 是所有进程共享的总预算。
保留足够时间给预热后的空档、按计划发起、最后一批完成和结果落盘。
失败或缺样本的运行需核对 `run.json`、进程日志和未完成批次。

## 统计边界

- `client-N.jsonl` 保存阶段、逻辑批、每个网络方法的尝试及文件观察器摘要。
  全局分位数按该阶段所有进程样本排序，取向上取整名次。毫秒均值包括已尝试的
  失败、断连与超时。本地不发包和限流单列。单次尝试不等于 Server 一定收到请求。
- 正常期 Get 和 Exist 均值上限各 20 ms，Start、EndV2 各 100 ms。
  独立撤销场景的 RevokeV2 上限为 100 ms。无有效样本、成功项覆盖不全、
  非测量阶段以及挤压场景不判均值达标。缺桶反馈单列。尾延迟暂无验收阈值。
- 前台接收按 Store 返回统计，后台成功以确认 End 为准。批次总耗时包含驱动的
  数据构造、校验和等待。每线程等待当前批完成再执行下一批。读回核对内容及 CRC。
  文件观察器记录适配器请求字节与调用次数，物理 IOPS 须另做系统调用跟踪。
- Server 只提供 Prometheus HTTP 接口。编排端按 `--metrics-interval-ms`（默认 1000）
  抓取 `/metrics`，将测试样本保存在报告目录的 `server.jsonl` 供离线分析。
  Server 不创建或追加指标文件。
  队列深度为采样值，计数和分布为累计值。报告取差分并给出覆盖时间，
  服务端直方图只提供分位上界。Dispatcher 耗时不含网络、外层解码和回包。
- 只有确认队满的时间段才统计对侧成功回复与在途 End。采样间隔过粗时只能判断
  同区间存在进展，不能推断请求的精确先后。纯读与写挤压可单独对照查询 P99。
  一般版本对照要求相同输入及摘要，环境变化单列，差值方向为当前减基线。
- 回归中的离线调度测试使用合成引擎，驱动功能用例仅发少量串行请求。
  低优先级缺桶复核、清表干扰、多机及规模结论需要后续生产接入与实测。
