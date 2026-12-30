# MoonIndex Client 启动模式、路由与读写语义

[文档目录](../../README.md) · [路由](routing.md) ·
[读路径](read-path.md) · [写路径](write-path.md)

## 1. 如何选择模式

`MooncakeDistributedStore.setup()` 根据解析后的 MoonIndex 配置和
Master 地址选择模式。下表适用于普通单键和批量接口。

| 模式 | MoonIndex | Master 地址 | 默认读和查存在 | 默认写 |
| --- | --- | --- | --- | --- |
| 原始 Store | 无 | 原有规则 | 原有策略 | 原有策略 |
| 纯 L4 | 完整 | 空 | 只查 MoonIndex | 只写 L4 |
| L3 + L4 | 完整 | 非空 | L3 明确未命中才查 L4 | 并行双写 |

原始模式保留 Master 管理的 DFS。启用 MoonIndex 时须使用默认租户，
显式开启内嵌 Master 会报错。内嵌 Master 的环境开关只作用于原始模式。

- 纯 L4 跳过 Master 连接、配置拉取、L3 段挂载、心跳和任务轮询。
  仍需 TransferEngine、统一 Buffer 和 DFS 写线程，可使用预取。
  启动要求专用后端已初始化、共享根标识匹配且存在 READY 成员。
- 混合模式配置了 Master，连接失败即启动失败。共享根和后端仍须有效。
  暂无 READY 成员时可以使用 L3，访问 L4 的请求可能失败。
- `health_check()` 返回 0 表示健康，1 表示未初始化或已关闭，2 表示
  依赖不可用。纯 L4 检查本地 READY 快照和后端，混合模式还检查
  Master 心跳。该检查不能证明每台 Server 都能连通。

同一 Python 实例在初始化完成后才提供读写。初始化期间再次调用
`setup()`、`setup_dummy()` 或 `close()` 返回 `INVALID_PARAMS`。
需要更换配置时，先等启动调用结束，再关闭并重新初始化。

## 2. 配置来源与约束

Python 扩展的部署入口需要 `WITH_MOONINDEX=ON` 和
`STORE_USE_ETCD=ON`。参数式 `setup(..., moonindex=mi)` 和字典式
`setup({"moonindex": mi, ...})` 使用同一套[启动解析][config]。
字段按**显式配置、环境变量、默认值**的顺序取值。

完整字段、默认值和单位见[Client 参数](client-parameters.md)。
部署时使用的变量、缺省行为和继承规则见[Client 环境变量](client-environment.md)。

显式提供配置块（含空字典）、字典中的 `moonindex.*` 字段或任一个
必填环境变量，都会触发完整校验。缺项时启动失败。仅设置可选环境变量
或文件句柄缓存参数不会启用 MoonIndex。不要重复定义嵌套和点分字段。

- `master_server_addr` 缺省时读取 `MOONCAKE_MASTER`。仍缺省时，
  原始模式默认 `127.0.0.1:50051`，启用 MoonIndex 后默认空。
  显式 `""` 覆盖环境值。字典还接受 `master_server_address` 别名，
  同时给出两者时值须相同。
- `metadata_server` 用于 TransferEngine，缺省时读取
  `MOONCAKE_TE_META_DATA_SERVER`。启用 MoonIndex 且由 Client
  创建引擎时默认 `P2PHANDSHAKE`。共享引擎已有元数据连接。
  若同时传入 `engine` 和显式 `client_options`，
  须将 `client_options.transfer_engine` 设为 `None`。
- `etcd_endpoints` 是发现地址，多个地址用逗号分隔。同一进程的
  Store etcd 连接不能随意切换端点。`cluster` 与 Server 的
  `cluster_id` 一致。`fsdir` 是客户端共享挂载的绝对路径，
  根目录须有匹配集群的普通文件 `.mooncake_dfs_root_identity`。
- 使用 POSIX 桶和直接写。
  桶容量和对齐值均以字节为单位，须与 Server 一致。对齐值至少 4096
  且为二次幂，容量为对齐值的正整数倍，最多 2³² 个对齐块。

### DFS 读探针与超时恢复

纯 MoonIndex 部署先启动支持[读探针初始化](implementation.md#共享读探针的初始化与恢复)
的 Server，待注册 READY 后再启动引擎。SGLang 和 CakeBox 无需补建文件。
保留原生 [ProbeRead](../../../../mooncake-store/src/l4/distributed_storage_backend_l4.cpp)
和引擎的健康检查。读超时后，Client 通过直接 I/O 读回并校验两份 1 MiB 的探针，
全部成功才清除读超时状态。Server 的 `/health` 不能替代这一步。

### 复用 Store 的直接读和 RPC 配置

新调用通常省略以下两个兼容字段。引擎只转发用户指定的值，避免用默认值
遮住已有配置。旧调用显式给出的 `False` 同样生效。

| 用途 | 取值顺序，从高到低 |
| --- | --- |
| 桶文件直接读 | `moonindex.direct_read_enabled` → 显式 `DfsOptions.direct_read_enabled` → `MOONCAKE_DFS_DIRECT_READ_ENABLED` → `True` |
| 元数据批次预算 | `moonindex.timeout_ms` → `MOONCAKE_MOONINDEX_TIMEOUT_MS` → Store 的正值 `MC_RPC_TIMEOUT_MS` → 3000 毫秒 |

显式传入 `DfsOptions()` 使用对象的值。要继承环境后再修改单项，使用
`DfsOptions.from_environment()`。关闭直接读后桶文件走普通缓冲读，
统一 Buffer、预取和直接写保持原有行为。根目录、桶容量、对齐值仍用
MoonIndex 的部署配置，避免错误地连接到 Master 管理的 DFS。

一次 Start、Get 或 Exist 拆给不同目标后共用本批截止时间。
底层单次请求还受连接池超时约束，取正的单次上限与剩余预算中的较小值。
`MC_RPC_CONNECT_TIMEOUT_MS` 仍管建连。DFS 数据读写、等 Buffer 和
etcd 轮询单独计时。未设置或解析为非正值的通用请求超时不提供批次预算。

### 实例配置与路由共享

四项句柄设置、两个间隔和专用 `timeout_ms` 均要求 1～4294967295 的整数。
选中的配置非法时初始化失败，不回退到下一优先级。显式字段覆盖对应环境
变量，其他项仍可以继承环境。[配置解析][setup]在打开后端前保存取值。

- 每个 Client 按需缓存读写句柄，读写分开淘汰。直接读和缓冲读共用读额度。
  空闲时长按最后一次取用计算，定时清理不会关闭在途 I/O 引用的句柄。
- 首次同步获取 etcd 成员，随后按配置周期全量轮询。网络失败不改变成员表。
  恢复间隔到达后，每个故障目标只放行一个新请求探测，成功后恢复。
  不重放失败请求。EndV2、RevokeV2 仍向原进程尝试一次。
  连接池关闭自动重连和后台探活。`retry_interval_ms` 也用于慢写冷却，
  冷却后由新写按需触发一次同代 Ping，见[写入准入](routing.md)。
- 集群、etcd 地址串、轮询周期和恢复间隔均相同才共享 Router。
  不同路由域、文件缓存容量或 RPC 预算可以共用 Router，各实例独立生效。
  [路由设计](routing.md)中每 30 秒轮询和每秒按需尝试一次是默认行为。
  调小轮询间隔或在同进程使用多组间隔时，需相应增加 etcd 查询量估算。
- [回放工具](../../../client/tools/dfs_client.h)为采集 RPC 结果独立创建 Router，
  复用解析后的缓存、轮询和恢复参数。本机与远端回放使用同一份环境变量清单。

### 已有的 ClientOptions 入口

也可通过 `ClientOptions.enable_moonindex()` 提供完整配置，传给
`setup(..., client_options=options)`。这套配置优先于集群环境变量，
不能再传 `moonindex` 配置块。`DistributedStorageConfig()` 的桶容量
默认是 256 MiB，走这条路径应显式设置桶容量、对齐值、`posix`、
`DfsAllocatorType.BUCKET` 和 `direct_write_enabled=True`。
这条入口以 `storage.direct_read_enabled` 为准。原有位置参数顺序不变，
省略 `timeout_ms` 时按上面的 RPC 规则继承，六个调优项按关键字传入。
在 `enable_moonindex()` 时保存配置，后续每次 `setup()` 各建一个后端。

## 3. Python 最小读写示例

下例使用纯 L4 和 TCP。替换本机地址、集群、etcd 地址和共享挂载，
并确认 Server 使用相同桶布局。进程需能分配 Store 的统一 Buffer。
如需混合模式，填写可达的 Master 地址，按部署分配 L3 段。

```python
import ctypes
import time
from contextlib import ExitStack
from uuid import uuid4

from mooncake.store import ExistOptions, MooncakeDistributedStore as Store

cfg = dict(
    local_hostname="10.0.0.11",
    metadata_server="P2PHANDSHAKE",
    protocol="tcp",
    rdma_devices="",
    master_server_addr="",
    global_segment_size=0,
    local_buffer_size=16 << 20,
    moonindex=dict(
        cluster="demo",
        etcd_endpoints="10.0.0.20:2379",
        fsdir="/mnt/shared/moonindex",
        bucket_capacity=4 << 30,
        alignment=4096,
    ),
)

if not getattr(Store, "supports_route_keys", lambda: False)():
    raise RuntimeError("请安装支持 route_keys 的 Store 扩展")

store = Store()
with ExitStack() as cleanup:
    cleanup.callback(store.close)
    rc = store.setup(cfg)  # 也可改为 store.setup(**cfg)
    if rc or not store.moonindex_enabled() or store.health_check():
        raise RuntimeError(f"初始化或健康检查失败，setup 返回 {rc}")

    head = uuid4().hex
    keys = [head + "_k", head + "_v"]
    routes = [head, head]
    src = ctypes.create_string_buffer(b"abcxyz", 6)
    dst = ctypes.create_string_buffer(6)
    for buf in (src, dst):
        ptr = ctypes.addressof(buf)
        if store.register_buffer(ptr, 6):
            raise RuntimeError("注册 Buffer 失败")
        cleanup.callback(store.unregister_buffer, ptr)

    p, q = map(ctypes.addressof, (src, dst))
    codes = store.batch_put_from(
        keys, [p, p + 3], [3, 3], route_keys=routes
    )
    if codes != [0, 0]:
        raise RuntimeError(codes)

    disk = ExistOptions(prefetch_to_memory=False, read_policy=2)
    deadline = time.monotonic() + 8
    while True:
        states = store.batch_is_exist(keys, disk, route_keys=routes)
        if len(states) != 2 or any(x not in (0, 1) for x in states):
            raise RuntimeError(states)
        if states == [1, 1]:
            break
        if time.monotonic() >= deadline:
            raise TimeoutError("未观察到 L4 发布")
        time.sleep(0.02)

    sizes = store.batch_get_into(
        keys, [q, q + 3], [3, 3], route_keys=routes
    )
    if sizes != [3, 3] or dst.raw != src.raw:
        raise RuntimeError("读回校验失败")
```

示例的 8 秒是联调回查上限。普通写入无需在前台等待发布。
`supports_route_keys()` 检查扩展能力，`moonindex_enabled()` 检查
当前实例。旧版的 `supports_moonindex_routing()` 只能证明支持旧路由。
首次业务请求前检查能力，避免写入后因参数不兼容而重发。

## 4. 逐对象路由和 Session

以下九个[Python 入口][python]都接受仅限关键字的 `route_keys=None`，
保留原有位置参数和返回值。表中最后一列标明是否同时支持旧参数。

| 入口 | 每项返回 | `route_hints` |
| --- | --- | --- |
| `batch_is_exist` | 1 命中，0 未命中，负值出错 | 支持 |
| `batch_put_from` | 状态码 | 无 |
| `batch_get_into` | 字节数或错误码 | 无 |
| `batch_put_from_multi_buffers` | 状态码 | 支持 |
| `batch_put_from_multi_buffers_with_policy` | 状态码 | 支持 |
| `batch_get_into_multi_buffers` | 字节数或错误码 | 支持 |
| `batch_get_session_start` | 状态码 | 支持 |
| `batch_get_session_start_with_sources` | 状态码和来源 | 支持 |
| `batch_get_session_start_with_policy` | 状态码和来源 | 支持 |

`route_keys` 必须是和物理 `keys` 等长、同序的列表。每项传原始窗口
首字符串，或用 `None` 让该项按完整物理 key 选址。省略两种路由参数或都传
`None` 时整批按完整 key 选址。传入列表即要求实例启用
MoonIndex，即使列表每一项都是 `None`。

窗口首可以不在本批内。例如 `K3_k、K3_v、K4_k、K4_v、K5_k、K5_v`
对应 `["K1", "K1", "K1", "K1", "K5", "K5"]`。若只保留下标
`[1, 3, 4]`，应同步筛选 key、指针、长度和路由，保留
`["K1", "K1", "K5"]`。拆批时也要保留原窗口首，读写使用相同的
`namespace` 和路由。Client 不根据页数推测窗口。

旧 `route_hints` 使用有序、不重叠的 `(head, start, end)` 半开区间。
两种路由不能同时传非 `None` 值。长度、类型、空串、重复物理 key
对应的有效路由冲突均在发包前拒绝。Client 在同一批成员快照上复用
相邻相同路由的选址结果，单节点直接使用，按目标合批后原序回填。
Server 仍收到完整物理 key。

## 5. 读写结果怎么判断

**读策略**为 0（默认）、1（仅内存）、2（仅 DFS）。纯 L4 拒绝仅内存
请求。混合模式默认先查 L3，只有 Get 的 `OBJECT_NOT_FOUND` 或 Exist
的成功未命中才进入 L4。超时和 RPC 失败保留原错误，不触发补查。

两个带来源的 Session Start 返回 `(codes, sources)` 两个列表。
Start 保存路由，Refresh 复用已保存的窗口首，仍需调用方再次指定读策略。
预取、范围读取和 End 使用已有 Session。只关闭 Start 成功的项。

**写策略**以 `(replica_num, dfs_replica_num)` 表示。混合模式普通
Put 的默认 `(1, 0)` 会并发写两层，`(0, 1)` 保留仅 DFS 语义。
显式 `batch_put_from_multi_buffers_with_policy` 可选择 `(1, 0)`、
`(0, 1)` 或 `(1, 1)`。纯 L4 的显式策略只接受 `(0, 1)`。
显式内存副本策略沿用 Store 对本地 memcpy 的限制。

[混合写实现][adapter]等待两侧前台收齐才按下标合并。任一侧成功即返回
0，两侧皆失败则返回错误，并按批记录两侧错误组合和数量。一侧异常
或回包长度错误只影响该侧。没有 L4 写入条件时仍保留 L3 结果。

第一次双写时，Client 为 L3 前台创建独立的四线程池，每次按整个批次
提交。L4 在调用线程暂存。两侧各自准备操作描述，使用同一份源数据。
混合写的 L3 传输超时时仍记为失败。若已经提交的传输仍可能读取源数据，
Client 等相关任务结束后才返回，避免源 Buffer 复用时仍被读取。
若传输引擎始终无法确认终态，Put 和等待它的关闭操作可能长时间阻塞。
原 Store 的等待接口不变。

L4 前台成功表示已分配、复制到统一 Buffer 并入队，返回后可以复用
源 Buffer。后台写盘成功后以 `BatchPutEndV2` 发布，失败时尝试
`BatchPutRevokeV2`。终态定向到原分配进程。后台失败不会改变已返回
的前台结果。混合写成功也可能只有 L3 成功，验证 L4 要单独用策略 2。

若目标已暂停写入，L4 对该目标的新写直接失败。L3 仍独立完成，
两侧前台均结束后按 key 合并。单独使用 MoonIndex 时，前台拒绝直接返回给调用者。
后台终态和缺桶反馈复用已有 RPC I/O 线程，参见[异步收尾与慢节点隔离](write-path.md#46-异步收尾与慢节点隔离)。

写前如需去重，分别用读策略 1 和 2 查存在，只有两层都命中才可跳过。
默认 Exist 命中只能说明至少一层存在。查询错误应单独处理。

## 6. 观察指标和联调范围

### 6.1 指标如何到达推理引擎

内嵌 Client 默认启用指标。Python 调用 `store.get_client_metrics()` 即可读取
Prometheus 文本快照，未初始化、关闭或禁用时返回 `None`。
可选的 Client HTTP `/metrics` 使用同一份快照。单独读取 Python 快照无需监听端口。
独立 daemon 不通过这个 Python 接口采集。

配套 SGLang 开启 `--enable-metrics` 后，启用存储监控的内嵌 worker 在取得服务地址后，
约每 5 秒调用一次上述接口，并把快照发送给 SGLang。Prometheus 抓取推理引擎
业务端口的 `/metrics`。各 worker 由 `mooncake_client`、`mooncake_host`、
`mooncake_pid` 和 `mooncake_rank` 区分。单独抓 Client 和引擎两处会重复统计。
指标必须保留 `mooncake_` 前缀，避免整份快照被接收端拒绝。

启用 MoonIndex 时，纯 L4 和 L3/L4 混合 Client 都只校验
`set_service_endpoint` 参数。有效地址返回 0，不保存地址、不启动上报线程，
退出时也不向 Master 发送服务快照。混合模式的 L3 业务 RPC 与心跳照常运行。
没有启用 MoonIndex 的 Client 保留既有 Master 服务上报。
[快照入口](../../../../mooncake-store/src/real_client.cpp)、
[采集点](../../../../mooncake-store/include/client_metric.h)和
[服务上报](../../../../mooncake-store/src/l4/client_service_l4.cpp)分开维护。

### 6.2 如何看读写延迟、块大小和带宽

表中用 `read` 表示读，写时换成 `write`。大小单位为字节，延迟单位为微秒。

| 观测对象 | 指标 | 统计口径 |
| --- | --- | --- |
| DFS 读写批次 | `mooncake_dfs_read_latency_us`、`mooncake_dfs_read_batch_size_bytes` | 至少一个 key 在后端成功时记录一次。大小仅含后端成功项的有效数据，排除对齐填充。异步写不含前台暂存和终态 RPC |
| DFS 读写量与错误 | `mooncake_dfs_read_bytes_total`、`mooncake_dfs_read_ops_total`、`mooncake_dfs_read_errors_total` | 后端成功字节、成功 key 数及按错误分类的 key 数。读取完成后仍可能校验失败，异步写完成后仍可能因超期而撤销 |
| 适配器调用 | `mooncake_dfs_posix_read_latency_us`、`mooncake_dfs_posix_read_size_bytes` | 每次定位 I/O 调用采样一次。按 `path=direct/staged/buffered` 和 `result=success/failure` 分开 |
| 适配器请求量 | `mooncake_dfs_posix_read_bytes_total`、`mooncake_dfs_posix_read_ops_total` | 请求字节和调用次数。包括对齐填充、探针、合并后拆分、短传输续接等影响，无法推断存储介质实际传输量 |
| 预取与按需读 | `mooncake_l4_read_*`、`mooncake_l4_restore_*` | 沿用 Session 的预取、按需读和有效消费统计。不要与 DFS 字节数相加 |
| 写入等待 | `mooncake_dfs_moonindex_write_stage_latency_us` | `buffer_wait` 为暂存区分配等待，含失败尝试。`queue` 为入队到写线程领取。`completion` 为异步终态发起到所有目标收尾 |
| 写入暂存与过期 | `mooncake_dfs_write_staging_latency_us`、`mooncake_dfs_moonindex_write_deadline_expired_total` | 前者记录暂存耗时。后者按已经入队的批次计数，区分写线程发现已超时 `before_io` 和处理后判定超时 `after_dispatch`。End 超时单独看 RPC |
| 元数据 RPC | `mooncake_client_rpc_count`、`mooncake_client_rpc_latency` | 复用原 Client 指标。按 `rpc_name` 区分 `MoonIndex.BatchPutStart`、`MoonIndex.BatchPutEndV2`、`MoonIndex.BatchPutRevokeV2`、`MoonIndex.BatchGetReplicaList`、`MoonIndex.BatchExistKey` 和 `MoonIndex.BatchInvalidateDfsBuckets` |
| 元数据 RPC 异常 | `mooncake_dfs_moonindex_rpc_errors_total` | 按 `rpc_name` 和 `error` 区分超时、断连、响应格式错误、批级错误。未发出、读未命中和正常返回的逐 key 冲突不归入 RPC 故障 |
| 节点限流 | `mooncake_dfs_moonindex_throttled_total` | 以发起请求的 Client 为准，按 `rpc_name` 和 `reason` 统计在发包前被限流的目标子批 |
| 读句柄缓存 | `mooncake_dfs_moonindex_read_fd_cache_size` | 当前缓存的直接读和缓冲读句柄数，单位为个 |
| 写句柄缓存 | `mooncake_dfs_moonindex_write_fd_cache_size` | 当前缓存的写句柄数，单位为个 |

原 Store 与 MoonIndex 使用相同的[读取统计口径](../../../../mooncake-store/src/client_service.cpp)。
例如单个 1 MiB 对象读取完成、随后 CRC 校验失败，业务收到校验错误。
读取量仍增加 1 MiB，读取操作数增加 1，批次大小和延迟各保留一个样本，
校验错误另计一次。不能将读取操作数与错误数相加推算请求总数。

每个适配器安装一次[共享 I/O 回调](../../../../mooncake-store/include/storage/distributed/fs_adapter.h)。
每次调用只复制共享引用，超时后仍在执行的 I/O 可以在返回时安全记录样本。
安装和清除回调须避开在途 I/O。未安装时跳过计时。

同一目标的 Start 或 Get 回包混入不同进程代际，或批状态成功的 Get 回包
携带非法读取保护窗口时，Client 拒绝该目标的整个回包。
即使全部未命中也会校验窗口。每个此类异常回包只使
`mooncake_dfs_moonindex_rpc_errors_total{error="invalid_response"}` 增加一次。
不同目标可以属于不同代际，见[RPC 协议](rpc-protocol.md)第 2 节。

同一进程内多个 Client 可共用连接和网络恢复状态。限流计数归被拦截的请求，
每个被拦截的目标子批只记一次，不按 key 数放大，也不写入真实 RPC 耗时。
每个原因均使用固定标签，避免把地址、UUID、key 或桶号写入时间序列。

| `reason` | 触发条件 |
| --- | --- |
| `network_timeout`、`network_disconnected` | 上次调用超时或断连后，目标仍在冷却或已有其他请求在试探恢复 |
| `write_slow` | 该目标仍有超出慢写阈值的在途请求 |
| `write_recovery` | 慢写冷却中，或正在进行 Ping、单批试写恢复 |
| `owner_budget`、`client_budget`、`process_budget` | 写入前的收尾预留分别触及单目标、单 Client 或进程共享上限 |

首次超时或断连由 RPC 错误指标记录。没有可选节点、请求本地预算耗尽、
关停或参数校验失败不算节点限流。已分配后被跳过的写仍按 `skipped_slow` 统计。
两个句柄指标是瞬时值。打开中、已移出缓存但仍被在途 I/O 引用的句柄均不计入。
缓存满后替换旧句柄不改变数量，命中不会重复增加。独立读写上限与清理周期见
[Client 环境变量](client-environment.md)。

例如一个写批次只有 3 B 有效数据，按 4 KiB 写盘时，批次大小为 3 B，
适配器请求大小为 4096 B。DFE 可把相邻区间合并，同一批次也能产生多次调用。
不能把适配器调用次数当成 key 数。批次、调用两种粒度都可直接查大小分布，
带宽由累计字节的变化率计算，无需 Client 再开定时采样线程。

以下 PromQL 适用于推理引擎的 `/metrics`。多模型部署应按作业或实例限制范围。

```promql
# 每秒被限流的目标子批，按方法和原因拆分
sum by (rpc_name, reason) (
  rate(mooncake_dfs_moonindex_throttled_total[5m])
)

# DFS 后端读取带宽，MiB/s，含读取完成后 CRC 校验失败的对象
sum(rate(mooncake_dfs_read_bytes_total[5m])) / 1048576

# 每次成功写调用平均请求字节，按路径拆分
sum by (path) (rate(mooncake_dfs_posix_write_bytes_total{result="success"}[5m]))
/
sum by (path) (rate(mooncake_dfs_posix_write_ops_total{result="success"}[5m]))

# 成功读调用 P99 延迟，微秒
histogram_quantile(0.99, sum by (le, path) (
  rate(mooncake_dfs_posix_read_latency_us_bucket{result="success"}[5m])
))

# 写入批次有效载荷 P95，字节
histogram_quantile(0.95, sum by (le) (
  rate(mooncake_dfs_write_batch_size_bytes_bucket[5m])
))

# 每个 MoonIndex 方法的 RPC P99，微秒
histogram_quantile(0.99, sum by (le, rpc_name) (
  rate(mooncake_client_rpc_latency_bucket{rpc_name=~"MoonIndex[.].+"}[5m])
))
```

大小直方图以 4 KiB 起按 2 的幂分桶至 4 GiB，超出值进入 `+Inf`。
单次 I/O 记录按读写、路径、结果定位固定桶，每次只增加一个大小分桶，
导出时复用已有字节累计值。DFS 批次大小、延迟和暂存耗时的 `_bucket`、
`_sum`、`_count` 保持相同的实例和集群标签，只有 `_bucket` 额外携带 `le`。
把以上延迟查询的 `latency_us_bucket` 换成 `size_bytes_bucket` 可看底层块大小分位值。
统计批次大小时使用 `mooncake_dfs_read_batch_size_bytes_bucket`，按 `le` 聚合。
后端成功读取的平均对象大小用读取字节速率除以读取操作速率。
原始快照的 `mooncake_client_rpc_count` 经配套 SGLang 的 Python Prometheus
导出器规范为 `mooncake_client_rpc_count_total`。两种入口均保留 `rpc_name`。
跨入口查询 RPC 速率可使用 `mooncake_client_rpc_latency_count`。

### 6.3 写入结果

`mooncake_dfs_moonindex_write_keys_total` 按 `stage` 标签统计 key 数。

| `stage` | 含义 |
| --- | --- |
| `enqueued` | DFS 写入已入队 |
| `skipped_slow` | 已分配但在暂存或写盘前因写入许可失效而跳过的项 |
| `published`、`revoked` | 发布或撤销已确认成功 |
| `end_failed`、`revoke_failed` | 相应终态未发送或确认失败 |
| `end_unknown`、`revoke_unknown` | 未能确定相应终态结果 |

同一 key 可经过多个阶段，暂存失败也可能直接撤销。不能把这些计数
相加当作成功数，或从前台成功数推算发布数。

### 6.4 联调范围

- [配置测试][options]、[混合读写测试][modes]和 [I/O 测试][io]
  覆盖配置优先级、非法值、读写句柄容量、两侧等待、故障和后台发布。
- [范围表测试][hints]与[选址测试][plan]覆盖缺项、冲突、过滤、
  跨 4096 项拆批和选址次数。
- [Python 路由测试][routing-test]使用 `_moonindex_test` 和本地 etcd，
  验证轮询周期互相隔离，检查两个目标收到的批次剩余预算。
  Linux 上还检查桶文件的打开模式和空闲回收。
  [启动模式测试][startup-test]的进程联调用到 `MOONINDEX_TEST_ETCD`、
  `MOONINDEX_TEST_SERVER`，混合模式还需要 `MOONINDEX_TEST_MASTER`。
  这些变量指向对应的可执行文件。

本地测试使用回环网络和测试 Buffer。真实引擎的 Pool、TP、PP 展开、
设备拷贝、跨机共享 DFS 可见性和故障恢复需在目标部署单独联调。

[config]: ../../../../mooncake-store/src/config/client_options.cpp
[setup]: ../../../client/src/setup.cpp
[python]: ../../../../mooncake-integration/store/store_py.cpp
[adapter]: ../../../client/src/adapter.cpp
[options]: ../../../client/tests/client_options_test.cpp
[modes]: ../../../client/tests/client_modes_test.cpp
[io]: ../../../client/tests/io_test.cpp
[hints]: ../../../client/tests/batch_route_hints_test.cpp
[plan]: ../../../client/tests/route_plan_test.cpp
[routing-test]: ../../../../python/tests/store/test_moonindex_routing.py
[startup-test]: ../../../../python/tests/store/test_moonindex_modes.py
