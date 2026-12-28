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

| `moonindex` 字段 | 环境变量 | 缺省值 |
| --- | --- | --- |
| `cluster` | `MOONCAKE_MOONINDEX_CLUSTER` | 必填 |
| `etcd_endpoints` | `MOONCAKE_MOONINDEX_ETCD_ENDPOINTS` | 必填 |
| `fsdir` | `MOONCAKE_MOONINDEX_ROOT_DIR` | 必填 |
| `bucket_capacity` | `MOONCAKE_MOONINDEX_BUCKET_CAPACITY` | 4 GiB |
| `alignment` | `MOONCAKE_MOONINDEX_ALIGNMENT` | 4096 字节 |
| `namespace` | `MOONCAKE_MOONINDEX_NAMESPACE` | `default` |
| `timeout_ms` | `MOONCAKE_MOONINDEX_TIMEOUT_MS` | 3000 毫秒 |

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
- 使用 POSIX 桶和直接写。字典字段 `direct_read_enabled` 默认开启。
  桶容量和对齐值均以字节为单位，须与 Server 一致。对齐值至少 4096
  且为二次幂，容量为对齐值的正整数倍，最多 2³² 个对齐块。
  `timeout_ms` 是元数据 RPC 预算，DFS 数据读写另计。

也可通过 `ClientOptions.enable_moonindex()` 提供完整配置，传给
`setup(..., client_options=options)`。这套配置优先于集群环境变量，
不能再传 `moonindex` 配置块。`DistributedStorageConfig()` 的桶容量
默认是 256 MiB，走这条路径应显式设置桶容量、对齐值、`posix`、
`DfsAllocatorType.BUCKET` 和 `direct_write_enabled=True`。
覆盖部分 DFS 执行参数时可先调用 `DfsOptions.from_environment()`。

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
首字符串，或用 `None` 让该项按完整物理 key 选址。省略参数或传
`route_keys=None` 时整批按完整 key 选址。传入列表即要求实例启用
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

写前如需去重，分别用读策略 1 和 2 查存在，只有两层都命中才可跳过。
默认 Exist 命中只能说明至少一层存在。查询错误应单独处理。

## 6. 观察指标和联调范围

设置 `MC_STORE_CLIENT_METRIC=1`，启动时传入
`enable_client_http_server=True`，在 Client 的 `/metrics` 查看
`mooncake_dfs_moonindex_write_keys_total`。按 `stage` 标签统计 key 数。

| `stage` | 含义 |
| --- | --- |
| `enqueued` | DFS 写入已入队 |
| `published`、`revoked` | 发布或撤销已确认成功 |
| `end_failed`、`revoke_failed` | 相应终态未发送或确认失败 |
| `end_unknown`、`revoke_unknown` | 未能确定相应终态结果 |

同一 key 可经过多个阶段，暂存失败也可能直接撤销。不能把这些计数
相加当作成功数，或从前台成功数推算发布数。

- [配置测试][options]、[混合读写测试][modes]和 [I/O 测试][io]
  覆盖模式解析、两侧等待、故障和后台发布。
- [范围表测试][hints]与[选址测试][plan]覆盖缺项、冲突、过滤、
  跨 4096 项拆批和选址次数。
- [Python 路由测试][routing-test]使用 `_moonindex_test` 和本地 etcd。
  [启动模式测试][startup-test]的进程联调用到 `MOONINDEX_TEST_ETCD`、
  `MOONINDEX_TEST_SERVER`，混合模式还需要 `MOONINDEX_TEST_MASTER`。
  这些变量指向对应的可执行文件。

本地测试使用回环网络和测试 Buffer。真实引擎的 Pool、TP、PP 展开、
设备拷贝、跨机共享 DFS 可见性和故障恢复需在目标部署单独联调。

[config]: ../../../../mooncake-store/src/config/client_options.cpp
[python]: ../../../../mooncake-integration/store/store_py.cpp
[adapter]: ../../../client/src/adapter.cpp
[options]: ../../../client/tests/client_options_test.cpp
[modes]: ../../../client/tests/client_modes_test.cpp
[io]: ../../../client/tests/io_test.cpp
[hints]: ../../../client/tests/batch_route_hints_test.cpp
[plan]: ../../../client/tests/route_plan_test.cpp
[routing-test]: ../../../../python/tests/store/test_moonindex_routing.py
[startup-test]: ../../../../python/tests/store/test_moonindex_modes.py
