# MoonIndex 服务端环境变量

[设计目录](../../README.md) · [服务端参数](server-parameters.md) ·
[CLI 和管理接口](server-config.md) · [Client 环境变量](client-environment.md)

本页列出 MoonIndex 服务端及其管理工具使用的环境变量。服务端的桶容量、对象对齐、
内存水位、调度周期、端口等通过启动参数或 JSON 文件设置，没有同名环境变量。
Client 使用的 `MOONCAKE_MOONINDEX_*` 变量不会改变服务端配置。

## jemalloc 构建与启动检查

`STORE_USE_JEMALLOC` 是 [CMake 选项](../../../../CMakeLists.txt)，默认关闭。
直接构建时用 `-DSTORE_USE_JEMALLOC=ON` 开启。仓库的
[变体打包脚本](../../../../scripts/variant_build.sh)显式开启该选项，
传入 `--moonindex` 时将 Server 打入 Wheel。基准测试 Client 需单独构建。

| 目标 | 开启后的行为 |
| --- | --- |
| `moonindex_server` | 私有链接 jemalloc。独立编译 Server 时也生效 |
| `moonindex_benchmark_client` | 生成该目标时私有链接 jemalloc，启动时向标准错误输出一条记录 |
| `mooncake_master`、`mooncake_client` | 沿用原有启动日志和分配器指标采集 |
| `libmooncake_store`、Python 内嵌 Client | 沿用宿主进程的分配器。仅加载 Store 共享库不会引入 jemalloc |

无需连接 etcd 或访问 DFS 即可查看 Server 的启动记录。

```bash
moonindex_server --check --logtostderr
```

Server 在配置检查通过后打印一次 INFO 日志。开启时显示版本、
`background_thread`、实际后台线程数 `background_threads`、
`dirty_decay_ms` 和 `muzzy_decay_ms`。衰减时间单位为毫秒，
`-1` 表示禁用对应清理，读取失败的字段显示 `unknown`。
关闭时显示 `jemalloc disabled at build time`，仅说明构建选项，
不能据此判断宿主是否通过其他方式预加载了分配器。

`MALLOC_CONF` 由 jemalloc 在进程启动时读取。若需设置，应在启动进程前完成。
MoonIndex 不修改这些值，也不把它们加入在线参数列表。
启动日志独立于 `--enable_metrics`，`cli` 子命令不输出这条日志。
Server 的两个 Prometheus 接口仍按原口径提供内存指标，不采集 jemalloc 明细。

## DFE 批首对齐

Server 在创建写入 Lane 时加载可执行文件旁的 `plugins/libmooncake_dfe.so.1`。
以下变量在进程启动前设置，修改后重启生效。没有插件时沿用紧凑布局。
批首策略只影响每个写子批在各桶的起点。对象仍使用 [`--alignment`](server-parameters.md)。

| 环境变量 | 类型 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `MOONCAKE_ENABLE_EXT` | bool | `true` | 允许加载可用扩展，设为 `0` 则禁用本进程的扩展 |
| `MOONCAKE_DFS_BUCKET_BATCH_ALIGNMENT` | uint64，字节 | `524288`（当前 DFE 默认值） | 由 DFE 读取。`0` 关闭批首对齐。粒度需为 2 的幂，不小于对象对齐且整除桶容量 |

只想关闭批首对齐时，将 `MOONCAKE_DFS_BUCKET_BATCH_ALIGNMENT` 设为 `0` 即可。
Server 与 Client 各自加载插件，单独设置 Client 环境变量不会改变 Server 分配的偏移。

## HTTP 服务与 CLI

参数管理、健康检查和 Prometheus 共用一个默认启动的 HTTP 服务，监听
`0.0.0.0:9104`。CLI 默认连接 `127.0.0.1:9104`。Server 和 CLI 均无需配置令牌。
监听设置见[服务端参数](server-parameters.md#8-监控与参数管理)。

## 共享挂载与 etcd

| 环境变量 | 类型 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `MOONCAKE_DFS_ALLOWED_FS_TYPES` | 逗号分隔的字符串 | `parastor,storage,kingstorage,hdcfs,storage_uni` | 允许的挂载类型，设置后替换默认名单。在线对账仍须确认原共享路径和目录身份 |
| `MOONCAKE_ETCD_CA_CERT` | 文件路径 | 未设置 | etcd 服务端证书的 CA 文件 |
| `MOONCAKE_ETCD_CLIENT_CERT` | 文件路径 | 未设置 | etcd 客户端证书，须与客户端私钥同时设置 |
| `MOONCAKE_ETCD_CLIENT_KEY` | 文件路径 | 未设置 | etcd 客户端私钥，须与客户端证书同时设置 |
| `MOONCAKE_ETCD_SERVER_NAME` | 字符串 | 未设置 | etcd TLS 服务名，须配合 CA 或客户端证书使用 |

挂载检查见[公共挂载实现](../../../../mooncake-common/src/dfs_mount_health.cpp)。
etcd 变量由[公共 etcd 客户端](../../../../mooncake-common/etcd/etcd_wrapper.go)读取，
也适用于通过 etcd 发现服务的 MoonIndex Client。
