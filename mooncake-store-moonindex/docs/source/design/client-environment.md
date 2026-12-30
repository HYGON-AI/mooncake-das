# MoonIndex Client 环境变量

[设计目录](../../README.md) · [Client 参数](client-parameters.md) ·
[服务端环境变量](server-environment.md) · [Client 启动模式](client-modes.md)

以下变量在 Client 初始化时解析。表中默认值表示未显式配置、也没有环境覆盖时的行为。
优先使用显式配置字段。已被显式配置覆盖的环境变量不会参与该字段的解析。

## 1. MoonIndex 专用变量

| 环境变量 | 对应字段 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `MOONCAKE_MOONINDEX_CLUSTER` | `cluster` | 必填 | Server 集群标识 |
| `MOONCAKE_MOONINDEX_ETCD_ENDPOINTS` | `etcd_endpoints` | 必填 | etcd 地址列表，逗号分隔 |
| `MOONCAKE_MOONINDEX_ROOT_DIR` | `fsdir` | 必填 | 本机访问共享桶目录的绝对路径 |
| `MOONCAKE_MOONINDEX_BUCKET_CAPACITY` | `bucket_capacity` | 4294967296 字节 | 与 Server 桶容量一致 |
| `MOONCAKE_MOONINDEX_ALIGNMENT` | `alignment` | 4096 字节 | 与 Server 对齐粒度一致 |
| `MOONCAKE_MOONINDEX_NAMESPACE` | `namespace` | `default` | 数据路由域 |
| `MOONCAKE_MOONINDEX_TIMEOUT_MS` | `timeout_ms` | 3000 ms | 元数据批次预算，缺省时先尝试继承通用请求超时 |
| `MOONCAKE_MOONINDEX_ETCD_POLL_INTERVAL_MS` | `etcd_poll_interval_ms` | 30000 ms | 成员全量轮询周期 |
| `MOONCAKE_MOONINDEX_RETRY_INTERVAL_MS` | `retry_interval_ms` | 1000 ms | 网络恢复探测与慢写冷却间隔 |
| `MOONCAKE_MOONINDEX_FD_READ_CAPACITY` | `fd_read_capacity` | 65536 个 | 读句柄缓存上限 |
| `MOONCAKE_MOONINDEX_FD_WRITE_CAPACITY` | `fd_write_capacity` | 1024 个 | 写句柄缓存上限 |
| `MOONCAKE_MOONINDEX_FD_IDLE_TIMEOUT_MS` | `fd_idle_timeout_ms` | 60000 ms | 读写句柄的空闲有效期 |
| `MOONCAKE_MOONINDEX_FD_SWEEP_INTERVAL_MS` | `fd_sweep_interval_ms` | 5000 ms | 空闲句柄清理周期 |

只用环境变量时，前三项中任一项出现就会触发完整校验，必须补齐其余必填值。
单独设置可选变量不会启用 MoonIndex。初始化时保留这些配置，更改后需重新初始化。

## 2. MoonIndex 会读取的公共设置

| 环境变量 | 默认值 | 对 MoonIndex 的影响 |
| --- | --- | --- |
| `MOONCAKE_DFS_DIRECT_READ_ENABLED` | `true` | 桶文件直接读。显式 `moonindex.direct_read_enabled` 优先，其次为显式 `DfsOptions.direct_read_enabled`，最后才读取该变量 |
| `MC_RPC_TIMEOUT_MS` | 未设置 | 未指定专用批次预算时继承正数值，否则批次预算为 3000 ms。单次请求还受连接池策略限制 |
| `MC_RPC_CONNECT_TIMEOUT_MS` | 1000 ms | 节点 RPC 建连预算，仍受本次请求剩余时间约束 |
| `MC_RPC_PROTOCOL` | 未设置 | 默认 TCP。选择 `rdma` 需相应构建和传输支持 |
| `MC_STORE_CLIENT_METRIC` | `true` | 采集本地 [Client 指标](client-modes.md#6-观察指标和联调范围)。设为 `0` 时不安装 I/O 采集回调，Python 快照返回 `None` |
| `MC_STORE_CLIENT_METRIC_INTERVAL` | `0` 秒 | 本地摘要日志周期。0 关闭周期打印，仍可读取快照。SGLang 的采集周期由引擎控制 |
| `MC_STORE_CLIENT_METRIC_BANDWIDTH` | `true` | 仅影响本地日志中的传输带宽摘要。DFS 带宽由字节计数器计算 |
| `MOONCAKE_STORE_CHECKSUM` | `false` | 开启后计算对象有效字节的校验值，并在读取携带校验值的数据时核验 |

etcd 使用的 CA、客户端证书、私钥和服务名见
[两端共用的 etcd 环境变量](server-environment.md#共享挂载与-etcd)。
MoonIndex 的[连接池](../../../client/src/rpc_channel.cpp)关闭底层建连重试和后台探活，
按[路由恢复规则](routing.md)执行按需探测。配置解析见
[客户端选项](../../../../mooncake-store/src/config/client_options.cpp)、
[通信与句柄设置](../../../client/src/setup.cpp)和[连接策略](../../../../mooncake-store/include/master_client.h)。
