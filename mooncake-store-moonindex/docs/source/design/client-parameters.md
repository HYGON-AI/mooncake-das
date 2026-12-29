# MoonIndex Client 参数

[设计目录](../../README.md) · [Client 环境变量](client-environment.md) ·
[服务端参数](server-parameters.md) · [Client 启动与读写示例](client-modes.md)

以下 14 项属于 `MooncakeDistributedStore.setup()` 的 `moonindex` 配置块。
在嵌套字典中直接使用表中字段名，在扁平配置中加 `moonindex.` 前缀。
同一项优先取显式配置，其次取环境变量，最后使用默认值。
初始化时保存取值，运行中的 Client 不接受 Server CLI 修改。

## 1. 集群与桶布局

| 字段 | 类型 | 默认值 | 单位 | 说明 |
| --- | --- | --- | --- | --- |
| `cluster` | string | 必填 | — | 集群标识，与 Server 的 `cluster_id` 及根目录标记一致 |
| `etcd_endpoints` | string | 必填 | — | 用逗号分隔的 etcd 地址，不能含空项 |
| `fsdir` | string | 必填 | — | Client 侧共享挂载的绝对路径，指向 Server 的同一共享目录 |
| `bucket_capacity` | uint64 | `4294967296` | 字节 | 单桶容量，默认 4 GiB，须与 Server 一致 |
| `alignment` | uint64 | `4096` | 字节 | 桶内对齐粒度，至少 4096 且为 2 的幂，须与 Server 一致 |
| `namespace` | string | `default` | — | Client 的路由域。同一组数据的读写方应保持一致 |
| `direct_read_enabled` | bool | `true` | — | 是否直接读取桶文件，关闭后走缓冲读，直接写保持开启 |

容量须为对齐值的正整数倍，最多 2³² 个对齐块。此处列的是常用配置块的默认值。
使用 `ClientOptions.enable_moonindex()` 时由调用方提供
`DistributedStorageConfig`，该对象的桶容量默认 256 MiB，需显式对齐部署值。

## 2. 通信与文件句柄缓存

| 字段 | 类型 | 默认值 | 单位 | 说明 |
| --- | --- | --- | --- | --- |
| `timeout_ms` | uint32 | `3000` | ms | 一个元数据批次的总预算，拆分后的目标共享截止时间，可继承 Store 的请求超时 |
| `etcd_poll_interval_ms` | uint32 | `30000` | ms | 首次同步获取成员后，全量刷新 etcd 成员的周期 |
| `retry_interval_ms` | uint32 | `1000` | ms | 故障目标按需探测的间隔，也是慢写冷却时间，不重放已失败的请求 |
| `fd_read_capacity` | uint32 | `65536` | 个 | 每个 Client 后端可缓存的读句柄数，直接读与缓冲读共用 |
| `fd_write_capacity` | uint32 | `1024` | 个 | 每个后端的写句柄缓存容量，独立于读额度 |
| `fd_idle_timeout_ms` | uint32 | `60000` | ms | 从句柄上次取用开始计算的空闲有效期 |
| `fd_sweep_interval_ms` | uint32 | `5000` | ms | 定期清理空闲读写句柄的周期 |

本节七项均要求 1～4294967295 的整数。配置无效会导致初始化失败。
`timeout_ms` 和直接读的继承规则见[环境变量](client-environment.md)。
具体解析见[配置入口](../../../../mooncake-store/src/config/client_options.cpp)和
[MoonIndex 初始化](../../../client/src/setup.cpp)。

## 3. 配置示例

将以下字典作为 `setup(..., moonindex=mi)` 的参数。路径替换为本机共享挂载路径。

```python
mi = {
    "cluster": "demo",
    "etcd_endpoints": "10.0.0.20:2379",
    "fsdir": "/mnt/shared/moonindex",
    "bucket_capacity": 4 << 30,
    "alignment": 4096,
    "timeout_ms": 3000,
}
```
