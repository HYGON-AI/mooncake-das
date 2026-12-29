# MoonIndex 服务端环境变量

[设计目录](../../README.md) · [服务端参数](server-parameters.md) ·
[CLI 和管理接口](server-config.md) · [Client 环境变量](client-environment.md)

本页列出 MoonIndex 服务端及其管理工具使用的环境变量。服务端的桶布局、
内存水位、调度周期、端口等通过启动参数或 JSON 文件设置，没有同名环境变量。
Client 使用的 `MOONCAKE_MOONINDEX_*` 变量不会改变服务端配置。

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
