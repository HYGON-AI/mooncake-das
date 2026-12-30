# MoonIndex 设计文档

## 单副本方案（当前主线）

**从代码读设计**　[单副本实现详设](source/design/implementation.md)
从 L4 差异开始，沿一次请求解释 Server 池、分片锁、桶准入、读写、淘汰和对账。
分模块参数和故障验证见下方各专题。

Client 按引擎提供的窗口首选址，未提供的区间按完整 key 选址。
Python 辅助函数每 128 项划窗。Client 按 etcd 成员快照计算 WRH，
内置 Server 注册的成员默认等权。
每台 Server 独占本代桶的正反向内存索引，Client 直接读写共享 DFS。
分层路径为 `root/epoch_{server_epoch}/bucket_{bucket_id:06d}.data`。

**当前实现范围**

| 路径 | 当前状态 |
| --- | --- |
| 启动与下线 | 已接入挂载检查、etcd 注册续租、预建桶池、终态排空和失租自停 |
| 写入 | Start 分配，Store 暂存并异步直写，EndV2 或 RevokeV2 定向原进程 |
| 读取 | Get 和 Exist 查本机索引，Client 复用 Store 的 DFS 读取、校验和预取 |
| 缺桶 | Client 已按代际反馈。属主复核文件并按代际退役 |
| 参数管理 | [内置 CLI 与单项修改](source/design/server-config.md)，默认启动，监听 `0.0.0.0:9104`，无需令牌 |
| 运行监控 | 每台 Server 提供 [Prometheus 指标、摘要与健康检查](source/design/eviction.md)，与参数管理共用 HTTP 服务 |
| Client 监控 | [推理引擎采集、两种 I/O 粒度与查询示例](source/design/client-modes.md#6-观察指标和联调范围) |
| 空间回收 | Leader 主动下发，属主退役、清表、延迟删盘和自保。各 Server 独立核对本代在线目录 |

[生产入口](../src/server.cpp)和[协议说明](source/design/rpc-protocol.md)
列出了已接入的处理器。[淘汰与 GC](source/design/eviction.md)说明当前策略及验收要求。
真实共享 DFS 上的跨机可见性、合并效果和故障表现需要单独验收。

### 参数与环境变量

| 组件 | 参数及默认值 | 环境变量 |
| --- | --- | --- |
| MoonIndex 服务端（Index Master） | [服务端参数](source/design/server-parameters.md) | [服务端环境变量](source/design/server-environment.md) |
| MoonIndex Client | [Client 参数](source/design/client-parameters.md) | [Client 环境变量](source/design/client-environment.md) |

[管理接口与 CLI](source/design/server-config.md)介绍如何列出参数、修改单项和恢复默认值。

### 设计文档

- [设计基线](source/design/baseline.md)
- [整体架构设计](source/design/architecture.md)
- [服务发现与请求路由](source/design/routing.md)
- [内存索引与桶状态设计](source/design/index-store.md)
- [单副本业务 RPC 与处理器接入](source/design/rpc-protocol.md)
- [写入路径详细设计](source/design/write-path.md)（含[异步收尾与慢节点隔离](source/design/write-path.md#46-异步收尾与慢节点隔离)）
- [读路径详细设计](source/design/read-path.md)
- [淘汰与 GC 详细设计](source/design/eviction.md)

## 按窗口备份方案（参考对照）

按前缀窗口选择主备节点，Server 在内存中按 key 异步复制索引。

- [方案目录与阅读指南](source/design-window-backup/README.md)
- [方案评审稿（HTML）](source/design-window-backup/moonindex-review.html)
