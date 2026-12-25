# MoonIndex 设计文档

## 单副本方案（当前主线）

单副本按前缀窗口用无权 Rendezvous 哈希（HRW）选址。
每台 Server 独占本代桶的正反向内存索引，Client 直接读写共享 DFS。
分层路径为 `root/epoch_{server_epoch}/bucket_{bucket_id:06d}.data`。

**GC 采用等深直方图，默认每组 16 桶。** 属主每 5 秒上报容量和带权代表，
Leader 每 30 秒计算统一阈值，各属主按本地快照选桶并复核。
常规淘汰只需一轮统计，上下行都不传桶 ID。详见[淘汰与 GC](source/design/eviction.md) §4。

- [设计基线](source/design/baseline.md)
- [整体架构设计](source/design/architecture.md)
- [服务发现与请求路由](source/design/routing.md)
- [内存索引与桶状态设计](source/design/index-store.md)
- [单副本业务 RPC 与处理器接入](source/design/rpc-protocol.md)
- [写入路径详细设计](source/design/write-path.md)
- [读路径详细设计](source/design/read-path.md)
- [淘汰与 GC 详细设计](source/design/eviction.md)
- [后续优化点](source/design/optimization-backlog.md)（开发、联调和压测发现的问题统一记录在此）

## 按窗口备份方案（参考对照）

按前缀窗口选择主备节点，Server 在内存中按 key 异步复制索引。

- [方案目录与阅读指南](source/design-window-backup/README.md)
- [方案评审稿（HTML）](source/design-window-backup/moonindex-review.html)
