# MoonIndex 设计文档

## 单副本方案（当前主线）

去掉外部数据库，按前缀窗口无权 Rendezvous 哈希（HRW）单点路由，每台 Server 在内存中独占维护本机创建桶的正反向索引与本机闭环整桶回收，目录按 `root/epoch_{server_epoch}/bucket_{bucket_id:06d}.data` 分层隔离。

- [设计基线](source/design/baseline.md)
- [整体架构设计](source/design/architecture.md)
- [服务发现与请求路由](source/design/routing.md)
- [内存索引与桶状态设计](source/design/index-store.md)
- [写入路径详细设计](source/design/write-path.md)
- [读路径详细设计](source/design/read-path.md)
- [淘汰与 GC 详细设计](source/design/eviction.md)

## 按窗口备份方案（参考对照）

按前缀窗口选择主备节点，Server 在内存中按 key 异步复制索引。

- [方案目录与阅读指南](source/design-window-backup/README.md)
- [方案评审稿（HTML）](source/design-window-backup/moonindex-review.html)
