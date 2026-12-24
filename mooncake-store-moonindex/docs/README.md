# MoonIndex 设计文档

## 按窗口备份方案

按前缀窗口选择主备节点，Server 在内存中按 key 异步复制索引。

- [方案目录与阅读指南](source/design-window-backup/README.md)
- [方案评审稿（HTML）](source/design-window-backup/moonindex-review.html)

## 原方案（TiKV / FDB 持久化）

- [方案评审稿（HTML）](source/design/moonindex-review.html)
- [设计基线](source/design/baseline.md)
- [整体架构设计](source/design/architecture.md)
- [服务发现与请求路由](source/design/routing.md)
- [数据库表与事务设计](source/design/index-store.md)
- [写入路径详细设计](source/design/write-path.md)
- [读路径详细设计](source/design/read-path.md)
- [淘汰与 GC 详细设计](source/design/eviction.md)
