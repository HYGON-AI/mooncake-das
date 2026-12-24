# MoonIndex 按窗口备份方案

[打开评审稿（离线 HTML）](moonindex-review.html) ·
[整体架构](architecture.md) · [设计基线](baseline.md)

**同一窗口选一组主备，每个 key 独立复制索引。**
主、备 Server 都在内存中保存正反向索引，共同指向 DFS 上的同一份数据。
Mooncake Client 直接读写桶文件。etcd 负责服务发现、GC 选主和驱逐协调。

## 一批请求如何分配？

沿用[评审稿的例子](moonindex-review.html#routing)，窗口大小为 8。
本批请求 K3 至 K19。推理引擎从 root 划窗，即使请求从 K3 开始，
也传入第一个窗口的首项 K1。Client 用窗口首项和 Server 地址做 WRH 打分。

| 本批包含的 key | 路由 key | 主节点 | 备节点 |
| --- | --- | --- | --- |
| K3 至 K8 | K1 | A | C |
| K9 至 K16 | K9 | B | C |
| K17 至 K19 | K17 | A | B |

Client 将第一、三段合为 9 项发给 A，另 8 项发给 B。
Start 和 End 各发两次 RPC，End 返回原分配进程。
主节点发布后按各窗口的备节点异步复制。A 将前 6 项发给 C，后 3 项发给 B。
若引擎无法提供 K1，仅第一段改为逐 key 选路。

## 详细设计

| 评审问题 | 设计文档 |
| --- | --- |
| 百亿 key 的规模、延迟和内存预算是多少？ | [设计基线](baseline.md) |
| 哪些组件负责分配、发布、复制和清理？ | [整体架构](architecture.md) |
| 如何选主备？重启和扩容如何影响选路？ | [服务发现与请求路由](routing.md) |
| 主备怎样共用正向索引和桶内记录？ | [内存索引与桶状态](index-store.md) |
| 何时返回已接收？何时能从主、备查到？ | [写入与异步复制](write-path.md) |
| 什么时候查备？谁负责恢复缺失的索引？ | [读取与按需恢复](read-path.md) |
| 如何判定可以删桶？切主后如何复核？ | [全局淘汰与对账](eviction.md) |

## 故障场景速查

- [主节点离线或重启](moonindex-review.html#read-flow)。
  业务 RPC 失败直接返回。仅恢复窗口内收到明确空缺提示，才补查当前第二名。
- [复制或恢复与退役并发](moonindex-review.html#gc-lock)。
  墓碑和索引安装共用桶分片锁。墓碑过期或进程重启后，残留位置靠反馈和对账清理。
- [广播超时](moonindex-review.html#gc-network)。
  逐桶核实原进程的响应或原租约失效。所有目标满足条件后，再等 30 秒复核删除。
- [持续缺报或多台失联](moonindex-review.html#gc-guard)。
  暂停孤儿回收。驱逐一次只处理一个进程，多台集中异常时暂停驱逐。
- [文件与索引不一致](moonindex-review.html#reconcile-files)。
  只有文件时要核实全群无引用且创建者停写。确认文件已丢失时只清旧索引。
- [GC Leader 切换](moonindex-review.html#gc-handover)。
  新主重新对账，重新确定目标并计时。旧主保存在内存的任务和确认进度不继承。

## 评审边界

异步复制允许最近发布的对象在主故障后丢失命中。索引全部丢失时由上层重算。
当前内存模型估算最忙节点约需 213.2 GB，超过 200 GB 预算。
记录布局、恢复窗口、墓碑保留期及对账周期等仍需验证，详见[设计基线](baseline.md)。
