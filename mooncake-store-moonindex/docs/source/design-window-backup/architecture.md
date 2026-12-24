# MoonIndex 按窗口备份 · 整体架构设计

[返回方案目录](README.md)

MoonIndex 为推理引擎提供跨节点共享的 DFS 层 KV Cache。
Server 用内存记录对象位置，Mooncake Client 直接读写共享桶文件。
对象按前缀窗口选址，索引按 key 冗余，文件按桶回收。

[方案评审稿](moonindex-review.html) 展示正常路径和故障时序。
本文与各模块详设描述目标设计。当前分支的协议和实现仍需扩展，
例如窗口路由、按需恢复和 GC 控制 RPC。性能数字见[设计基线](baseline.md)。

## 1. 系统边界

- 面向百亿存活 key。主备共用每台 Server 的正反向索引。
  一个已发布对象可以有两份位置记录，指向同一份 DFS 数据。
- 允许异步复制丢失最近的命中。索引全部丢失时由上层重算。
  同一命名空间下相同 key 的内容必须不可变。
- MoonIndex Server 在 `mooncake::moonindex` 中独立定义协议和错误码，
  不链接 Mooncake Store。Client 适配层复用 Buffer、批量 I/O 和副本描述符。
  L4 故障不回滚 L3 已发布的数据。

## 2. 集群架构

![Client、三个索引节点及 GC 控制路径](image/moonindex-cluster-overview.svg)

图中的 Server 3 兼任 GC Leader，仍承担前台读写。所有 Server 均可当选。
etcd 管理成员、选主和驱逐协调。索引、热度、回收任务与 RPC 进度驻内存。
普通查询只查本机索引。一个桶的引用可能分散在多台备节点上。

| 组件 | 职责 |
| --- | --- |
| Mooncake Client | 按窗口选主备，合批，暂存数据，直读写 DFS |
| MembershipManager | 注册与续租，监督服务期限，处理定向退出 |
| Read Pool | 批查本地索引，按原桶累计 Get 热度 |
| Write Pool | Lane 分配位置，原进程处理发布和撤回 |
| 复制与恢复线程 | 按目标异步复制，核实并补齐空缺位置 |
| GC Leader | 汇总报告，选桶，广播 RPC，判定删除条件 |
| 各 Server 的 Worker | 异步清表，按 Leader 指令并行删除文件 |
| ParaStor | 保存单层目录中的共享桶文件 |

RPC I/O 线程只做轻量校验与分发。读、写、复制、清理使用独立有界队列。
End 保留执行资源，避免新分配积压阻塞已写完对象的发布。
计时、等待租约和远端响应均不占用清理 Worker。

### 2.1 启动与身份

![基础服务、Server 和 Client 的启动顺序](image/moonindex-startup.svg)

先启动 etcd 和 ParaStor，再启动 Server，最后启动 Client。
Server 每次启动生成新 UUID，原子注册为 STARTING。
两条 Lane 各激活一个桶，共享四个预建桶。准备好桶池、上报和准入后发布 READY。
重启不接管旧桶尾指针。每个新进程开启有限的按需恢复窗口。

### 2.2 服务发现与路由

Client 每 30 秒从 etcd 刷新 READY 快照。引擎从 root 划分固定窗口，
提供窗口首 key。缺首 key 的段按实际 key 逐项选址。
用加权 Rendezvous 哈希（WRH）取得分最低的两个节点，再按目标合批。
IP:Port 参与打分，进程 UUID 用于隔离同地址的不同进程。
详见[服务发现与请求路由](routing.md)。

| 请求 | 目标与结果 |
| --- | --- |
| `BatchPutStart` | 当前主节点，返回逐项结果和分配位置 |
| `BatchPutEnd` | 原分配进程，按项执行 END 或 REVOKE |
| `BatchGetReplicaList` | 首选节点返回已发布位置，命中计热 |
| `BatchExistKey` | 首选节点返回存在性，不计热 |
| 缺失反馈 | Client 将原 UUID 和桶号提交 GC Leader |
| GC 退役 | Leader 并发定向调用各进程，成功响应即确认 |

前台读写 RPC 超时直接失败。恢复窗口内明确空缺时允许补查当前第二名一次。
GC 控制 RPC 有独立的超时重发规则。

## 3. 写入和索引冗余

![窗口合批后的写入时序](image/moonindex-write-sequence.svg)

1. 一个目标子批进入一条 Lane，顺序分配对齐区间，写入本机 PENDING。
   下一个对象放不下时封存并切桶，单个对象不跨桶。
2. Client 拷入统一 Buffer 并入队后返回已接收。后台合并写同桶相邻区间。
3. 文件完整且跨节点可见后，原进程核对占位并发布。失败项按位置撤回。
4. 主节点按各窗口的备节点异步复制已发布元数据。前台不等待复制。

详见[写入路径](write-path.md)和[内存索引](index-store.md)。

## 4. 查询与按需恢复

Get 和 Exist 查询完整 key。桶已标记 TOMBSTONE 时，旧位置立即失效。
命中返回创建者 UUID、本地桶号、偏移和长度，Client 按返回值读取 DFS。
首选在恢复窗口内提示空缺时，Client 补查备端。只有 Get 校验成功才回传位置。
首选复核后只补空位。详见[读路径](read-path.md)。

## 5. 全局容量与整桶回收

![容量淘汰、缺失反馈和独立对账](image/moonindex-bucket-eviction.svg)

每 5 秒全量上报桶 ID 位图与秒级时间戳。每 30 秒按桶统计容量。
仅从封存满 33 秒的桶中先淘汰所有合格低利用率桶，再按超出水位的差额选冷桶。
上报缺失沿用旧热度，暂停依赖完整清单的孤儿回收。

Leader 按桶广播退役。各端在同一分片锁内写入墓碑，安排异步清表，
以 RPC 响应确认逻辑失效。每个目标已确认或原注册租约确已失效后，
该桶才开始 30 秒删除保护期。详细时序见[淘汰设计](eviction.md)。

目标集合在首次广播时固定。新进程不补发，墓碑按本地时长过期。
Leader 切换后从各端重建清单，重新核实残留文件。
已确认文件缺失时只清理旧索引。桶路径永不复用。

## 6. 评审边界

- 已接收、主端发布、备端可查是三个不同时间点。
- 同一个 key 在不同成员视图下可能被重复回填。按原位置清理可保护新副本。
- RPC 成功只代表旧位置已停止发放。后台索引释放和物理空间释放分别计量。
- 成员与热度收敛速度、双份索引内存和持续回填下的清理吞吐需要实测。
