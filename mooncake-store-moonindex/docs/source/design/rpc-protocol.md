# MoonIndex 原生 RPC 与客户端适配

[设计目录](../../README.md) · [路由](routing.md) ·
[写入](write-path.md) · [读取](read-path.md) · [索引](index-store.md)

Store 和 MoonIndexClient 保留原有调用方式、逐项结果和两个独立 V2 终态。
[RpcChannel](../../../client/src/rpc_channel.cpp) 负责将调用转换为
[MoonIndexRpcContract](../../../include/moonindex/rpc_contract.h)
的原生请求，再把响应转换回 Store 类型。
客户端和服务端都从同一个成员函数指针获取方法号。

## 1　接口边界

| 上层方法 | 网络方法 | 传输的业务字段 |
| --- | --- | --- |
| BatchPutStart | BatchPutStart | client_id、逐项 key 和总长度、rpc_timeout_ms |
| BatchGetReplicaList | BatchGetReplicaList | client_id、keys、rpc_timeout_ms |
| BatchExistKey | BatchExistKey | client_id、keys、rpc_timeout_ms |
| BatchPutEndV2 | BatchPutEndV2 | client_id、原进程代际、逐项 key、桶号、字节偏移和可选校验值 |
| BatchPutRevokeV2 | BatchPutRevokeV2 | client_id、原进程代际、逐项 key、桶号和字节偏移 |
| BatchInvalidateDfsBucketsV2 | BatchInvalidateDfsBuckets | client_id、逐项原代际和桶号、reason |

每个网络方法收一个[原生请求结构](../../../include/moonindex/rpc_types.h)。
另有 Ping、ReportBucketSummary、ApplyEvictionPolicy 三个控制方法。
服务端独立编译，无需 Store 的副本变体和分配器。
普通 Master 继续调用 WrappedMasterService。

- 调用方 UUID 通过 UuidToString 转成字符串。进程代际使用 16 字节 ServerEpoch。
  二者独立。共享连接不缓存调用者身份、桶容量或对齐粒度。
- 只支持 default 租户和单份 DFS。上层检查配置和逐项提示长度。
  Store 的 group_ids、session_ids、HCA、驻留偏好等字段不进入本机单副本分配协议。
- L3 分流仍在客户端完成。到达 L4 的 DEFAULT 和 DFS_ONLY 使用同一网络方法。
  MEMORY_ONLY 不发往 MoonIndex。逐项路由键和窗口三元组只供 Client 选址和拆批，
  网络请求不传窗口首、区间或权重。
- Start 和读请求组包时填入剩余毫秒预算，服务端沿用出队剪枝。
  公共发送函数在建连及实际发送前检查绝对截止点。传输超时不能取消已执行的操作。
  所有方法只发一次，不改投。统一 Buffer、文件读写和预取继续使用 Store 数据面。

## 2　Start、Get 和 Exist 的回包

1. Start 先检查批状态和逐项 key_status，再按 input_index 展开稀疏 allocated_items。
   位置必须与成功项一一对应。索引重复、越界、缺失、大小或对齐不一致时，
   客户端拒绝该目标的整个错误回包，禁止使用部分位置启动写盘。
2. Start 和 Get 从 file_path 解析真实分配进程 UUID，用本机桶号和偏移
   [编码位置](index-store.md#23-由位置计算-v2-分配代号)。每个成功项生成一个 DFS
   副本，分别为 PROCESSING 和 COMPLETE。描述符 ID 使用代际内的位置代号。
   [RpcChannel](../../../client/src/rpc_channel.cpp) 解码时用首个成功项的 UUID
   核对同一目标回包内的其他成功项。混入其他代际时拒绝该目标的整批位置，
   并按 RPC 记一次 `invalid_response`。不同目标之间不比较 UUID，
   未命中和已有 key 等无位置项不参与核对。
   只有 master_epoch 与 allocation_generation 参与终态定向及位置还原。
3. Get 按原序返回。批状态成功后，Client 在逐项解析前校验一次
   `read_protection_window_ms`，有效范围为 1 到 `UINT32_MAX`，含两端。
   即使所有 key 都未命中，非法值也会让该目标整批返回 `RPC_FAIL`，
   并计一次 `invalid_response`。合法值按原值映射到命中项的 `lease_ttl_ms`。
   新 Client 对 MoonIndex 的不可变 DFS 位置
   不设置读取租约，普通 Master 和 L3 租约不变。read_lease_deadline_s 不用作 TTL。
   原生可选 CRC-32C 无损扩为 Store 的 64 位字段，保留缺省和零值的区别。
4. Get 未命中为 -704，Exist 未命中为成功的 false。Exist 的存在性字节只允许
   0 或 1。Exist 和复核回包可附带 struct_pack 版本 1 的可选 key_status。
   未提供时按原协议的批状态与结果数组处理。提供时按项检查，长度必须与请求相同。
   老客户端无法解释逐项错误，混部时服务端应使用其能识别的批级错误。

## 3　两个 V2 方法如何复用原终态队列

[位置编解码](../../../include/moonindex/dfs_generation.h)在 RpcChannel 完成。
客户端用高 32 位保存本地桶号，低 32 位保存 offset / alignment。
发终态时，先校验桶号和块号，再乘以调用者配置的对齐粒度还原字节偏移。
同一进程内禁止重复分配已用位置。索引头保持 32 B。

以 4096 B 对齐、桶 7、偏移 4096 为例，上层收到代号 30064771073。
上层回传 key、代号和原进程 UUID。网络报文逐项携带 key、7、4096。
提交另传可选 64 位校验值。撤销的结构没有校验字段。

- [RpcServer](../../../src/rpc_server.cpp) 分别注册两个 V2 方法，
  按方法确定 END 或 REVOKE，转换为原 BatchPutEndRequest 交给
  [RpcDispatcher](../../../src/rpc_dispatcher.cpp)。旧的混合 BatchPutEnd
  没有注册。各动作每个原进程至多一次，结果未知不重发、不反向补发。
- 在租约有效、终态入口仍开放的 READY 或 DRAINING 状态下接收同代终态。
  对身份格式有效的非空请求，代际不匹配时 [Server](../../../src/rpc_dispatcher.cpp)
  返回 `status=INVALID_WRITE`（-700）和空 `key_status`，不会入队。
  [RpcChannel](../../../client/src/rpc_channel.cpp)把批错误回填到每个实际发送的下标。
  同代请求中的非法 key、桶号或偏移按项返回 INVALID_PARAMS（-600），
  其他合法项保序处理。非法位置编码在 Client 侧拦截。
- 处理器拿到原有的 key、server_epoch、bucket_id、offset 和 action。
  持有完整 key 的条带锁时调用 item.CheckPending，匹配 PENDING、
  当前桶号与偏移后继续检查桶准入。保持锁直到发布或撤销完成。
  原 PENDING 仍匹配且桶可用时允许迟到提交。
  位置被覆盖、已经提交或已撤销时返回 -700，不修改新占位。
- 批级失败按项返回批错误。成功回包必须提供等长 key_status，缺项不能视为成功。
  两个方法共用终态队列，Prometheus 的 RPC 计数和延迟按方法分别导出。仅实现旧混合终态的服务端需先升级这两个入口。

## 4　缺桶与联调边界

上层按原代际过滤、去重，RpcChannel 将代际写入每条原生报告，
显式检查桶号范围 1～INT32_MAX 后再转为 uint32_t。
桶文件缺失时异步上报，与查询时间无关。reason 使用 `dfs_read_missing`。
[分发器](../../../src/rpc_dispatcher.cpp)在准入通过后检查代际。
空报告成功返回。任一条跨代时整批逐项返回 `VERIFY_UNAVAILABLE`，不查盘。
同代非空报告进入独立队列，由[属主](../../../src/missing_bucket_verifier.cpp)
返回逐桶复核结果。生产 Client 后台异步反馈，直接调用 V2 接口仍同步返回。

工作线程从共享队列取出整个 Start 子批，按线程编号设置 `lane_index`。
[业务处理器](../../../src/data_handlers.cpp) 将子批和原始截止时间交给对应的 Lane。
Lane 编号只在 Server 内部使用。两个 V2 终态使用同一份本机索引。Get 和 Exist
分别按完整 key 去重，在读锁内拷值。收集完成后按桶判定准入，在原位置展开结果。
只有 Get 在实际获得准入时更新热度。详见[读流程](read-path.md)。
查询失败保留批错误，不能解释成未命中。

[生产入口](../../../src/server.cpp)通过 `MakeDataHandlers` 接入上述四个回调。
两个 V2 网络方法共享终态回调。缺桶复核与两个控制面方法另行绑定。

[GC 控制接口](eviction.md)使用独立控制队列。
`ReportBucketSummary` 请求按组上报 4 字节秒偏移、桶计数和报告版本。
`ApplyEvictionPolicy` 取代 `EvictBuckets`，只带策略边界及收件人快照身份。
Leader 将策略投到有界发送队列，工作线程接收原有回包。超时不重发，
上报回包不携带策略。低利用率回收由各机独立执行。
摘要和策略均已移除低利用率字段，升级时需统一参与 GC 的 Server 报文版本。
旧版逐桶报文与新协议不互通，参与同一轮的 Server 必须同步升级。
Client 读写和缺桶反馈的网络方法保持不变。

[网络互测](../../../client/tests/rpc_interop_test.cpp) 验证 RpcChannel
与 RpcServer 的报文兼容性。[处理器测试](../../../tests/moonindex_data_handlers_test.cpp)
覆盖真实通道和本机索引。缺桶复核与 GC 仍需独立注入处理器。

```sh
ctest --test-dir "$build" --output-on-failure --no-tests=error \
  -R '^moonindex_(types|data_handlers|rpc_(server|interop|channel))_test$'
```

Linux 独立构建关闭 WITH_STORE 时只包含前三项。
