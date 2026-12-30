# MoonIndex 单副本 · Server 参数管理

[设计目录](../../README.md) · [服务端参数](server-parameters.md) ·
[服务端环境变量](server-environment.md) · [Client 参数](client-parameters.md)

`moonindex_server cli` 与 Prometheus 共用同一台 MoonIndex Server 的 HTTP 服务。
查询返回 77 项参数，其中 27 项允许在线修改。一次只能修改一个参数。
**在线修改仅对当前进程生效。** Server 不会回写 JSON 文件，重启后重新读取启动配置。
修改不会广播，Leader 专用参数应在每台候选机上保持一致。

## 1. 默认监听地址

| 服务 | 默认地址或端口 | 用途 |
| --- | --- | --- |
| 业务 RPC | `50051` | 读写、心跳和 GC 通信 |
| 共享 HTTP | `0.0.0.0:9104` | 参数查询与修改、[Prometheus 指标和健康检查](eviction.md) |

HTTP 服务随 Server 自动启动。Server 在发布 READY 前绑定端口，绑定失败时启动失败。
启动参数与 [Master 管理服务](../../../../mooncake-store/src/master.cpp)同名。
`--metrics_host` 设置绑定 IP，`--metrics_port` 设置端口。二者以显式命令行为准，
未指定时读取 JSON 文件，再使用默认值。端口设为 0 时由系统分配，
实际端口见 READY 日志的 `metrics_port`。这两个参数同时作用于全部 HTTP 路由。
`--noenable_metrics` 关闭 `/metrics`、`/metrics/summary` 和每 10 秒一条的概览日志，
健康检查和参数管理继续可用。
完整指标额外尝试遍历本机桶表，锁冲突时会省略桶状态和 Arena 使用量样本。
查看本机 key 总数、DFS 用量和 GC 容量，抓取 `/metrics/summary` 即可，无需遍历桶表。
统计口径见[Server 概览](eviction.md#server-概览)。

**访问范围**　所有 HTTP 接口均无需令牌，默认监听所有 IPv4 网卡。
能连接此端口的客户端均可修改动态参数。仅在本机使用时指定
`--metrics_host=127.0.0.1`。跨机采集指标时应限制访问来源，
或用代理只转发指标路径。CLI 在本机默认连接 `127.0.0.1:9104`。

## 2. 内置 CLI

```sh
moonindex_server cli --help
moonindex_server cli --command=list_params
moonindex_server cli --command=list_params --addr=127.0.0.1:9104 --pretty=true
```

| 公共参数 | 默认值 | 含义 |
| --- | --- | --- |
| `--addr` | `127.0.0.1:9104` | 参数管理 HTTP 地址，格式为 `IP:端口` 或 `[IPv6]:端口` |
| `--help` | 关闭 | 打印用法后退出，无需连接 Server |
| `--pretty` | `false` | 为 true 时列表显示为无边框表格，修改结果为缩进 JSON |

`--command` 选择操作。默认将单行 JSON 写入标准输出，失败时输出错误信息到标准错误并返回非零退出码。
`list_params` 列出全部参数。先查看 `name` 和 `dynamic`，再按列表中的名称提交更新。
以下命令将离线删除并发改为 4，随后恢复内置默认值 8。

```sh
moonindex_server cli --command=update_params \
  --addr=127.0.0.1:9104 --name=offline_delete_concurrency --value=4
moonindex_server cli --command=update_params \
  --addr=127.0.0.1:9104 --name=offline_delete_concurrency
```

`--name` 不带前缀 `--`，区分大小写。省略 `--value` 才表示恢复默认值。
`--value=` 表示显式空值，数值参数会拒绝它。整数使用十进制，时间按列表的单位填写，不带单位后缀。
`max_cluster_buckets` 配置集群最大桶数，显式设为 0 表示零桶目标。
省略值恢复 `null` 并关闭全局淘汰调度，本机低利用率回收和内存自保仍独立运行。
例如容量为 1,000 桶时，按默认比例，占用达到 850 桶便触发全局淘汰。
每轮先计算 100 桶的目标，再扣除已退役待删、删除重试和离线残留计数。
离线计数取自最近一次发布，个别目录枚举失败时可能漏计。
详见[全局淘汰计算](eviction.md#421-计算缺口和加权分位数)。
恢复默认值同样要满足跨参数约束。

## 3. HTTP 接口

### 3.1 查询参数

`GET /list_params` 返回 `server_epoch`、`version`、`persistent`、
实际 RPC 端口 `bound_rpc_port`、共享 HTTP 端口 `bound_metrics_port`，以及 `parameters` 数组。以下示例仅展示其中一项。

```json
{
  "name": "offline_delete_concurrency",
  "value": 8,
  "default": 8,
  "flag": "--offline_delete_concurrency",
  "env": null,
  "dynamic": true,
  "description": "Concurrent offline file deletions",
  "unit": "count",
  "type": "uint32",
  "range": "1..256",
  "scope": "leader",
  "source": "default"
}
```

`value` 是当前生效值，`default` 是内置默认值，`flag` 和 `env` 给出对应入口，
无对应环境变量时 `env` 为 `null`。配置文件、DFS 根目录与 etcd 地址在列表中脱敏。
`source` 表示当前值来自默认值、命令行、文件或在线修改。
仅查询一项时可使用 `GET /config?name=参数名`。

### 3.2 修改单个参数

`POST /update_params` 仅在 READY 且租约、挂载健康时接受修改。
请求体为 JSON 对象，只允许 `name` 和可选的 `value`。HTTP 中的值须使用对应 JSON 类型。
例如数值传 `4`，字符串 `"4"`、浮点数 `4.0` 和显式 `null` 都会被拒绝。
原有的 `GET /config`、`POST /config` 共用相同的查询和单项修改规则。

```sh
base=http://127.0.0.1:9104
curl -fsS "$base/health"
curl -fsS "$base/metrics/summary"
curl -fsS "$base/list_params"
curl -fsS -H 'Content-Type: application/json' \
  -d '{"name":"offline_delete_concurrency","value":4}' "$base/update_params"
curl -fsS -H 'Content-Type: application/json' \
  -d '{"name":"offline_delete_concurrency"}' "$base/update_params"
```

成功时返回 `name`、`previous`、`value`、`reset` 及更新后的版本。
查询和更新返回的 `persistent` 均为 `false`。配置存在可接受的风险时，
JSON 还会返回 `warnings` 数组，列出当前配置的风险。
如需撤销，按相同接口设置上次返回的 `previous`，旧值为 `null` 时只传名称。
修改串行校验，HTTP 调用方可把查询返回的 `ETag` 原样放入 `If-Match` 防止覆盖其他修改。
无条件请求按服务端接收并执行的顺序生效。

| 状态码 | 条件 |
| --- | --- |
| 400 | 未知修改名称、不可动态修改、类型或范围错误、跨项冲突、额外字段或批量请求 |
| 404 | 按名称查询时找不到参数 |
| 412 | `If-Match` 中的进程代际或版本过期 |
| 503 | Server 尚未就绪或已停止接收修改 |

## 4. 启动配置与生效时机

`--config_file` 指向已有的本地 JSON 文件，初始内容可为 `{}`，上限为 64 KiB。
除共享 HTTP 监听地址和端口外，文件值覆盖命令行。文件内不能重新指定 `config_file`。
文件中的 `null` 表示使用内置默认值。仅在启动和 `--check` 时读取文件。

在线更新和恢复默认值都只发布内存快照，不读写文件。校验失败保留旧值和版本。
例如启动文件设置删除并发为 7，在线改为 5，再省略 `--value` 恢复默认值 8。
若文件保持原样，重启后并发为 7。运行期间人工编辑的文件将在下次启动时生效。
内存水位与各周期的联动约束见[参数校验](server-parameters.md#9-约束与检查)。

`dynamic=true` 的参数按下表生效，在途任务继续按原快照执行。
后台周期基于上次调度时间重新计算，长等待最多每秒复查一次。

| 使用位置 | 读取新值的时机 |
| --- | --- |
| 内存预算、固定开销、三级水位和自保批量 | 下一轮本机内存评估 |
| 低利用率阈值、扫描间隔和批量 | 下次内存评估按新间隔判断是否扫描，扫描时使用新阈值与批量 |
| 切桶等待、建桶和删盘重试、缺桶反馈冷却 | 下一次等待或安排重试、记录冷却时，已有截止点继续有效 |
| 摘要、决策、成员刷新、节点 RPC 和在线对账 | 下一次调度、请求或孤儿文件复核 |
| 集群最大桶数、全局高水位和每轮淘汰比例 | 下一轮按同一份配置计算两个目标，在线启用无需重新选主 |
| 离线删除并发及速率 | 下一次预留名额。变更并发先排空旧线程，保留目录进度与最近一秒的删除记录 |

对 `dynamic=false` 的参数，需修改启动参数或配置文件并受控重启。
桶布局、根路径、集群标识和保护时长的变更需协调各 Server 和 Client，
排空旧请求并等旧保护期结束。新进程生成新 UUID 和独立目录。
管理接口不会自动重启进程、搬迁旧数据或协调多机切换。

## 5. 实现与单元测试

[内置 CLI](../../../src/server_cli.cpp)与[管理 HTTP](../../../src/http_server.cpp)
共用[参数定义](../../../src/server_parameters.inc)和[更新校验](../../../src/server_settings.cpp)。
[配置与接口单测](../../../tests/moonindex_settings_test.cpp)覆盖同端口指标和管理请求、全量列表、单项更新与重置、
错误输入、就绪检查、条件修改、文件只读、重启恢复与 HTTP 回环。
[桶池](../../../tests/moonindex_bucket_pool_test.cpp)、
[内存自保](../../../tests/moonindex_local_memory_guard_test.cpp)、
[GC](../../../tests/moonindex_gc_coordinator_test.cpp)及
[目录清理](../../../tests/moonindex_directory_reconciler_test.cpp)
分别验证已创建的工作对象会读取新值。
