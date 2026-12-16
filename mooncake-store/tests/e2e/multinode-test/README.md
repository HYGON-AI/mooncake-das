# mooncake-store-multinode-test (toolkit)

Mooncake Store 多机测试 toolkit，纯 Python 包，版本跟随 mooncake-store（当前 `0.3.14`）。

## 组成

标准 Python 项目布局（项目目录 + 包目录，与仓库里 `mooncake-wheel/` → `mooncake/` 一致）：

```text
multinode-test/                       # 项目目录
├── pyproject.toml
├── build_toolkit.py                   # 构建入口：拷 skill → 打 wheel
├── README.md
├── .gitignore
└── mooncake_store_multinode_test/     # Python 包（import 名）
    ├── __init__.py                    # __version__ = "0.3.14"
    ├── __main__.py                    # python3 -m mooncake_store_multinode_test
    ├── driver/mcs_ctl.py              编排入口（console script: mcs-ctl）
    ├── runtime/                       holder / metrics_sampler / env.py / env.sh
    ├── bench/store_kv_bench.py        负载引擎
    └── data/                          cases / presets / conf 模板（纯数据，无 __init__.py）
```

`skill/` 不在源码里：它的唯一事实来源是仓库的 `.claude/skills/mooncake-store-multinode-test/`，
由 `build_toolkit.py` 在构建时拷进 `mooncake_store_multinode_test/skill/`（已 gitignore）。

## 安装

每个节点容器里安装 wheel（需要 `python3` 和已安装的 `mooncake`）：

```bash
pip install mooncake_store_multinode_test-0.3.14-py3-none-any.whl
```

宿主机不安装包，把包目录拷出来即可：

```bash
mkdir -p ~/.local/share/mooncake/multinode_test
docker cp <容器>:<site-packages>/mooncake_store_multinode_test \
  ~/.local/share/mooncake/multinode_test/
export PYTHONPATH=~/.local/share/mooncake/multinode_test
```

宿主机最终结构：

```text
~/.local/share/mooncake/multinode_test/
└── mooncake_store_multinode_test/
```

## 使用

宿主机（或通过 ssh）用模块形式：

```bash
python3 -m mooncake_store_multinode_test conf ensure \
  --nodes 10.0.0.1,10.0.0.2,10.0.0.3 \
  --container mooncake_test_ctr
python3 -m mooncake_store_multinode_test check
python3 -m mooncake_store_multinode_test run --preset smoke --dry-run
python3 -m mooncake_store_multinode_test run --preset smoke --run-id smoke-001 --detach
python3 -m mooncake_store_multinode_test report smoke-001
```

容器内安装 wheel 后也可以用 `mcs-ctl <cmd>`。

默认路径与覆盖：

| 用途 | 默认 | 覆盖 |
|---|---|---|
| 节点清单 | `~/.config/mooncake/multinode_test/nodes.conf` | `--nodes-file` / `MCS_CONF_DIR` |
| 结果目录 | `~/.local/share/mooncake/multinode_test/runs/<run_id>/` | `--out` / `MCS_OUT` |

## 构建

```bash
python3 build_toolkit.py
```

产物：`dist/mooncake_store_multinode_test-0.3.14-py3-none-any.whl`
