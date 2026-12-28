# mooncake-store-multinode-test

Multi-node end-to-end test toolkit for Mooncake Store. The package is pure Python and follows the Mooncake Store version (`0.3.14`).

It provides three layers: a skill for agent-driven workflows, `mcs_ctl` for cluster orchestration/fault injection/evaluation/reporting, and `store_kv_bench` for the actual workload.

## Layout

```text
multinode-test/
├── pyproject.toml
├── build_toolkit.py                   # copies skill + bench, builds the wheel
├── README.md
├── .gitignore
└── mooncake_store_multinode_test/
    ├── __init__.py                    # __version__ = "0.3.14"
    ├── __main__.py                    # python3 -m mooncake_store_multinode_test
    ├── driver/mcs_ctl.py              # orchestration entry point (mcs-ctl)
    ├── runtime/                       # holder, metrics sampler, environment probe
    └── data/                          # cases, presets, nodes.conf template
```

Source-of-truth locations outside this directory:

- skill: `<repo>/.claude/skills/mooncake-store-multinode-test/`
- benchmark: `<repo>/mooncake-store/benchmarks/store_kv_bench.py`

`build_toolkit.py` stages both into `mooncake_store_multinode_test/` during the wheel build. The staged `skill/` and `bench/` directories are gitignored; `bench/` is removed from the source tree after the build.

## Build

```bash
cd mooncake-store/tests/e2e/multinode-test
python3 build_toolkit.py
```

Output:

```text
dist/mooncake_store_multinode_test-0.3.14-py3-none-any.whl
```

Requires Python 3, pip, and setuptools >= 61. Use `--skill-dir` / `--bench-file` when the repository layout differs from the default. The package depends on `mooncake>=0.3.14,<0.4`.

## Install

Install the same wheel in **every node container** (requires Mooncake and `mooncake_master` to be installed):

```bash
pip install --no-deps mooncake_store_multinode_test-0.3.14-py3-none-any.whl
```

The runner host needs the same package version on `PYTHONPATH`. Copy the installed package directory from a container:

```bash
mkdir -p ~/.local/share/mooncake/multinode_test
docker cp <container>:<site-packages>/mooncake_store_multinode_test \
  ~/.local/share/mooncake/multinode_test/
export PYTHONPATH=~/.local/share/mooncake/multinode_test
```

Alternatively, install the same wheel with `pip install --no-deps --target ~/.local/share/mooncake/multinode_test <wheel>`. Host and container versions must match; `check` verifies this.

## Usage

Run commands on the runner host (or inside a container using `mcs-ctl <cmd>`):

```bash
export PYTHONPATH=${MCS_HOME:-$HOME/.local/share/mooncake/multinode_test}${PYTHONPATH:+:$PYTHONPATH}

python3 -m mooncake_store_multinode_test conf ensure \
  --nodes 10.0.0.1,10.0.0.2,10.0.0.3 \
  --container mooncake_test_ctr

python3 -m mooncake_store_multinode_test check
python3 -m mooncake_store_multinode_test run --preset smoke --dry-run
python3 -m mooncake_store_multinode_test run --preset smoke --run-id smoke-001 --detach
python3 -m mooncake_store_multinode_test report smoke-001
```

The driver runs on the runner host and reaches each node with `ssh <ip> docker exec <container> ...`. It must not run inside a test container.

## Cases and gates

The suite currently contains **40 cases**:

- `FT001..FT010` — functional correctness
- `ST001..ST013` — stress, concurrency, capacity, and elasticity
- `RT001..RT017` — reliability and fault injection

Presets select by gate marker; a case's explicit `duration_sec` overrides the preset default.

| Gate | Cases | Default duration | Purpose |
|---|---:|---:|---|
| `smoke` | 32 | 300 s | fast per-change validation |
| `release` | 34 | 30 s | pre-release validation |
| `nightly` | 7 | 3600 s | long-running stress cases (`ST003`, `ST004`, `ST006`, `ST009`, `ST011`, `ST012`, `ST013`) |

See `mooncake_store_multinode_test/data/cases/README.md` for case details, topology, tags, and fault injection, and `mooncake_store_multinode_test/data/cases/CHECKS.md` for every check type and its parameters.

## Default paths and overrides

| Item | Default | Override |
|---|---|---|
| Node inventory | `~/.config/mooncake/multinode_test/nodes.conf` | `--nodes-file`, `MCS_CONF_DIR` |
| In-container work dir | `/tmp/mcs-multinode-test/<run_id>/...` | `nodes.conf` `container_work_dir` |
| Host result dir | `~/multinode_test/runs/<run_id>/` | `--out`, `MCS_OUT`, `nodes.conf` `driver_work_dir` |

`nodes.conf` has no repository path. It contains node addresses/aliases and container settings; every case declares its own `[proc]` layout.

## Results

Each run directory contains:

```text
<run_id>/
├── driver.log
├── plan.json
├── summary.json       # machine-readable verdict + measured values
├── report.md          # human-readable report (Chinese by default)
└── <case>/<round>/    # client summaries, logs, metrics
```

`summary.json` exposes `verdict.passed / complete / failed / skipped`. Exit code: `0` all passed, `1` failed cases, `2` incomplete run.

Temporary data in node containers is removed after collection unless `--keep-remote` is used.
