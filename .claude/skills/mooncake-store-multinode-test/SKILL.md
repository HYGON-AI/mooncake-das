---
name: mooncake-store-multinode-test
description: Run and interpret the Mooncake Store multi-node test suite (functional correctness, concurrency ladder, capacity/metadata limits, reliability/fault injection). Use this skill whenever the user asks to run multi-node load/stability tests, find the concurrency knee, run the smoke/release/nightly gate, reproduce a suspected stability regression, or explain a stability test failure. Trigger on phrases like "跑多机压测", "跑稳定性测试", "跑一下 FT004_cross_node_visibility_zcopy", "跑 smoke", "跑 release 门禁", "跑 nightly", "stability test", "multinode load test", "why did the stability run fail".
---

# Mooncake Store Multi-node Test Suite

The toolkit is installed as the Python package `mooncake_store_multinode_test` inside every node
container. The runner host never installs a Python package: the package directory is copied out of a
container (default `~/.local/share/mooncake/multinode_test/mooncake_store_multinode_test/`) and run
on `PYTHONPATH`.

```text
mcs-ctl <conf|cases|check|run|report>                    # inside a container (console script)
python3 -m mooncake_store_multinode_test <cmd>           # module form, works everywhere
```

On the runner host, run the module form with the copied package directory on `PYTHONPATH`:

```bash
export PYTHONPATH=${MCS_HOME:-$HOME/.local/share/mooncake/multinode_test}${PYTHONPATH:+:$PYTHONPATH}
```

**Never copy or re-implement the driver.** This skill only knows how to drive and read it.

## Where things live

| Item | Location |
|---|---|
| skill (this file) | installed package: `<site-packages>/mooncake_store_multinode_test/skill/SKILL.md` |
| host driver | copied package dir `~/.local/share/mooncake/multinode_test/mooncake_store_multinode_test/` (on `PYTHONPATH`), run as `python3 -m mooncake_store_multinode_test` |
| node inventory | `~/.config/mooncake/multinode_test/nodes.conf` on the runner (override: `--nodes-file`, `MCS_CONF_DIR`) |
| results | `~/multinode_test/runs/<run_id>/` on the runner (override: `--out` > `MCS_OUT` > `nodes.conf` `driver_work_dir`) |

The agent usually runs on a workstation and reaches the runner by ssh:

> 我有 10.0.0.1 / 10.0.0.2 / 10.0.0.3 三个节点，容器是 mooncake_test_ctr，
> 用 .1 上容器里的 multinode test skill 跑一下 smoke，把最终报告给我。

Read the skill from the container once (`docker exec <ctr> cat .../skill/SKILL.md` through the
runner), then drive the host driver over ssh. Container names and addresses are environment-specific;
use the values the user gives you.

This is a **zero-config** flow. Do not ask the user to write a conf, and do not clone anything:

1. generate the single node inventory from the machine list;
2. `check`;
3. dry-run the gate;
4. run it;
5. read the report and answer with the verdict.

### 1. Generate the node inventory

```bash
python3 -m mooncake_store_multinode_test conf ensure \
  --nodes 10.0.0.1,10.0.0.2,10.0.0.3 \
  --container mooncake_test_ctr
```

- Writes `~/.config/mooncake/multinode_test/nodes.conf` with `node1..nodeN` in the order given.
- There is no `repo` field: the toolkit is a package, not a repo checkout. `[env]` carries
  `container_work_dir = /tmp/mcs-multinode-test` (in-container logs/results/offload root) and
  `driver_work_dir = ~/multinode_test/runs` (host result root); override with
  `--container-work-dir` / `--driver-work-dir`. The driver runs `docker exec <container>` without
  `-w`, relying on absolute paths.
- There are no tiers and no process layouts in conf; every case carries its own `[proc]` sections.
- An existing file with the same nodes/container is left untouched.
- `conf list` shows the node mapping (`node1 -> 10.0.0.1`, ...).
- A case that declares a node missing from this file is `SKIP`ped, not failed.

For a connection shape the generator cannot express (`access = exec`, several containers on one
machine, custom ssh aliases), edit `nodes.conf` by hand, or point `--nodes-file` at another file.

### 2. Check

```bash
python3 -m mooncake_store_multinode_test check
```

Per node it checks: ssh + container reachable, `mooncake` importable and same version everywhere,
`mooncake_master` present, `mooncake_store_multinode_test` installed with the same version as the host
driver, and holder/bench modules importable. Then it parses every case's `[proc]` layout.

If `check` prints `FAIL`, stop and hand the failing line plus its `remediation:` hint to the user.
Do **not** install packages into containers without being asked.

### 3. Dry-run the gate

```bash
python3 -m mooncake_store_multinode_test run --preset smoke --dry-run
```

The driver always uses the inventory (or `--nodes-file`). It prints each case's nodes and process
layout. Stop before running if 0 cases are selected or every case is `SKIP`.

### 4. Run it

```bash
python3 -m mooncake_store_multinode_test run --preset smoke --run-id smoke-20261215
```

Anything over ~5 minutes should use `--detach`. The driver re-execs itself, writes
`<out>/<run_id>/driver.log`, and returns immediately. Detached Python block-buffers stdout, so an
empty log does **not** mean it is stuck; wait for `summary.json` / `report.md` to appear.

### 5. Read the report

Results land on the runner at `<driver_work_dir>/<run_id>/` (default
`~/multinode_test/runs/<run_id>/`):

```text
report.md      human readable (Chinese by default; --lang en)
summary.json   machine readable: verdict + per-check measured values
plan.json      selection, versions, topology snapshot
<CASE>/<round>/   per-client bench JSON, logs, metrics.jsonl
```

`report.md` is Chinese by default. Answer as `通过 n / 失败 m / 跳过 k`, then one line of evidence
per failure and the report path. `SKIP` is not a pass, and exit code 2 means the run is incomplete.

## How the driver picks nodes

There is only one node inventory (`nodes.conf`, or `--nodes-file PATH`). A case names the aliases
it needs in `[case] nodes` and uses them in `[proc]`. Cases whose aliases are absent are `SKIP`ped,
with the missing aliases in the report. A gate can mix layouts; the driver rebuilds the cluster
from each case's `[proc]` sections.

## Case categories and ids

`cases/` has three directions: `function/` (the store contract, no pressure), `stress/`
(concurrency, capacity, scale) and `reliability/` (unmount, disconnect, restart, failover).
Ids are `<FT|ST|RT><NNN>_<lower_snake_case_name>` (per-directory number) and the file stem must
equal `[case] id`. Never guess an id: `cases list` prints the current allocation.

## Where to run the driver

- **On the runner host / login node, never inside the container.** The driver itself runs
  `ssh <ip> docker exec ...`; inside a container it has no ssh or docker.
- If you are already on the runner: `python3 -m mooncake_store_multinode_test ...`.
- If you are remote: `ssh <runner> "python3 -m mooncake_store_multinode_test ..."`.
- The agent's own ssh entry may be an alias (`scnh3`/`scnh4`/`scnh5`); use that alias for the outer
  ssh and pass the machine IPs to `conf ensure`.

## Preconditions

| Item | Checked by |
|---|---|
| each node reachable, container present | `check` |
| `mooncake` installed, same version on every node | `check` |
| `mooncake_store_multinode_test` installed in every container, same version as host driver | `check` |
| `mooncake_master` binary present | `check` |
| segment capacity vs. planned dataset | `run` preflight |

If `check` prints `FAIL`, stop and hand the failing line plus its `remediation:` hint to the user.
Do **not** install packages, rebuild wheels, or change system libraries.

## Gates

| Gate | Cases | Budget |
|---|---|---|
| `smoke` | every case carrying `gates` containing `smoke`: all 32 cases whose individual runtime is under 5 minutes (excludes `ST003`, `ST004`, `ST006`, `ST009`, `ST011`, `ST012`, `ST013`, and `RT016_scale_churn_repeated`) | per-case < 5 min, `node1..node3` |
| `release` | every case carrying `release`: **all 34 cases** (`FT001..FT010`, `ST001`, `ST002`, `ST004`, `ST005`, `ST007`, `ST008`, `ST010`, `RT001..RT017`) | release suite, `node1..node3` |
| `nightly` | every case carrying `nightly`: `ST003`, `ST004`, `ST006`, `ST009`, `ST011`, `ST012`, `ST013` (long-running/high-cost 3-node stress cases) | tens of minutes, `node1..node3` |

Gates are the user-facing vocabulary. `--gate` selects by the case's `gates` marker; `--cases`
selects exact ids.

## Reading the result

Read `report.md` first. It contains the run metadata, one row per case (p99, error codes, cost),
the check-by-check verdict with measured numbers, one row per round, and skipped cases with
reasons. `summary.json` is the machine-readable source of truth.

```json
{
  "verdict": {"passed": false, "complete": true,
              "failed": ["ST001_concurrency_ladder_zcopy"], "skipped": []},
  "cases": [{"id": "ST001_concurrency_ladder_zcopy", "verdict": "fail",
             "checks": [{"type": "latency_per_lane", "ok": false, "growth": 6.2}]}]
}
```

Report with numbers, not adjectives. Mention the report path.

## Fault dictionary

| Symptom | Meaning | Action |
|---|---|---|
| `no node inventory ...` | no `nodes.conf` yet | run `conf ensure --nodes ... --container ...` |
| `SKIP ... needs nodeN` | the current inventory has fewer nodes than the case declares | show the missing aliases; do not improvise a different topology |
| `missing: mooncake_store_multinode_test` | toolkit wheel not installed in that container | tell the user which container, show the remediation line |
| `toolkit version mismatch` | host copied package and container package differ | re-copy the package directory from a container (or reinstall the wheel) |
| `[matrix.*] was renamed to [round-*]` | the case predates the round model | rename the section; each round restarts the cluster |
| `two rounds share the name` / `same result directory` | round `name` or section names collide | give every round a unique `name` |
| `too few samples ... check for [metrics]` | a metric check has no `[metrics]` section | add `[metrics]` or drop the metric check |
| `-600 Client not available` | another run's `stop_all` killed this master, or master died | check `.run.lock`; never run two suites on one cluster |
| `insufficient space` in master log | dataset larger than total segment size | lower `nr_objects` or add holders |
| `MISSING=['client-x: ...']` with empty json | bench produced no summary | read that client's `.json.log` for setup errors |
| `-706` / `OBJECT_HAS_LEASE` | 10s read lease; remove inside it is refused by design | not a bug |
| `pam_slurm_adopt: no active jobs` | login requires a job allocation | allocate a job, or use `access = exec` with srun |
| `undefined symbol ... FLAGS_stop_logging_if_full_disk` | stale prebuilt wheel | environment issue; ask the user for the matching build |
| `p99` grows with lanes but `p99/lane` is flat | pure queueing, healthy | do not report as a regression |
| `qp_reclaim` fails with missing/shifted TE metrics | client/holder TE `/metrics` not scraped; needs `MC_TE_METRIC=1` + per-process port and the product wheel with TE resource gauges | use the current product wheel; do not relax thresholds |
| `qp_reclaim` fails with endpoints/QPs growing monotonically per `scale_start` (e.g. 2->3->4->5, waiting=0) | surviving client EndpointStore retains the endpoint/QP of the stopped holder; metrics are valid | report as a product endpoint-retention leak; do not relax thresholds |
| `eviction_tiering` fails `local_disk_only_keys < required` | eviction mode did not offload/free enough memory; `--eviction-min-disk-only-ratio` not met | inspect offload counters and SSD offload logs; do not claim put_end coverage proves eviction |

## Nightly stress cases

The `nightly` gate contains the long-running/high-cost 3-node stress cases (see
`cases/README.md`): cross-node all-to-all steady_rw (`ST003`), object-count ceiling (`ST004`),
heterogeneous capacity/eviction (`ST006`), cross-node tiered LOCAL_DISK reads (`ST009`), cross-node
lease contention (`ST011`), holder+client scale waves (`ST012`), and capacity pressure expansion +
node drain (`ST013`). ST004 also carries `release`; the other six carry only `nightly`. All stress
cases are now 3-node; the long cases set explicit `duration_sec`/`round_timeout_sec` (30~60 min).

## Things not to do

- Do not run two suite invocations against the same cluster at once.
- Do not edit case thresholds or case files; thresholds live in `cases/*.case`.
- Do not hand-write confs when `conf ensure` can generate them.
- Do not paste raw bench logs; quote the failing check and one or two lines.
- Do not treat a `SKIP` as a pass.

## Scope

Supported: multi-node (1..N hosts), containers or bare metal, ssh or scheduler access,
`store_kv_bench` as the load engine. Not supported: k8s, multi-tenant clusters, and cases
requiring a failpoint-enabled build (they report `SKIP` until the capability is detected).
