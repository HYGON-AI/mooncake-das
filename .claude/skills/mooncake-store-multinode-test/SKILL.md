---
name: mooncake-store-multinode-test
description: Run and interpret the Mooncake Store multi-node test suite (functional correctness, concurrency ladder, capacity/metadata limits, reliability/fault injection). Use this skill whenever the user asks to run multi-node load/stability tests, find the concurrency knee, run the smoke/release/nightly gate, reproduce a suspected stability regression, or explain a stability test failure. Trigger on phrases like "跑多机压测", "跑稳定性测试", "跑一下 FT005_cross_node_visibility", "跑 smoke", "跑 release 门禁", "跑 nightly", "stability test", "multinode load test", "why did the stability run fail".
---

# Mooncake Store Multi-node Test Suite

The suite lives in `mooncake-store/tests/e2e/multinode_test/`. One entry point:

```bash
python3 <suite>/driver/mcs_ctl.py <conf|cases|check|run|report>
```

**Never copy or re-implement the driver.** It is versioned with the repo; this skill only
knows how to drive and read it. The authoritative human docs are in
`mooncake-store/tests/e2e/multinode_test/README.md`; `reference.md` beside this file is the condensed
agent reference.

## The normal request

> 我有 10.0.0.1 / 10.0.0.2 / 10.0.0.3 三个节点，容器是 mooncake_multinode_test，
> 用 .3 上 mooncake-das 里的 multinode test skill 跑一下 smoke，把最终报告给我。

Container names and addresses are environment-specific. The examples above are placeholders; use
the values the user gives you. Never commit a real testbed's inventory: `conf/nodes.conf` ships with
ten placeholder nodes and `conf ensure` overwrites it in place, so restore the template before
committing with `git checkout -- <suite>/conf/nodes.conf`.

This is a **zero-config** flow. Do not ask the user to write a conf, and do not clone anything:

1. generate the single node inventory from the machine list;
2. `check`;
3. dry-run the gate;
4. run it;
5. fetch the report and answer with the verdict.

### 1. Generate the node inventory

```bash
python3 <suite>/driver/mcs_ctl.py conf ensure \
  --nodes 10.0.0.1,10.0.0.2,10.0.0.3 \
  --container mooncake_multinode_test \
  --repo /workspace/mooncake-das
```

- Writes exactly one file: `<suite>/conf/nodes.conf`, with `node1..nodeN` in the order given.
- There are no tiers and no process layouts in conf; every case carries its own `[proc]` sections.
- An existing file with the same nodes/container/repo is left untouched.
- `conf list` shows the node mapping (`node1 -> 10.0.0.1`, ...).
- A case that declares a node missing from this file is `SKIP`ped, not failed.

For a connection shape the generator cannot express (`access = exec`, several containers on one
machine, custom ssh aliases), edit `<suite>/conf/nodes.conf` by hand in the shipped shape, or point
`--nodes-file` at another file.

### 2. Check

```bash
python3 <suite>/driver/mcs_ctl.py check
```

It checks the single node inventory (versions, container, repo, bench, holder), then parses every
case's `[proc]` layout and prints one line per case. A case whose declared nodes are missing is
reported as `SKIP ... needs nodeN`; an invalid layout (no master, duplicate port, unknown alias)
fails. There is no `--conf`.

### 3. Dry-run the gate

```bash
python3 <suite>/driver/mcs_ctl.py run --preset smoke --dry-run
```

The driver always uses `conf/nodes.conf` (or `--nodes-file`). It prints each case's nodes and
process layout. Stop before running if:

- 0 cases are selected;
- every case is `SKIP` because the current inventory lacks the nodes it declares.

A gate may mix layouts freely: each case is run on its own `[proc]` layout; the driver rebuilds
the cluster before every `[round-N]`, so a multi-round case is a cold-start ladder rather than a
warm-store sequence.

### 4. Run it

```bash
python3 <suite>/driver/mcs_ctl.py run --preset smoke --run-id smoke-20261209
```

Anything over ~5 minutes should use `--detach`. The driver re-execs itself, writes
`<out>/<run_id>/driver.log`, and returns immediately. A detached Python block-buffers stdout, so
an empty log does **not** mean it is stuck; wait for `summary.json` / `report.md` to appear.

### 5. Fetch and report

The driver writes to `<repo-parent>/mcs_run_result/<run_id>/` on the host. Fetch the three small
files before answering:

```bash
scp host:<repo-parent>/mcs_run_result/<run_id>/report.md \
    host:<repo-parent>/mcs_run_result/<run_id>/summary.json \
    host:<repo-parent>/mcs_run_result/<run_id>/plan.json \
    ./mcs_run_result/<run_id>/
```

`report.md` is Chinese by default (`--lang en` for English). Answer as
`通过 n / 失败 m / 跳过 k`, then one line of evidence per failure and the local report path.
`SKIP` is not a pass, and exit code 2 means the run is incomplete.

## How the driver picks nodes

There is only one node inventory (`conf/nodes.conf`, or `--nodes-file PATH`). A case names the
aliases it needs in `[case] nodes` and uses them in `[proc]`. Cases whose aliases are absent from
the inventory are `SKIP`ped, with the missing aliases in the report. A gate can mix layouts; the
driver rebuilds the cluster from each case's `[proc]` sections.

## Case categories and ids

`cases/` has three directions: `functional/` (the store contract, no pressure), `stress/`
(concurrency, capacity, scale) and `reliability/` (unmount, disconnect, restart, failover).
Ids are `<FT|ST|RT><NNN>_<lower_snake_case_name>` (per-directory number) and the file stem must
equal `[case] id`.
Never guess an id: `cases list` prints the current allocation. Reports from before 2026-12-10
use the old `TC-<AREA>-<NN>` ids; `cases/README.md` has the legacy map.

## Reading the user's request

| Fragment | Means | Resolution |
|---|---|---|
| `10.0.0.1`, `scnh4`, "三个节点" | machine list | `--nodes` for `conf ensure` |
| `mooncake_multinode_test` | container on every machine (use the user's actual name) | `--container` |
| `/workspace/mooncake-das` | repo path **inside** the container | `--repo` |
| `mooncake-das` | repo on the host | `<host-workdir>/mooncake-das` |
| `stability_test` / `mooncake-store-multinode-test` | this suite / skill | do not look for a directory with that name |
| `Test-S-01` / `cross-node visibility` | a case, loosely typed | `cases list` → `FT005_cross_node_visibility` |

Rules:

- The skill name is a capability reference; the only thing to look up is the case id.
- Resolve case ids from `cases list`; never guess, and ask if two candidates match.
- If only a gate is given with no place, reuse the repo/nodes from the previous turn, or ask once.

## Where to run the driver

- **On the host / login node, never inside the container.** The driver itself runs
  `ssh <ip> docker exec ...`; inside a container it has no ssh or docker.
- If you are already on the host: `python3 <host-workdir>/mooncake-das/.../driver/mcs_ctl.py ...`.
- If you are remote: `ssh <host> python3 <host-workdir>/mooncake-das/.../driver/mcs_ctl.py ...`.
- The `[node] repo` in a conf is the **in-container** path (`/workspace/mooncake-das`); the
  driver path on the command line is the **host** path. They are different by design.
- The conf uses machine IPs for the driver's internal ssh. The agent's own ssh entry may be an
  alias (`scnh3`/`scnh4`/`scnh5` in this workspace); use that alias for the outer ssh, and pass
  the IPs to `conf ensure`.

## Preconditions

| Item | Checked by |
|---|---|
| each node reachable, container present, repo mounted | `check` |
| `mooncake` installed, same version on every node | `check` |
| `mooncake_master` binary, `store_kv_bench.py`, `runtime/holder.py` present | `check` |
| segment capacity vs. planned dataset | `run` preflight |

If `check` prints `FAIL`, stop and hand the failing line plus its `remediation:` hint to the user.
Do **not** install packages, rebuild wheels, or change system libraries.

## Gates

| Gate | Cases | Budget |
|---|---|---|
| `smoke` | `FT001_put_get_verify`, `FT002_put_remove_verify`, `FT004_small_value_64b`, `ST001_concurrency_ladder` | ~7 min, `node1..node3` |
| `release` | `FT001..FT006`, `ST001_concurrency_ladder`, `RT001/RT002` | ~15-20 min, `node1..node3` |
| `nightly` | `ST002_object_count_ceiling` (plus future metadata/soak cases) | tens of minutes, `node1..node3` (1 master + 4 holders + 4 clients) |

Gates are the user-facing vocabulary. `--gate` selects by the case's `gates` marker; `--cases`
selects exact ids. `nightly` has no scheduler inside the suite; something (cron/CI) must call it.

## Reading the result

Read the local `report.md` first. It contains the run metadata, one row per case (throughput,
p99, error codes), the check-by-check verdict with measured numbers, one row per round, and
skipped cases with reasons. `summary.json` is the machine-readable source of truth.

```json
{
  "verdict": {"passed": false, "complete": true,
              "failed": ["ST001_concurrency_ladder"], "skipped": []},
  "cases": [{"id": "ST001_concurrency_ladder", "verdict": "fail",
             "checks": [{"type": "latency_per_lane", "ok": false, "growth": 6.2}]}]
}
```

Report with numbers, not adjectives. Mention the local `report.md` path.

## Fault dictionary

| Symptom | Meaning | Action |
|---|---|---|
| `no node inventory ...` | `conf/nodes.conf` is missing | run `conf ensure --nodes ... --container ...` |
| `SKIP ... needs nodeN` | the current inventory has fewer nodes than the case declares | show the missing aliases; do not improvise a different topology |
| `conf = ... was removed` | an old case still binds a tier | move its process layout into the case and declare `nodes` |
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

## Things not to do

- Do not run two suite invocations against the same cluster at once.
- Do not edit case thresholds or case files; thresholds live in `cases/*.case`.
- Do not hand-write confs when `conf ensure` can generate them; use the template only for a
  custom `access = exec` / scheduler cluster.
- Do not paste raw bench logs; quote the failing check and one or two lines.
- Do not treat a `SKIP` as a pass.

## Scope

Supported: multi-node (1..N hosts), containers or bare metal, ssh or scheduler access,
`store_kv_bench.py` as the load engine. Not supported: k8s, multi-tenant clusters, and cases
requiring a failpoint-enabled build (they report `SKIP` until the capability is detected).
