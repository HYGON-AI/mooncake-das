---
name: mooncake-store-stability
description: Run and interpret the Mooncake Store multi-node stability suite (correctness baseline, concurrency ladder, capacity/metadata limits, fault injection). Use this skill whenever the user asks to run multi-node load/stability tests, find the concurrency knee, run the smoke/release/nightly gate, reproduce a suspected stability regression, or explain a stability test failure. Trigger on phrases like "跑多机压测", "跑稳定性测试", "跑一下 TC-BASIC-05", "跑 smoke", "跑 release 门禁", "跑 nightly", "stability test", "multinode load test", "why did the stability run fail".
---

# Mooncake Store Stability Suite

The suite lives in `mooncake-store/tests/e2e/stability/`. One entry point:

```bash
python3 <suite>/driver/mcs_ctl.py <conf|cases|check|run|report>
```

**Never copy or re-implement the driver.** It is versioned with the repo; this skill only
knows how to drive and read it. The authoritative human docs are in
`mooncake-store/tests/e2e/stability/README.md`; `reference.md` beside this file is the condensed
agent reference.

## The normal request

> 我有 10.1.12.70 / 10.1.12.72 / 10.1.12.73 三个节点，容器是 pzm_mooncake_test_1120，
> 用 .73 上 mooncake-das 里的 stability skill 跑一下 smoke，把最终报告给我。

This is a **zero-config** flow. Do not ask the user to write a conf, and do not clone anything:

1. generate the tiers from the machine list;
2. `check`;
3. dry-run the gate;
4. run it;
5. fetch the report and answer with the verdict.

### 1. Generate the tiers

```bash
python3 <suite>/driver/mcs_ctl.py conf ensure \
  --nodes 10.1.12.70,10.1.12.72,10.1.12.73 \
  --container pzm_mooncake_test_1120 \
  --repo /workspace/mooncake-das
```

- Generates every tier the machine list can support: `s1` (1 machine), `s2` (2), `s3` (3),
  `meta3` (3; master-only + 2 x (2 holders + 2 clients)).
- A tier that needs more machines is **not generated**. An existing conf for it is renamed to
  `nodes.<tier>.conf.unavailable`, so a later run can never reach the wrong cluster.
- A hand-written conf whose topology already matches is left untouched.
- `conf list` shows the generated tiers and a `not generated (needs N machines)` section.

A tier name is not a `--conf` argument here; `conf ensure` derives all names from the layouts.

For a layout the generator cannot build (`access = exec`, several containers on one machine,
custom ports), copy the template at `conf/nodes.example.conf` (beside this skill) to
`<suite>/conf/nodes.<name>.conf`, then bind the cases you want with `conf = <name>`.

### 2. Check

```bash
python3 <suite>/driver/mcs_ctl.py check
```

With no `--conf`, it checks **every generated tier** (versions, container, repo, bench, holder)
and the case bindings. Use `check --conf s3` to check one tier.

A case bound to a known tier that was not generated is reported as `SKIP ... needs N machine(s)`,
not as a failure. An unknown tier name is config drift and fails.

### 3. Dry-run the gate

```bash
python3 <suite>/driver/mcs_ctl.py run --preset smoke --dry-run
```

`--conf` is optional. If the selected cases all belong to one generated tier, the driver infers
it and prints `conf: s3 (inferred from the selected cases)`.

Stop before running if:

- 0 cases are selected;
- every case is `SKIP` (the gate needs a tier this machine list cannot build);
- the selected cases span several **generated** tiers (the run would need two clusters at once).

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

## How the driver chooses a tier

| Situation | Behavior |
|---|---|
| `--conf s3` or `--conf <path>` | explicit override, always wins |
| No `--conf`, selected cases share one generated tier | that tier is used |
| No `--conf`, selected cases span several generated tiers | refused: split the run by tier or pass `--conf` |
| No `--conf`, no selected case has a generated tier | refused with one line per case: "tier s3 needs 3 machine(s)" |

Cases bound to a different tier than the one being run are `SKIP`, with the reason in the report.
This is how "3 IPs, a tier that needs 4" behaves: the 4-machine tier is not generated, and its
cases are skipped instead of failing.

`--conf s3` also works as a tier name; a relative path is resolved against the stability dir, so
no `cd` is required.

## Reading the user's request

| Fragment | Means | Resolution |
|---|---|---|
| `10.1.12.70`, `scnh4`, "三个节点" | machine list | `--nodes` for `conf ensure` |
| `pzm_mooncake_test_1120` | container on every machine | `--container` |
| `/workspace/mooncake-das` | repo path **inside** the container | `--repo` |
| `mooncake-das` | repo on the host | `<host-workdir>/mooncake-das` |
| `stability_test` / `mooncake-store-stability` | this suite / skill | do not look for a directory with that name |
| `Test-S-01` / `basic-05` | a case, loosely typed | `cases list` → `TC-BASIC-05` |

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
| `smoke` | `TC-BASIC-01`, `TC-BASIC-02`, `TC-BASIC-04`, `TC-CONC-01` | ~5 min, one tier (`s3`) |
| `release` | `TC-BASIC-01..06`, `TC-CONC-01`, `TC-CLNT-01/02` | ~15-20 min, one tier (`s3`) |
| `nightly` | `TC-META-01` (plus future metadata/soak cases) | tens of minutes, `meta3` |

Gates are the user-facing vocabulary. `--gate` selects by the case's `gates` marker; `--cases`
selects exact ids. `nightly` has no scheduler inside the suite; something (cron/CI) must call it.

## Reading the result

Read the local `report.md` first. It contains the run metadata, one row per case (throughput,
p99, error codes), the check-by-check verdict with measured numbers, and skipped cases with
reasons. `summary.json` is the machine-readable source of truth.

```json
{
  "verdict": {"passed": false, "complete": true,
              "failed": ["TC-CONC-01"], "skipped": []},
  "cases": [{"id": "TC-CONC-01", "verdict": "fail",
             "checks": [{"type": "latency_per_lane", "ok": false, "growth": 6.2}]}]
}
```

Report with numbers, not adjectives. Mention the local `report.md` path.

## Fault dictionary

| Symptom | Meaning | Action |
|---|---|---|
| `conf ... not found` | `--conf` got a tier name that is not generated, or a bad path | `conf list`; run `conf ensure` with the right nodes |
| `none of the selected cases has a generated tier` | the gate needs more machines than provided | show the per-case "needs N machine(s)" lines; do not improvise |
| `selected cases span tiers ...` | a gate mixes tiers and both are generated | split by tier or pass `--conf` |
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
