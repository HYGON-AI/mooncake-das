# mooncake-store-multinode-test reference

Condensed restatement of the toolkit docs for agent use.

## 1. Layout (installed package)

```
mooncake_store_multinode_test/
├── driver/mcs_ctl.py        # only entry point (console script: mcs-ctl)
├── runtime/
│   ├── env.sh               # idempotent environment probe
│   ├── env.py               # prints env.sh so a shell can `. <(python3 -m ...env)`
│   ├── holder.py            # segment provider; SIGTERM = graceful unmount
│   └── metrics_sampler.py   # master /metrics + RSS sampler
├── bench/store_kv_bench.py  # load engine
├── data/
│   ├── conf/nodes.conf.template   # inventory template (ten placeholder nodes)
│   ├── cases/               # three directions, FT/ST/RT + per-directory number
│   │   ├── functional/      # store contract, no pressure
│   │   ├── stress/          # concurrency / capacity / scale
│   │   └── reliability/     # unmount / disconnect / restart / failover
│   └── presets/*.preset     # gates + parameter overrides
└── skill/                   # this reference and SKILL.md (copied in at build time)
```

Nodes run modules from the installed package (`python3 -m mooncake_store_multinode_test...`); the
runner host runs the copied package the same way and needs no installed package. No repo checkout is
required on any node.

## 2. Node inventory and `conf ensure`

There are no tiers. `conf ensure` writes exactly one file,
`~/.config/mooncake/multinode_test/nodes.conf`, with the machines in the order given:

```bash
python3 -m mooncake_store_multinode_test conf ensure \
  --nodes 10.0.0.1,10.0.0.2,10.0.0.3 \
  --container mooncake_test_ctr
```

- `node1` is the first address, `node2` the second, and so on.
- An existing file with the same nodes/container/repo is left untouched.
- Process layouts are **not** generated here; each case carries its own `[proc]` sections.
- A case that declares a node missing from this inventory is `SKIP`ped, not failed.
- `conf list` shows the node mapping.

For a custom connection shape (scheduler access, several containers on one machine, custom ssh
aliases), edit `~/.config/mooncake/multinode_test/nodes.conf` in the shipped shape, or point
`--nodes-file` at another file. The shipped template lists ten placeholder nodes to show that the
inventory is not fixed; a case only needs the aliases it declares.

## 3. conf schema

```ini
[env]
access    = ssh             # ssh | exec
python    = python3
container = mooncake_test_ctr   # example name; use your own container
repo      = /  # default for every node

[node1 10.0.0.1]
container = -               # "-" inherits the [env] default
repo      = -

[node2 10.0.0.2]
container = -               # or override this node:
repo      = -               # container = other; repo = /workspace/other

[node3 10.0.0.3]
container = -
repo      = -
```

`container` and `repo` are required in every node section. A value of `-` inherits the `[env]`
default; any other value overrides it. The aliases must be contiguous `node1..nodeN`.

For a scheduler cluster, `access = exec` plus an `exec_cmd` template with
`{addr} {ssh} {node} {container} {repo} {workdir} {cmd} {qcmd} {python}`.

## 4. case schema

```ini
[case]
id       = FT001_put_get_verify_zcopy
title    = ...
nodes    = node1,node2,node3  ; aliases this case needs; missing ones = SKIP
gates    = smoke, release    ; gate markers (selection only)
engine   = store_kv_bench    ; the only load engine
scenario = verify_write
keyspace = client            ; client | shared (only shared_verify)

[proc master]                ; the process layout lives here, not in conf
node   = node1
listen = node1:5001

[proc holder-a]
node    = node2
listen  = node2:17800
segment = 64GiB

[proc client-1]
node   = node1
listen = node1:17813

[params]                     ; passed to store_kv_bench.py
io_api     = zcopy
value_size = 65536
nr_objects = 200000

[round-1]                    ; one section = one round, fresh cluster first
name    = 8 lanes
numjobs = 2
iodepth = 4

[check-1]
type = zero_error
```

`lanes = numjobs x iodepth`. There is no `repeat`: each `[round-N]` is one independent run and the
driver restarts master/holders before it. Round names must be unique inside the case. `[check-N]`
numbers are labels; `type` carries the semantics (see `cases/CHECKS.md` in the suite).

`nr_objects x value_size x clients` must stay under total segment
capacity, otherwise the master reports `insufficient space`.

`io_api = plain` accepts any `value_size`; `zcopy` requires it to be a multiple of 64B. Values
below 64B (and any unaligned size) therefore use `plain`; `FT005_small_value_64b_zcopy` exercises the 64B zcopy
boundary and `ST003_object_count_ceiling` uses 64B `plain` for its metadata-scale fill.

A case is self-contained by design: its nodes, process layout, fault targets and checks all live
in the same file. The file stem must equal `[case] id`, the id must match
`<PREFIX><NNN>_<lower_snake_case_name>` with a per-directory never-reused number, and
`load_cases` rejects an old `conf = ...` field or a `[proc]` whose `node` is not in the case's
`nodes` list.

## 5. checks

| type | Passes when | Main parameters |
|---|---|---|
| `bench_ran` | every round has a parseable summary, non-victim rc=0, throughput > 0 | always on |
| `fault_executed` | every declared fault was actually delivered | always on when faults exist |
| `shared_keyspace` | all processes agreed on prefix/key_size and writer ranges tile `[0,nr)` | implicit for `shared_verify` |
| `zero_error` | aggregated `error_counts` is empty | — |
| `max_p99` | worst p99 <= limit | `limit_ms` |
| `error_budget` | no forbidden/unexpected codes; failed ratio <= limit | `allow`, `forbid`, `max_failed_ratio` |
| `capacity_drop` | total capacity drops by exactly the target's segment within the window | `target`, `within`, `tolerance` |
| `throughput_scaling` | `peak/first >= min_speedup` and `last/peak >= max_regression` | `min_speedup`, `max_regression` |
| `latency_per_lane` | normalized `p99/lanes` grows at most `max_growth` | `max_growth` |
| `key_count_ceiling` | peak key count matches capacity / 1KiB per object | `expect_per_gib` / `expect_per_segment` / `expect`, `tolerance` |
| `eviction_rounds` | at least `min_rounds` evictions (master counter) | `min_rounds`, `min_drop`, `gap_sec` |
| `rss_limit` | master RSS peak within `max_mb` / `max_growth` / `max_kb_per_key` | those three |

Metric-based checks are evaluated per round (each round has its own `metrics.jsonl`); any failing
round fails the check. Full parameter/default/PASS documentation lives in the suite's `cases/CHECKS.md`.

`latency_per_lane` is used instead of an absolute p99 ratio because queueing delay grows with
concurrency (Little's law); `p99/lanes` is the scale-free signal.

## 6. presets

```ini
[preset]
gates    = smoke        ; dynamic: every case carrying this marker
duration = 10           ; seconds per round

[override RT001_holder_graceful_unmount]   ; optional per-case parameter override
duration_sec = 90
```

`gates` and `cases` are mutually exclusive in one preset. `--gate` / `--cases` at run time select
without a preset.

## 7. CLI

```bash
mcs-ctl conf list
mcs-ctl conf ensure --nodes ip1,ip2,... --container NAME
mcs-ctl check [--nodes-file PATH]
mcs-ctl cases list
mcs-ctl run [--nodes-file PATH] [--preset NAME] [--cases IDS] [--gate G]
            [--duration N] [--run-id ID]
            [--segment-size 4GiB] [--dry-run] [--detach] [--lang zh|en]
mcs-ctl report [run_id] [--lang zh|en]
```

`mcs-ctl` is the console script installed with the wheel; on the runner host the equivalent module
form is `python3 -m mooncake_store_multinode_test <cmd>` (the host uses the copied package directory
on `PYTHONPATH`).

`--nodes-file` is optional and defaults to `~/.config/mooncake/multinode_test/nodes.conf`. There is no tier inference:
the driver always uses that one inventory. Cases whose declared nodes are missing are `SKIP`ped
individually; a gate may therefore mix layouts without refusing to run.

Exit codes: `0` pass, `1` a case failed, `2` fatal/config error **or** finished with skipped
cases (incomplete), `5` environment check failed, `6` master failed to start.

## 8. Artifacts

On the driver machine, default `~/.local/share/mooncake/multinode_test/runs/<run_id>/`:

```
driver.log
plan.json       # nodes, per-case [proc] layouts, versions, case snapshot
summary.json    # verdict + per-check details
report.md       # human report (Chinese by default)
<case>/<round>/ # per-node logs, bench json and metrics pulled from /tmp
```

Remote nodes write to `/tmp/mcs-multinode-test/<run_id>/...` and the driver copies them back; nothing
is written into the repo.

`--detach` re-execs under `setsid`. Python block-buffers stdout when redirected, so an empty
`driver.log` early in the run is normal; wait for `summary.json` / `report.md`.

## 9. Safety invariants

- `.run.lock` is keyed by the node set: two runs may proceed only if their nodes do not overlap.
- `stop_all` runs in a `finally` block, so a failing case still cleans up master/holders.
- Every round rebuilds master + holders; a stale process or dataset cannot leak into the next round.
- Round `name`s and section names are validated for uniqueness before anything starts.

## 10. Adding a case

1. Pick `functional/`, `stress/` or `reliability/`, then take the next number in that directory
   (`FTnnn` / `STnnn` / `RTnnn`).
2. Copy an existing case; name the file `<id>.case`, write the same `id`, and declare
   `nodes = ...` plus the `[proc]` layout it needs.
3. Add `gates = release` (or nightly) if it belongs to a gate.
4. Add one `[round-N]` per configuration and the `[check-N]` sections from `cases/CHECKS.md`.
5. `cases list` and `run --cases <id> --dry-run` first; then a short real run.
6. Thresholds belong in the case file, never in the skill or the driver.
