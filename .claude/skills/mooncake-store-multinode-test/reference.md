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
│   └── metrics_sampler.py   # per-node master /metrics + per-process TE /metrics + RSS sampler
├── bench/store_kv_bench.py  # load engine (staged at build time from product repo benchmarks/store_kv_bench.py)
├── data/
│   ├── conf/nodes.conf.template   # inventory template (ten placeholder nodes)
│   ├── cases/               # three directions, FT/ST/RT + per-directory number
│   │   ├── function/        # store contract, no pressure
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
- An existing file with the same nodes/container/container_work_dir/driver_work_dir is left untouched.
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
access             = ssh             # ssh | exec
python             = python3
container          = mooncake_test_ctr   # example name; use your own container
container_work_dir = /tmp/mcs-multinode-test  # in-container logs/results/offload root
driver_work_dir    = ~/multinode_test/runs    # host-side result root (only in [env])

[node1 10.0.0.1]
container          = -               # "-" inherits the [env] default
container_work_dir = -               # may be overridden per node

[node2 10.0.0.2]
container          = -               # or override this node:
container_work_dir = -               # container = other; container_work_dir = /data/mcs

[node3 10.0.0.3]
container          = -
container_work_dir = -
```

`container` and `container_work_dir` are required in every node section (legacy `repo` / `workdir`
fields are ignored). A value of `-` inherits the `[env]` default; any other value overrides it.
`container_work_dir` must be an absolute in-container path; `driver_work_dir` supports `~` and must
resolve to an absolute host path. The aliases must be contiguous `node1..nodeN`.

The driver runs `docker exec <container> bash -lc <cmd>` without `-w`; all business paths are
absolute, so containers without `/workspace` work. Host result root priority:
`--out` > `MCS_OUT` > `nodes.conf` `driver_work_dir` > default `~/multinode_test/runs`.

For a scheduler cluster, `access = exec` plus an `exec_cmd` template with
`{addr} {ssh} {node} {container} {container_work_dir} {cmd} {qcmd} {python}`.

## 4. case schema

```ini
[case]
id       = FT001_put_get_verify_zcopy
title    = ...
nodes    = node1,node2,node3  ; aliases this case needs; missing ones = SKIP
gates    = smoke, release    ; gate markers (selection only)
engine   = store_kv_bench    ; the only load engine
scenario = verify_write
keyspace = client            ; client | shared (shared_verify, lease_ttl,
                             ; lease_network_partition, replica_verify,
                             ; write_verify_after_fault, put_crash_after_rdma,
                             ; byte_watermark_eviction, mixed_rw, offload_scale_in,
                             ; cross_node_steady_rw, lease_contention,
                             ; tiered_cross_node_read, scale_wave_audit)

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
below 64B (and any unaligned size) therefore use `plain`; `FT001_put_get_verify_zcopy` exercises 64KiB zcopy
and `ST004_object_count_ceiling` uses 64B `plain` for its 384GiB small-key capacity ceiling / eviction hang check.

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
| `shared_keyspace` | all processes agreed on prefix/key_size and writer ranges tile `[0,nr)` | implicit for shared-keyspace scenarios |
| `zero_error` | aggregated `error_counts` is empty | — |
| `max_latency` | worst single-request latency <= limit | `limit_ms` |
| `error_budget` | no forbidden/unexpected codes; failed ratio <= limit; optional per-role budget | `allow`, `forbid`, `max_failed_ratio`; `allow_<role>`, `forbid_<role>`, `max_failed_ratio_<role>` |
| `capacity_drop` | total capacity drops by exactly the target's segment within the window | `target`, `within`, `tolerance` |
| `capacity_drop_total` | simultaneous holder faults drop the sum of their segments | `targets`, `within`, `tolerance` |
| `capacity_recovered` / `used_capacity_recovered` | capacity / allocated bytes return to baseline after an event | `within`, `tolerance`, `settle_sec` |
| `key_count_final` | final key count matches expectation | `expect`, `tolerance` |
| `replica_audit` | per-key replica audit: COMPLETE/PROCESSING, endpoints, presence, key count | `expect_complete`, `max_processing`, `min_present`, `max_present`, `match_key_count` |
| `post_fault_read` | post-fault reads all verify (present) or are all cleanly absent | `expect`, `allow` |
| `no_dirty_read` | uncommitted PROCESSING objects are unreadable (no dirty read) | `allow` |
| `processing_reaped` | PutStart reaper removes PROCESSING replicas and metadata after TTL | `allow` |
| `master_alive` | master `/metrics` reachable at round end and not stopping | — |
| `throughput_scaling` | `peak/first >= min_speedup` and `last/peak >= max_regression` | `min_speedup`, `max_regression` |
| `latency_per_lane` | normalized `p99/lanes` grows at most `max_growth` | `max_growth` |
| `key_count_ceiling` | peak key count matches capacity / 1KiB per object | `expect_per_gib` / `expect_per_segment` / `expect`, `tolerance` |
| `eviction_rounds` | at least `min_rounds` evictions (master counter) | `min_rounds`, `min_drop`, `gap_sec` |
| `rss_limit` | master RSS peak within `max_mb` / `max_growth` / `max_kb_per_key` | those three |
| `eviction_tiering` | two-round put_end/eviction SSD offload: replica histograms, byte verification, offload bytes/counters, disk-only ratio | `min_offloaded`, `min_disk_only`, `min_disk_only_ratio`, `tolerance` |
| `reader_activity` | dedicated reader of byte-watermark eviction kept probing/verifying during writes | `min_probes`, `min_active_sec`, `max_p99_ms` |
| `qp_reclaim` | surviving clients/holders return TE endpoints/QPs to baseline after every scale_stop | `tol_ratio`, `tol_abs`, `settle_sec`, `min_cycles` |
| `session_liveness` | no false suspected/offline/remount for healthy sessions | `max_remounts`, `max_suspected`, `max_offline`, `min_active` |
| `offload_scale_in` | gracefully closed offload client loses metadata/file capacity/allocated bytes; victim keys absent; survivors verified | `target`, `within`, `tolerance`, `allow`, `min_offloaded`, `max_probe_ms` |
| `offload_conservation` | SSD offload lifecycle leaves no key/accounting residue | `max_final_files` |
| `capacity_rise` | every holder scale-out on target adds exactly one segment | `target`, `within`, `tolerance` |
| `capacity_final` | final round capacity equals expected remaining segments | `expect_gib`, `tolerance` |
| `replica_distribution` | replica count/placement is correct and balanced | `expect_replicas`, `min_endpoints`, `min_share`, `max_share` |
| `fault_survived` | network fault target is still alive after restore | — |
| `namespace_isolation` | deleting one prefix namespace leaves the sibling intact | — |
| `eviction_pressure_relief` | scale-out under memory pressure adds capacity and reduces eviction | `target`, `min_pre_evicted`, `min_alloc_ratio`, `pre_window_sec`, `settle_sec`, `max_post_rate_ratio` |
| `post_verify` | deterministic sample reads back byte-for-byte after write workload | `min_verified` |
| `lease_ttl` | lease blocks remove inside TTL, allows after expiry, expired reads report LEASE_EXPIRED | — |
| `lease_partition` | partitioned lease holder returns -706, removes after TTL, absent/not stale after recovery | `allow` |
| `replica_verify` | writer fills shared range; every client reads whole range and verifies | — |
| `capacity_stable` | total capacity stays at expected value throughout active window | `expect_gib`, `tolerance` |
| `client_node_fairness` | no client node starves under all-to-all cross-node load | `min_node_ratio` |
| `lease_contention` | private lease/TTL contract and shared hotspot exercised | `min_private_reject`, `min_private_win` |
| `remote_disk_read` | cross-node LOCAL_DISK-only reads verify payloads | `min_verified` |
| `offload_accounting` | master offload counters and file-byte accounting are consistent | `min_completed` |
| `scale_wave_capacity` | holder scale wave deltas match capacity and final capacity matches | `within`, `tolerance` |
| `client_scale_wave` | dynamic client start/stop waves match expected active-client sequence | `initial_clients`, `expected` |
| `wave_data_audit` | scale waves keep payload verification clean and successful ops above floor | `min_read_success` |
| `scale_pressure_relief` | multi-holder expansion raises capacity and eases pressure eviction | `expect_rise_gib`, `within`, `tolerance`, `pre_window_sec`, `post_window_sec`, `settle_sec`, `min_pre_evicted`, `min_alloc_ratio`, `max_post_rate_ratio` |

Metric-based checks are evaluated per round (each round has its own `metrics.jsonl`); any failing
round fails the check. `ST010_session_liveness` pairs short master liveness TTLs with high-lane
`steady_rw`; its `session_liveness` check reads the `master_client_liveness_*` and
`master_remount_segment_*` metrics (plus `master.log` transition lines) to assert no suspected/
offline transition or remount. Full parameter/default/PASS documentation lives in the suite's
`cases/CHECKS.md`.

`latency_per_lane` is used instead of an absolute p99 ratio because queueing delay grows with
concurrency (Little's law); `p99/lanes` is the scale-free signal.

Scenarios used by reliability/fault cases: `write_perf` (RT004/RT015), `write_verify_after_fault`
(RT005/RT006/RT007/RT008/RT011), `put_crash_after_rdma` (RT009: PutStart + RDMA, blocked at
`during_rdma` before PutEnd, writer SIGKILLed, survivors probe PROCESSING then reaper
cleanup), `lease_network_partition` (RT013), `offload_scale_in` (RT017), `byte_watermark_eviction`
(ST005: four writers + two concurrent dedicated readers, role-aware error budget, `MCS_STOP_FILE`
writers.done), and `eviction_with_offload_tiering` (ST008: put_end + eviction rounds with SSD
offload accounting). Faults in these cases use `at_sync = <point>` instead of wall-clock `at`;
multiple faults on the same point are released together. RT009 case params
`put_start_discard_timeout_sec` / `put_start_release_timeout_sec` are appended to the master
command line (positive, release > discard). RT017's `offload_scale_in` uses `within=45s` because
master file/LOCAL_DISK accounting is cleaned by liveness offboarding (~30s after close), while
`capacity_drop` still checks the 8GiB memory segment within 20s. RT016 runs per-node per-process
TE `/metrics` scraped by the metrics sampler (`MC_TE_METRIC=1`, port `19100+idx`, gauges
`mooncake_te_*`) for `qp_reclaim` with scale cycles at 10/30/110/130/210/230s and
`settle_sec=65s`; `runtime/env.sh` exports
`MC_ENDPOINT_IDLE_TIMEOUT=${MC_ENDPOINT_IDLE_TIMEOUT:-15}` so the keepalive retires stale
endpoints/QPs (~52-57s after stop) before each check window. Without this timeout (or with
cycles too short to cover idle-timeout + retry exhaustion) surviving client endpoints grow
monotonically (e.g. 2->3->4->5, waiting=0).

## 6. presets

```ini
[preset]
gates    = smoke        ; dynamic: every case carrying this marker
duration = 300          ; seconds per round

[override RT001_client_disconnect]   ; optional per-case parameter override
duration_sec = 90
```

`gates` and `cases` are mutually exclusive in one preset. `--gate` / `--cases` at run time select
without a preset.

## 7. CLI

```bash
mcs-ctl conf list
mcs-ctl conf ensure --nodes ip1,ip2,... --container NAME
                      [--container-work-dir /tmp/mcs-multinode-test]
                      [--driver-work-dir ~/multinode_test/runs]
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

On the driver machine, default `~/multinode_test/runs/<run_id>/` (or the `driver_work_dir` from
`nodes.conf`, overridden by `MCS_OUT` / `--out`):

```
driver.log
plan.json       # nodes, container_work_dir/driver_work_dir, [proc] layouts, versions, snapshot
summary.json    # verdict + per-check details
report.md       # human report (Chinese by default)
<case>/<round>/ # per-node logs, bench json and <node>-metrics.jsonl pulled from the container
```

Remote nodes write to `<container_work_dir>/<run_id>/...` (default `/tmp/mcs-multinode-test/<run_id>/...`)
and the driver copies them back; nothing is written into a repo checkout.

`--detach` re-execs under `setsid`. Python block-buffers stdout when redirected, so an empty
`driver.log` early in the run is normal; wait for `summary.json` / `report.md`.

## 9. Safety invariants

- `.run.lock` is keyed by the node set: two runs may proceed only if their nodes do not overlap.
- `stop_all` runs in a `finally` block, so a failing case still cleans up master/holders.
- Every round rebuilds master + holders; a stale process or dataset cannot leak into the next round.
- Round `name`s and section names are validated for uniqueness before anything starts.

## 9b. Nightly stress scenarios and checks

The nightly stress cases are 3-node cases (`nodes = node1..node3`): `ST003_cross_node_steady_rw`,
`ST004_object_count_ceiling` (also release), `ST006_heterogeneous_capacity_eviction`,
`ST009_cross_node_tiered_read`, `ST011_lease_contention`, `ST012_scale_wave_client_audit` and
`ST013_pressure_drain` (ST003/ST011 use 12H/192GiB + 36C, 1800s; ST006/ST009/ST012/ST013 are the
3-node replacements for the retired 10-node heterogeneous capacity, tiered-read, scale-wave and
pressure-drain cases). Earlier placement/namespace and rolling-node-isolation cases were removed
(covered by FT007/FT008/FT009/FT010 and RT011/RT012/RT013 respectively). They are built on extra
store_kv_bench scenarios and check types:

- `cross_node_steady_rw` (`ST003_cross_node_steady_rw`, 3-node): shared keyspace warm barrier +
  all-to-all remote read verification; check `client_node_fairness`.
- `lease_contention` (`ST011_lease_contention`, 3-node): shared hotspot pool + per-client private
  keys with deterministic read-lease `-706` -> TTL expiry -> remove `0` -> reinsert; check
  `lease_contention`. Uses `lease_ttl_ms=2000` (not 200ms) so rare >200ms cross-node transfer
  stalls do not turn into spurious `-707 LEASE_EXPIRED` at high client concurrency.
- `byte_watermark_eviction` (`ST006_heterogeneous_capacity_eviction`, 3-node; replaces
  the retired 10-node heterogeneous case): heterogeneous 64-holder / 120-client shared pool;
  check `capacity_stable` plus role-aware `error_budget` and `reader_activity`.
- `tiered_cross_node_read` (`ST009`): holder and client SSD offload + `--offload_on_evict=true`,
  write pressure to evict to LOCAL_DISK, then cross-node LOCAL_DISK-only reads; checks
  `remote_disk_read` and `offload_accounting`.
- `scale_wave_audit` + dynamic holder/client `[scale.N]` (`ST012`): `initial = false` clients
  join an already-warmed shared pool, stop via SIGUSR1 with `graceful_close` summary; checks
  `scale_wave_capacity`, `client_scale_wave`, `wave_data_audit`.
- `write_perf` (`ST013`): write_wrap pressure expansion, node drain/relaunch, post-audit/post-
  verify; checks `scale_pressure_relief` (evicted/successful/attempted eviction metric
  fallback), five `capacity_drop`, `capacity_final`, `post_verify`.

Long-running nightly stress cases set explicit duration/timeout bounds (`duration_sec` and
`round_timeout_sec`; `ST004_object_count_ceiling` uses `round_timeout_sec = 7200`), so the nightly
preset `duration = 3600` does not shorten them. All current stress cases run on `node1..node3`.

## 10. Adding a case

1. Pick `function/`, `stress/` or `reliability/`, then take the next number in that directory
   (`FTnnn` / `STnnn` / `RTnnn`).
2. Copy an existing case; name the file `<id>.case`, write the same `id`, and declare
   `nodes = ...` plus the `[proc]` layout it needs.
3. Add `gates = release` (or nightly) if it belongs to a gate.
4. Add one `[round-N]` per configuration and the `[check-N]` sections from `cases/CHECKS.md`.
5. `cases list` and `run --cases <id> --dry-run` first; then a short real run.
6. Thresholds belong in the case file, never in the skill or the driver.
