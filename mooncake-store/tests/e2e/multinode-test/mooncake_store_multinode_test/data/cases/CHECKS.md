# Checks: `[check-N]` and `type`

This is the reference for everything a case may assert. It is written for people adding or
reviewing cases: the driver already knows these types, so a new case only needs the right section
and parameters.

## 1. What a check is

Every `[check-N]` section is one assertion. `N` is **only a label** — `[check-1]`, `[check-2]`
and `[check-42]` are equivalent, checks do not run in numeric order, and every section runs.
The behaviour comes from `type`:

```ini
[check-1]                 ; label only
type     = max_latency        ; what to assert
limit_ms = 1000           ; parameter of that type
```

Rules enforced at load time (`mcs-ctl cases list` / `check` / `run` fail immediately):

- `type` is mandatory and must be one of the types in this document;
- only the parameters listed for that type are accepted — a typo such as `limit` instead of
  `limit_ms` is an error, not a silent fallback to the default;
- a case may have zero checks (not recommended) or many checks; all of them must pass.

The result of each check is written to `summary.json` (`cases[].checks[]`) and to `report.md`,
with the measured value that decided the verdict.

### Implicit checks

These are added by the driver and must not be written in a case:

| Type | Added when | Fails when |
|---|---|---|
| `bench_ran` | always | a client produced no summary, exited non-zero (an ssh-transport rc=255 with a valid summary is treated as completed), `summary.ok` is false, or a round has zero throughput |
| `fault_executed` | the case has `[fault.N]` / `[scale.N]` | the number of produced results does not match the declared events per round, or any declared injection did not actually happen / restore (for example `at` is past the end of the round, or its `at_sync` barrier point was never reached) |
| `shared_keyspace` | `scenario = shared_verify`, `replica_verify`, `write_verify_after_fault`, `put_crash_after_rdma`, `byte_watermark_eviction` | clients disagree on prefix/key_size, or writer ranges do not tile `[0, nr_objects)`; when a writer is a fault victim (no summary), surviving blocks must still match their ranges and not overlap (not checked for `mixed_rw`) |

`bench_ran` and `fault_executed` are hard preconditions: without them a case cannot pass, even if
every other check is green.

## 2. Quick index

| type | Proves | Parameters (defaults) | Needs |
|---|---|---|---|
| [`zero_error`](#zero_error) | no error code anywhere | — | rounds |
| [`max_latency`](#max_latency) | longest single-request latency stays below a backstop | `limit_ms` (5000) | rounds |
| [`error_budget`](#error_budget) | only expected error codes, within a failure ratio | `allow`, `forbid`, `max_failed_ratio`, role-aware `allow_<role>`, `forbid_<role>`, `max_failed_ratio_<role>` | rounds |
| [`throughput_scaling`](#throughput_scaling) | more lanes buy throughput, and the last round does not collapse | `min_speedup` (1.5), `max_regression` (0.85) | >= 2 rounds |
| [`latency_per_lane`](#latency_per_lane) | normalized p99 does not explode with concurrency | `max_growth` (3.0) | >= 2 rounds |
| [`key_count_ceiling`](#key_count_ceiling) | peak key count matches the capacity ceiling | `expect`, `expect_per_gib`, `expect_per_segment`, `tolerance` (0.02) | `[metrics]` |
| [`eviction_rounds`](#eviction_rounds) | the store really evicts after filling up | `min_rounds` (1), `min_drop` (0.05), `gap_sec` (30) | `[metrics]` |
| [`rss_limit`](#rss_limit) | master memory stays bounded | `max_mb`, `max_growth`, `max_kb_per_key` | `[metrics]` |
| [`capacity_drop`](#capacity_drop) | each holder/client fault removes exactly one segment (all events on target) | `target`, `within` (30s), `tolerance` (0.0), `hold_final` (false) | `[metrics]` + `[fault.N]`/`[scale.N]` |
| [`capacity_drop_total`](#capacity_drop_total) | one or more simultaneous holder faults remove the sum of their segments | `targets`, `within` (60s), `tolerance` (0.02) | `[metrics]` + matching `[fault.N]` |
| [`capacity_rise`](#capacity_rise) | every holder scale-out on target adds exactly one segment | `target`, `within` (30s), `tolerance` (0.0) | `[metrics]` + `[scale.N]` |
| [`eviction_pressure_relief`](#eviction_pressure_relief) | scale-out under memory pressure adds capacity, eviction happened before and drops after | `target`, `min_pre_evicted` (1), `min_alloc_ratio` (0.5), `pre_window_sec` (20), `settle_sec` (15), `max_post_rate_ratio` (0.25) | `[metrics]` + `[scale.N]` start |
| [`post_verify`](#post_verify) | a deterministic key sample still reads back byte-for-byte after write workload | `min_verified` (1) | bench `scenario_data["post_verify"]` |
| [`offload_scale_in`](#offload_scale_in) | SSD-offload client close removes local-disk metadata/accounting and closed-client keys | `target`, `within` (20s), `tolerance` (0.15), `allow` (`MISS,-704`), `min_offloaded` (1), `max_probe_ms` (10000) | `offload_scale_in` scenario data + `[metrics]` + grace_close fault |
| [`capacity_recovered`](#capacity_recovered) | capacity returns to the full cluster total after an event | `within` (60s), `tolerance` (0.02), `settle_sec` (0) | `[metrics]` + `[fault.N]` |
| [`capacity_final`](#capacity_final) | final round capacity equals the expected remaining segments (e.g. after all clients exit) | `expect_gib`, `tolerance` (0.02) | `[metrics]` |
| [`used_capacity_recovered`](#used_capacity_recovered) | allocated/used master bytes return to baseline after a fault | `within` (60s), `tolerance` (0.05) | `[metrics]` + `[fault.N]` |
| [`key_count_final`](#key_count_final) | final master key count matches expectation (e.g. zero) | `expect` (0), `tolerance` (0) | `[metrics]` |
| [`replica_distribution`](#replica_distribution) | replica count/placement is correct and balanced | `expect_replicas`, `min_endpoints` (2), `min_share` (0.0), `max_share` (1.0) | `allocation_strategy` or `replica_verify` scenario data |
| [`replica_audit`](#replica_audit) | per-key replica status/placement audit (COMPLETE/PROCESSING/other, endpoints) | `expect_complete`, `max_processing` (0), `max_endpoints`, `min_endpoints`, `max_other`, `min_present`, `max_present`, `match_key_count` | bench `scenario_data["replica_audit"]`; `[metrics]` when `match_key_count` |
| [`post_fault_read`](#post_fault_read) | post-fault reads are all verified (present) or all cleanly absent | `expect` (present), `allow` (for absent: `MISS,-704`) | `write_verify_after_fault` scenario data |
| [`no_dirty_read`](#no_dirty_read) | uncommitted PROCESSING objects are unreadable and not dirty-read | `allow` (for read codes: `-703,-704,MISS`) | `put_crash_after_rdma` scenario data (`after_rdma` or `mid_rdma`) |
| [`processing_reaped`](#processing_reaped) | PutStart reaper removes PROCESSING replicas and ObjectMetadata | `allow` (for post-reap codes: `-704,MISS`) | `put_crash_after_rdma` scenario data (`after_rdma` or `mid_rdma`) |
| [`master_alive`](#master_alive) | master /metrics is reachable at round end and master is not stopping | — | `master_metrics_final` |
| [`session_liveness`](#session_liveness) | active clients are never misjudged suspected/offline and never remount | `max_remounts` (0), `max_suspected` (0), `max_offline` (0), `min_active` (auto: all initial client+holder sessions) | `[metrics]` + liveness/remount master metrics; optional `master.log` cross-check |
| [`fault_survived`](#fault_survived) | the target process of a network fault is still alive after restore | — | round `faults` with `alive_after` |
| [`replica_verify`](#replica_verify) | one writer fills a shared range, every client reads the whole range and verifies it | — | `replica_verify` scenario data |
| [`namespace_isolation`](#namespace_isolation) | deleting one prefix namespace leaves the sibling intact | — | `namespace_isolation` scenario data |
| [`lease_ttl`](#lease_ttl) | read lease blocks remove inside TTL, allows it after TTL, and expired reads report `LEASE_EXPIRED` | — | `lease_ttl` scenario data |
| [`lease_partition`](#lease_partition) | partitioned lease holder: `-706` inside TTL, remove after TTL, absent/not stale after recovery | `allow` (default `MISS,-704`) | `lease_network_partition` scenario data |
| [`offload_conservation`](#offload_conservation) | SSD offload lifecycle leaves no key or master accounting residue | `max_final_files` (optional) | `offload_conservation` scenario data + master metrics |
| [`eviction_tiering`](#eviction_tiering) | two-round SSD offload (put_end + eviction) accounting, byte verification and eviction proof | `min_offloaded` (1), `min_disk_only` (1), `min_disk_only_ratio` (0.0), `tolerance` (0.05) | `eviction_with_offload_tiering` scenario data + master metrics |
| [`capacity_stable`](#nightly-stress-checks) | total capacity stays at the expected value throughout the active window | `expect_gib`, `tolerance` (0.02) | `[metrics]` |
| [`client_node_fairness`](#nightly-stress-checks) | no client node starves under all-to-all cross-node load | `min_node_ratio` (0.5) | rounds `client_stats` |
| [`lease_contention`](#nightly-stress-checks) | private keys deterministically reject remove inside lease/TTL and succeed after expiry; shared hotspot competition is exercised without forbidden codes | `min_private_reject` (1), `min_private_win` (1) | `lease_contention` scenario data |
| [`remote_disk_read`](#nightly-stress-checks) | cross-node LOCAL_DISK-only reads verify payloads after offload/eviction | `min_verified` (1) | `tiered_cross_node_read` scenario data |
| [`offload_accounting`](#nightly-stress-checks) | master offload counters and SSD file-byte accounting are consistent | `min_completed` (1) | master metrics |
| [`scale_wave_capacity`](#nightly-stress-checks) | every holder scale wave changes capacity by the sum of its segments; final capacity matches the declared initial + deltas | `within` (30s), `tolerance` (0.02) | `[metrics]` + `[scale.N]` |
| [`client_scale_wave`](#nightly-stress-checks) | dynamic client start/stop waves follow the expected active-client sequence and graceful summaries | `initial_clients`, `expected` | faults + bench `scenario_data["scale_wave"]` |
| [`wave_data_audit`](#nightly-stress-checks) | scale waves keep payload verification clean and successful operations above a floor | `min_read_success` (1) | rounds `client_stats` + `scale_wave` scenario data |
| [`scale_pressure_relief`](#nightly-stress-checks) | multi-holder expansion raises capacity and reduces capacity-pressure eviction activity (evicted/successful/attempted metrics) | `expect_rise_gib`, `within` (60s), `tolerance` (0.02), `pre_window_sec` (60), `post_window_sec` (300), `settle_sec` (30), `min_pre_evicted` (1), `min_alloc_ratio` (0.5), `max_post_rate_ratio` (0.25) | `[metrics]` + `[scale.N]` start |
| [`reader_activity`](#reader_activity) | the dedicated reader of `byte_watermark_eviction` really probed the shared range during the writes | `min_probes` (1), `min_active_sec` (0), `max_p99_ms` (0 = off) | `byte_watermark_eviction` reader scenario data |
| [`qp_reclaim`](#qp_reclaim) | surviving processes reclaim RDMA endpoints/QPs back to baseline after every scale_stop | `target` (auto from scale_stop faults), `tol_ratio` (0.15), `tol_abs` (1), `settle_sec` (10), `min_cycles` (1) | per-node TE metrics (`node_metrics_local`) + `[scale.N]`/fault ts |

## 3. Round and metric semantics

- **Every `[round-N]` restarts master and holders.** Rounds are independent experiments, not
  samples of one continuous run. There is no `repeat`.
- Checks that read `[metrics]` (`key_count_ceiling`, `key_count_final`,
  `eviction_rounds`, `rss_limit`, `capacity_drop`, `capacity_drop_total`, `capacity_rise`,
  `capacity_recovered`, `capacity_final`, `used_capacity_recovered`) are evaluated **per round**: each round has
  its own `metrics.jsonl`, and the check fails if any round fails. Details list every round
  when there is more than one.
- Checks that compare rounds (`throughput_scaling`, `latency_per_lane`) use the `[round-N]`
  sequence in file order. With per-round restarts this is a **cold-start ladder**; do not compare
  its numbers with a warm-store run.
- `zero_error`, `max_latency` and `error_budget` aggregate all rounds: the failure of one round fails
  the case.
- Metric-dependent checks fail with `too few samples` when `[metrics]` is missing. That is
  deliberate: a check that cannot see its data must not pass.

## 4. Check types

### zero_error

**Proves** the bench never recorded an error code, in any client, in any round.

```ini
[check-1]
type = zero_error
```

- No parameters.
- PASS: the merged `error_counts` of every client and round is empty.
- Detail: `{"ERROR_CODE": count, ...}`.
- Common pitfall: capacity/eviction cases can legitimately produce `insufficient space` or
  eviction-related codes. If those are expected, use `error_budget` with `allow`, not a weakened
  `zero_error`.
- This says nothing about payload correctness. Pair it with `verify_write` / `shared_verify`
  scenarios or a correctness case.

### max_latency

**Proves** the worst single-request latency across clients and rounds never exceeds an absolute
backstop. `overall.lat_max_ms` is tracked on every request in the bench (independent of
`latency-sample-rate`), so a single stall/hang is visible.

```ini
[check-2]
type     = max_latency
limit_ms = 1000
```

- `limit_ms` (default `5000`): threshold in milliseconds.
- PASS: `max(overall.lat_max_ms)` over all non-victim clients and rounds `<= limit_ms`.
- Detail: `worst_ms`, `limit_ms`.
- This is the primary stall/hang backstop for cases. For concurrency scaling use
  `latency_per_lane` (which still uses p99/lane).

### error_budget

**Proves** only known error codes appear, and the failed-operation ratio stays inside a budget.

```ini
[check-3]
type             = error_budget
allow            = OBJECT_NOT_FOUND
forbid           = INTERNAL_ERROR
max_failed_ratio = 0.001
```

- `allow`: comma-separated codes that may appear.
- `forbid`: comma-separated codes that must not appear.
- `max_failed_ratio`: optional cap on `failed_kvs / kvs` over all rounds.
- Role-aware keys (when any `allow_<role>`, `forbid_<role>` or `max_failed_ratio_<role>` is
  present): the errors and failure ratio are evaluated separately for each bench role
  (`writer`, `reader`, `client`, ...). `allow_<role>` / `forbid_<role>` extend the base
  `allow` / `forbid`; `max_failed_ratio_<role>` overrides `max_failed_ratio` for that role.
  Detail becomes `{"roles": {"<role>": {...}}, "forbidden_seen": ..., "unexpected": ...}`.
  Used by `ST005_byte_watermark_eviction` (`allow_writer = -200`, `allow_reader = MISS,-704`).
- `non_target_allow` (optional): tighter fault-isolation guard. For successful `node_scope_actions`
  faults (default `network_partition`), clients whose node is **not** a fault target may report only
  these baseline codes (e.g. `MISS`); any other code on non-target nodes fails the check, even if
  it is in the global `allow`. `non_target_forbid` optionally extends the forbidden set for those
  nodes. In addition, when the bench summary carries `error_times` (per-second non-MISS error
  counts), errors are attributed **per fault window**: only clients on the node currently being
  isolated may report transient errors, within `[fault_ts - non_target_pre_sec, fault_restore +
  non_target_grace_sec]` (defaults 5s / 30s). Every node, including a node that is targeted by a
  different fault later in the same round, must stay on `non_target_allow` outside its own window.
  Detail adds `non_target` with per-node counts, `target_nodes_by_round`, and a `timeline` block
  with out-of-window `unexpected`/`forbidden_seen` counts.
- PASS: no forbidden codes, no codes outside `allow` / `forbid`, the ratio (if set) is within
  the cap, and (when configured) non-target-node clients only report `non_target_allow` codes.
- Detail: `allowed_seen`, `forbidden_seen`, `unexpected`, and the ratio when configured.
- Pitfall: code names are matched exactly as the bench reports them. Run once and read
  `summary.json` before guessing.

### throughput_scaling

**Proves** the ladder actually scales: peak throughput is meaningfully above the first round, and
the last round does not fall apart.

```ini
[check-4]
type           = throughput_scaling
min_speedup    = 1.5
max_regression = 0.85
```

- `min_speedup` (default `1.5`): `peak / first >= min_speedup`.
- `max_regression` (default `0.85`): `last / peak >= max_regression`.
- PASS: both conditions.
- Detail: `speedup_vs_first`, `last_over_peak`, the two limits.
- Requires at least 2 rounds; otherwise FAIL with `needs at least 2 rounds`.
- Pitfall: every round now starts from an empty store, so the first round also pays for
  `prepare_objects`. This is a cold-start ladder by design; thresholds may need retuning after
  changing the number of rounds or the prepare budget.

### latency_per_lane

**Proves** latency per unit of concurrency stays roughly flat, i.e. the system is queueing rather
than degrading under contention.

```ini
[check-5]
type       = latency_per_lane
max_growth = 3.0
```

- `max_growth` (default `3.0`): allowed growth of normalized p99, `last / first`.
- Normalization is `p99 / lanes`, where `lanes = numjobs * iodepth`.
- PASS: `norm[last] / norm[first] <= max_growth`.
- Detail: `growth`, `limit`, `series` (one normalized value per round).
- Requires at least 2 rounds with `lanes > 0`.
- Pitfall: absolute p99 growth is expected; do not replace this with "p99 must not grow" unless
  the lane count is fixed.

### key_count_ceiling

**Proves** the peak key count hugs the configured capacity ceiling (the store filled the memory it
was given, not less and not more).

```ini
[check-7]
type               = key_count_ceiling
expect_per_segment = 1000000
tolerance          = 0.02
```

- `expect`: absolute key count.
- `expect_per_gib`: keys per GiB of total holder segment capacity.
- `expect_per_segment`: keys per holder segment.
- `tolerance` (default `0.02`): allowed relative difference from the expectation.
- PASS: at least 5 samples and `abs(peak - expect) / expect <= tolerance`.
- Detail: `peak`, `expect`, `diff`, `tolerance`, `basis`, `segments`, `total_gib`, `samples`.
- Provide at least one of `expect` / `expect_per_gib` / `expect_per_segment`; if several are
  present the driver uses them in that order. With none, the check fails with `no expect ...`.
- Evaluated per round. This is the right check for fill + eviction cases.

### eviction_rounds

**Proves** the store actually evicts after it is full, at least a configured number of times.

```ini
[check-8]
type       = eviction_rounds
min_rounds = 3
min_drop   = 0.05
gap_sec    = 30
```

- `min_rounds` (default `1`): required number of eviction rounds.
- `min_drop` (default `0.05`): a key-count drop must be at least this fraction of the peak to
  count as one round (fallback path only).
- `gap_sec` (default `30`): drops closer together than this are merged into one round
  (fallback path only).
- PASS: at least 5 samples and at least `min_rounds` evictions.
- Primary evidence is the master's `master_successful_evictions_total`; if the counter never
  moves, the driver falls back to detecting key-count drops.
- Detail: `rounds`, `min_rounds`, `basis`, `total_evicted`, `biggest_round`, `peak_keys`,
  `first_evict_s`, `evict_window_s`, `evicted_gib`, `kvs_per_s`.
- Requires `[metrics]` and a fill-style scenario. Evaluated per round.

### rss_limit

**Proves** the master's memory stays bounded — an absolute cap, a growth cap, or a per-key budget.

```ini
[check-9]
type          = rss_limit
max_mb        = 4096
max_growth    = 0.2
max_kb_per_key = 4
```

- `max_mb`: peak RSS cap in MB.
- `max_growth`: allowed `(last - first) / first` over the round.
- `max_kb_per_key`: allowed `peak RSS * 1024 / peak key count`.
- At least one parameter must be set; all configured conditions must pass.
- Detail: `peak_mb`, `first_mb`, `last_mb`, `samples`, plus each configured limit.
- Requires `[metrics]` (the sampler records RSS alongside `/metrics`).
- Evaluated per round. The first sample of a round is taken right after master start, so
  `max_growth` measures the round, not the process lifetime across rounds.

### capacity_drop

**Proves** a holder fault really released its segment: total capacity drops by exactly that
holder's segment size within a time window.

```ini
[metrics]
interval = 1

[fault.1]
at     = 30s
action = kill
target = holder-a
signal = TERM

[check-10]
type      = capacity_drop
target    = holder-a
within    = 90s
tolerance = 0.02
```

- `target`: process name from the case's `[proc]` sections; it must own a segment — a holder, or
  a client with `global_segment_size > 0`.
- Every successful fault/scale event on `target` (excluding `scale_start`/`scale_up`/`start`) is
  checked in timestamp order. For multiple events (RT016 repeated scale cycles) each event must
  hit `before - segment_size` within `within` and before the next event on the same target; the
  detail becomes `{"target", "events": [...], "within", "hold_final"}`. A single event keeps the
  original detail shape.
- `within` (default `30s`): how long after the fault the drop may take. Segment release is
  stepped (unmount, TTL reclaim, client exit), so fault cases usually need a longer window than
  a throughput case.
- `tolerance` (default `0.0`): relative slack around the expected capacity; the driver always
  allows at least 1 byte.
- `hold_final` (default false): when true, the last capacity sample of the round must also stay
  within tolerance of `before - segment_size`. Use it when the dropped capacity must persist
  through the end of the round.
- PASS: a sample after the fault shows `before - segment_size` within `within`, and with
  `hold_final = true` the final sample still matches that value.
- Detail: `target`, `before_gib`, `expect_gib`, `hit_gib`, `hit_after_s`, `last_gib`,
  `segment_gib`, `within`, `hold_final`.
- Requires `[metrics]` **and** a matching `[fault.N]` that actually fired. Evaluated per round:
  each round has its own fault and its own timeline.

### capacity_drop_total

**Proves** a group of holder faults (for example both holders killed simultaneously) released
the sum of their segments: total capacity drops by `sum(segment_bytes(targets))` within the
window and stays there through the end of the round. Use it when one fault per holder must be
checked as a single capacity transition (128GiB -> 0 in RT007); keep `capacity_drop` for a
single target.

```ini
[check-2]
type      = capacity_drop_total
targets   = holder-a,holder-b
within    = 60s
tolerance = 0.02

[fault.1]
at_sync = written
action  = kill
target  = holder-a
signal  = KILL

[fault.2]
at_sync = written
action  = kill
target  = holder-b
signal  = KILL
```

- `targets` (required): comma-separated process names from the case's `[proc]` sections; every
  target must own a positive segment (`holder`, or a client with `global_segment_size > 0`).
- `within` (default `60s`): window measured from the latest target fault timestamp. The
  pre-fault baseline is taken from the last sample at or before the earliest target fault.
- `tolerance` (default `0.02`): relative slack around the expected capacity; the driver always
  allows at least 1 byte.
- PASS: capacity samples exist, every target has a successful `[fault.N]` with a timestamp,
  a post-fault sample reaches `before - sum(segment_bytes)` within `within`, and the last
  sample of the round stays within tolerance of that expected capacity.
- Detail: `targets`, `before_gib`, `expect_gib`, `hit_gib`, `hit_after_s`, `last_gib`,
  `segment_gib`, `within`.
- Requires `[metrics]` and a matching successful fault per target. Evaluated per round.
- Pitfall: all targets must have a fault in the same round; a missing/never-fired target makes
  the check fail rather than silently checking only the survivors.

### capacity_rise

**Proves** a scale-out event added a holder's segment: total capacity rises by exactly that
holder's segment size within a time window.

```ini
[metrics]
interval = 1

[scale.1]
at     = 10s
action = start
target = holder-c

[check-2]
type      = capacity_rise
target    = holder-c
within    = 30s
tolerance = 0.05
```

- `target`: holder proc name that has a matching `[scale.N] action = start`.
- `within` (default `30s`), `tolerance` (default `0.0`, relative slack).
- PASS: every matching scale-start event on `target` shows `before + segment_size` within `within`
  (and before the next event on the same target when repeated, as in RT016). A single event keeps
  the original detail shape; multiple events use `{"target", "events": [...], "within"}` where
  each event row carries `ok`, `event_index` and `at`.
- Detail (single event): `target`, `before_gib`, `expect_gib`, `hit_gib`, `hit_after_s`,
  `segment_gib`, `within`.

### eviction_pressure_relief

**Proves** the store really was under memory/eviction pressure before a scale-out event, and the
added holder capacity actually relieved the eviction pressure afterwards.

```ini
[check-3]
type                = eviction_pressure_relief
target              = holder-c
min_pre_evicted     = 1000
min_alloc_ratio     = 0.5
pre_window_sec      = 15
settle_sec          = 10
max_post_rate_ratio = 0.25
```

- `target` (required): holder proc name with a matching `scale_start` event.
- Metric: `master_evicted_key_count` (falls back to `master_successful_evictions_total` if the
  former is missing or flat).
- `min_pre_evicted` (default `1`): minimum cumulative evicted-key increment inside the pre-scale
  window (the last `pre_window_sec` before the event).
- `min_alloc_ratio` (default `0.5`): required peak `master_allocated_bytes /
  master_total_capacity_bytes` among samples before the event.
- `pre_window_sec` (default `20`), `settle_sec` (default `15`): late post-scale window starts at
  `event_ts + settle_sec` and runs to the last sample.
- `max_post_rate_ratio` (default `0.25`): late post-scale eviction rate must be at most this
  fraction of the pre-scale eviction rate.
- PASS per round: event and samples exist; pre-window evictions `>= min_pre_evicted`; pre-scale
  peak alloc ratio `>= min_alloc_ratio`; post-scale capacity reaches `capacity_before +
  segment_bytes` within 2% of the segment; late post rate ratio `<= max_post_rate_ratio`; final
  `master_allocated_bytes <= capacity * 1.02`; final `master_key_count > 0`.
- Detail: `target`, `metric`, `pre_evicted`, `pre_rate_keys_s`, `pre_peak_alloc_ratio`,
  `post_evicted`, `post_rate_keys_s`, `post_rate_ratio`, `capacity_before_gib`,
  `capacity_last_gib`, `last_allocated_gib`, `last_keys`, `problems`.
- Requires `[metrics]` and a `scale_start` event. Evaluated per round. Used by RT015.

### post_verify

**Proves** a deterministic sample of keys from the post-audit range is still readable with
byte-identical payloads after a write workload (for example under eviction/scale-out).

```ini
[check-5]
type         = post_verify
min_verified = 100
```

- `min_verified` (default `1`): minimum number of sampled keys whose payload verified.
- Data comes from bench `scenario_data["post_verify"]`, produced by `write_perf` with
  `post_audit = true` and `post_verify_keys = N` (driver passes `--post-verify-keys N`). The bench
  reads up to N evenly spaced keys with `get`/`get_batch` and compares payload bytes; a missing
  key (evicted) is counted as `missing` (not a mismatch).
- PASS per round: at least one block; `objects > 0`; `mismatch == 0`; `short_batch == 0`;
  `read_errors == 0`; only `MISS` is allowed in `error_codes` (mismatches/verification failures
  produce `VERIFY_FAIL`); `verified_ok >= min_verified`.
- Detail: `objects`, `verified_ok`, `missing`, `mismatch`, `short_batch`, `read_errors`, `codes`,
  `problems`. Used by RT015.

### capacity_recovered

**Proves** that after a master restart/freeze or network partition ends, the master sees the full
segment capacity again and keeps it through the end of the round.

```ini
[check-2]
type      = capacity_recovered
within    = 45s
tolerance = 0.02
```

- `within` (default `60s`): recovery window measured from the end of the event
  (`fault ts + duration + settle_sec`).
- `tolerance` (default `0.02`): relative slack around the expected total capacity.
- `settle_sec` (default `0`): extra wait after the fault ends before searching for recovery.
- PASS: a sample after the event end reaches expected total capacity within `within`, and the last
  sample of the round stays within tolerance.
- Needs `[metrics]` and a fault with `action` in `restart`, `stop`, `network_partition`,
  `network_loss`, `network_delay`.

### capacity_final

**Proves** the final total capacity at the end of the round equals the expected remaining
segments. Used by RT010 after all clients grace-close their self segments: final capacity must
be 128GiB (holder-a + holder-b still mounted, all three client segments gone).

```ini
[check-5]
type       = capacity_final
expect_gib = 128
tolerance  = 0.02
```

- `expect_gib` (required): expected final total capacity in GiB.
- `tolerance` (default `0.02`): relative slack.
- PASS: the last `master_total_capacity_bytes` sample of the round is within tolerance.
- Needs `[metrics]`.

### used_capacity_recovered

**Proves** that allocated/used master memory (`master_allocated_bytes`) rises while an object
is in a staging/PROCESSING state and returns to its pre-fault baseline after the fault reaper
cleans it up. Used by RT009 (PutStart + RDMA transfers in flight, writer killed before PutEnd).

```ini
[metrics]
interval = 1

[fault.1]
at_sync = after_rdma
action  = kill
target  = client-2
signal  = KILL

[check-2]
type      = used_capacity_recovered
within    = 40s
tolerance = 0.05
```

- Metric: `master_allocated_bytes` from `[metrics]` (`metrics.jsonl`), sampled per round.
- Event timestamp: the last successful fault of the round (`ok=true` with `ts`).

- `within` (default `60s`): how long after the event the metric must return to baseline.
- `tolerance` (default `0.05`): allowed residual relative to the observed rise
  `peak - baseline`; the driver always allows at least 1 byte.
- Baseline is the minimum sample at or before the event; peak is the maximum sample over the
  round (the staging allocation may happen shortly before the kill event).
- PASS: at least one event and metric sample exist, `peak > baseline`, a post-event sample is
  within tolerance of `baseline` within `within`, and the last sample of the round also stays
  within tolerance.
- Detail: `metric`, `baseline_mb`, `peak_mb`, `last_mb`, `hit_after_s`, `within`, `tolerance`.
- Requires `[metrics]` and at least one successful fault. Evaluated per round.

### key_count_final

**Proves** the master's key-count gauge ends at the expected value (typically zero after a full
remove, or the exact object total after a scale fill).

```ini
[check-2]
type      = key_count_final
expect    = 0
tolerance = 0
```

- `expect` (default `0`), `tolerance` (default `0`).
- For `expect == 0`, PASS requires `final <= tolerance` (absolute). For non-zero expectation,
  tolerance is relative: `abs(final - expect) / expect <= tolerance`.
- Reads the last `master_key_count` sample produced after the driver's post-client metrics settle
  wait. Evaluated per round.

### replica_distribution

**Proves** every object in `allocation_strategy` has the expected number of memory replicas on
distinct holder transport endpoints AND the replicas are balanced across holders.

```ini
[check-2]
type            = replica_distribution
expect_replicas = 2
min_endpoints   = 2
min_share       = 0.4
max_share       = 0.6
```

- `expect_replicas`: expected memory replica count per object.
- `min_endpoints` (default `2`): minimum distinct `transport_endpoint` values observed.
- `min_share` (default `0.0`), `max_share` (default `1.0`): allowed per-endpoint share of all
  observed replicas.
- PASS: objects written, zero bad layouts (wrong replica count or duplicate endpoint per key),
  zero shared-endpoint objects, and endpoint count/share satisfy the limits.
- Data comes from each client's bench `scenario_data["allocation"]`.

### replica_audit

**Proves** the post-workload replica metadata is healthy: no PROCESSING residue, the expected
number of COMPLETE memory replicas per key, and complete replicas only on the expected number
of endpoints (for example only holder-a after holder-b was removed). Data is a per-key
`batch_get_replica_desc` audit written by the bench into `scenario_data["replica_audit"]`
(`write_perf` with `post_audit = true`, or the `write_verify_after_fault` writer).

```ini
[check-4]
type             = replica_audit
expect_complete  = 1
max_processing   = 0
max_endpoints    = 1
min_present      = 64
max_present      = 64
match_key_count  = true
```

- `expect_complete` (optional): if set, every audited key must have exactly this many COMPLETE
  memory replicas (`complete_counts` must map only this count over all `objects`).
- `max_processing` (default `0`): maximum total PROCESSING memory replicas observed via
  descriptor status. (The product currently hides PROCESSING objects from
  `GetReplicaList`, so `match_key_count = true` is the complement that detects hidden
  PROCESSING key metadata; see below.)
- `max_other` (optional): maximum total replicas whose status is neither COMPLETE nor
  PROCESSING (`other_replicas`); use `max_other = 0` to forbid invalid/unknown replica status.
- `max_endpoints` (optional): maximum number of distinct endpoints across COMPLETE replicas
  (`len(endpoints_complete) <= max_endpoints`).
- `min_endpoints` (optional): minimum number of distinct endpoints across COMPLETE replicas
  (`len(endpoints_complete) >= min_endpoints`); e.g. RT008 requires both holders.
- `min_present`, `max_present` (optional): bounds on the number of audited keys that have at
  least one replica descriptor (`present`).
- `match_key_count` (optional boolean, default false): requires the last `master_key_count`
  sample of the round to equal the audited `present` total. Because PROCESSING-only objects
  are counted by `master_key_count` but rejected/hidden by `batch_get_replica_desc`, a surplus
  detects hidden PROCESSING metadata (used by RT004 where the final key count is not a
  fixed constant). Requires `[metrics]`.
- PASS: at least one audit block, `objects > 0`, `query_errors == 0`, `processing <= max_processing`,
  `other <= max_other` when configured, `present` within the configured bounds, complete counts
  exact when `expect_complete` is set, endpoint count within `min_endpoints` / `max_endpoints`,
  and (when enabled) `master_key_count == present`.
- Source notes: a `write_verify_after_fault` **writer** always audits. With `post_audit = true`
  and optional `post_audit_actor = client-1`, a surviving observer audits the shared range after
  the post-fault read (used by RT008 when the writer was killed). `mixed_rw` with
  `post_audit = true` audits after the workload (and `post_audit_settle_sec` wait) over
  `post_audit_start` / `post_audit_objects` (RT010's whole shared range).
- Data can come from multiple clients in one round (e.g. write_perf audits each client's own
  key range); counts are summed. Detail: `objects`, `present`, `complete`, `processing`,
  `other`, `complete_counts`, `processing_counts`, `endpoints`, `query_errors`,
  `master_key_count` (when matched), `problems`, `examples`.
- Pitfall: `expect_complete = 1` on a two-replica case is valid only after one holder's
  replicas are removed; it must not be used before the fault.

### replica_verify

**Proves** a shared-key range written by one designated client is readable byte for byte by every
client, not just by the writer or one holder-local reader.

```ini
[check-3]
type = replica_verify
```

- No parameters.
- Uses the `replica_verify` scenario with `keyspace = shared` and `shared_writers = client-2`.
  The writer writes `[0, nr_objects)` with `memory_replica_num` replicas; after the `written`
  barrier every client (including the writer) reads the whole range and verifies every payload.
  The writer also runs `batch_get_replica_desc` over all keys and records `scenario_data["allocation"]`,
  so pair this with [`replica_distribution`](#replica_distribution) to require two COMPLETE memory
  replicas on distinct holder endpoints.
- PASS: exactly one writer block is present, every client block has `read_ok` with
  `read_successful == objects_expected` and zero misses / verify failures, and the writer's
  `write_ok` has zero failed writes.
- Data comes from `scenario_data["replica_verify"]`; `shared_keyspace` is also checked implicitly.

### post_fault_read

**Proves** the post-fault read phase of `write_verify_after_fault` behaves correctly for every
client: either all keys are present and byte-verified (`present`, RT005/RT006) or all keys are
cleanly absent with only not-found error codes (`absent`, RT007). Data comes from each
client's bench `scenario_data["post_fault_read"]` block, produced by raw `get_into` probes after
the fault barrier and wait.

```ini
[check-2]
type   = post_fault_read
expect = absent
allow  = MISS,-704
```

- `expect` (default `present`): `present` or `absent`.
- `allow` (only for `absent`, default `MISS,-704`): comma-separated failure codes permitted;
  every key must fail with one of these codes (for example `-703` or `-801` fails the check).
- For `expect = present`: PASS requires per client `read_successful == objects_expected`,
  `read_verified_ok == objects_expected`, `read_failed == 0`, `read_misses == 0`,
  `read_verify_failures == 0`, `dirty_reads == 0`, and no error codes.
- For `expect = absent`: PASS requires per client `read_successful == 0`,
  `read_verified_ok == 0`, `read_failed == objects_expected`, `read_verify_failures == 0`,
  `dirty_reads == 0`, every failure code in `allow`, and total error codes equal
  `objects_expected` (one failed read per key).
- Requires at least one client block with `objects_expected > 0`; every client must pass.
- Detail: `clients`, `objects`, `success`, `verified_ok`, `failed`, `misses`,
  `verify_failures`, `dirty_reads`, `expect`, `codes`, `problems`.

### no_dirty_read

**Proves** that after a writer completed PutStart and was killed before PutEnd while RDMA
transfers were in flight, the uncommitted objects remained PROCESSING and unreadable: no client
got a successful/dirty read, complete replicas are absent, and reads return not-ready/missing
codes. Data comes from observer blocks in `scenario_data["put_crash"]["during"]`
(`put_crash_after_rdma` scenario). `put_crash_phase = mid_rdma` (RT009) uses the
`during_rdma` barrier while the writer's RDMA transfer loop is still running; the writer reaches
the pre-PutEnd barrier, so `after_rdma_barrier` is true and `barrier_point` /
`put_crash_phase` record which phase ran.

```ini
[check-2]
type  = no_dirty_read
allow = -703,-704,MISS
```

- `allow` (default `-703,-704,MISS`): permitted read failure codes; `-703` is
  `REPLICA_IS_NOT_READY`, the direct PROCESSING evidence in the current product. Because
  `GetReplicaList` hides PROCESSING objects, descriptor-based `processing_replicas` may be 0
  while `read_error_codes["-703"] > 0`; either is accepted as PROCESSING evidence.
- PASS per observer block: `objects > 0`, `after_rdma_barrier` is true,
  `processing_replicas + read_error_codes["-703"] > 0`, `complete_replicas == 0`,
  `query_errors == 0`, `read_success == 0`, `dirty_reads == 0`, `read_verify_failures == 0`,
  `read_failed == objects`, every failure code is in `allow`, and total failure codes equal
  `objects`.
- Detail: `clients`, `objects`, `processing_replicas`, `complete_replicas`, `read_success`,
  `read_failed`, `dirty_reads`, `codes`, `problems`.

### processing_reaped

**Proves** the master PutStart reaper (`DiscardExpiredProcessingReplicas`, after the short
`put_start_discard_timeout_sec` / `put_start_release_timeout_sec` set by the case) removed all
PROCESSING replicas and ObjectMetadata: no descriptors remain, every read fails cleanly as
`-704`/`MISS`. Data comes from observer blocks in `scenario_data["put_crash"]["after"]`
(both `put_crash_phase = after_rdma` and `mid_rdma`; see `no_dirty_read`).

```ini
[check-3]
type  = processing_reaped
allow = -704,MISS
```

- `allow` (default `-704,MISS`): permitted post-reap read failure codes.
- PASS per observer block: `objects > 0`, `present == 0`, `processing_replicas == 0`,
  `complete_replicas == 0`, `query_errors == 0`, `read_success == 0`, `dirty_reads == 0`,
  `read_verify_failures == 0`, `read_failed == objects`, every failure code in `allow`, and
  total failure codes equal `objects`.
- Pair with `key_count_final` (`expect = 0`) and `used_capacity_recovered` to cover metadata
  and allocated-memory cleanup.
- Detail: `clients`, `objects`, `present`, `processing_replicas`, `complete_replicas`,
  `read_success`, `read_failed`, `dirty_reads`, `codes`, `problems`.

### master_alive

**Proves** the master survived the fault and is still serving at the end of the round.

```ini
[check-6]
type = master_alive
```

- No parameters.
- PASS per round: the end-of-round master `/metrics` snapshot contains
  `master_total_capacity_bytes` (the master answered) and, when exposed,
  `master_stopping == 0`.
- Detail: `metrics_reachable`, `master_stopping`, `metrics_keys`.
- Note: the snapshot is taken after the metrics sampler is stopped, so a crashed master fails
  with an empty snapshot.

### session_liveness

**Proves** healthy high-concurrency clients are not misjudged by the master's
client-liveness scanner and are never forced to remount (#6155 / MC-ST-08).

```ini
[check-2]
type          = session_liveness
max_remounts  = 0
max_suspected = 0
max_offline   = 0
```

- Parameters: `max_remounts` (0), `max_suspected` (0), `max_offline` (0),
  `min_active` (0 = auto: number of initial `client-*` and `holder-*` procs,
  i.e. every mounted liveness session).
- Data sources: `[metrics]` samples **inside the active client serving window**
  (`clients_started_ts..clients_done_ts`, converted with the round clock offset;
  post-exit samples are ignored because an exited client stops pinging while
  its liveness record can remain until the master TTL sweep), reading
  `master_client_liveness_active_clients`,
  `master_client_liveness_suspected_clients`,
  `master_client_liveness_offline_clients`,
  `master_client_liveness_suspected_transitions_total`,
  `master_client_liveness_recoveries_total`,
  `master_client_liveness_offline_transitions_total`,
  `master_remount_segment_requests_total`,
  `master_remount_segment_failures_total`, plus the round's `master.log`
  counts of `action=client_liveness_suspected|offline|recovered` read before
  the post-workload settle window when readable.
- PASS per round: all required metrics are present in the window;
  suspected/offline gauge peaks and their transition counters are
  `<= max_suspected` / `<= max_offline`; recoveries are `<= max_suspected`;
  the peak active liveness gauge is `>= min_active`; remount requests and
  failures do not increase above their baseline once all sessions are active
  (the first in-window sample with `active >= min_active`; initial mounting
  may be counted by the metric before that point), i.e. delta `<= max_remounts`;
  and `master.log` (when available) has no more suspected/offline/recovered
  lines than the same thresholds.
- Benchmark crashes (`rc=134`, missing summary) are caught by the implicit
  `bench_ran` check; pair with `zero_error`, `max_latency` and `master_alive`.
- Detail: sample count, active gauges/peak vs expected minimum, suspected and
  offline peaks/transitions, recoveries, remount requests/failures, ping
  request count, printed `master_log` counts and `problems`.
- Pitfall: this check owns the *false positive* direction. Genuine loss/cleanup
  after a crash or partition is a different contract, covered by RT001/RT011/
  RT012; do not relax these thresholds to accommodate a real fault.

### fault_survived

**Proves** a network fault target (for example holder-b or client-3 under
`network_partition`) was not killed: the driver checks that the target process
is still discoverable after the qdisc is restored.

```ini
[check-7]
type = fault_survived
```

- No parameters.
- Only successful `network_*` faults of the round are considered; other fault
  actions (kill/stop/restart/scale) do not satisfy this check.
- PASS: at least one successful network fault exists in the round and every
  such fault result has `alive_after == true`.
- Detail: `targets`, `alive_after`, `problems`.
- Pitfall: a fault that failed to inject/restore already fails
  `fault_executed`; pair `fault_survived` with capacity/post-fault checks to
  prove the process survived without unmounting.

### namespace_isolation

**Proves** two key-prefix namespaces are independent: deleting one with `remove_by_regex` leaves
zero residue in it and the sibling namespace reads back byte-for-byte.

```ini
[check-2]
type = namespace_isolation
```

- No parameters.
- PASS: every client wrote both namespaces (`objects_a > 0` and `objects_b > 0`),
  `remove_rc >= 0` (`remove_by_regex` returns the number of removed keys, 0 is a valid
  empty-delete result; negative values are errors), `removed_leftover == 0`,
  `kept_missing == 0`, `kept_mismatches == 0`.
- Data comes from `scenario_data["namespace"]`; each client owns one namespace pair on the shared
  master. Note the default master's `remove_all` is tenant-wide; this scenario uses the
  prefix-scoped `remove_by_regex` path.

### lease_ttl

**Proves** the read-lease contract end to end: a non-forced remove inside the lease is refused with
`-706 OBJECT_HAS_LEASE`, succeeds after the TTL, and a read whose lease expires during transfer
returns a lease-expiry code (`-707 LEASE_EXPIRED` or the newer dedicated
`-70701 BATCH_GET_LEASE_EXPIRED` on the batch path) rather than `-801 CHECKSUM_MISMATCH`.

```ini
[check-2]
type = lease_ttl
```

- No parameters.
- Uses the `lease_ttl` scenario with `keyspace = shared`, three clients (`probe_reader`,
  `writer`, `reader_batch`), `io_api = zcopy`, and checksum verification enabled
  (`MOONCAKE_STORE_CHECKSUM=1`, injected by the driver). Set `lease_ttl_ms` in `[params]`; the
  driver also passes `--default_kv_lease_ttl=<lease_ttl_ms>` to the master so both sides agree.
  `lease_overwrite_gap_ms` (default 50) delays the writer's in-place upsert past lease expiry.
- PASS: probe's small-key `get_into` verifies bytes; immediate `remove` returns `-706` and the key
  still exists; after `lease_ttl_ms + 0.35s` `remove` returns `0` and the key is gone; writer's
  basic put, big put and overwrite upsert all return `0`; `get_into` and `batch_get_into` on the
  large key during the concurrent in-place overwrite with an expired lease both return a lease-expiry
  code (`-707` or `-70701`), never `-801`.
- Data comes from `scenario_data["lease"]`. The large key is written with one memory replica so
  the overwrite deterministically targets the buffer being read; the small key uses the case's
  `memory_replica_num` (2 in FT006).
- Pitfall: without checksum verification the old check order still returns `-707`; do not disable
  `MOONCAKE_STORE_CHECKSUM`. A small object transfers too fast for the lease to expire during the
  transfer.

### lease_partition

**Proves** the read-lease contract across a network partition of the lease
holder: inside the TTL a non-forced remove from another client is refused with
`-706 OBJECT_HAS_LEASE` and the key stays present/readable; after TTL the
master allows the remove even while the holder is still partitioned; after the
network recovers the partitioned client cannot read back a deleted/resurrected
key and must observe an absence code.

```ini
[check-2]
type  = lease_partition
allow = MISS,-704
```

- `allow` (default `MISS,-704`): accepted absence codes for the probe read
  after remove and for the lease holder's post-recovery read.
- Uses the `lease_network_partition` scenario with `keyspace = shared` and
  three clients (`probe_remover`, `writer`, `lease_holder`), `io_api = zcopy`,
  `MOONCAKE_STORE_CHECKSUM=1` (injected by the driver), `lease_ttl_ms` and
  `lease_partition_sec` in `[params]`. The driver passes
  `--default_kv_lease_ttl=<lease_ttl_ms>` to the master and
  `--lease-partition-sec` / `--lease-recovery-margin-sec` to the clients.
  Sync points: `start`, `key_written`, `lease_acquired`, `lease_removed`.
  The network fault uses `at_sync = lease_acquired` and `barrier_wait =
  inject`, so `lease_acquired.go` is released once tc is installed while the
  fault worker keeps the partition active for `duration` and restores it later.
- PASS per round: writer `put_rc == 0` and `read_ok`; probe
  `remove_inside_rc == -706` with `inside_exist == 1` and `inside_read_ok`;
  probe `remove_after_rc == 0` with `after_exist == 0` and its read code in
  `allow`; lease holder initial `lease_get_ok`, `stale_reads == 0`, and
  `post_recovery_absent` with final code in `allow`.
- Detail: `ttl_ms`, `partition_sec`, `remove_inside_rc`, `inside_exist`,
  `inside_read_ok`, `remove_after_rc`, `after_exist`, `post_recovery_codes`,
  `post_recovery_final_rc`, `stale_reads`, `writer_read_ok`, `problems`.
- Data comes from `scenario_data["lease_partition"]` of all three roles. The
  network-partitioned `lease_holder` is a fault victim for throughput/error
  aggregation, but the driver still reads its summary scenario data so this
  check can judge its post-recovery read.
- Pitfall: if the lease holder's recovery sleep is shorter than the fault's
  `duration`, its read happens while still partitioned; keep
  `lease_partition_sec` equal to `[fault.N] duration` and
  `lease_recovery_margin_sec` positive.

### offload_conservation

**Proves** the SSD offload lifecycle is accounted end to end: all keys offloaded, readable, upsert
not blocked, a deleted key does not resurrect, and `remove_all` leaves no master key and no leaked
master SSD file-size accounting.

```ini
[check-2]
type = offload_conservation
# optional: max_final_files = 0
```

- Ordinary-object SSD buckets are not physically wiped by `remove_all`: the product keeps them until
  disk watermark eviction, so retained bucket files are expected. `max_final_files` is an optional
  cap (omitted = no cap) on files remaining per client offload directory after `remove_all` +
  heartbeat settle; hidden backend files such as `.mooncake_local_disk.lock` are not counted.
- PASS: every client reported offload ready with keys offloaded, actually produced offload files
  (`peak_files > 0`), `remove_all_rc >= 0`, zero read miss/mismatch, `upsert_ok`,
  `removed_one_ok` with `resurrected == 0`, zero `final_present`, optional
  `final_files <= max_final_files`, and master's `master_allocated_file_size_bytes` gauge (sampled
  at the end of the round) is back to `0`.
- Data comes from `scenario_data["offload"]` and `master_metrics_final`; scenario is
  `offload_conservation` with master `--enable_offload=true`, client `--enable-ssd-offload`, and
  per-client offload paths managed by the driver. Each client must own a memory segment (or the
  case must configure holder offload) so the master enqueues offload to a client that mounted a
  local disk segment.

### offload_scale_in

**Proves** a gracefully closed SSD-offload client's memory segment, LOCAL_DISK replica metadata
and master file-segment accounting are cleaned up, while surviving clients keep serving and
closed-client-only keys read back cleanly as absent.

```ini
[check-3]
type          = offload_scale_in
target        = client-3
within        = 45s
tolerance     = 0.15
allow         = MISS,-704
min_offloaded = 1
max_probe_ms  = 10000
```

- `target` (default: first successful `grace_close` fault target): client proc name that received
  `grace_close`.
- `within` (default `20s`; RT017 sets `45s`): window after the grace_close signal time for
  master file-capacity and allocated-file-bytes reduction.  The memory segment unmounts on
  `store.close()` (covered by `capacity_drop`), but master LOCAL_DISK metadata/accounting
  offboarding runs after the client liveness offline transition (~30s in RT017), so the
  file-accounting window must allow that liveness window.
- `tolerance` (default `0.15`): relative slack around the expected 1/N local-disk capacity share.
- `allow` (default `MISS,-704`): accepted absence codes for closed-client key probes.
- `min_offloaded` (default `1`): minimum LOCAL_DISK key count before close.
- `max_probe_ms` (default `10000`): maximum single victim-key probe latency (detects hangs).
- Data: `scenario_data["offload_scale_in"]` blocks from the `offload_scale_in` scenario plus
  `[metrics]` (`master_total_file_capacity_bytes`, `master_allocated_file_size_bytes`) and a
  successful `grace_close` fault. Roles come from `MCS_OFFLOAD_SCALE_ROLE` (`closing`,
  `auditor`, `survivor`).
- PASS per round: exactly one closing block with `offload_ready`, `offloaded_keys >=
  min_offloaded`, `local_disk_keys >= min_offloaded`, `peak_files > 0`, pre-close reads verified
  and `closed == true`; every survivor block (`role != closing`) has `own_read_ok` with zero
  missing/mismatch/processing/other/query_errors; the auditor block's victim range has
  `victim_present == 0`, `victim_local_disk_replicas == 0`, no processing/other/query errors,
  `victim_probe.absent_ok == victim_objects`, `dirty_reads == 0`, `error_count == 0`, only codes
  in `allow`, and `max_probe_ms <= max_probe_ms`; master file capacity drops from before to the
  expected `before * (N_clients - 1) / N_clients` within tolerance inside `within` and at the
  end; `master_allocated_file_size_bytes` drops by at least half the victim offloaded bytes
  inside `within` and stays reduced by at least 25% at the end; the post-close `master_key_count`
  timeline contains a sample equal to the sum of surviving clients' audited `own_present`
  (the last sample may be lower if survivors exit later; no closed-client metadata leak).
- Boundary when no LOCAL_DISK-only key can be exposed (`local_disk_only_keys == 0`): the check
  still requires victim LOCAL_DISK metadata absent and every victim key absent, and records
  `boundary = "no LOCAL_DISK-only key exposed; verified no stale LOCAL_DISK metadata remains ..."`
  in the detail instead of faking a key. When `local_disk_only_keys > 0` the boundary records
  `local_disk_only_keys_probed`.
- Physical bucket files may remain on disk: RemoveAll/close drops master metadata; this check
  judges master-side exposure/accounting, not leftover files in the client offload directory.
- Details: `target`, `offloaded_keys`, `local_disk_keys`, `local_disk_only_keys`, `peak_files`,
  `victim_objects`, `victim_present`, `victim_local_disk_replicas`, `victim_probe_absent`,
  `victim_probe_codes`, `max_probe_ms`, `survivors`, `file_capacity_before`,
  `file_capacity_after`, `file_capacity_expected_after`, `allocated_file_before`,
  `allocated_file_after`, `survivor_present`, `master_key_count_final`, `boundary`, `problems`.
- Pitfall: `offload_scale_in` needs the metrics sampler to keep `master_total_file_capacity_bytes`
  and `master_allocated_file_size_bytes`, and one `[metrics]` section.

### Nightly stress checks

- `capacity_stable`: `[metrics] master_total_capacity_bytes` samples inside the active client
  window (after a 30s mount ramp) must all stay within `tolerance` of `expect_gib`.
- `client_node_fairness`: per-client `kvs` are aggregated by `proc -> node`; every node with
  initial clients must have total kvs >= `min_node_ratio * median(node totals)` and > 0.
- `lease_contention`: aggregates `scenario_data["lease_contention"]` counters from all clients:
  `private_reject_706 >= min_private_reject`, `private_win_after_ttl >= min_private_win`,
  `private_early_remove == 0`, `private_verify_failures == 0`,
  `shared_verify_failures == 0`, forbidden code map empty, and the shared hotspot path was
  exercised (`shared_miss + shared_706 + shared_win > 0`).
- `remote_disk_read`: aggregates `scenario_data["tiered_cross_node"]`: every client's offload
  wait was ready, LOCAL_DISK-only samples > 0, remote LOCAL_DISK-only candidates > 0,
  `remote_verified >= min_verified`, and `remote_missing == remote_mismatch == 0`.
- `offload_accounting`: master final metrics require `completed >= min_completed`,
  `enqueued >= completed`, zero failed/cancelled/enqueue-rejected, and
  `0 < allocated_file_size_bytes <= 1.01 * total_file_capacity_bytes`.
- `scale_wave_capacity`: groups successful `scale_start`/`scale_stop` events by scheduled `at`
  time; each wave's capacity must change by the sum of that wave's signed holder segment bytes
  within `tolerance`/`within`; final capacity must equal initial procs + net deltas.
- `client_scale_wave`: filters successful client-role scale events, applies them by `at` wave
  to `initial_clients`, and requires the resulting sequence to equal `expected`; requires
  failed client scale events to be empty, `joined_running` summary blocks to match the number
  of dynamic clients started, and `graceful_closed` summary blocks to match clients stopped.
- `wave_data_audit`: requires `scale_wave` scenario blocks, zero verify failures, and
  successful kvs (`total - failed`) >= `min_read_success` across initial and dynamic clients.
- `scale_pressure_relief`: the holder expansion wave with the largest segment rise must add
  `expect_rise_gib` capacity within `within`/`tolerance`; before expansion the allocation
  ratio must reach `min_alloc_ratio` and eviction activity must be present in the
  `pre_window_sec` window; after `settle_sec` the post-window eviction rate must be at most
  `max_post_rate_ratio` of the pre-window rate. Metric selection tries
  `master_evicted_key_count`, then `master_successful_evictions_total`, then
  `master_attempted_evictions_total` and picks the first with sufficient pre-window activity
  (product behavior under replica fallback can leave successful evictions flat while
  attempted evictions track capacity pressure).

## 5. Choosing checks for a new case

| The question the case asks | Checks to use |
|---|---|
| "Does the basic operation work at all?" | `zero_error` + `max_latency` |
| "Is the payload intact?" | correctness scenario (`verify_write` / `shared_verify`) + `zero_error` |
| "Does concurrency scale?" | `throughput_scaling` + `latency_per_lane` + `max_latency` |
| "Did we hit the configured capacity?" | `key_count_ceiling` |
| "Did the store actually evict?" | `eviction_rounds` (usually with `error_budget`, because eviction can surface expected codes) |
| "Did the unmount release the segment?" | `capacity_drop` + `fault_executed` (implicit) |
| "Did all holders' segments release together?" | `capacity_drop_total` + `fault_executed` (implicit) |
| "Are present keys readable after the fault?" | `post_fault_read` (`expect = present`) + `error_budget` |
| "Are deleted objects really gone after both holders die?" | `post_fault_read` (`expect = absent`), `key_count_final`, `capacity_drop_total`, `master_alive` |
| "Is any replica left in PROCESSING / wrong placement?" | `replica_audit` (use `match_key_count` to catch hidden PROCESSING metadata) |
| "Did the uncommitted PutStart path stay invisible and get reaped?" | `no_dirty_read` + `processing_reaped` + `used_capacity_recovered` + `key_count_final` (RT009 `mid_rdma`) |
| "Did a client graceful close unmount its segment without stopping peers?" | `capacity_drop` (target = client) + `error_budget` + `max_latency` + `replica_audit` (`max_processing = 0`, `max_other = 0`) + `capacity_final` (holders remain, e.g. 128GiB) + `master_alive` |
| "Does scale-out under memory pressure really relieve eviction?" | `capacity_rise` + `eviction_pressure_relief` + `capacity_final` + `replica_audit` + `post_verify` + `error_budget` + `master_alive` |
| "Does repeated scale start/stop on one endpoint leak capacity, replicas or RDMA resources?" | `capacity_rise` + `capacity_drop` (multi-event) + `capacity_final` + `replica_audit` (`max_processing = 0`, `max_other = 0`, `max_endpoints`) + `qp_reclaim` + `error_budget` + `master_alive` |
| "Does closing an SSD-offload client clean master LOCAL_DISK metadata/accounting?" | `capacity_drop` + `offload_scale_in` + `error_budget` + `max_latency` + `master_alive` |
| "Did a network-partitioned process survive without unmounting?" | `fault_survived` + `capacity_drop` / `capacity_recovered` + `master_alive` |
| "Does a read lease expire correctly when its holder is partitioned?" | `lease_partition` + `zero_error` + `key_count_final` (`expect = 0`) + `fault_survived` + `master_alive` |
| "Does the master leak memory?" | `rss_limit` with `max_growth` and/or `max_kb_per_key` |
| "Are only known errors present?" | `error_budget` |

Keep one idea per check. A check whose failure gives no clue which property broke is a check that
will be deleted after its first red run.

### eviction_tiering

**Proves** the two-round SSD offload scenario (`eviction_with_offload_tiering`, used by
`ST008_eviction_with_offload_tiering`) keeps byte-exact reads and consistent replica/offload
accounting in both master offload modes (`put_end` and `offload_on_evict` eviction).

```ini
[check-2]
type                = eviction_tiering
min_offloaded       = 1024
min_disk_only       = 512
min_disk_only_ratio = 0.1
tolerance           = 0.1
```

- Parameters: `min_offloaded` (1), `min_disk_only` (1), `min_disk_only_ratio` (0.0; required
  `local_disk_only_keys = max(min_disk_only, ceil(objects * ratio))`), `tolerance` (0.05; relative
  slack for the master file-byte accounting).
- Uses each client's `scenario_data["eviction_tiering"]` block (`mode`, `final`, `post_read`,
  `complete_counts`, `processing_counts`, `local_disk_counts`, read-back and disk-only verify
  counters) plus `[metrics]` (`master_offload_*`, `master_allocated_file_size_bytes`,
  `master_total_file_capacity_bytes`, `master_key_count`).
- PASS per round: every block has a valid mode and `wait_ready`, `present == objects`,
  `memory_keys + local_disk_only_keys == present`, `complete_counts` / `local_disk_counts` /
  `processing_counts` histograms agree with the replica totals and do not exceed
  `memory_replica_num`, no PROCESSING/other/query-error residue (before and after read-back),
  all objects and all LOCAL_DISK-only objects read back byte-for-byte, offload files exist,
  `local_disk_keys >= min_offloaded`, `local_disk_only_keys` satisfies the configured threshold,
  eviction mode does not leave every key in memory, master offload counters cover the offloaded
  keys with zero failed/rejected/cancelled, allocated file bytes peak match the expected
  LOCAL_DISK bytes, capacity bounds them, and `master_key_count == objects`. A multi-round case
  must cover both `put_end` and `eviction` modes.

### reader_activity

**Proves** the dedicated reader in `byte_watermark_eviction` (`ST005_byte_watermark_eviction`)
actually probed the shared key range while the writers were filling/evicting, verified payloads
for present keys, and did not stall.

```ini
[check-3]
type           = reader_activity
min_probes     = 100
min_active_sec = 5
max_p99_ms     = 5000
```

- Parameters: `min_probes` (1), `min_active_sec` (0), `max_p99_ms` (0 = no p99 cap).
- Uses reader blocks in `scenario_data["byte_watermark"]` (`role = reader`, `probes`, `success`,
  `misses`, `errors`, `verify_failures`, `active_sec`, `latency_p99_ms`).
- PASS per round: at least one reader block, `probes >= min_probes`, at least one successful or
  MISS probe, `active_sec >= min_active_sec`, `verify_failures == 0`, and p99 within
  `max_p99_ms` when set. Forbidden error codes are judged by the role-aware `error_budget`;
  MISS/-704 are expected evictions and are not failures here.

### qp_reclaim

**Proves** RDMA endpoints and queue pairs in surviving client/holder processes are actually
reclaimed after a scaled-in holder is stopped: resource counts return to the pre-churn baseline
after every `scale_stop` and do not grow monotonically across repeated cycles.

```ini
[check-8]
type        = qp_reclaim
tol_ratio   = 0.15
tol_abs     = 1
settle_sec  = 65
min_cycles  = 3
```

- Parameters: `target` (optional process name; otherwise every successful `scale_stop` target is
  excluded from the survivors), `tol_ratio` (0.15), `tol_abs` (1), `settle_sec` (10),
  `min_cycles` (1). RT016 sets `settle_sec=65s` and spaces scale cycles by 80s after each stop,
  because its `runtime/env.sh` enables `MC_ENDPOINT_IDLE_TIMEOUT=${MC_ENDPOINT_IDLE_TIMEOUT:-15}`
  and dead endpoint retirement (idle timeout + RDMA retry exhaustion) takes about 52-57s.
- Data: the driver runs one metrics sampler per node; each client/holder process starts with
  `MC_TE_METRIC=1 MC_TE_METRIC_HTTP_HOST=127.0.0.1 MC_TE_METRIC_HTTP_PORT=19100+idx` and the
  sampler scrapes `mooncake_te_endpoints_active`, `mooncake_te_qps_active` and
  `mooncake_te_endpoints_waiting` into `rec["te"][proc]` of that node's `metrics.jsonl`
  (collected as `<node>-metrics.jsonl`, listed in `rd["node_metrics_local"]`).
- Baseline is the maximum of the last 5 samples before the first scale event, per surviving proc
  and per metric; the allowance is `max(baseline + tol_abs, baseline * (1 + tol_ratio))`.
- Reclaim windows: for each successful `scale_stop` timestamp `ts`, samples from
  `ts + settle_sec` up to the next `scale_start` (or round end for the last stop). PASS requires
  at least `min_cycles` stops, every expected non-master/non-stopped proc to have TE series, and
  every window to keep endpoints/QPs/waiting within the allowance (their maximum is compared).
- Detail: `loaded_nodes`, `total_nodes`, `stops`, `survivors`, `settle_sec`, `tol_ratio`,
  `tol_abs`, `procs` (baseline/allow/peak/tail/cycles per proc), `monotonic_endpoint_series`,
  `problems`.
- Pitfall: TE metrics HTTP is off unless `MC_TE_METRIC=1` and a non-zero port are set (the
  driver handles this); a missing metrics file/series fails the check rather than passing
  silently.

## 6. Adding a new check type

1. Add the name to `KNOWN_CHECKS` in `driver/mcs_ctl.py`.
2. Add its allowed parameters to `CHECK_KEYS` (an empty set means "no parameters").
3. Add an `elif t == "<name>":` branch to `evaluate()`. Read rounds and metrics through
   `result["rounds"]` and `rd["metrics_local"]`; do not reintroduce a cross-round sample splice.
   For metric-based checks, evaluate per round and merge with `_aggregate_metric()`.
4. If the report needs a compact one-line summary, extend `_fmt_check_measured()`; otherwise the
   generic `key=value` rendering is used.
5. Add the type to this document, including defaults, PASS condition, required data and pitfalls.
6. Verify with a case that should pass and a case that should fail; `--dry-run` only lists type
   names and does not execute the check.

## 7. Common mistakes

- **Writing `type` in the section name only.** `[check-zero_error]` is still a label; without
  `type = zero_error` the case fails at load time.
- **Using a parameter from another type.** `limit` is not `limit_ms`, `expect` is not
  `expect_per_gib`. Unknown keys are rejected at load time by design.
- **Expecting a stable key count on a fill+eviction case.** The eviction sawtooth never
  plateaus; use `key_count_ceiling` + `eviction_rounds`.
- **Forgetting `[metrics]`.** All metric checks fail with `too few samples`.
- **Expecting `capacity_drop` to fire at the exact second of the fault.** Release is stepped; set
  `within` from measurement, not from the signal time.
- **Comparing a multi-round ladder with a warm-store run.** Every round is cold-start now.
- **Assuming `[check-1]` runs before `[check-2]`.** All checks run; the number is only a label.
