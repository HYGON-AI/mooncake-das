# Case directory

Cases are grouped into three directions, and each case belongs to exactly one:

| Directory | Meaning | Current coverage |
|---|---|---|
| `function/` | Basic functionality: the store contract itself, no pressure | write/read (zcopy + plain), absent-key semantics (mixed put/get/exist/remove), cross-node visibility (zcopy + plain), read-lease TTL semantics, multi-replica consistency, allocation strategy, keyspace accounting, prefix namespace isolation (10 cases: FT001..FT010) |
| `stress/` | Stress: the system is healthy and pushed along one dimension | concurrency ladder (zcopy + plain), small-key capacity ceiling and eviction (384GiB / 6 holders / 6 clients), byte-watermark eviction with a dedicated reader (ST005), SSD offload conservation (ST007), session liveness under high concurrency (ST010), SSD offload tiering in put_end + eviction modes (ST008), cross-node all-to-all steady_rw (ST003) |
| `reliability/` | Reliability: the system is interrupted while serving | holder hard kill mid-write, graceful unmount / hard kill after strict write, client crash after PutEnd, client crash mid-RDMA before PutEnd, client graceful close during mixed_rw, two-holder simultaneous hard kill, client disconnect, master restart/freeze, network partition (holder-only control plane, client-only control plane, lease holder past TTL), scale-out/in and repeated scale churn, scale-out under capacity pressure, graceful scale-in of an SSD-offload client (17 cases: RT001..RT017; HA/failover and long soak remain deferred) |

A function case is a prerequisite rather than a stress test: if write/read is wrong, throughput from
`stress/` and "no data loss" from `reliability/` mean nothing.

## Naming rules

`<PREFIX><NNN>_<lower_snake_case_name>`, for example `ST001_concurrency_ladder_zcopy`.

- The prefix is fixed by the directory: `FT` for `function/`, `ST` for `stress/`, `RT` for
  `reliability/`.
- `NNN` is a **per-directory** sequence starting at `001` in ledger order. Each directory is
  compacted from `001` after cases are removed when a unified renumbering is requested (current
  function, stress and reliability sets are contiguous `FT001..FT010`, `ST001..ST013` and
  `RT001..RT017`).
- The name says what is tested, not just the scenario keyword: `RT001_client_disconnect`,
  `FT003_absent_key_semantics`.
- When a case must cover both client IO APIs, split it into `_zcopy` and `_plain` variants
  (e.g. `FT001_put_get_verify_zcopy` / `FT002_put_get_verify_plain`). Only data-plane-sensitive
  cases are split; metadata operations are plain-only, and other cases use a single API.
- The file stem must equal `[case] id`: `FT001_put_get_verify_zcopy.case` contains
  `id = FT001_put_get_verify_zcopy`. The driver fails at load time otherwise.
- IDs are globally unique; duplicates are a load-time error.

Current allocation (40 cases: FT001..FT010, ST001..ST013, RT001..RT017; deferred
coverage-plan cases are not part of the landed sequence):

| Range | Directory | Cases |
|---|---|---|
| `FT001..FT010` | `function/` | plain/zcopy verify, absent-key semantics (mixed put/get/exist/remove), cross-node visibility (zcopy + plain), read-lease TTL semantics, multi-replica consistency, allocation strategy, keyspace accounting, prefix namespace isolation |
| `ST001..ST013` | `stress/` | concurrency ladders (zcopy + plain), small-key capacity ceiling and eviction (384GiB / 6 holders / 6 clients), byte-watermark eviction with a dedicated reader (ST005), SSD offload account conservation (ST007), session liveness (ST010), SSD offload tiering put_end + eviction modes (ST008), 3-node cross-node all-to-all steady_rw (ST003), 3-node cross-node lease contention (ST011), 3-node heterogeneous capacity/eviction (ST006), 3-node cross-node LOCAL_DISK tiered read (ST009), 3-node holder+client scale waves (ST012), 3-node capacity pressure expansion + node drain (ST013) |
| `RT001..RT017` | `reliability/` | holder graceful unmount / hard kill, client disconnect/graceful close, master restart/freeze, network partition (holder control-plane, client control-plane, lease holder past TTL), scale-out/scale-in, repeated scale churn, scale-out under capacity pressure, graceful scale-in of an SSD-offload client, holder/client crashes mid-write/after write/after PutEnd/before PutEnd |

The old pre-reclassification ids are listed in the `Legacy ID map` section at the bottom.

## Nodes and process layout

Every case is self-contained: it declares the node aliases it needs and the processes that run on
them.

```ini
[case]
id    = ST001_concurrency_ladder_zcopy
nodes = node1,node2,node3

[proc master]
node   = node1
listen = node1:5001

[proc holder-a]
node    = node2
listen  = node2:17800
segment = 64GiB
...
```

Why: the checks are calibrated against one topology (segment count, holder count, client count,
capacity). Keeping that layout in the case makes the experiment reproducible without a separate
inventory file. Another topology means another case, not a second `conf`.

Rules:

| Situation | Behavior |
|---|---|
| All declared aliases exist in `conf/nodes.conf` | Runs normally |
| A declared alias is absent from the inventory | **SKIP**, with `needs nodeN; nodes.conf has ...` |
| A `[proc]` references a node not in `[case] nodes` | loading the cases fails |
| No master / duplicate listen / holder without segment | `check` fails |
| An old `conf = ...` field is present | loading the cases fails with a migration hint |

Add a node to `conf/nodes.conf` (or change the machine order) only when the whole environment
changes; the case keeps referring to `node1..nodeN`.

### Shared keyspace (`keyspace = shared`)

By default every client gets its own key prefix (`<run_id>.<case>.<client>`), which isolates the
throughput cases but also means a client can only ever read its own writes.

`keyspace = shared` gives every process the same prefix and explicit id ranges instead, so a key
computed on one machine addresses an object written on another. It is valid for `shared_verify`
(two phases, below), `lease_ttl`, `lease_network_partition`, `replica_verify`,
`write_verify_after_fault`, `put_crash_after_rdma`, `byte_watermark_eviction`, `mixed_rw` and
`offload_scale_in`, plus `cross_node_steady_rw` (ST003, now 3-node),
`lease_contention` (ST011), `tiered_cross_node_read` (ST009, 3-node) and `scale_wave_audit` (ST012, 3-node). In `byte_watermark_eviction` (ST005) four writer clients tile `[0, nr_objects)`
and two dedicated reader clients on a holder-less node probe the whole range concurrently; writers
and the reader meet at the `start` barrier, writers use non-strict writes (capacity pressure `-200`
allowed by role-aware `error_budget`), and the driver creates a per-reader `writers.done` stop file
(`MCS_STOP_FILE`) once all writers exit so the reader stops cleanly. For `write_verify_after_fault` / `put_crash_after_rdma`
one designated writer in `shared_writers` writes `[0, nr_objects)` and all clients address the
same range (in `put_crash_after_rdma` the writer is killed and the surviving observers probe
its uncommitted keys). For `mixed_rw` (RT010/RT016) the driver gives each client a disjoint global id
range `[i*span, (i+1)*span)` under the shared prefix (`span = prepare_objects + nr_objects`), so
a surviving client can audit the whole range after another client closes gracefully. For
`offload_scale_in` (RT017) each client gets a disjoint `span = nr_objects + write_objects` range
(initial offloaded/read slice + write-only pool); the driver passes the closing client's range
to the auditor so it can probe every closed-client key afterwards. `shared_verify` runs two phases:

1. writers write their own ranges (strict: a single failed put aborts the phase);
2. the driver waits for every writer to exit with rc=0, then starts the reader(s);
3. the reader reads the whole range and verifies every payload byte for byte.

Two properties are enforced automatically, not by convention:

- the reader is placed on a machine **without a holder**, so every read crosses the network;
- each summary records `role / key_prefix / key_size / tenant / object_id_start / nr_objects`,
  and the driver (`shared_keyspace` check) verifies that the ranges tile `[0, nr)` and that all
  processes agreed on the prefix. When the writer is a killed fault victim it produces no
  summary, so only surviving blocks are validated for exact range/overlap (RT008/RT009).
  A mismatch would otherwise show up as a healthy-looking run that simply never read the other
  client's data.

Fault injection is rejected for `shared_verify` and `replica_verify` (they have no fault
timeline), but `write_verify_after_fault` and `put_crash_after_rdma` are shared scenarios built
specifically around a sync-triggered fault (`at_sync = written` / `after_rdma` / `during_rdma`).
`replica_verify`
selects its single writer via `shared_writers = client-2`; every client (including that writer)
reads the whole range, so holder-local readers exercise each holder's local replica and the
`replica_distribution` check confirms every key really has replicas on both holders.

### Multi-node first

Cases are written against a real multi-node load (at least two holders on different machines and several
clients). A conclusion that only exists on one machine — a single segment, a single connection — is not a
conclusion about the deployment.

The object-count ceiling case (ST004) defines its own layout (six 64GiB holders and six 32-lane
writers: 3+3 on node2/node3, 384GiB total) on `node1..node3`; it does not need a separate
inventory. `expect_per_gib` scales the expectation with that case's segment capacity. A cheaper
one-segment calibration would be a separate case, not a second conf.

## Gate markers (gates)

Write `gates = release, nightly` in the `[case]` section (multiple values allowed). A gate is only a label:
nothing runs by itself, and `--gate` / a preset are what turn it into an execution.

All presets select dynamically by marker and never hardcode a case list:

```ini
[preset]
gates    = release
duration = 30
```

At run time the driver scans all cases, collects those carrying the marker, then checks whether the
current `conf/nodes.conf` has the aliases each case declares. **A new case only needs the marker to
be included in the gate automatically, without touching the preset.**

Which gate a case belongs to is decided by cost and by what a failure would mean:

| Gate | When it runs | Budget | Membership rule |
|---|---|---|---|
| `smoke` | every change / before merge | each case under 5 min | every landed case whose individual runtime is under 5 minutes (currently 32 cases; excludes `ST003_cross_node_steady_rw`, `ST004_object_count_ceiling`, `ST006_heterogeneous_capacity_eviction`, `ST009_cross_node_tiered_read`, `ST011_lease_contention`, `ST012_scale_wave_client_audit`, `ST013_pressure_drain` and `RT016_scale_churn_repeated`) |
| `release` | before a release | 34 cases | every functional/reliability case plus stress cases carrying `release`; the nightly-only long stress cases `ST003`, `ST006`, `ST009`, `ST011`, `ST012`, `ST013` are excluded |
| `nightly` | on a schedule, not per change | hours are fine | long-running / high-cost stress cases whose conclusion rarely changes (currently 7 cases: `ST003`, `ST004`, `ST006`, `ST009`, `ST011`, `ST012`, `ST013`) |

Two rules that are easy to get wrong:

1. A fault case is not automatically `nightly`. If it costs under 5 minutes, it also belongs to `smoke` and
   `release` — otherwise the smoke/release gates never exercise failure paths.
2. `nightly` has no scheduler inside the suite. Somebody (cron / CI) must call `--preset nightly`, otherwise
   the cases carrying the marker simply never run.

The list actually selected each time is snapshotted to `<out>/<run_id>/plan.preset`, and skipped cases are written at the end as `# skip` comments.

## Domain tags (tags)

`tags` is a third orthogonal dimension, on top of the directory and the gate:

| Dimension | Answers | Values |
|---|---|---|
| directory | *how hard / how it is interrupted* | function / stress / reliability |
| gate | *when it runs* | smoke / release / nightly |
| tags | *which Store capability it exercises* | the nine domains below |

### Why tags

1. **Coverage becomes countable.** Nine domains, one ledger each: a glance shows which capability is
   untested, instead of only "how many cases ran".
2. **Targeted regression.** When one domain breaks (say capacity accounting),
   `--tag capacity-eviction` pulls every case that touches it, without remembering case ids.
3. **Orthogonality keeps the filter honest.** Concurrency / scale / soak / network faults / timeouts
   are *not* tags — they are *how hard* and *how* a case is run, already expressed by the directory
   and the load design. Folding them into `tags` would blur "what capability" with "how it is
   driven", and a `--tag` filter would then be neither complete nor precise.

One case may carry several tags (a main tag plus cross-cutting ones). Select with
`--tag data-io,liveness-fault` (comma-separated, intersection).

### Three boundary rules (the easy ones to get wrong)

1. **"Allocation" is ambiguous**: replica *placement* (AllocateReplicas) → `metadata`;
   memory segment/slice *allocation* → `capacity-eviction`.
2. **"Replica" spans two domains**: replica *consistency* → `data-protection`;
   replica *adjustment* (rebuild / migrate / drop) → `elasticity`. A case may carry both.
3. **"Quota" splits two ways**: quota *accounting* (refcount balance, reset on restart) →
   `capacity-eviction`; quota *isolation between tenants* → `multi-tenancy`.

### The nine domains and their cases

> *Main tag* = the capability the case exists to verify; *auxiliary tag* = a cross-cutting
> capability it also touches. The 40 cases landed in `data/cases/` today are `FT001..FT010`,
> `ST001..ST013`, and `RT001..RT017`; all stress cases are now 3-node, and the long-running
> nightly stress cases are listed in the gate table. Earlier removed legacy/10-node cases (large-scale topology, offload
> tiering soak, old 10-node heterogeneous capacity, placement/namespace stress, rolling node
> isolation, 10-node scale-wave, 10-node tiered read, 10-node pressure drain and the former
> long-soak case) are covered by ST003, ST008, ST006, FT007/FT008/FT009/FT010,
> RT011/RT012/RT013, ST012, ST009 and ST013 respectively; remaining coverage-plan cases
> are deferred.

| Tag | Contract under test | Cases (main; auxiliary) |
|---|---|---|
| `data-io` | put/get/remove/exist semantics, byte identity, cross-node visibility, absent-key boundaries; read-path errors | FT001, FT002, FT003, FT004, FT005, ST001, ST002, ST003; aux FT006, FT007 |
| `data-protection` | lease/TTL + expiry, checksum (promote without loss, false lease), replica consistency | FT006, FT007, ST011, RT004, RT005, RT006, RT008, RT010, RT011, RT013 |
| `metadata` | keyspace mapping/consistency/dedup, replica placement, accessor lifecycle, config parsing | FT008, FT009; aux FT010, ST004, RT007, RT008, RT009, RT010 |
| `capacity-eviction` | memory allocation, eviction (trigger/watermark/order), quota/refcount conservation, PutStart staging reclamation | ST004, ST005, ST008, ST006, ST009, ST013; aux ST007, RT007, RT009, RT012, RT015, RT016 |
| `tiered-storage` | SSD offload accounting (no loss, no resurrect, RemoveAll), put_end/eviction tiering, DFS cleanup | ST007, ST008, ST009; aux RT017 |
| `liveness-fault` | heartbeat/liveness misdetection, loss detection + TTL reclaim, holder/client/master fault, network loss | ST010, RT001, RT002, RT003, RT011, RT012, RT013; aux RT014, RT004, RT005, RT006, RT007, RT008, RT009, RT010 |
| `ha` | OpLog, primary/backup failover consistency, snapshot, post-failover capacity/accounting | none landed yet (deferred) |
| `elasticity` | scale out/in (rebalance), dynamic replicas (rebuild/migrate/drop) | ST012, ST013, RT014, RT015, RT016, RT017 |
| `multi-tenancy` | tenant keyspace/metadata/quota isolation, tenant lifecycle | FT010 |

Write `tags = liveness-fault, data-protection` in the `[case]` section (same slot as `gates`).

## Rounds (`[round-N]`)

Every `[round-N]` section is one independent execution:

```ini
[round-1]
name    = 8 lanes
numjobs = 2
iodepth = 4

[round-2]
name    = 32 lanes
numjobs = 4
iodepth = 8
```

- **The cluster is rebuilt before every round**: stop master/holders/clients, verify ports and
  processes are gone, start a fresh master and fresh holders. Keys, metadata and allocator state
  from the previous round never leak into the next one.
- `name` is what reports display. It must be unique inside the case; results are filed under the
  section name (`round-1/`, `round-2/`).
- There is no `repeat`: if the same configuration must run twice, write two rounds with different
  names.
- A multi-round case is a cold-start ladder, not a warm-store one. That is intentional: each round
  answers "what does this configuration do from an empty store". Use `[metrics]` per round, never
  concatenate samples across rounds.
- Every round pays for a restart (~20-30 s). Keep the round count small unless the case is about
  the ladder itself.

## Fault injection (`[fault.N]`)

Declare in the case "at which second, which client, does what":

```ini
[fault.1]
at     = 60s
action = kill          ; kill | stop | grace_close | restart | network_* (scale_* via [scale.N])
target = client-2
signal = KILL          ; for kill: KILL / TERM / INT / HUP

[fault.2]
at       = 120s
action   = stop        ; SIGSTOP
target   = client-3
duration = 30s         ; SIGCONT is sent automatically when the time is up
```

- The victim **does not participate** in throughput/latency aggregation, but at least 1 survivor must remain;
- Times are counted from when the round's clients have all been spawned and confirmed started
  (the driver's client-start marker; the scenario `start` barrier subsequently releases the
  workload), not from the beginning of the driver's round setup; every round restarts the victim,
  so the fault is injected again in every round against a healthy process;
- A fault that was not delivered is judged FAIL (mandatory prerequisite `fault_executed`) and never passes silently;
- `kill` is a hard kill, equivalent to "disconnect". Graceful unmount uses `kill` with `signal = TERM` against
  a holder: `holder.py` handles SIGTERM and closes the store, which sends UnmountSegment.
- `grace_close` (client only, RT010/RT017): sends SIGUSR1 (never SIGKILL) to the bench client. The
  bench's SIGUSR1 handler stops its worker lanes at a safe point, joins them, calls
  `store.close()` explicitly to unmount its own segment (and local-disk segment when SSD offload
  is enabled), writes a normal summary, and exits rc=0. The driver waits for the process to exit
  and verifies the summary exists before marking the fault executed. The target is kept in metric
  aggregation (not treated as a killed victim). Other clients are not stopped and holders are
  untouched. RT017 additionally triggers it via `at_sync = running` so it lands while the
  survivor clients are already in their continuous workload.
- Other supported actions: `restart` (master only: kill and start again with the same args),
  `network_partition` / `network_loss` / `network_delay` (tc netem filter on cluster peer IPs,
  restored automatically after `duration`), and `[scale.N]` sections with `action = start|stop`
  targeting a holder. A `[proc ...] initial = false` holder is not started at round start and can
  be brought up by `[scale.N] action = start`; scale events are judged by `fault_executed` and
  `capacity_rise` / `capacity_drop`. Both capacity checks evaluate **every** matching event on the
  target (bounded by the next event timestamp so repeated scale cycles stay ordered); a single
  event keeps the original detail shape. `scale_stop` sends SIGTERM and waits both for the holder
  process to exit and for the master capacity to show the unmount, so the next `scale_start` on
  the same endpoint never races a stale segment (RT016).
- **Per-client segments (`segment_clients`)**: by default `params.global_segment_size` is passed
  to every client (RT001/RT010). Set `segment_clients = client-3` to make only the listed
  client proc(s) mount that segment size; all other clients get 0. The driver uses the same rule
  for `procs[].segment_bytes`, `capacity_drop` and the expected total capacity in
  `capacity_recovered` / `key_count_ceiling` (RT012: holders 128GiB + client-3 8GiB = 136GiB).
  `segment_exclude_nodes = node3,node4` is the complement for whole nodes: clients on those nodes
  get `--global-segment-size 0` (no mount, no liveness record, no capacity) while other clients
  keep `global_segment_size`; used to build holder-only and client-only nodes.
- **Sync fault barrier release (`barrier_wait`)**: a sync-triggered network fault defaults to
  `barrier_wait = restore`, i.e. the barrier (`<point>.go`) is only released after the whole
  `duration` has elapsed and the qdisc is restored (RT011 keeps the post-fault read strictly
  after recovery). `barrier_wait = inject` releases the barrier as soon as tc has been installed,
  while the fault worker keeps the partition active in the background for `duration`, restores
  the qdisc afterwards and adds its result to the round (RT013 needs the other clients to probe
  inside the lease TTL while the lease holder is still partitioned). `barrier_wait = inject`
  requires `at_sync` and a `network_*` action.
- Network fault results record `alive_after` by re-checking the target pid after the qdisc is
  restored; the `fault_survived` check uses it to prove the target process was not killed.

### Sync-triggered faults (`at_sync`)

For deterministic "after phase X, before phase Y" injection, a fault may use `at_sync = <point>`
instead of a wall-clock `at` (set only one of the two). The point must be one of the scenario's
driver-side sync points (`driver/mcs_ctl.py` `SYNC_POINTS_BY_SCENARIO`, kept in sync with
the product repo `mooncake-store/benchmarks/store_kv_bench.py`, packaged as
`bench/store_kv_bench.py` in the wheel):

- `write_verify_after_fault`: `start`, `written`
- `put_crash_after_rdma`: `start`, `after_rdma` (default), `during_rdma` (when
  `put_crash_phase = mid_rdma`; each round waits only for its selected pre-PutEnd point)
- `byte_watermark_eviction`: `start` (four writers + two dedicated readers align before concurrent
  writes/probes)
- `write_perf`: `start` (used only to align the continuous writers)
- `lease_network_partition`: `start`, `key_written`, `lease_acquired`, `lease_removed`
- `offload_conservation`: `start`, `written`, `removed_one`, `before_remove_all`,
  `after_remove_all`
- `offload_scale_in`: `start`, `offloaded`, `running`. `offloaded` is a normal barrier after every
  client's initial keys have LOCAL_DISK replicas. `running` is announce-only: each client writes
  `running.ready.<id>` from inside its continuous phase without waiting for `go`, so a sync fault
  `at_sync = running` (`grace_close` on client-3 in RT017) fires while client-1/client-2 are
  already reading/writing and never deadlocks a barrier waiter.
- other existing scenarios keep their existing points (`mixed_rw`: `start`, `replica_verify`:
  `start`, `written`, `lease_ttl`: `start`, `basic_written`, ...).

Semantics: the barrier coordinator waits until **every** client has written its
`<point>.ready.<client>` marker; then it triggers all faults attached to that point together
(multiple faults at the same point pass a shared barrier so two-holder kills start at the same
time), waits for their workers to finish, and only then writes `<point>.go`. A fault that fails
or a barrier that aborts marks the sync fault failed so `fault_executed` fails.

```ini
[fault.1]
at_sync = written       ; all clients reached the written barrier
action  = kill
target  = holder-a
signal  = KILL

[fault.2]
at_sync = written       ; same barrier point -> released simultaneously
action  = kill
target  = holder-b
signal  = KILL
```

RT004 uses a timed `at = 10s` fault during `write_perf` (`write_wrap = true` keeps the
bounded key range overwritten until `duration_sec`, `post_audit = true` records a replica-status
audit at the end). RT005/RT006/RT007 use `scenario = write_verify_after_fault` with `at_sync =
written`: strict write -> fault(s) -> post-fault wait/probe -> `post_fault_read` +
`replica_audit`. RT008 uses the same scenario with `shared_writers = client-3` killed after
PutEnd; `post_audit = true` plus `post_audit_actor = client-1` makes the surviving observer
audit the shared range (2 COMPLETE replicas on both holders, no PROCESSING/invalid residue,
RT009 uses `scenario = put_crash_after_rdma` with `put_crash_phase = mid_rdma` and
`at_sync = during_rdma`: all keys complete PutStart, then a worker keeps RDMA transfers looping
and the writer blocks at `during_rdma` while transfers are in flight, so SIGKILL lands mid-RDMA
with possibly partial payload; `no_dirty_read` / `processing_reaped` prove PROCESSING stays
unreadable and the reaper deletes all metadata and staging space. Its
`put_start_discard_timeout_sec` / `put_start_release_timeout_sec` are auto-appended to the master
command line (release must be larger than discard). The reaper needs the discard+release windows
plus its periodic scan, so the case waits `post_fault_wait_sec = 120` before the post-reap reads
and allows 120s in `used_capacity_recovered`.

RT010 uses `scenario = mixed_rw`, `keyspace = shared` with disjoint per-client ranges, and a
timed `action = grace_close` fault on client-3 at 10s. All three clients own an 8GiB segment
and run mixed_rw against holder-a/holder-b; only client-3 receives SIGUSR1, stops lanes, calls
`store.close()` and exits cleanly. `capacity_drop` proves its 8GiB segment unmounts within 20s
(not via the liveness TTL); after all clients exit, `capacity_final` requires the final total
capacity to be 128GiB (holder-a + holder-b still mounted, all three client segments gone).
`post_audit = true`, `post_audit_actor = client-1` and `post_audit_settle_sec = 5` audit the
whole shared range after the workload: `max_processing = 0`, `max_other = 0` and
`max_endpoints = 4` require no PROCESSING or invalid replica residue and no complete replica
left on client-3's endpoint. `match_key_count` is intentionally omitted because client-1/client-2
also own self segments and gracefully unmount them after the audit, which legitimately removes
their replicas from `master_key_count`.

RT011 (`RT011_holder_control_plane_partition`) isolates only holder-b on node3 (no client on
that node): node1 = master + client-1, node2 = holder-a + client-2, node3 = holder-b only.
`write_verify_after_fault` writes 64 x 64KiB keys with 2 replicas and enters `written`; a
`network_partition` on holder-b lasts 40s (liveness offline reclaim is ~30.4s, so a shorter
partition would not release the segment before restore). The fault worker restores tc before
releasing the barrier; `capacity_drop` proves 64GiB release, the 55s post-fault wait/probe
samples reconnection/remount (`capacity_recovered` back to 128GiB), and the final
`post_fault_read` + `replica_audit` prove all keys stay readable from holder-a alone (1
COMPLETE replica, 1 endpoint, no PROCESSING/stale record) with `key_count_final = 64`,
`fault_survived` (holder-b pid alive) and `master_alive`.

RT012 (`RT012_client_control_plane_partition`) puts holder-a + client-1 on node1, holder-b +
client-2 on node2 and only client-3 on node3, with `segment_clients = client-3` so the baseline
is 136GiB (128GiB holders + client-3's 8GiB self segment). Shared `mixed_rw` (2 replicas,
`post_audit_actor = client-1`) runs 100s; a 40s `network_partition` on client-3 at 10s fails
its requests within an error budget and the master liveness timeout drops only its 8GiB
(`capacity_drop`) while the holders stay at 128GiB. Because mixed_rw can leave in-flight
PutStart PROCESSING replicas on client-3's segment when the partition hits, which would block
master offboarding and reject the reconnect remount with `UNAVAILABLE_IN_CURRENT_STATUS`, the
case configures short `put_start_discard_timeout_sec = 10` / `put_start_release_timeout_sec =
15` reaper windows; after restore client-3 remounts and `capacity_recovered` requires 136GiB
within 60s (no duplicate capacity). `replica_audit` requires no PROCESSING/other replica, at
most 3 endpoints, `match_key_count`, plus `fault_survived`, `max_latency` and `master_alive`.

RT013 (`RT013_lease_network_partition`) uses the new `lease_network_partition` scenario with
`keyspace = shared`, holders on node1/node2 and only client-3 on node3. `lease_ttl_ms = 45000`
is deliberately generous because the SSH-driven tc injection and barrier marker release can
take tens of seconds on a slow control plane; the 55s partition still outlives the TTL.
client-2 writes and verifies the key then waits out its own read lease (`key_written`);
client-3 reads the key to acquire the lease before `lease_acquired`; the sync fault
(`network_partition` on client-3, 55s, `barrier_wait = inject`) releases the barrier as soon as
tc is installed so client-1 can non-forced remove inside TTL (expects `-706`, key still
present/readable); after TTL+margin client-1 removes successfully (`0`, key gone) while
client-3 is still partitioned. client-3 sleeps `lease_partition_sec + margin`, meets
`lease_removed`, then reads the deleted key: must be `-704`/`MISS`, never a stale/resurrected
payload. `zero_error`, `lease_partition`, `key_count_final = 0`, `fault_survived` and
`master_alive` close the lease/metadata residue checks.

RT015 (`RT015_scale_out_under_capacity_pressure`) uses `write_perf` with `write_wrap = true` on a
bounded 3 x 25000 x 64KiB (~4.69GiB) key pool with 1 memory replica and post-audit + post-verify
sampling. Topology: node1 = master + client-1, node2 = holder-a (2GiB) + holder-c (2GiB,
`initial = false`, node2:17801) + client-2, node3 = holder-b (2GiB) + client-3; baseline capacity
is 4GiB. The workload fills memory and triggers real eviction before 25s, when `scale_start`
holder-c adds 2GiB (capacity 4 -> 6GiB). `capacity_rise` checks the exact +2GiB transition;
`eviction_pressure_relief` requires pre-scale `master_evicted_key_count` growth and a high
pre-scale `master_allocated_bytes / capacity` ratio, then a late post-scale eviction rate at most
25% of the pre-scale rate; `replica_audit` (no PROCESSING/other, `match_key_count`) + `post_verify`
(2000 sampled keys read and compared byte-for-byte) + `error_budget` + `capacity_final = 6GiB` +
`max_latency` + `master_alive` close the accounting/correctness/liveness checks.

RT016 (`RT016_scale_churn_repeated`) runs shared `mixed_rw` (2 replicas, 99% reads, `verify = true`,
`post_audit = true`, `post_audit_actor = client-1`) for 330s while holder-c on the same
node2:17801 endpoint is started and stopped three times: 10s start / 30s stop / 110s start /
130s stop / 210s start / 230s stop (80s between a stop and the next start). `capacity_rise` and
`capacity_drop` now verify **every** start and stop event (each exact +/-64GiB, ordered and bounded
by the next event); `capacity_final = 128GiB` proves no duplicate segment/capacity leak after the
last stop. `replica_audit` over the whole shared range requires no PROCESSING/other replica
residue, COMPLETE replicas on at most the two surviving holder endpoints (<= 2), `min_present =
1500` and `key_count == present`; `error_budget` allows transient MISS/-704/-800, forbids
-901/-600/-601/-703/-801, and `master_alive` + `max_latency <= 3000ms` guard liveness/latency.
`qp_reclaim` (new) additionally uses per-process TransferEngine `/metrics` enabled by the driver
(`MC_TE_METRIC=1`, `MC_TE_METRIC_HTTP_PORT=19100+idx`) and scraped per node into `rec["te"][proc]`
as `mooncake_te_endpoints_active` / `mooncake_te_qps_active` /
`mooncake_te_endpoints_waiting`; `runtime/env.sh` exports
`MC_ENDPOINT_IDLE_TIMEOUT=${MC_ENDPOINT_IDLE_TIMEOUT:-15}` so dead endpoints are retired by the
keepalive. After every `scale_stop`, a 65s settle window must show every surviving client/holder
within `max(baseline + tol_abs, baseline * (1 + tol_ratio))` (`tol_ratio=0.15`, `tol_abs=1`) of
its pre-churn baseline, with no monotonic endpoint growth across the three cycles.

ST005 (`ST005_byte_watermark_eviction`) fills a 96GiB cluster (three 32GiB holders) with
~195GiB of 1MiB objects (200,000 shared keys from four writers) while two dedicated readers on
the holder-less node probe the whole range with `is_exist` + `get_into`. Writers use non-strict
fixed writes so capacity-pressure `-200` is an expected transient result judged by role-aware
`error_budget` (`allow_writer = -200`, `allow_reader = MISS,-704`, `forbid =
-901,-600,-601,-703,-801`); each reader verifies payload bytes when present and treats MISS/-704
as allowed evictions. Any `-901 RPC_TIMEOUT` fails the case immediately. `eviction_rounds >= 3`
proves real byte-watermark eviction, `reader_activity` requires continuous
probes/success-or-MISS/active time/byte verification and bounded p99, and `rss_limit` /
`max_latency` / `master_alive` close the run.

ST006 (`ST006_heterogeneous_capacity_eviction`, replacing the retired 10-node
heterogeneous capacity case) uses `byte_watermark_eviction` with a heterogeneous 64H/656GiB
layout and skewed 120 clients (96 writers + 24 readers) over one shared 12M x 1MiB keyspace
(`duration_sec = 0`, bounded by `reader_timeout_sec`/`round_timeout_sec = 4500`). Reader `-703
REPLICA_IS_NOT_READY` is allowed only on readers (role-aware `allow_reader = MISS,-704,-703`)
because concurrent PutStart/eviction transitions can briefly publish a non-complete replica;
writer `-703` remains forbidden (`forbid_writer = -703`), as are `-901/-600/-601/-801`. The earlier
10-node heterogeneous run observed 1614 `-703` out of 15.7M reader ops (~0.01%), 377 eviction
rounds, stable 656GiB capacity, zero writer errors, and PASS after this role-scoped update.

The original 10-node versions of ST003 and ST011 (before their 3-node conversions) were also
re-run at their full 1800s duration: the original ST003 passed (1,029,050 kv/s, 64.3GB/s, zero
errors, p99 75.41ms, RSS peak 674.9MB); the original ST011 passed (701,600 private `-706` rejects
and TTL-expiry removes, 701,600 shared hotspot ops, zero errors, p99 13.22ms, RSS peak 257.3MB;
the remote 100 clients completed the full 1800s and results were evaluated after a local driver
restart).

ST008 (`ST008_eviction_with_offload_tiering`) exercises `eviction_with_offload_tiering` in two
rounds: `put_end` (default: PutEnd queues every object to its owner's local SSD) and `eviction`
(`--offload_on_evict=true`: offload deferred to memory-pressure eviction). Three clients each own
a 64MiB memory segment plus a per-client SSD offload directory and write 2048 x 64KiB objects
(384MiB total over 192MiB memory). The bench retries transient capacity-pressure puts within
`--eviction-write-timeout-sec 180`, records every attempt in `error_counts`, and in eviction mode
waits until LOCAL_DISK-only keys reach `--eviction-min-disk-only-ratio 0.1`. `eviction_tiering`
validates replica histograms (`complete_counts`/`local_disk_counts`/`processing_counts`), byte
verification of all keys and all LOCAL_DISK-only keys, offload file presence, master offload
counters and file-byte accounting, and requires both modes across rounds.

RT017 (`RT017_scale_in_offload_client`) uses the new `offload_scale_in` scenario with
`keyspace = shared`: node1 = master + client-1, node2 = client-2, node3 = client-3; all three
clients own an 8GiB memory segment and a per-client local SSD offload dir (master
`--enable_offload=true --allocation_strategy=local_first`, clients `--enable-ssd-offload`,
`offload_heartbeat_interval_sec = 1`, `offload_flush_partial_buckets = true`, 24GiB total memory
baseline). Each client writes 300 x 4KiB initial keys and waits until all report LOCAL_DISK
replicas; after the `offloaded` barrier all clients run continuous mixed_rw (reads/verify on
initial keys, writes on a per-lane disjoint 64-key write-only pool) and announce `running`. The
sync fault `at_sync = running, action = grace_close, target = client-3` sends SIGUSR1 only to
client-3, which stops lanes at a safe point and calls `store.close()` explicitly (never SIGKILL).
`capacity_drop` proves client-3's 8GiB memory segment unmounts within 20s (not liveness TTL);
`offload_scale_in` proves client-3 really had LOCAL_DISK replicas/files, no LOCAL_DISK replica or
victim metadata remains for its range after close, all victim keys read back as MISS/-704 within
`max_probe_ms`, survivor keys (initial + write pool) still verify byte-for-byte with no
PROCESSING/other residue, `master_total_file_capacity_bytes` drops to the closed client's
remaining 2/3 local-disk share within ±15%, and `master_allocated_file_size_bytes` drops by at
least half the victim's offloaded bytes within `within` and stays at least 25% reduced at the end;
if no LOCAL_DISK-only key is exposed the detail records that boundary instead of faking one.
Physical bucket files may remain on disk (RemoveAll only removes master metadata). The `running`
sync point is announced only after every lane has performed at least one real operation, and the
write pool is split into contiguous per-lane slices; the survivor `master_key_count` check passes
if any post-close sample equals the survivors' audited `own_present` (avoids the exit-vs-sampler
race).
`error_budget`, `max_latency <= 3000ms` and `master_alive` complete the case.

## 3-node nightly stress cases (ST003, ST006, ST009, ST011..ST013)

ST003, ST006, ST009, ST011, ST012 and ST013 run on 3 nodes (`node1` master-only, `node2`/`node3`
workers) and carry only the `nightly` gate; `ST004_object_count_ceiling` is also nightly (and
release). ST003 and ST011 were converted from 10-node to 3-node; ST006, ST009, ST012 and ST013 are
the 3-node replacements for the retired 10-node heterogeneous capacity, tiered-read, scale-wave and
pressure-drain cases. The former placement/namespace stress case was removed as redundant with
FT007/FT008/FT009/FT010; the former rolling node isolation case was removed with its coverage provided
by RT011/RT012/RT013. The nightly cases set explicit `duration_sec` and `round_timeout_sec` so
the nightly preset `duration = 3600` does not override the intended window.

| Case | Scenario | Topology | Core checks |
|---|---|---|---|
| `ST003_cross_node_steady_rw` | `cross_node_steady_rw` | 12H×16GiB=192GiB + 36C (12 per node, 16 lanes each = 576 lanes), 1800s | `zero_error`, `client_node_fairness`, `max_latency`, `rss_limit`, `master_alive` |
| `ST011_lease_contention` | `lease_contention` | 12H×16GiB=192GiB + 36C (12 per node, 8 lanes each = 288 lanes), 1800s | `zero_error`, `lease_contention`, `max_latency`, `rss_limit`, `master_alive` |
| `ST006_heterogeneous_capacity_eviction` | `byte_watermark_eviction` | node2/node3 each 22×4GiB+10×24GiB=328GiB + 60C (48W+12R); total 64H/656GiB/120C | `eviction_rounds`, role-aware `error_budget`, `reader_activity`, `capacity_stable`, `rss_limit`, `max_latency`, `master_alive` |
| `ST009_cross_node_tiered_read` | `tiered_cross_node_read` | node2/node3 each 27H×1GiB + 50C×128MiB + per-process SSD offload; 4 lanes/client | `error_budget`, `remote_disk_read`, `offload_accounting`, `max_latency`, `rss_limit`, `master_alive` |
| `ST012_scale_wave_client_audit` | `scale_wave_audit` + dynamic holder/client `[scale.N]` | 36H/288GiB + 100C -> 63H/504GiB + 150C -> back | `error_budget`, `scale_wave_capacity`, `client_scale_wave`, `wave_data_audit`, `max_latency`, `rss_limit`, `master_alive` |
| `ST013_pressure_drain` | `write_perf` (`write_wrap` + `post_audit` + `post_verify`) | 36H/288GiB + 120C -> 45H/360GiB -> node2 drain -> 328GiB | `error_budget`, `scale_pressure_relief`, 5x `capacity_drop`, `capacity_final`, `post_verify`, `max_latency`, `rss_limit`, `master_alive` |

Dynamic clients in ST012 use `initial = false` in `[proc]` and `[scale.N]` with
`action = start/stop`; on `scale_stop` the driver sends `SIGUSR1`, waits for the bench to stop
lanes and call `store.close()`, and requires the summary block to report
`scenario_data.scale_wave.graceful_closed = true`.

`ST011` uses `lease_ttl_ms = 2000` and `--default_kv_lease_ttl=2000` (not the original
200ms): with many concurrent cross-node clients, occasional >200ms transfer stalls produced
legitimate `-707 LEASE_EXPIRED` on read-lease transfer; 2000ms keeps the `-706`/expiry
assertions deterministic while still exercising shared-hotspot lease contention.

`ST006` keeps heterogeneous holder segment sizes across both workers; it no
longer has nine physically distinct worker nodes, so the node-level
heterogeneity dimension is reduced to two worker nodes.
`ST009` puts ~62.5GiB of raw SSD offload files per worker; clean
`container_work_dir` (default `/tmp/mcs-multinode-test`) and verify free disk before running.
`ST013` keeps `holder-2-1..4` initial and `holder-2-5` dynamic on node2 so the
same five-holder drain/relaunch checks run unchanged; extra node2 holders make
the two workers' memory balanced (~167GiB vs ~208GiB).

## Adding a case

1. Pick `function/`, `stress/` or `reliability/`, then take the next number in that directory
   (`FTnnn` / `STnnn` / `RTnnn`; run `mcs-ctl cases list` first to see the current maximum);
2. Copy an existing case and adapt `[case] [proc] [params] [round-N] [check-N]`;
3. Name the file exactly `<id>.case`, write the same `id` in `[case]`, and keep the name
   `lower_snake_case`;
4. Declare `nodes = ...` and make every `[proc] node` one of those aliases;
5. `mcs-ctl cases list` to confirm it is visible, and `--dry-run` to confirm the layout and plan;
6. Add `gates = release` if it should be part of the release gate;
7. Pick check types and parameters from [`CHECKS.md`](CHECKS.md), not from memory.

## Legacy ID map

Reports and presets from before 2026-12-10 use the old `TC-<AREA>-<NN>` ids. Use this table when
reading an old `summary.json` or `report.md`:

| Old ID | New ID | Directory |
|---|---|---|
| `TC-BASIC-01` | `FT001_put_get_verify_zcopy` | `function/` |
| `TC-BASIC-02` | ~~`FT003_put_remove_verify`~~ (removed; delete contract covered by the mixed put/get/exist/remove and keyspace accounting cases) | `function/` |
| `TC-BASIC-03` | `FT003_absent_key_semantics` | `function/` |
| `TC-BASIC-04` | ~~`FT005_small_value_64b_zcopy`~~ (64B boundary moved out of the multi-node suite) | `function/` |
| `TC-BASIC-05` | `FT004_cross_node_visibility_zcopy` | `function/` |
| `TC-BASIC-06` | ~~`FT009_put_exist_get_chain`~~ (removed) | `function/` |
| `TC-CONC-01` | `ST001_concurrency_ladder_zcopy` | `stress/` |
| `TC-META-01` | `ST004_object_count_ceiling` | `stress/` |
| `TC-CLNT-01` | ~~`RT001_holder_graceful_unmount`~~ (removed) | `reliability/` |
| `TC-CLNT-02` | `RT001_client_disconnect` | `reliability/` |
