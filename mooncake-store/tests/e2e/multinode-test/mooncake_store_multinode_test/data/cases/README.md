# Case directory

Cases are grouped into three directions, and each case belongs to exactly one:

| Directory | Meaning | Current coverage |
|---|---|---|
| `function/` | Basic functionality: the store contract itself, no pressure | write/read (zcopy + plain), remove, absent-key semantics, 64B boundary (zcopy + plain), cross-node visibility (zcopy + plain), chained metadata |
| `stress/` | Stress: the system is healthy and pushed along one dimension | concurrency ladder (zcopy + plain), object-count ceiling and eviction; planned byte-watermark, 80M-key and the rest of the 44-case plan |
| `reliability/` | Reliability: the system is interrupted while serving | holder graceful unmount, client disconnect; planned client freeze, master restart/freeze, failover, HA, network, scale |

A function case is a prerequisite rather than a stress test: if write/read is wrong, throughput from
`stress/` and "no data loss" from `reliability/` mean nothing.

## Naming rules

`<PREFIX><NNN>_<lower_snake_case_name>`, for example `ST001_concurrency_ladder_zcopy`.

- The prefix is fixed by the directory: `FT` for `function/`, `ST` for `stress/`, `RT` for
  `reliability/`.
- `NNN` is a **per-directory** sequence starting at `001`. It is never reused: deleted numbers
  stay gaps so historical reports keep lining up.
- The name says what is tested, not just the scenario keyword: `RT001_holder_graceful_unmount`,
  `FT003_put_remove_verify`.
- When a case must cover both client IO APIs, split it into `_zcopy` and `_plain` variants
  (e.g. `FT001_put_get_verify_zcopy` / `FT002_put_get_verify_plain`). Only data-plane-sensitive
  cases are split; metadata operations are plain-only, and other cases use a single API.
- The file stem must equal `[case] id`: `FT001_put_get_verify_zcopy.case` contains
  `id = FT001_put_get_verify_zcopy`. The driver fails at load time otherwise.
- IDs are globally unique; duplicates are a load-time error.

Current allocation (10 landed + planned; the full 44-case plan lives in the coverage plan document):

| Range | Directory | Cases |
|---|---|---|
| `FT001, FT003, FT004, FT005, FT007, FT009` | `function/` | landed: put/get verify (zcopy), put/remove verify, absent-key semantics, 64B value (zcopy), cross-node visibility (zcopy), put→exist→get chain |
| `ST001, ST003` | `stress/` | landed: concurrency ladder (zcopy), object-count ceiling |
| `RT001, RT002` | `reliability/` | landed: holder graceful unmount, client disconnect |
| `FT002, FT006, FT008` (planned, plain) | `function/` | plain counterparts: put/get verify, 64B value, cross-node visibility |
| `ST002` (planned, plain) | `stress/` | plain counterpart of the concurrency ladder |
| `FT010..FT018` (planned) | `function/` | short read (zcopy/plain), lease TTL, multi-replica, GPU tensor, config boundary, allocation, keyspace, multi-tenancy |
| `ST004..ST014` (planned) | `stress/` | byte-watermark, 80M-key, oversize evict, offload, quota/refcount, eviction order, session liveness, singleflight, KV-cache load, large topology, long soak |
| `RT003..RT012` (planned) | `reliability/` | client freeze, master restart/freeze, failover, metadata accessor, network partition, scale, failover capacity, timeout spin, hf3fs cleanup |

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
computed on one machine addresses an object written on another. It is only valid together with
`scenario = shared_verify`, which runs two phases:

1. writers write their own ranges (strict: a single failed put aborts the phase);
2. the driver waits for every writer to exit with rc=0, then starts the reader(s);
3. the reader reads the whole range and verifies every payload byte for byte.

Two properties are enforced automatically, not by convention:

- the reader is placed on a machine **without a holder**, so every read crosses the network;
- each summary records `role / key_prefix / key_size / tenant / object_id_start / nr_objects`,
  and the driver (`shared_keyspace` check) verifies that the ranges tile `[0, nr)` and that all
  processes agreed on the prefix. A mismatch would otherwise show up as a healthy-looking run
  that simply never read the other client's data.

Fault injection is rejected for shared cases: the two-phase run has no fault timeline.

### Multi-node first

Cases are written against a real multi-node load (at least two holders on different machines and several
clients). A conclusion that only exists on one machine — a single segment, a single connection — is not a
conclusion about the deployment.

The metadata ceiling case defines its own layout (four holders, four writers) on `node1..node3`;
it does not need a separate inventory. `expect_per_gib` scales the expectation with that case's
segment capacity. A cheaper one-segment calibration would be a separate case, not a second conf.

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
| `smoke` | every change / before merge | ≤ 8 min, 3 nodes | the store contract itself; if this fails, no other verdict is worth reading |
| `release` | before a release | ≤ 30 min, 3 nodes | quick enough to run every release, **fault injection included** |
| `nightly` | on a schedule, not per change | hours are fine | expensive, and its conclusion rarely changes (object-count ceiling, key scale, soak) |

Two rules that are easy to get wrong:

1. A fault case is not automatically `nightly`. If it costs a couple of minutes, it belongs to `release` —
   otherwise the release gate never exercises any failure path.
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
> capability it also touches. The ten cases landed in `data/cases/` today are `FT001, FT003,
> FT004, FT005, FT007, FT009`, `ST001, ST003`, `RT001, RT002`; the rest are planned.
> ~~Struck~~ ids are kept-but-not-run (unit-test / environment-limited).

| Tag | Contract under test | Cases (main; auxiliary) |
|---|---|---|
| `data-io` | put/get/remove/exist semantics, byte identity, cross-node visibility, value/absent-key boundaries, chained visibility; read-path errors (short read, timeout spin, GPU copy) | FT001..FT011, FT014, ST001, ST002, ST012, RT011 (~~FT014~~, ~~ST011~~); aux FT012, FT013, RT008 |
| `data-protection` | lease/TTL + expiry, checksum (promote without loss, false lease), replica consistency | FT012, FT013; aux RT001, RT006 |
| `metadata` | keyspace mapping/consistency/dedup, replica placement, accessor lifecycle, config parsing | FT016, FT017, ST013 (~~FT015~~, ~~RT007~~); aux ST005, FT018 |
| `capacity-eviction` | memory allocation, eviction (trigger/watermark/order), quota/refcount conservation | ST003..ST006, ST008, ST014 (~~ST009~~); aux ST007, RT010 |
| `tiered-storage` | SSD offload accounting (no loss, no resurrect, RemoveAll), DFS (hf3fs/bucket) cleanup | ST007 (~~RT012~~) |
| `liveness-fault` | heartbeat/liveness misdetection, loss detection + TTL reclaim, holder/client/master fault, network loss | ST010, RT001..RT005, RT008; aux ST014, RT009 |
| `ha` | OpLog, primary/backup failover consistency, snapshot, post-failover capacity/accounting | RT006, RT010 |
| `elasticity` | scale out/in (rebalance), dynamic replicas (rebuild/migrate/drop) | RT009 |
| `multi-tenancy` | tenant keyspace/metadata/quota isolation, tenant lifecycle | FT018 |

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
action = kill          ; kill | stop
target = client-2
signal = KILL          ; for kill: KILL / TERM / INT / HUP

[fault.2]
at       = 120s
action   = stop        ; SIGSTOP
target   = client-3
duration = 30s         ; SIGCONT is sent automatically when the time is up
```

- The victim **does not participate** in throughput/latency aggregation, but at least 1 survivor must remain;
- Times are relative to the start of the round; every round restarts the victim, so the fault is
  injected again in every round against a healthy process;
- A fault that was not delivered is judged FAIL (mandatory prerequisite `fault_executed`) and never passes silently;
- `kill` is a hard kill, equivalent to "disconnect". Graceful unmount uses `kill` with `signal = TERM` against
  a holder: `holder.py` handles SIGTERM and closes the store, which sends UnmountSegment.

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
| `TC-BASIC-02` | `FT003_put_remove_verify` | `function/` |
| `TC-BASIC-03` | `FT004_absent_key_semantics` | `function/` |
| `TC-BASIC-04` | `FT005_small_value_64b_zcopy` | `function/` |
| `TC-BASIC-05` | `FT007_cross_node_visibility_zcopy` | `function/` |
| `TC-BASIC-06` | `FT009_put_exist_get_chain` | `function/` |
| `TC-CONC-01` | `ST001_concurrency_ladder_zcopy` | `stress/` |
| `TC-META-01` | `ST003_object_count_ceiling` | `stress/` |
| `TC-CLNT-01` | `RT001_holder_graceful_unmount` | `reliability/` |
| `TC-CLNT-02` | `RT002_client_disconnect` | `reliability/` |
