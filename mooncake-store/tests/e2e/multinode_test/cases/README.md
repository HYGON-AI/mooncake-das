# Case directory

Cases are grouped into three directions, and each case belongs to exactly one:

| Directory | Meaning | Current coverage |
|---|---|---|
| `functional/` | Basic functionality: the store contract itself, no pressure | write/read, remove, absent-key semantics, 64B boundary, cross-node visibility, chained metadata |
| `stress/` | Stress: the system is healthy and pushed along one dimension | concurrency ladder, object-count ceiling and eviction; planned byte-watermark and 80M-key cases |
| `reliability/` | Reliability: the system is interrupted while serving | holder graceful unmount, client disconnect; planned client freeze, master restart/freeze, failover |

A functional case is a prerequisite rather than a stress test: if write/read is wrong, throughput from
`stress/` and "no data loss" from `reliability/` mean nothing.

## Naming rules

`<PREFIX><NNN>_<lower_snake_case_name>`, for example `ST001_concurrency_ladder`.

- The prefix is fixed by the directory: `FT` for `functional/`, `ST` for `stress/`, `RT` for
  `reliability/`.
- `NNN` is a **per-directory** sequence starting at `001`. It is never reused: deleted numbers
  stay gaps so historical reports keep lining up.
- The name says what is tested, not just the scenario keyword: `RT001_holder_graceful_unmount`,
  `FT002_put_remove_verify`.
- The file stem must equal `[case] id`: `FT001_put_get_verify.case` contains
  `id = FT001_put_get_verify`. The driver fails at load time otherwise.
- IDs are globally unique; duplicates are a load-time error.

Current allocation:

| Range | Directory | Cases |
|---|---|---|
| `FT001..FT006` | `functional/` | put/get verify, put/remove verify, absent-key semantics, 64B value, cross-node visibility, put→exist→get chain |
| `ST001..ST002` | `stress/` | concurrency ladder, object-count ceiling |
| `RT001..RT002` | `reliability/` | holder graceful unmount, client disconnect |
| `ST003..ST004` (planned) | `stress/` | byte-watermark eviction, 80M-key scale |
| `RT003..RT006` (planned) | `reliability/` | client freeze, master restart, master freeze, master failover |

The old pre-reclassification ids are listed in the `Legacy ID map` section at the bottom.

## Nodes and process layout

Every case is self-contained: it declares the node aliases it needs and the processes that run on
them.

```ini
[case]
id    = ST001_concurrency_ladder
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

1. Pick `functional/`, `stress/` or `reliability/`, then take the next number in that directory
   (`FTnnn` / `STnnn` / `RTnnn`; run `mcs_ctl.py cases list` first to see the current maximum);
2. Copy an existing case and adapt `[case] [proc] [params] [round-N] [check-N]`;
3. Name the file exactly `<id>.case`, write the same `id` in `[case]`, and keep the name
   `lower_snake_case`;
4. Declare `nodes = ...` and make every `[proc] node` one of those aliases;
5. `mcs_ctl.py cases list` to confirm it is visible, and `--dry-run` to confirm the layout and plan;
6. Add `gates = release` if it should be part of the release gate;
7. Pick check types and parameters from [`CHECKS.md`](CHECKS.md), not from memory.

## Legacy ID map

Reports and presets from before 2026-12-10 use the old `TC-<AREA>-<NN>` ids. Use this table when
reading an old `summary.json` or `report.md`:

| Old ID | New ID | Directory |
|---|---|---|
| `TC-BASIC-01` | `FT001_put_get_verify` | `functional/` |
| `TC-BASIC-02` | `FT002_put_remove_verify` | `functional/` |
| `TC-BASIC-03` | `FT003_absent_key_semantics` | `functional/` |
| `TC-BASIC-04` | `FT004_small_value_64b` | `functional/` |
| `TC-BASIC-05` | `FT005_cross_node_visibility` | `functional/` |
| `TC-BASIC-06` | `FT006_put_exist_get_chain` | `functional/` |
| `TC-CONC-01` | `ST001_concurrency_ladder` | `stress/` |
| `TC-META-01` | `ST002_object_count_ceiling` | `stress/` |
| `TC-CLNT-01` | `RT001_holder_graceful_unmount` | `reliability/` |
| `TC-CLNT-02` | `RT002_client_disconnect` | `reliability/` |
