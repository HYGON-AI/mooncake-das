# Mooncake Store stability testing: plan and progress

> Updated: 2026-12-08
> Code location: `mooncake-store/tests/e2e/stability/`
> This document only records "what it is, how it is done, what was measured, and what comes next"; field-level descriptions of the checks are in `README.md` in the same directory.

---

## 0. One-page summary

- **The three-layer structure is working end to end**: docs (skill) / cases (INI) / execution (`mcs_ctl.py`); adding cases requires no code changes.
- **10 cases have landed**: 6 correctness-baseline (`TC-BASIC-01..06`), 1 concurrency, 1 metadata ceiling, 2 client faults. Measured and passing: BASIC-01..06, CONC-01, META-01, CLNT-01/02.
- **The single most important conclusion**: the key ceiling of a segment = segment capacity ÷ **1KiB**, proportional to segment size.
  32GiB → 2^25 (measured 33,554,430, error 0.0006%), 64GiB → 2^26, 128GiB → 2^27.
  A 64B value occupies only 6.25% of the segment capacity, **so small objects waste 94% of a segment**.
- **Throughput baseline**: 64B value / batch 512 / 32 lanes gives a stable **34~35k keys/s** for single-segment fill; a mixed read/write workload with 64KiB values gives 20~35k kv/s.
- **The only current blocker**: scnh2's docker daemon has no `insecure-registries` entry for `42.228.13.241:5000`, so the image cannot be pulled there. scnh3 / scnh4 / scnh5 are ready, and the s2/s3 tiers now run on those three machines.

---

## 1. Plan

### 1.1 Three-layer structure

| Layer | Carrier | Responsibility | What it does not do |
|---|---|---|---|
| Documentation layer | skill `mooncake-store-stability` + `Mooncake_Store_stability_test.md` | Explains "why the verdict is defined this way" and how to read results | Contains no executable logic |
| Case layer | `stability/cases/<area>/TC-*.case` | Describes "what is tested": tier, scenario, parameters, checks, faults | Never hardcodes topology numbers |
| Execution layer | `stability/driver/mcs_ctl.py` | Orchestration, collection, verdicts, fault injection, archiving | Embeds no case semantics |

Design principles:

1. **Checks must scale with the topology**. Cases only state "how many keys per GiB" or "capacity must drop by one segment"; segment count and segment size are derived by the driver from the conf.
2. **Every case gets a fresh set of processes**. master / holder / client are all rebuilt; data, metadata, and allocator fragmentation from the previous case are never carried into the next.
3. **Fault cases must first prove the fault was actually injected** (`fault_executed`), otherwise "doing nothing" would also show PASS.
4. **Never assume a shared filesystem**. Remote artifacts are pulled back with `cat` and land in the result directory; NFS is merely "also viewable incidentally".

### 1.2 Directories and numbering

```
stability/
├── conf/            nodes.s1.conf / nodes.s2.conf / nodes.s3.conf / nodes.meta3.conf
├── cases/
│   ├── B-basic/         TC-BASIC-*
│   ├── S-concurrency/   TC-CONC-*
│   ├── S-metadata/      TC-META-*
│   ├── S-capacity/      reserved
│   ├── F-client/        TC-CLNT-*
│   ├── F-master/        reserved
│   └── F-ha/            reserved
├── presets/         smoke.preset / release.preset / nightly.preset
├── driver/mcs_ctl.py
└── runtime/         holder.py / metrics_sampler.py
```

Numbering `TC-<area>-<NN>`: the prefix must match the directory, numbers increase monotonically within an area and are never reused, and ids are globally unique (duplicates are validated at load time).
The first letter names the kind of pressure: `B-` baseline (healthy, verify the contract itself), `S-` steady load (healthy, pushed along one dimension), `F-` fault (interrupted while serving).

### 1.3 Tiers (conf)

| Tier | Machines | Topology | Purpose |
|---|---|---|---|
| s1 | first machine | 1 holder × 32GiB + 1 client | Debug tier only; no gate case uses it now |
| s2 | first 2 machines | 2 holders × 64GiB + 3 clients | Two-machine debug tier; no gate case is bound to it (fault cases live on s3) |
| s3 | first 3 machines | 2 holders × 64GiB + 3 clients | The official multi-node tier |
| meta3 | first 3 machines | master-only node + 2×2 holders × 8GiB + 4 clients | Metadata scale under concurrent multi-node writes |

Every case declares exactly one tier (`conf = s3`); `--conf` is optional and inferred from the selected cases (`check` without it checks every generated tier). A second tier needs a separate case, not a comma list: the checks are calibrated for one topology. `conf ensure --nodes ... --container ... --repo ...` generates every tier the machine list supports.

**Node names are the IPs themselves** (`[node 10.1.12.2]`): `addr` / `ssh` then use the node name automatically, and only one identifier appears in the conf,
so there is never a mismatch between an alias and the actual address; moving to another machine changes the IP in one place. Only topologies like "multiple containers on one machine" need an
explicit `addr`, and then the node name is written as `[node 10.1.12.2-a]` + `addr = 10.1.12.2`.

### 1.4 Check system

Implicit prerequisites (do not need to be written in the case):

| Check | Effect |
|---|---|
| `bench_ran` | Every client must produce results and throughput must be non-zero |
| `fault_executed` | The declared fault must actually be injected |

User-declared checks (`type = ...`, validated at load time; a missing or misspelled type fails immediately):

| Check | Purpose |
|---|---|
| `zero_error` | Error code must be 0 |
| `max_p99` | Absolute latency backstop |
| `throughput_scaling` / `latency_per_lane` / `latency_growth` | The shape of the concurrency ladder |
| `key_count_plateau` | Steady-state plateau (**not applicable when eviction continues after filling up**) |
| `key_count_ceiling` | Peak hugs the capacity ceiling (fill + eviction scenarios) |
| `eviction_rounds` | At least N eviction rounds after filling up, each reclaiming ≥ X% |
| `rss_limit` | Upper bound on master memory |
| `error_budget` | Error-code allow/deny lists + overall failure ratio cap |
| `capacity_drop` | After the fault, total capacity must drop by exactly one segment |
| `shared_keyspace` | All processes agreed on prefix/key_size and the written ranges tile `[0, nr)` (implicit for `shared_verify`) |

### 1.5 Execution model

- Single entry point: `mcs_ctl.py {check|cases list|plan|run}`;
- presets `smoke / release / nightly` + `--gate` filtering + `--cases` for exact selection;
- `gates` is a label, not a scheduler — a preset turns it into an execution:

| Gate | When | Budget | Belongs here |
|---|---|---|---|
| `smoke` | every change / before merge | ≤ 5 min, one tier | write/read correctness, one concurrency ladder (`TC-BASIC-01`, `TC-CONC-01`) |
| `release` | before a release | ≤ 30 min per tier | quick cases including fault injection (`TC-BASIC-0x`, `TC-CONC-01`, `TC-CLNT-01/02`) |
| `nightly` | scheduled by cron / CI | hours are fine | expensive and rarely changing (`TC-META-01`, future `TC-META-02` / soak) |

  Nothing calls `nightly` on its own; without a scheduler those cases never run.
- result directory `<repo parent>/mcs_run_result/<run_id>/`, one `summary.json` per case;
- concurrency protection: **mutual exclusion by node set** — two runs can proceed in parallel as long as their node sets do not overlap; an overlap is rejected outright;
- use `--detach` for long tasks; after a crash you can still inspect `driver.log`.

---

## 2. Cases and measured results

### TC-BASIC-01 Write, read back, verify payload (s3 / smoke+release)

Writes 3 x 200,000 objects of 64KiB with `strict=True` (one failed put aborts the phase), then reads every
object back sequentially and compares it with the payload regenerated from the object id.

| Metric | Measured (2026-12-09, s3) |
|---|---|
| Write | 600,000 objects / 36.6GiB, 26,187 kv/s (1,637 MiB/s) |
| Read back + verify | 600,000 objects, 31,857 kv/s (1,992 MiB/s) |
| `verify_failures` / `misses` | 0 / 0 |
| Error codes | none (`{}`) |
| p99 | 13.14ms (limit 1000ms) |
| Wall time | about 1.5 minutes, including process startup |

**Conclusion**: the basic contract holds on 0.3.14 across three independent write paths; this case must stay
green before any throughput or fault verdict is trusted.

### TC-BASIC-02 Write then remove: every key must be gone (s3 / smoke+release)

Writes 600,000 objects (36.6GiB), then removes each one and checks `is_exist == 0` afterwards.

| Metric | Measured (2026-12-09, s3) |
|---|---|
| Write 600k + remove 600k | 26,416 kv/s (1,651 MiB/s) |
| p99 | 10.62ms (limit 1000ms) |
| Errors | none |
| Wall time | about 1.5 minutes |

**Finding that shaped this case**: the first version used `metadata_smoke` (put -> exist -> get -> remove ->
exist) and failed with `-706 OBJECT_HAS_LEASE` on every lane. `get` grants a 10s read lease
(`default_kv_lease_ttl=10000`), and `CheckRemovable` refuses a remove while that lease is alive — by design,
not a bug. So "remove right after a read" cannot pass on a default master; the read-lease contract needs its
own wait-aware scenario (tracked in the follow-up list) instead of being smuggled into a delete case.

### TC-BASIC-03 Absent-key semantics under a mixed workload (s3 / release)

200,000 interleaved operations from three clients: 40% put, 40% get, 10% exist, 10% remove (bench defaults).
Every operation is checked against a per-lane presence model; the bench exits 22 on the first mismatch.

| Metric | Measured (2026-12-09, s3) |
|---|---|
| Throughput | 42,467 ops/s |
| p99 | 1.27ms (limit 1000ms) |
| Errors | none |
| Wall time | about 5 seconds |

Covers the absent-key paths (get must MISS, remove is a harmless no-op, exist is 0) and put from three
writers. **Limitation**: the bench issues one operation per object id in this scenario, so there is no
put -> remove -> get chain on the same key; that chain is what the read-lease scenario must cover.

### TC-BASIC-04 Smallest legal value, 64B (s3 / smoke+release)

Same contract as TC-BASIC-01 with `value_size = 64`: 600,000 objects, 36.6MiB in total.

| Metric | Measured (2026-12-09, s3) |
|---|---|
| Write + read back | 88,807 kv/s (5.4 MiB/s) |
| p99 | 3.40ms (limit 1000ms) |
| `verify_failures` / errors | 0 / none |
| Wall time | about 50 seconds |

At this size the object count, not the bytes, is what stresses the path: 600k keys through allocation and
metadata lookup, with the payload still compared byte for byte.

### TC-BASIC-05 Cross-client, cross-node visibility of the same key (s3 / release)

Two writers plus one **dedicated reader**, one shared key prefix, explicit id ranges, two phases
(writers must exit before the reader starts). The reader sits on the machine without a holder, so
every byte it reads has to cross the network.

| Role | Range | Measured (2026-12-09, s3, 4GiB trial segments) |
|---|---|---|
| writer-1 (.72) | ids `[0, 30000)` | 30,000 objects / 1.83GiB, 16,742 kv/s, 1.79s |
| writer-2 (.73) | ids `[30000, 60000)` | 30,000 objects / 1.83GiB, 16,445 kv/s, 1.82s |
| reader (.70, no holder) | ids `[0, 60000)` | 60,000 objects / 3.66GiB, 10,741 kv/s (671 MiB/s), 5.59s |

- `misses = 0`, `verify_failures = 0`, no error codes: every object written by one process was read
  back byte-identical by a different process on a different machine.
- `shared_keyspace` check passed: identical `key_prefix` / `key_size` / `tenant` in all three
  summaries, and the writer ranges tile `[0, 60000)` without gaps.
- Phase ordering is visible in the logs: writers finished at 14:10:02.8 and 14:10:04.4, the reader
  started at 14:10:06 — synchronization is process exit, not a sleep.

**Conclusion**: on 0.3.14 the store really is one namespace shared by all clients; a key computed on
one node resolves to an object written on another, including the remote transfer path.

> The run used `--segment-size 4GiB` (a per-run override; the conf still says 64GiB) because the
> dataset was scaled to 60k objects for a quick trial. Raise both together for the full tier.

### TC-CONC-01 Multi-node concurrency scaling and latency (s3 / smoke+release)

1 / 8 / 32 lanes ladder, validating "does adding concurrency buy throughput, does adding nodes scale linearly".

| Tier | 1 lane | 8 lanes | 32 lanes |
|---|---|---|---|
| s1 (single machine) | 1138 req/s | 1732 req/s | 2136 req/s |
| s3 (three nodes) | 2309.8 req/s | 4433.9 req/s | 4963.7 req/s |

After 8 lanes it enters a plateau; 32 lanes is only 12% higher than 8 lanes — the bottleneck is not the lane count.

> s1 was retired from this case on 2026-12-09: a single-machine ladder is not a conclusion about the
> deployment. The s1 row is kept as a historical baseline only; the case now runs on s3 alone.

### TC-META-01 Segment object-count ceiling and eviction after filling up (meta3 / nightly)

Historically calibrated on one 32GiB segment; now runs on meta3 (4 holders x 8GiB, 4 writers). The numbers
below are that calibration and stay valid as the per-segment rule; the multi-holder run reports its own
`eviction_rounds` detail (first eviction, window, GiB reclaimed, keys/s).

64B values, batch 512, 32 lanes, pushing 72 million objects into a 32GiB segment.

| Metric | Measured |
|---|---|
| Peak key count | **33,554,430** = 2^25 (expected 33,554,432, a difference of 2) |
| Eviction rounds | **12 rounds**, about 10% each (3.28M), 39.37M cumulative |
| Sawtooth range | 30.6M ~ 33.55M (9.1% swing) |
| Peak byte occupancy | 2.0 GiB / 32 GiB = **6.25%** |
| Master RSS | 39.8 GB (**1.19 KB/key**) |
| Throughput | 35,262 kv/s, no decay for 2100 consecutive seconds |
| Write failures | `-200` (NO_AVAILABLE_HANDLE) 770 times, the expected behavior at the moment the ceiling is hit |

**Conclusion: the ceiling = capacity ÷ 1KiB**, not "a fixed 2^26 per segment". A 64GiB segment is 2^26, which is fully consistent with "64GiB segment / 2^26 / 6% of bytes" in the docs.

#### Multi-holder verification (2026-12-09, meta3, `--segment-size 4GiB` trial)

4 holders x 4GiB = 16GiB, 4 writers x 18M objects = 72M writes, metrics every 2s (258 samples).

| Metric | Measured |
|---|---|
| Holders mounted | 4/4; `master_total_capacity_bytes` matched the 16GiB the conf asks for |
| Peak key count | **16,777,208** (expected 16,777,216, difference 0.0%) |
| Eviction rounds | **60** (`successful_evictions_total`) |
| First eviction / eviction window | 130.2s / 384.7s |
| Evicted (counter) | 50.24M keys / 2.99GiB; 130,592 keys/s |
| Master RSS | 21,030MB = **1.28 KB/key** |
| Throughput | 142,934 kv/s; `-200` on 58,819 batches, the expected refusal at the ceiling |

`failed_kvs=30.1M` is the known plain-batch accounting problem (P1-2): a non-zero batch code is broadcast to
all 512 keys. Counter evictions (50.24M) plus live keys (16.77M) imply about 67.0M objects were actually
written, i.e. ~93% of the attempts.

**Conclusion**: the 1KiB/object ceiling holds cluster-wide across four segments, and eviction sustains about
130k keys/s while the writers push 143k keys/s.

### TC-CLNT-01 Graceful unmount of a segment provider during read/write (s3 / release)

`SIGTERM` is sent to the holder (`holder.py` has a handler that goes through `close()` → `UnmountSegment`). 2 replicas.

| Check | Result |
|---|---|
| `error_budget` | `-800` 22 times / 2,186,136 kv = **0.001%**, no -901/-600/-703 |
| `capacity_drop` | 128 GiB → **64 GiB**, hit **3.1s** after the fault |
| `max_p99` | 11.64 ms |
| Throughput | 24,287 kv/s; **zero MISS** (2 replicas take over) |

### TC-CLNT-02 Client disconnect during read/write (s3 / release)

`SIGKILL` is sent to the client; the segment is not unmounted, so master can only wait for TTL reclamation. 2 replicas.

| Check | Result |
|---|---|
| `error_budget` | `-800` 417 times / 3,137,208 kv = **0.013%** |
| `capacity_drop` | 152 GiB → **144 GiB**, hit **32.2s** after the fault |
| `max_p99` | 6.46 ms |
| Throughput | 34,856 kv/s; **zero MISS** |

**Reclamation time of the two fault paths**: graceful unmount **3.1s**, abnormal disconnect **32.2s** (TTL). This determines that fault cases need an observation window of at least 60s.

### About 1 replica

The first version of `TC-CLNT-01` used 1 replica + `zero_error`, and 60,101/352,928 were all MISS — the data on the unmounted segment was simply gone. **1 replica can only verify "no avalanche"; 2 replicas are needed to verify "no data loss"**, so the checks and the replica count are tied together.

---

## 3. Issues fixed (all of them affected the credibility of conclusions)

| # | Issue | Symptom | Root cause | Fix |
|---|---|---|---|---|
| 1 | bench accounting was O(n²) | Throughput 41k → 2.5k, degrading linearly with key count | `DatasetState` concatenated tuples every batch, copying the full history | Switched to `list.extend` |
| 2 | bench crashed while writing summary | All clients reported ValueError, the driver only saw missing | `error_counts` mixed int/str, `json.dump(sort_keys=True)` failed comparing them | Normalize keys with `str()` |
| 3 | `8GiB` parameters could not be parsed | `--global-segment-size` reported invalid int | The driver passed the string through verbatim | `parse_size` at load time |
| 4 | `eviction_rounds` undercounted | 39M cumulative evictions yet judged as 0 rounds | One eviction round was split into two increments, neither reaching 5% | Merge consecutive increments within 30s into one round |
| 5 | `capacity_drop` misjudged | Saw the correct 144 GiB but judged failure | Capacity was released in steps while the check looked at a fixed instant | Changed to "within `within` after the fault, a moment existed with exactly one segment less" |
| 6 | Fault window truncated early | Sampling ended before it covered the TTL | `mixed_rw` set `stop_event` once the write budget was exhausted, without waiting for `--runtime` | `rwmixread=90` + larger `nr_objects` |
| 7 | `[check]` omitted `type` | The check silently disappeared and the case still ran and PASSed | Load-time validation only checked non-emptiness | Fail at load time, and validate that the type is legal |
| 8 | `.run.lock` granularity too coarse | s1 on scnh5 and s2 on scnh2/3 blocked each other | Mutual exclusion by result directory | Fixed path under the default result root; node-set intersection ignores which host started the run |
| 9 | Sampler stopped early | No samples after 250s | `max_seconds` was computed from the preset runtime | Default 6h, overridable with `[metrics] max_seconds` |

---

## 4. Current state

### Environment

| Node | Hostname | IP | Container | mooncake | Availability |
|---|---|---|---|---|---|
| scnh3 | a12r4n10 | 10.1.12.70 | ✅ | 0.3.14 | ✅ in s2 / s3 |
| scnh4 | a12r4n12 | 10.1.12.72 | ✅ | 0.3.14 | ✅ in s2 / s3 |
| scnh5 | a12r4n13 | 10.1.12.73 | ✅ | 0.3.14 | ✅ in s1 / s3 |
| scnh2 | a12r4n08 | 10.1.12.68 | ❌ not created | — | ❌ docker registry blocked |

> The machines were re-allocated on 2026-12-09 (scnh2 10.1.12.68, scnh3 10.1.12.70, scnh4 10.1.12.72, scnh5 10.1.12.73);
> the local `~/.ssh/config` and all `nodes.*.conf` have been synced.

### Blockers

**scnh2 cannot pull the image**: its docker daemon has no `insecure-registries` entry for
`42.228.13.241:5000`, so it fails with `http: server gave HTTP response to HTTPS client`.
Two ways out, both requiring host access:

1. `docker save` the image on scnh3 into the shared directory, then `docker load -i` on scnh2 (no daemon restart);
2. add the registry to `/etc/docker/daemon.json` and restart docker (this also restarts the other containers on that node).

Until then, s2 and s3 run on scnh3 / scnh4 / scnh5.

---

## 5. Follow-up plan

### P0: Restore the multi-node environment

| Step | Plan | Acceptance |
|---|---|---|
| 1 | scnh3 / scnh4 / scnh5 containers created and mooncake 0.3.14 installed | `mcs_ctl --conf nodes.s3.conf check` all green |
| 2 | `docker save` the image on scnh3 into the shared directory, `docker load -i` on scnh2 (user, host side) | `docker ps` shows the container on scnh2 |
| 3 | Add scnh2 back into s2 / s3 (or create a 4-node tier s4) | `conf list` shows the new topology |

### P0.5: End-to-end smoke on the new machines

| Step | Plan | Acceptance |
|---|---|---|
| 1 | `TC-BASIC-01` on s3 (write + read back verify) | PASS: 0 verify failures, 0 misses, no error codes |
| 2 | `TC-CONC-01` on s3 (1/8/32 lanes) | PASS, throughput in the historical range |
| 3 | `TC-CLNT-01/02` on s2 | PASS, zero MISS with 2 replicas |

### P1: Turn fault cases into gates

| Item | Plan |
|---|---|
| Re-run `TC-CLNT-01/02` on s3 | Compare with the s2 results to confirm topology independence |
| Multiple repeats (`--repeat 3`) | Verify that "unmount / disconnect" leaves no residual state |
| Promote to the `release` gate | Change `gates` only after several consecutive stable rounds |
| Cover s1 capacity scenarios with `error_budget` | `TC-META-01` uses `allow = -200` instead of the verbal agreement of "no zero_error" |

### P2: Additional cases

| Case | Goal | Checks needed |
|---|---|---|
| Byte-watermark eviction (large values) | Verify 90% high-watermark eviction, separately from the "object-count ceiling" | `capacity_drop` / `eviction_rounds` |
| Long steady-state throughput decay | After the bench fix, confirm whether the store itself slows down at the 10-million-key scale | New `throughput_floor` (throughput floor per million keys) |
| 6-segment topology / HA | Multi-holder scalability, master active/standby | Needs a new conf + a new environment |
| Graceful client exit | `bench` has no signal handler, the graceful-exit semantics must be added first | TBD |

### P3: Definitions and documentation

| Item | Plan |
|---|---|
| `rss_limit` normalization | Change to `max_kb_per_key` (measured 1.19 KB/key) so thresholds survive topology changes |
| `expect_per_segment` alongside `expect_per_gib` | The current conclusion is per_gib; if a version with a "fixed ceiling per segment" ever appears, use per_segment then |
| Sync the skill docs | Write "1KiB/object", "3.1s / 32s reclamation", "zero loss only with 2 replicas" into the explanation layer |
| Result archiving | Keep `summary.json` + key metrics for every official run, and periodically clean intermediate directories |

---

## 6. Appendix

### Common commands

```bash
# generate every tier the machine list supports
python3 driver/mcs_ctl.py conf ensure --nodes 10.1.12.70,10.1.12.72,10.1.12.73 \
        --container pzm_mooncake_test_1120 --repo /workspace/mooncake-das

# environment health check (all generated tiers + bindings)
python3 driver/mcs_ctl.py check

# list cases
python3 driver/mcs_ctl.py cases list

# dry run (tier inferred from the case)
python3 driver/mcs_ctl.py run --cases TC-CLNT-01 --dry-run

# run in the background
python3 driver/mcs_ctl.py run --cases TC-META-01 \
        --run-id meta-cap-final --detach
```

### Key paths

| Item | Path |
|---|---|
| Orchestrator | `stability/driver/mcs_ctl.py` |
| Segment provider | `stability/runtime/holder.py` (SIGTERM → `close()`) |
| Metrics sampler | `stability/runtime/metrics_sampler.py` |
| bench | `mooncake-store/benchmarks/store_kv_bench.py` |
| Results | `<repo parent>/mcs_run_result/<run_id>/` |
| In-container run logs | `/tmp/mcs-stability/<run_id>/<case>/<node>/` |

### Metric definitions

| Metric | Source | Description |
|---|---|---|
| `master_key_count` | master `/metrics` | Number of resident keys |
| `master_total_capacity_bytes` | master `/metrics` | Sum of all mounted segments |
| `master_evicted_key_count` | master `/metrics` | Cumulative evictions (monotonic) |
| `master_client_liveness_*` | master `/metrics` | Clients active / suspected / offline |
| `rss_mb` | `/proc/<pid>/status` | Master resident memory |
| `kv/s` / `p99` | bench `--summary-json` | Aggregated per phase |

### Common error codes

| Code | Name | Meaning |
|---|---|---|
| -200 | `NO_AVAILABLE_HANDLE` | Out of space, allocation failed (normal behavior at the moment the ceiling is hit) |
| -704 | `OBJECT_NOT_FOUND` | Object does not exist |
| -800 | `TRANSFER_FAIL` | Transfer failed (normal jitter within a failover window) |
| -901 | `RPC_TIMEOUT` | RPC timeout (**forbidden in fault cases**) |
| -600 / -601 | `INVALID_PARAMS` / `ILLEGAL_CLIENT` | Invalid parameters / client (forbidden) |
| -703 | `REPLICA_IS_NOT_READY` | Replica not ready (forbidden) |
