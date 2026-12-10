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
type     = max_p99        ; what to assert
limit_ms = 1000           ; parameter of that type
```

Rules enforced at load time (`mcs_ctl.py cases list` / `check` / `run` fail immediately):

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
| `bench_ran` | always | a client produced no summary, exited non-zero, or a round has zero throughput |
| `fault_executed` | the case has `[fault-N]` | any declared injection did not actually happen (for example `at` is past the end of the round) |
| `shared_keyspace` | `scenario = shared_verify` | clients disagree on prefix/key_size, or writer ranges do not tile `[0, nr_objects)` |

`bench_ran` and `fault_executed` are hard preconditions: without them a case cannot pass, even if
every other check is green.

## 2. Quick index

| type | Proves | Parameters (defaults) | Needs |
|---|---|---|---|
| [`zero_error`](#zero_error) | no error code anywhere | — | rounds |
| [`max_p99`](#max_p99) | worst p99 stays below a backstop | `limit_ms` (5000) | rounds |
| [`error_budget`](#error_budget) | only expected error codes, within a failure ratio | `allow`, `forbid`, `max_failed_ratio` | rounds |
| [`throughput_scaling`](#throughput_scaling) | more lanes buy throughput, and the last round does not collapse | `min_speedup` (1.5), `max_regression` (0.85) | >= 2 rounds |
| [`latency_per_lane`](#latency_per_lane) | normalized p99 does not explode with concurrency | `max_growth` (3.0) | >= 2 rounds |
| [`key_count_plateau`](#key_count_plateau) | key count reaches a stable plateau | `window` (0.2), `stability` (0.01), `expect`, `tolerance` (0.05) | `[metrics]` |
| [`key_count_ceiling`](#key_count_ceiling) | peak key count matches the capacity ceiling | `expect`, `expect_per_gib`, `expect_per_segment`, `tolerance` (0.02) | `[metrics]` |
| [`eviction_rounds`](#eviction_rounds) | the store really evicts after filling up | `min_rounds` (1), `min_drop` (0.05), `gap_sec` (30) | `[metrics]` |
| [`rss_limit`](#rss_limit) | master memory stays bounded | `max_mb`, `max_growth`, `max_kb_per_key` | `[metrics]` |
| [`capacity_drop`](#capacity_drop) | a holder fault removes exactly one segment | `target`, `within` (30s), `tolerance` (0.0) | `[metrics]` + `[fault-N]` |

## 3. Round and metric semantics

- **Every `[round-N]` restarts master and holders.** Rounds are independent experiments, not
  samples of one continuous run. There is no `repeat`.
- Checks that read `[metrics]` (`key_count_*`, `eviction_rounds`, `rss_limit`, `capacity_drop`)
  are evaluated **per round**: each round has its own `metrics.jsonl`, and the check fails if any
  round fails. Details list every round when there is more than one.
- Checks that compare rounds (`throughput_scaling`, `latency_per_lane`) use the `[round-N]`
  sequence in file order. With per-round restarts this is a **cold-start ladder**; do not compare
  its numbers with a warm-store run.
- `zero_error`, `max_p99` and `error_budget` aggregate all rounds: the failure of one round fails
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

### max_p99

**Proves** the worst p99 across clients and rounds never exceeds an absolute backstop.

```ini
[check-2]
type     = max_p99
limit_ms = 1000
```

- `limit_ms` (default `5000`): threshold in milliseconds.
- PASS: `max(overall.lat_p99_ms)` over all clients and rounds `<= limit_ms`.
- Detail: `worst_ms`, `limit_ms`.
- Use it as a safety net, not as a scaling criterion: p99 naturally grows with concurrency
  (Little's law). For scaling use `latency_per_lane`.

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
- PASS: no forbidden codes, no codes outside `allow` / `forbid`, and the ratio (if set) is within
  the cap.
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

### key_count_plateau

**Proves** the key count stops growing and enters a stable plateau (fill reached its limit).

```ini
[metrics]
interval = 1

[check-6]
type      = key_count_plateau
window    = 0.2
stability = 0.01
expect    = 8000000
tolerance = 0.05
```

- `window` (default `0.2`): fraction of the tail samples used as the plateau window.
- `stability` (default `0.01`): allowed `(max - min) / mean` inside the window.
- `expect`, `tolerance` (default `0.05`): optional absolute check on the plateau mean.
- PASS: at least 10 samples, the tail is stable, the series grew at all, and (if `expect` is set)
  the mean is within tolerance.
- Detail: `plateau`, `stability`, `stability_limit`, `samples`, `grew`, and the expectation fields.
- **Do not use it for scenarios that keep evicting after filling up**: an eviction sawtooth never
  plateaus. Use `key_count_ceiling` there.
- Evaluated per round; a multi-round case must plateau in every round.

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
- Evaluated per round. This is the right check for fill + eviction cases, where
  `key_count_plateau` is invalid.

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

[fault-1]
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
- `within` (default `30s`): how long after the fault the drop may take. Segment release is
  stepped (unmount, TTL reclaim, client exit), so fault cases usually need a longer window than
  a throughput case.
- `tolerance` (default `0.0`): relative slack around the expected capacity; the driver always
  allows at least 1 byte.
- PASS: a sample after the fault shows `before - segment_size` within `within`.
- Detail: `target`, `before_gib`, `expect_gib`, `hit_gib`, `hit_after_s`, `last_gib`,
  `segment_gib`, `within`.
- Requires `[metrics]` **and** a matching `[fault-N]` that actually fired. Evaluated per round:
  each round has its own fault and its own timeline.

## 5. Choosing checks for a new case

| The question the case asks | Checks to use |
|---|---|
| "Does the basic operation work at all?" | `zero_error` + `max_p99` |
| "Is the payload intact?" | correctness scenario (`verify_write` / `shared_verify`) + `zero_error` |
| "Does concurrency scale?" | `throughput_scaling` + `latency_per_lane` + `max_p99` |
| "Did we hit the configured capacity?" | `key_count_ceiling` |
| "Did the store actually evict?" | `eviction_rounds` (usually with `error_budget`, because eviction can surface expected codes) |
| "Did the unmount release the segment?" | `capacity_drop` + `fault_executed` (implicit) |
| "Does the master leak memory?" | `rss_limit` with `max_growth` and/or `max_kb_per_key` |
| "Are only known errors present?" | `error_budget` |

Keep one idea per check. A check whose failure gives no clue which property broke is a check that
will be deleted after its first red run.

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
- **Using `key_count_plateau` on a fill+eviction case.** The eviction sawtooth never plateaus;
  use `key_count_ceiling` + `eviction_rounds`.
- **Forgetting `[metrics]`.** All metric checks fail with `too few samples`.
- **Expecting `capacity_drop` to fire at the exact second of the fault.** Release is stepped; set
  `within` from measurement, not from the signal time.
- **Comparing a multi-round ladder with a warm-store run.** Every round is cold-start now.
- **Assuming `[check-1]` runs before `[check-2]`.** All checks run; the number is only a label.
