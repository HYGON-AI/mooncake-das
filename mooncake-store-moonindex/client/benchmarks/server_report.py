"""Aggregate cumulative dispatcher snapshots within the measurement phase."""

from bisect import bisect_left
from collections import Counter
import json
from pathlib import Path

START = "BatchPutStart"
END = "BatchPutEndV2"
READS = ("BatchGetReplicaList", "BatchExistKey")
METHODS = (*READS, START, END, "BatchPutRevokeV2", "BatchInvalidateDfsBuckets")
FULL = "rejected_queue_full_total"
COUNTERS = (
    "accepted_total",
    "completed_total",
    FULL,
    "rejected_unavailable_total",
    "rejected_invalid_params_total",
    "rejected_mem_hard_limit_total",
    "rejected_epoch_mismatch_total",
    "expired_in_queue_total",
)


def delta(before, after):
    if type(before) is not int or type(after) is not int:
        raise ValueError("invalid server counter")
    if not 0 <= before <= after:
        raise ValueError("server counter reset")
    return after - before


def stage(before, after, bounds):
    a, b = before["buckets"], after["buckets"]
    if len(a) != len(b) or len(a) != len(bounds):
        raise ValueError("histogram shape changed")
    buckets = [delta(x, y) for x, y in zip(a, b)]
    count = delta(before["count"], after["count"])
    total = delta(before["sum_us"], after["sum_us"])
    # The server reads atomics independently. Never infer a precise
    # percentile from an inconsistent or open-ended histogram bucket.
    complete = count == sum(buckets)
    result = {
        "count": count,
        "consistent": complete,
        "mean_us": total / count if complete and count else None,
        "buckets": buckets,
    }
    for name, per_mille in (("p99_upper_us", 990), ("p999_upper_us", 999)):
        result[name] = None
        if not complete or not count:
            continue
        target = (count * per_mille + 999) // 1000
        for upper, n in zip(bounds[:-1], buckets):
            target -= n
            if target <= 0:
                result[name] = upper
                break
    return result


def summarize_methods(before, after, bounds):
    result = {}
    for method in METHODS:
        a, b = before["methods"][method], after["methods"][method]
        stats = {k: delta(a[k], b[k]) for k in COUNTERS}
        for name in ("queue_wait", "handler_exec", "total"):
            stats[name] = stage(a[name], b[name], bounds)
        result[method] = stats
    return result


def isolation(path, run, timeline):
    scenario = run["manifest"]["config"]["scenario"]
    if scenario not in ("start_full", "read_full"):
        return {}
    targets = (START,) if scenario == "start_full" else READS
    stops = [item["end_ns"] for item in timeline]
    busy = {
        i
        for i, item in enumerate(timeline)
        if any(item["rejections"][m] for m in targets)
    }
    # Count successful client replies in precisely those intervals that
    # had a confirmed server queue rejection, not across the whole run.
    successes = Counter()
    for client in range(run["clients"]):
        with (path / f"client-{client}.jsonl").open() as stream:
            for line in stream:
                row = json.loads(line)
                if row["phase"] != "measure" or row["kind"] != "rpc":
                    continue
                if row["outcome"] not in ("Success", "Miss"):
                    continue
                end = row["start_ns"] + row["latency_ns"]
                i = bisect_left(stops, end)
                if i in busy and timeline[i]["start_ns"] < end:
                    if row["epoch"] != run["epoch"]:
                        raise ValueError("mismatched server epoch")
                    successes[row["method"]] += 1
    reads = sum(successes[k] for k in READS)
    progress = reads if scenario == "start_full" else successes[START]
    return {
        "pressured": list(targets),
        "intervals": len(busy),
        "successes": dict(successes),
        "progress": bool(progress and successes[END]) if busy else None,
        "confirmed": bool(busy),
    }


def server_summary(directory, run, start_ns, end_ns):
    """Include boundary samples only from the two idle barrier gaps."""
    path = Path(directory)
    with (path / "server.jsonl").open() as stream:
        samples = [json.loads(line) for line in stream]
    if not samples or len(samples) != run["server_snapshots"]:
        raise ValueError("missing server snapshots")
    bounds = samples[0]["bucket_upper_us"]
    if not bounds or any(type(v) is not int or v <= 0 for v in bounds):
        raise ValueError("bad histogram bounds")
    if bounds != sorted(set(bounds)):
        raise ValueError("unordered histogram bounds")
    previous = 0
    before = after = None
    rows = []
    for item in samples:
        stamp = item["time_ns"]
        if item["epoch"] != run["epoch"] or item["bucket_upper_us"] != bounds:
            raise ValueError("server identity or histogram changed")
        if type(stamp) is not int or stamp <= previous:
            raise ValueError("non-increasing server time")
        if run.get("warmup_done_ns", start_ns) <= stamp <= start_ns:
            before = item
        elif start_ns < stamp < end_ns:
            rows.append(item)
        elif stamp >= end_ns and after is None:
            after = item
        previous = stamp

    if before is not None:
        rows.insert(0, before)
    if after is not None:
        rows.append(after)
    timeline = []
    for first, last in zip(rows, rows[1:]):
        stats = summarize_methods(first, last, bounds)
        timeline.append(
            {
                "start_ns": max(first["time_ns"], start_ns),
                "end_ns": min(last["time_ns"], end_ns),
                "queues": last["queues"],
                "rejections": {k: v[FULL] for k, v in stats.items()},
                "queue_wait_us": {
                    k: v["queue_wait"]["mean_us"] for k, v in stats.items()
                },
            }
        )
    peaks = {}
    for row in rows:
        if not start_ns <= row["time_ns"] <= end_ns:
            continue
        for name, value in row["queues"].items():
            values = value if isinstance(value, list) else [value]
            peaks[name] = max(peaks.get(name, 0), max(values, default=0))
    methods = {}
    if timeline:
        methods = summarize_methods(rows[0], rows[-1], bounds)
    return {
        "intervals": timeline,
        "coverage_ns": sum(d["end_ns"] - d["start_ns"] for d in timeline),
        "sampled_peaks": peaks,
        "bucket_upper_us": bounds,
        "methods": methods,
        "isolation": isolation(path, run, timeline),
    }
