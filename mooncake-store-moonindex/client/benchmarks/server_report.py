"""Aggregate cumulative dispatcher snapshots within the measurement phase."""

from bisect import bisect_left
from collections import Counter
import json
from pathlib import Path

from cluster_config import MAX_SKEW_NS
from queue_metrics import parse_write_queue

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


def server_resources(rows, clock):
    data = [r.get("resources") for r in rows]
    if len(data) < 2 or not all(data):
        return None
    first, last = data[0], data[-1]

    def change(field):
        a, b = first.get(field), last.get(field)
        if a is None or b is None:
            return None
        if type(a) is not int or type(b) is not int or not 0 <= a <= b:
            raise ValueError(f"server counter reset: {field}")
        return b - a

    # Wall time aligns hosts. Compute CPU only against the local clock.
    span = rows[-1]["time_ns"] - rows[0]["time_ns"]
    cpu = change("cpu_us")
    result = {
        "first": first,
        "last": last,
        "interval_ns": rows[-1][clock] - rows[0][clock],
        "cpu_pct": cpu * 100000 / span if cpu is not None else None,
        "sampled_rss_peak_bytes": max(
            (v["rss_bytes"] for v in data if v.get("rss_bytes") is not None),
            default=None,
        ),
        "reclaimed_bytes": change("reclaimed_bytes_total"),
    }
    for kind in ("lookup", "cleanup"):
        n = change(kind + "_batches")
        duration = change(kind + "_ns")
        result[kind] = {
            "batches": n,
            "total_ns": duration,
            "mean_ns": duration / n if n and duration is not None else None,
        }
    for name in ("lookup_keys", "cleanup_scanned", "cleanup_removed"):
        result[name] = change(name)
    return result


def _write_queue(layout, missing, samples):
    """Keep instantaneous gauges separate from interval counter deltas."""
    model, lanes = layout or (None, None)
    result = {
        "queue_model": model,
        "lane_count": lanes,
        "layout_complete": not missing,
        "samples": samples,
    }
    for key in ("queue_depth", "in_flight", "lane_utilization"):
        values = [row[key] for row in samples if row[key] is not None]
        result[key] = {
            "samples": len(values),
            "peak": max(values, default=None),
            "mean": sum(values) / len(values) if values else None,
        }
    return result


def _snapshots(file, count, epoch, warmup, start_ns, end_ns, clock):
    """Include boundary samples only from the two idle barrier gaps."""
    with file.open() as stream:
        samples = [json.loads(line) for line in stream]
    if not samples or type(count) is not int or len(samples) != count:
        raise ValueError(f"missing server snapshots in {file}")
    bounds = samples[0]["bucket_upper_us"]
    if not bounds or any(type(v) is not int or v <= 0 for v in bounds):
        raise ValueError("bad histogram bounds")
    if bounds != sorted(set(bounds)):
        raise ValueError("unordered histogram bounds")
    previous = tick = 0
    offsets = []
    before = after = None
    rows = []
    layout = None
    missing = False
    gauges = []
    for item in samples:
        stamp = item[clock]
        if item["epoch"] != epoch or item["bucket_upper_us"] != bounds:
            raise ValueError("server identity or histogram changed")
        queue = parse_write_queue(item.get("queues"))
        if queue is None:
            missing = True
        else:
            current = queue.queue_model, queue.lane_count
            if layout is not None and current != layout:
                raise ValueError("write queue model or Lane count changed")
            layout = current
        if type(stamp) is not int or stamp <= previous:
            raise ValueError("non-increasing server time")
        if queue and start_ns <= stamp <= end_ns:
            gauges.append(
                {
                    clock: stamp,
                    "queue_depth": queue.queue_depth,
                    "in_flight": queue.in_flight,
                    "lane_in_flight": queue.lane_in_flight,
                    "lane_utilization": queue.lane_utilization,
                }
            )
        if clock == "wall_ns":
            monotonic = item["time_ns"]
            if type(monotonic) is not int or monotonic <= tick:
                raise ValueError("non-increasing server time_ns")
            tick = monotonic
            offsets.append(stamp - tick)
        if warmup <= stamp <= start_ns:
            before = item
        elif start_ns < stamp < end_ns:
            rows.append(item)
        elif stamp >= end_ns and after is None:
            after = item
        previous = stamp

    drift = max(offsets) - min(offsets) if offsets else 0
    if drift > MAX_SKEW_NS:
        raise ValueError(f"server clock drift exceeds limit in {file}")
    if before is not None:
        rows.insert(0, before)
    if after is not None:
        rows.append(after)
    timeline = []
    for first, last in zip(rows, rows[1:]):
        stats = summarize_methods(first, last, bounds)
        timeline.append(
            {
                "start_ns": max(first[clock], start_ns),
                "end_ns": min(last[clock], end_ns),
                "queues": last["queues"],
                "rejections": {k: v[FULL] for k, v in stats.items()},
                "queue_wait_us": {
                    k: v["queue_wait"]["mean_us"] for k, v in stats.items()
                },
            }
        )
    peaks = {}
    for row in rows:
        if not start_ns <= row[clock] <= end_ns:
            continue
        for name, value in row["queues"].items():
            values = value if isinstance(value, list) else [value]
            peaks[name] = max(peaks.get(name, 0), max(values, default=0))
    methods = {}
    if timeline:
        methods = summarize_methods(rows[0], rows[-1], bounds)
    result = {
        "intervals": timeline,
        "resources": server_resources(rows, clock),
        "coverage_ns": sum(d["end_ns"] - d["start_ns"] for d in timeline),
        "sampled_peaks": peaks,
        "write_queue": _write_queue(layout, missing, gauges),
        "bucket_upper_us": bounds,
        "methods": methods,
    }
    if clock == "wall_ns":
        # A constant offset between hosts cannot be inferred from these
        # samples. Measure changes against this host's monotonic clock.
        result.update(epoch=epoch, clock_drift_ns=drift)
    return result


def server_summary(directory, run, start_ns, end_ns):
    path = Path(directory)
    counts = run["server_snapshots"]
    if run.get("profile") != "existing-cluster":
        result = _snapshots(
            path / "server.jsonl",
            counts,
            run["epoch"],
            run.get("warmup_done_ns", start_ns),
            start_ns,
            end_ns,
            "time_ns",
        )
        result["isolation"] = isolation(path, run, result["intervals"])
        result["complete"] = result["coverage_ns"] == end_ns - start_ns
        return result

    servers = run["servers"]
    if run["clock"] != "unix" or not servers or not isinstance(counts, list):
        raise ValueError("invalid cluster snapshot metadata")
    if len(counts) != len(servers):
        raise ValueError("wrong number of server snapshot counts")
    nodes = {}
    left, right = start_ns, end_ns
    for i, server in enumerate(servers):
        address = server["address"]
        stats = _snapshots(
            path / f"server-{i}.jsonl",
            counts[i],
            server["epoch"],
            run["warmup_done_ns"],
            start_ns,
            end_ns,
            "wall_ns",
        )
        if not stats["intervals"]:
            raise ValueError(f"no measurement coverage for {address}")
        left = max(left, stats["intervals"][0]["start_ns"])
        right = min(right, stats["intervals"][-1]["end_ns"])
        nodes[address] = stats
    if right <= left:
        raise ValueError("no common measurement interval")
    # Keep each node's counters and histograms in its own time window.
    # Only queue rejections feed the control-run exclusion in comparison.
    return {
        "clock": "unix",
        "nodes": nodes,
        "coverage_ns": right - left,
        "complete": left == start_ns and right == end_ns,
        "methods": {
            m: {FULL: sum(n["methods"][m][FULL] for n in nodes.values())}
            for m in METHODS
        },
        "isolation": {},
    }
