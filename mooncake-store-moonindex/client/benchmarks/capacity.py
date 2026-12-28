"""Observed capacity and independently supplied GC rounds for M13."""

from collections import Counter, defaultdict
import json
from pathlib import Path

from server_report import delta


GAUGES = (
    "index_entries",
    "directory_bytes",
    "slab_size",
    "active_slabs",
    "cached_slabs",
    "active_bytes",
    "cached_bytes",
    "total_bytes",
    "used_bytes",
    "fragmentation_bytes",
    "rss_bytes",
)
COUNTERS = (
    "cleanup_batches",
    "cleanup_scanned",
    "cleanup_removed",
    "cleanup_ns",
    "reclaimed_bytes_total",
    "os_allocated_slabs_total",
    "os_unmapped_slabs_total",
)
BUCKETS = ("selected", "retired", "skipped", "cleared", "deleted")
METRICS = ("summary_bytes", *BUCKETS, "released_bytes")


def _number(value):
    if type(value) is not int or not 0 <= value < 2**64:
        raise ValueError(f"invalid capacity counter: {value!r}")
    return value


def _rows(path):
    if not path.exists():
        return
    with path.open() as stream:
        for line in stream:
            row = json.loads(line)
            if not isinstance(row, dict):
                raise ValueError(f"invalid row in {path}")
            yield row


def _layout(row):
    if not row:
        return None
    used = row["used_bytes"]
    slack = row["fragmentation_bytes"]
    entries = row["index_entries"]
    size = row["directory_bytes"]
    allocated = row["total_bytes"]
    ratio = overhead = None
    if used is not None and slack is not None and used + slack:
        ratio = slack / (used + slack)
    if entries and size is not None and allocated is not None:
        overhead = (size + allocated) / entries
    return {
        "arena_slack_ratio": ratio,
        "directory_and_slab_bytes_per_entry": overhead,
    }


def _node(path, epoch, clock, start, end):
    # Keep only endpoints and per-field maxima, never a second RPC timeline.
    peak = dict.fromkeys(GAUGES)
    observed = Counter()
    counters = {}
    first = last = begin = finish = None
    previous = samples = snapshots = 0
    complete = True
    for row in _rows(path):
        stamp = _number(row[clock])
        if stamp <= previous or row["epoch"] != epoch:
            raise ValueError(f"unexpected time or server epoch in {path}")
        previous = stamp
        if not start <= stamp <= end:
            continue
        snapshots += 1
        resources = row.get("resources")
        if not resources:
            continue
        if not isinstance(resources, dict):
            raise ValueError("invalid server resources")
        samples += 1
        current = {}
        for field in (*GAUGES, *COUNTERS, "peak_rss_bytes"):
            value = resources.get(field)
            current[field] = value
            if value is None:
                complete = False
                continue
            _number(value)
            if field in peak:
                peak[field] = max(peak[field] or 0, value)
                observed[field] += 1
            elif field in COUNTERS:
                delta(counters.get(field, 0), value)
                counters[field] = value
        if first is None:
            first, begin = current, stamp
        last, finish = current, stamp

    changes = dict.fromkeys(COUNTERS)
    drops = dict.fromkeys(GAUGES)
    status = "unverified"
    if samples:
        status = "partial"
    if samples >= 2:
        if complete and samples == snapshots:
            status = "observed"
        for field in COUNTERS:
            if first[field] is not None and last[field] is not None:
                changes[field] = delta(first[field], last[field])
        for field in GAUGES:
            if last[field] is not None and observed[field] > 1:
                drops[field] = peak[field] - last[field]
    return {
        "epoch": epoch,
        "status": status,
        "snapshots": snapshots,
        "samples": samples,
        "start_ns": begin,
        "end_ns": finish,
        "coverage_ns": finish - begin if samples else 0,
        "first": first,
        "last": last,
        "final_layout": _layout(last),
        "peak": peak,
        "drop_from_peak": drops,
        "delta": changes,
    }


def _round(term, number, members, rows):
    # The leader's decision time may be repeated in every owner's log.
    times = {r["decision_ns"] for r in rows.values()} - {None}
    if len(times) > 1:
        raise ValueError("conflicting decision times for one GC round")
    missing = sorted(members.keys() - rows.keys())
    totals = {}
    for field in (*METRICS, "unresolved"):
        values = [r[field] for r in rows.values()]
        totals[field] = None if missing or None in values else sum(values)
    complete = bool(times) and None not in totals.values()
    complete = complete and not totals["unresolved"]
    return {
        "term": term,
        "round": number,
        "status": "observed" if complete else "partial",
        "decision_ns": next(iter(times), None),
        "missing_nodes": missing,
        "nodes": rows,
        "totals": totals,
    }


def _gc(path, run, members, start, end):
    groups = defaultdict(dict)
    duplicates = 0
    for row in _rows(path):
        if (
            row.get("input_sha256") != run["manifest"]["sha256"]
            or _number(row.get("started_ns")) != run["started_ns"]
        ):
            raise ValueError("GC evidence belongs to another run")
        stamp = _number(row.get("time_ns"))
        if not start <= stamp <= end:
            continue
        host = row.get("address")
        if not isinstance(host, str) or host not in members:
            raise ValueError("unknown GC node")
        if row.get("epoch") != members[host]:
            raise ValueError("unknown GC node or epoch")
        term, number = _number(row.get("term")), _number(row.get("round"))
        if not term or not number:
            raise ValueError("missing GC term or round")
        item = {"epoch": members[host], "time_ns": stamp}
        for field in (*METRICS, "decision_ns"):
            value = row.get(field)
            item[field] = None if value is None else _number(value)
        # A partial application can leave some selected buckets unresolved.
        n = item["selected"]
        retired, skipped = item["retired"], item["skipped"]
        item["unresolved"] = None
        if n is not None:
            pending = n - (retired or 0) - (skipped or 0)
            if pending < 0:
                raise ValueError("GC outcomes exceed selected buckets")
            if retired is not None and skipped is not None:
                item["unresolved"] = pending
        group = groups[term, number]
        if host in group:
            if item != group[host]:
                raise ValueError("conflicting GC owner results")
            duplicates += 1
        group[host] = item
    rounds = [_round(t, n, members, groups[t, n]) for t, n in sorted(groups)]
    status = "unverified"
    if rounds:
        partial = any(r["status"] == "partial" for r in rounds)
        status = "partial" if partial else "observed"
    return {"status": status, "rounds": rounds, "duplicates": duplicates}


def analyze(directory, run, start_ns, end_ns):
    """Use the measurement clock. The reference stride is never a sample."""
    root = Path(directory)
    servers = run.get("servers")
    if servers:
        members = {s["address"]: s["epoch"] for s in servers}
    else:
        members = {run.get("server_address") or "local": run["epoch"]}
    clock = "wall_ns" if servers else "time_ns"
    nodes = {}
    for i, (address, epoch) in enumerate(members.items()):
        file = f"server-{i}.jsonl" if servers else "server.jsonl"
        nodes[address] = _node(root / file, epoch, clock, start_ns, end_ns)

    # The generator uses fixed-length ASCII keys. The index may also hold
    # older or unrelated entries, whose actual key lengths are unknown.
    size = run["manifest"]["config"].get("key_size")
    stride = (32 + size + 7) // 8 * 8 if size else None
    return {
        "model": {
            "reference_key_bytes": 64,
            "reference_record_bytes": 96,
            "key_size_source": "manifest.config.key_size",
            "configured_key_bytes": size,
            "configured_record_bytes": stride,
            "indexed_key_bytes": None,
        },
        "nodes": nodes,
        "gc": _gc(root / "gc.jsonl", run, members, start_ns, end_ns),
    }
