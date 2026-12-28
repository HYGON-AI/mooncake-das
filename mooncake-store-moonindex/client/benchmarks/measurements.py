"""Observations at the batch, Store and index boundaries."""

from collections import Counter, defaultdict
import json
import re

from server_report import END, READS, START

PATHS = ("direct_calls", "staged_calls", "buffered_calls")
BATCH_TIMES = {"get": ("query_ns", "dfs_read_ns"), "put": ("terminal_ns",)}
STAGES = (
    "buffer_wait_us",
    "staging_us",
    "queue_wait_us",
    "dfs_write_us",
    "completion_us",
    "enqueue_to_completion_us",
)
FIRST = {"put": START, "revoke": START, "get": READS[0], "exist": READS[1]}


def distribution(values):
    ordered = sorted(values)
    n = len(ordered)
    return {
        "samples": n,
        "mean": sum(ordered) / n if n else None,
        "p99": ordered[(99 * n - 1) // 100] if n else None,
        "p999": ordered[(999 * n - 1) // 1000] if n else None,
    }


def stages(batches, calls):
    """Count first-hop sub-batches, excluding terminals and feedback."""
    owners = defaultdict(Counter)
    unlinked = 0
    for rpc in calls:
        if rpc["method"] not in (START, *READS):
            continue
        if rpc["outcome"] in ("NotSent", "Throttled"):
            continue
        if "batch_id" not in rpc:
            unlinked += 1
            continue
        group = owners[rpc["batch_id"]]
        group[rpc["address"]] += rpc["key_count"]
    times = defaultdict(list)
    for row in batches:
        for name in BATCH_TIMES.get(row["op"], ()):
            if name in row:
                times[name].append(row[name])
    return {
        "linked_batches": len(owners),
        "unlinked_requests": unlinked,
        "fanout": distribution(len(g) for g in owners.values()),
        "busiest_keys": distribution(max(g.values()) for g in owners.values()),
        "stage_ns": {k: distribution(v) for k, v in times.items()},
    }


def validate_link(row, batch):
    op = batch["op"]
    methods = [FIRST[op]]
    if op in ("put", "revoke"):
        methods.append("BatchPutRevokeV2")
    if op == "put":
        methods.append(END)
    if row["method"] not in methods:
        raise ValueError("RPC method and batch do not match")


def write_trace(directory, run, headers):
    """Use enqueue time, not log delivery time. Exclude intermediate dumps."""
    if run["client_env"].get("MC_STORE_DFS_READ_TRACE") != "1":
        return None
    samples = []
    missing = 0
    for i, phase in enumerate(headers):
        path = directory / f"client-{i}.log"
        if not path.is_file() or "clock_offset_ns" not in phase:
            missing += 1
            continue
        start = phase["start_ns"] - phase["clock_offset_ns"]
        end = start + phase["elapsed_ns"]
        with path.open(errors="replace") as stream:
            for line in stream:
                if "DFS write timing:" not in line:
                    continue
                if "completion_us=" not in line:
                    continue
                fields = dict(re.findall(r"(\w+)=(\d+)", line))
                if not all(k in fields for k in ("enqueued_ns", *STAGES)):
                    missing += 1
                    continue
                if start <= int(fields["enqueued_ns"]) < end:
                    samples.append(fields)
    stats = {}
    for name in STAGES:
        stats[name] = distribution(int(row[name]) for row in samples)
    return {
        "chunks": len(samples),
        "missing_or_incomplete": missing,
        "stage_us": stats,
    }


def file_io(directory, run, start, end):
    """Join independently observed I/O. Never infer disk ops from RPCs."""
    path = directory / "io-evidence.json"
    if not path.exists():
        return {}
    data = json.loads(path.read_bytes())
    if (
        data["input_sha256"] != run["manifest"]["sha256"]
        or data["started_ns"] != run["started_ns"]
        or (data["start_ns"], data["end_ns"]) != (start, end)
    ):
        raise ValueError("I/O evidence belongs to another run or phase")
    result = {}
    seconds = (end - start) / 1e9
    for metric in data["measurements"]:
        unit = metric["unit"]
        if unit not in ("syscalls", "merged_runs", "device_ops"):
            raise ValueError("unknown I/O counter")
        if unit in result or not metric["source"]:
            raise ValueError("duplicate or unattributed I/O counter")
        item = {"source": metric["source"]}
        for direction in ("read", "write"):
            values = metric[direction]
            count = values["ops"]
            size, errors = values["bytes"], values["errors"]
            counters = (count, size, errors)
            if any(type(x) is not int or x < 0 for x in counters):
                raise ValueError("bad I/O counter")
            if errors > count or (not count and size):
                raise ValueError("inconsistent I/O counter")
            item[direction] = {
                "ops": count,
                "ops_per_s": count / seconds,
                "bytes_per_s": size / seconds,
                "error_rate": errors / count if count else None,
            }
        result[unit] = item
    return result
