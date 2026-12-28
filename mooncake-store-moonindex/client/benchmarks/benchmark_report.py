"""Summarize a completed benchmark. Deltas are RUN minus baseline."""

import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path
import re

import run_benchmark as runner
from server_report import END, METHODS, READS, START, server_summary
from workload import load

REVOKE = "BatchPutRevokeV2"
REQUIRED = {
    "get": (READS[0],),
    "exist": (READS[1],),
    "put": (START, END),
    "revoke": (START, REVOKE),
}
LIMITS = {READS[0]: 20, READS[1]: 20, START: 100, END: 100}
UNSENT = ("Throttled", "NotSent")
BUSINESS = ("BatchError", "ItemError")
TRANSPORT = ("Timeout", "Disconnected", "InvalidResponse")
IO_FIELDS = ("calls", "bytes", "latency_us", "failed")
ENV_FIELDS = (
    "host",
    "kernel",
    "machine",
    "cpu_count",
    "python",
    "client_env",
    "profile",
    "capacity",
    "buffer_bytes",
    "direct_io",
    "gc_enabled",
    "timeout_ms",
    "run_timeout_s",
    "server_config",
    "max_write_bytes",
    "max_dfs_bytes",
)


def _check(valid, reason):
    if not valid:
        raise ValueError(reason)


def _unique(items):
    data = dict(items)
    _check(len(items) == len(data), "duplicate JSON field")
    return data


def _verify_run(run, manifest):
    # Reuse the launcher's constraints, including the aligned DFS budget.
    args = runner.parse(["."])
    fields = (
        "capacity",
        "buffer_bytes",
        "max_write_bytes",
        "max_dfs_bytes",
        "timeout_ms",
        "run_timeout_s",
    )
    _numbers(run, *fields)
    for key in fields:
        setattr(args, key, run[key])
    flags = run["server_config"]
    _numbers(flags, *flags)
    args.read_queue_size = flags["read_pool_queue_size"]
    args.start_queue_size = flags["write_lane_queue_size"]
    args.end_queue_size = flags["write_end_queue_size"]
    args.metrics_interval_ms = flags["rpc_metrics_interval_ms"]
    expected = runner.preflight(args, manifest)
    expected["status"] = "completed"
    codes = run["client_exit_codes"]
    _check(
        isinstance(codes, list)
        and len(codes) == expected["clients"]
        and all(type(v) is int and v == 0 for v in codes),
        "invalid client exit codes",
    )
    for key, value in expected.items():
        actual = json.dumps(run[key], sort_keys=True)
        _check(
            actual == json.dumps(value, sort_keys=True),
            f"inconsistent run.json field {key}",
        )
    for key, value in runner.CLIENT_ENV.items():
        _check(run["client_env"][key] == value, f"invalid {key}")
    for key in ("epoch", "client_version", "server_version"):
        _check(isinstance(run[key], str) and run[key], f"invalid {key}")
    for name in ("client", "server", "etcd"):
        digest = run["binaries"][name]["sha256"]
        _check(re.fullmatch("[0-9a-f]{64}", digest), f"invalid {name} sha256")


def _numbers(row, *fields):
    for field in fields:
        value = row[field]
        _check(type(value) is int and 0 <= value < 2**64, f"invalid {field}")


def _batch(row, request, size, start):
    _check(not row.get("detached"), "incomplete I/O observation")
    _numbers(row, "id", "ok", "miss", "failed", "bytes", "lag_ns")
    _numbers(row, "accepted", "accepted_ns")
    op = request["op"]
    n = len(request["hits"])
    hits = sum(request["hits"])
    ok = row["ok"]
    due = start + request["at_us"] * 1000
    _check(
        row["id"] == request["id"]
        and row["op"] == op
        and row["start_ns"] == due + row["lag_ns"]
        and ok <= hits
        and row["miss"] <= n - hits
        and ok + row["miss"] + row["failed"] == n
        and type(row["error"]) is int
        and bool(row["error"]) == bool(row["failed"])
        and (request["phase"] != "prepare" or not row["failed"])
        and row["bytes"] == (ok * size if op in ("put", "get") else 0),
        f"invalid batch {request['id']}",
    )
    if op == "put":
        _check(ok <= row["accepted"] <= n, "invalid accepted count")
        _check(row["accepted_ns"] <= row["latency_ns"], "invalid put time")
    else:
        _check(not row["accepted"] and not row["accepted_ns"], "non-put")


def _rpc(row, epoch):
    _numbers(row, "key_count", "succeeded", "misses", "failed")
    outcome = row["outcome"]
    n = row["key_count"]
    _check(
        row["method"] in METHODS
        and row["epoch"] == epoch
        and isinstance(row["address"], str)
        and row["address"]
        and n
        and (not row["misses"] or row["method"] in READS)
        and type(row["status"]) is int
        and bool(row["status"]) == (outcome in BUSINESS),
        "invalid RPC metadata",
    )
    total = row["succeeded"] + row["misses"] + row["failed"]
    if outcome in UNSENT + TRANSPORT:
        _check(total == 0, "unexpected response counts")
        if outcome in UNSENT:
            _check(row["latency_ns"] == 0, "unsent RPC has latency")
        return
    _check(
        total == n
        and (
            (outcome == "Success" and row["succeeded"] == n)
            or (outcome == "Miss" and row["misses"] and not row["failed"])
            or (outcome == "BatchError" and row["failed"] == n)
            or (outcome == "ItemError" and row["failed"])
        ),
        "invalid RPC outcome or response counts",
    )


def _client(stream, run, client, plan, phases):
    # The recorder emits exactly one block per phase, even on idle clients.
    rows = (json.loads(line, object_pairs_hook=_unique) for line in stream)
    for phase in runner.PHASES:
        data = phases[phase]

        def take():
            row = next(rows, None)
            _check(row and row["phase"] == phase, f"incomplete {phase}")
            return row

        header = take()
        _check(header["kind"] == "phase", "missing phase header")
        _numbers(header, "start_ns", "elapsed_ns")
        start = header["start_ns"]
        end = start + header["elapsed_ns"]
        _check(start and end > start, "invalid phase duration")
        data["phase"].append(header)
        needed, observed = Counter(), Counter()

        def timed(row):
            _numbers(row, "start_ns", "latency_ns")
            t = row["start_ns"]
            _check(start <= t <= t + row["latency_ns"] <= end, "bad timing")

        for req in plan[client, phase]:
            row = take()
            _check(row["kind"] == "batch", "missing batch")
            timed(row)
            _batch(row, req, run["value_bytes"], start)
            for method in REQUIRED[row["op"]]:
                needed[method, "ok"] += row["ok"]
                needed[method, "miss"] += row["miss"]
            data["batch"].append(row)
        row = take()
        while row["kind"] == "rpc":
            timed(row)
            _rpc(row, run["epoch"])
            observed[row["method"], "ok"] += row["succeeded"]
            observed[row["method"], "miss"] += row["misses"]
            data["rpc"].append(row)
            row = take()
        data["missing"].append(needed - observed)
        for write in (False, True):
            if write:
                row = take()
            _check(row["kind"] == "io" and row["write"] is write, "bad I/O")
            _numbers(row, *IO_FIELDS)
            _check(row["failed"] <= row["calls"], "bad I/O failures")
            data["io"].append(row)
    for _ in rows:
        raise ValueError("unexpected client records")


def _latency(rows, key="latency_ns"):
    values = sorted(r[key] for r in rows)
    n = len(values)

    def rank(per_mille):
        return values[(n * per_mille - 1) // 1000] / 1e6 if n else None

    return {
        "samples": n,
        "mean_ms": sum(values) / n / 1e6 if n else None,
        "p99_ms": rank(990),
        "p999_ms": rank(999),
    }


def _method(rows, seconds, limit, missing):
    outcomes = Counter(r["outcome"] for r in rows)
    attempted = [r for r in rows if r["outcome"] not in UNSENT]
    stats = _latency(attempted)
    n = len(attempted)
    timeouts = outcomes["Timeout"]
    mean = stats["mean_ms"]
    valid = outcomes["Success"] + outcomes["Miss"]
    score = limit and valid and not missing
    statuses = Counter(str(r["status"]) for r in rows if r["status"])
    return {
        **stats,
        "rpc_per_s": n / seconds,
        "timeouts": timeouts,
        "timeout_rate": timeouts / n if n else None,
        "failures": n - valid,
        "business_errors": sum(outcomes[k] for k in BUSINESS),
        "status_counts": statuses,
        "throttled": outcomes["Throttled"],
        "not_sent": outcomes["NotSent"],
        "outcomes": outcomes,
        "missing_keys": missing,
        "limit_ms": limit,
        "margin_ms": limit - mean if score else None,
        "passed": mean <= limit if score else None,
    }


def _phase(data, run, name):
    start = data["phase"][0]["start_ns"]
    _check(all(r["start_ns"] == start for r in data["phase"]), "start skew")
    elapsed = max(r["elapsed_ns"] for r in data["phase"])
    seconds = elapsed / 1e9
    limits = {}
    if name == "measure":
        if run["run_kind"] == "normal":
            limits = LIMITS
        elif run["run_kind"] == "revoke":
            limits = {REVOKE: 100}
    methods = {}
    gaps = data["missing"]
    for method in METHODS:
        rows = [r for r in data["rpc"] if r["method"] == method]
        missing = sum(c[method, "ok"] + c[method, "miss"] for c in gaps)
        methods[method] = _method(rows, seconds, limits.get(method), missing)

    batches = data["batch"]
    n = len(batches)
    correct = sum(not r["failed"] for r in batches)
    count = n * run["manifest"]["config"]["batch_size"]
    keys = {k: sum(r[k] for r in batches) for k in ("ok", "miss", "failed")}
    keys["samples"] = count
    keys["accuracy"] = (keys["ok"] + keys["miss"]) / count if count else None

    def throughput(op, field="ok", latency="latency_ns"):
        rows = [r for r in batches if r["op"] == op]
        total = sum(r[field] for r in rows)
        size = total * run["value_bytes"]
        return {
            **_latency(rows, latency),
            "keys": total,
            "bytes": size,
            "keys_per_s": total / seconds,
            "bytes_per_s": size / seconds,
        }

    io = {"source": "FsIoObserver adapter calls", "physical_iops": None}
    for write, direction in ((False, "read"), (True, "write")):
        obs = [r for r in data["io"] if r["write"] == write]
        io[direction] = {k: sum(r[k] for r in obs) for k in IO_FIELDS}
        io[direction]["calls_per_s"] = io[direction]["calls"] / seconds
        io[direction]["bytes_per_s"] = io[direction]["bytes"] / seconds
    return {
        "start_ns": start,
        "end_ns": start + elapsed,
        "elapsed_ns": elapsed,
        "methods": methods,
        "batches": {
            **_latency(batches),
            "batches_per_s": n / seconds,
            "correct": correct,
            "failed": n - correct,
            "accuracy": correct / n if n else None,
        },
        "keys": keys,
        "lag": _latency(batches, "lag_ns"),
        "accepted": throughput("put", "accepted", "accepted_ns"),
        "published": throughput("put"),
        "readback": throughput("get"),
        "io": io,
    }


def report(directory):
    directory = Path(directory)
    manifest, requests = load(directory)
    plan = defaultdict(list)
    for req in requests:
        plan[req["client"], req["phase"]].append(req)
    raw = (directory / "run.json").read_bytes()
    run = json.loads(raw, object_pairs_hook=_unique)
    try:
        _verify_run(run, manifest)
        data = {phase: defaultdict(list) for phase in runner.PHASES}
        names = {f"client-{i}.jsonl" for i in range(run["clients"])}
        actual = {p.name for p in directory.glob("client-*.jsonl")}
        _check(actual == names, "missing or extra client samples")
        for client in range(run["clients"]):
            with (directory / f"client-{client}.jsonl").open() as stream:
                _client(stream, run, client, plan, data)
        phases = {}
        previous = 0
        for name in runner.PHASES:
            phase = _phase(data[name], run, name)
            _check(phase["start_ns"] >= previous, "overlapping phases")
            phases[name] = phase
            previous = phase["end_ns"]
        measure = phases["measure"]
        start, end = measure["start_ns"], measure["end_ns"]
        if "warmup_done_ns" in run:
            _numbers(run, "warmup_done_ns")
            warmup_end = phases["warmup"]["end_ns"]
            _check(warmup_end <= run["warmup_done_ns"] <= start, "bad gate")
        span = end - phases["prepare"]["start_ns"]
        _check(span < run["run_timeout_s"] * 10**9, "run exceeded timeout")
        server = server_summary(directory, run, start, end)
    except (TypeError, KeyError, IndexError) as exc:
        raise ValueError(f"invalid run or sample: {exc}") from exc
    versions = {k: run[k] for k in ("client_version", "server_version")}
    for role in ("client", "server", "etcd"):
        versions[f"{role}_sha256"] = run["binaries"][role]["sha256"]
    return {
        "scenario": manifest["config"]["scenario"],
        "run_kind": run["run_kind"],
        "manifest": manifest,
        "environment": {k: run.get(k) for k in ENV_FIELDS},
        "versions": versions,
        "phases": phases,
        "server": server,
    }


def compare(before, after):
    """Compare measured methods and disclose any changes in conditions."""
    scenarios = before["scenario"], after["scenario"]
    pressure = scenarios == ("read", "start_full")
    a, b = before["manifest"], after["manifest"]
    _check(pressure or a == b, "baseline and run have different inputs")

    def changes(left, right):
        return {k: [v, right[k]] for k, v in left.items() if v != right[k]}

    def delta(method, field):
        x = before["phases"]["measure"]["methods"][method][field]
        y = after["phases"]["measure"]["methods"][method][field]
        return y - x if x is not None and y is not None else None

    fields = (
        "mean_ms",
        "p99_ms",
        "p999_ms",
        "samples",
        "timeout_rate",
        "failures",
        "business_errors",
        "rpc_per_s",
    )
    methods = READS if pressure else METHODS
    if pressure:
        fields = ("p99_ms",)
    env = changes(before["environment"], after["environment"])
    return {
        "kind": "read_vs_start_full" if pressure else "same_input",
        "baseline_sha256": a["sha256"],
        "config_changes": changes(a["config"], b["config"]),
        "version_changes": changes(before["versions"], after["versions"]),
        "environment_changes": env,
        "deltas": {m: {k: delta(m, k) for k in fields} for m in methods},
    }


def overview(result):
    phase = result["phases"]["measure"]
    print(result["scenario"], "measure", phase["elapsed_ns"] / 1e9, "s")
    for name in ("batches", "keys"):
        stats = phase[name]
        print(name, stats["samples"], "accuracy", stats["accuracy"])
    print("batches/s", phase["batches"]["batches_per_s"])
    fields = (
        "samples",
        "mean_ms",
        "p99_ms",
        "p999_ms",
        "rpc_per_s",
        "timeout_rate",
        "failures",
        "business_errors",
        "throttled",
        "not_sent",
        "missing_keys",
        "limit_ms",
        "margin_ms",
    )
    print("method", *fields, "mean_passed")
    for method, stats in phase["methods"].items():
        values = [stats[k] for k in (*fields, "passed")]
        print(method, *("-" if v is None else v for v in values))
    for key in ("accepted", "published", "readback"):
        print(key, phase[key]["bytes_per_s"], "B/s")
    for key in ("read", "write"):
        print("FsIoObserver", key, phase["io"][key]["calls_per_s"], "calls/s")
    for key in ("isolation", "coverage_ns"):
        print(key, result["server"].get(key))
    if "comparison" in result:
        print(json.dumps(result["comparison"], indent=2))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--json", type=Path)
    args = parser.parse_args(argv)
    try:
        result = report(args.run)
        if args.baseline:
            result["comparison"] = compare(report(args.baseline), result)
        if args.json:
            with args.json.open("x") as output:
                print(json.dumps(result, indent=2), file=output)
    except (ValueError, OSError) as exc:
        parser.error(str(exc))
    overview(result)


if __name__ == "__main__":
    main()
