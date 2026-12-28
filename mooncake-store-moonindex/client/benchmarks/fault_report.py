"""Split offline fault evidence into half-open intervals by RPC start time."""

import argparse
from collections import Counter, defaultdict
import json
import math
from pathlib import Path
import re

from comparison import LIMITS, NORMAL_LIMITS, REVOKE
from server_report import METHODS


def _ns(value):
    if type(value) is not int or value < 0:
        raise ValueError("invalid timestamp in ns")
    return value


def _digest(value):
    if not isinstance(value, str) or not re.fullmatch("[a-f0-9]{64}", value):
        raise ValueError("invalid input SHA256")
    return value


def _timeline(event, run, start, end):
    if (
        _digest(event["input_sha256"]) != run["manifest"]["sha256"]
        or _ns(event["started_ns"]) != run["started_ns"]
        or event["clock"] not in ("unix", "monotonic")
        or event["clock"] != run.get("clock", "monotonic")
    ):
        raise ValueError("event and run identity or clock mismatch")
    if event["event"] not in ("fault", "failover"):
        raise ValueError("unknown event type")
    node = event["node"]
    if not isinstance(node, str) or not node:
        raise ValueError("missing target node")
    addresses = {s["address"] for s in run.get("servers", [])}
    if addresses and node not in addresses:
        raise ValueError("unknown target node")
    if event["node_class"] not in ("ordinary", "hottest"):
        raise ValueError("unknown node class")
    fault = _ns(event["event_ns"])
    repair = event.get("recovery_ns")
    stable = event.get("recovered_ns")
    if not _ns(start) <= fault < _ns(end):
        raise ValueError("event outside measurement")
    if repair is None:
        if stable is not None:
            raise ValueError("missing start of recovery")
        repair = end
    if stable is None:
        stable = end
    if not fault < _ns(repair) <= _ns(stable) <= end:
        raise ValueError("unordered recovery timestamps")
    return {
        "normal": (start, fault),
        event["event"]: (fault, repair),
        "recovering": (repair, stable),
        "recovered": (stable, end),
    }


def _engine_samples(path):
    from benchmark_report import _unique

    records = {}
    if not path.exists():
        return records
    with path.open() as stream:
        for line in stream:
            row = json.loads(line, object_pairs_hook=_unique)
            key = row["request_id"]
            if not isinstance(key, str) or not key or key in records:
                raise ValueError("invalid or duplicate L3 request ID")
            _digest(row["input_sha256"])
            for name in ("prefix_tokens", "recomputed_tokens", "ttft_ms"):
                value = row.get(name)
                if value is None:
                    continue
                kinds = (int, float) if name == "ttft_ms" else (int,)
                if type(value) not in kinds or value < 0:
                    raise ValueError(f"invalid L3 {name}")
                if isinstance(value, float) and not math.isfinite(value):
                    raise ValueError(f"invalid L3 {name}")
            records[key] = row
    return records


def _impact(pairs, matched):
    result = {
        "status": "unverified",
        "pairs": len(pairs),
        "prefix_truncation_rate": None,
        "recomputed_tokens_delta": None,
        "baseline_ttft_p99_ms": None,
        "affected_ttft_p99_ms": None,
        "ttft_p99_increase_pct": None,
    }
    if not matched or not pairs:
        return result

    def complete(field):
        return all(r.get(field) is not None for pair in pairs for r in pair)

    if complete("prefix_tokens"):
        field = "prefix_tokens"
        shorter = sum(b[field] < a[field] for a, b in pairs)
        result["prefix_truncation_rate"] = shorter / len(pairs)
    if complete("recomputed_tokens"):
        result["recomputed_tokens_delta"] = sum(
            b["recomputed_tokens"] - a["recomputed_tokens"] for a, b in pairs
        )
    if complete("ttft_ms"):
        rank = (99 * len(pairs) - 1) // 100
        before = sorted(a["ttft_ms"] for a, _ in pairs)[rank]
        after = sorted(b["ttft_ms"] for _, b in pairs)[rank]
        result["baseline_ttft_p99_ms"] = before
        result["affected_ttft_p99_ms"] = after
        if before:
            result["ttft_p99_increase_pct"] = 100 * (after - before) / before
    if None not in result.values():
        result["status"] = "observed"
    return result


def _read_calls(directory, run, segment):
    # benchmark_report also imports this module for the full-run report.
    from benchmark_report import REQUIRED, _numbers, _rpc, _unique

    calls = defaultdict(list)
    identities = defaultdict(Counter)
    clients = run["clients"]
    if type(clients) is not int or clients < 1:
        raise ValueError("invalid client count")
    files = sorted(directory.glob("client-*.jsonl"))
    expected = {f"client-{i}.jsonl" for i in range(clients)}
    finished = run["status"] == "completed"
    targets = {s["address"]: s["epoch"] for s in run.get("servers", [])}
    local = None if targets else run.get("epoch")
    truncated = batches = 0
    seen = set()
    gaps = Counter()
    for path in files:
        needed, observed = Counter(), Counter()
        with path.open() as stream:
            for line in stream:
                try:
                    row = json.loads(line, object_pairs_hook=_unique)
                except json.JSONDecodeError:
                    if finished or line.endswith("\n"):
                        raise
                    truncated += 1
                    continue
                if row["phase"] != "measure":
                    continue
                seen.add(path.name)
                if row["kind"] == "batch":
                    batches += 1
                    _numbers(row, "ok", "miss")
                    for method in REQUIRED[row["op"]]:
                        needed[method, "ok"] += row["ok"]
                        needed[method, "miss"] += row["miss"]
                if row["kind"] != "rpc":
                    continue
                _numbers(row, "start_ns", "latency_ns")
                address, epoch = row["address"], row["epoch"]
                if not isinstance(epoch, str) or not epoch.strip():
                    raise ValueError("missing RPC epoch")
                declared = targets.get(address, local)
                if finished and not declared:
                    raise ValueError("unknown RPC target")
                _rpc(row, declared if finished else None)
                name = segment(row["start_ns"])
                method = row["method"]
                calls[name, method].append(row)
                identities[name][address, epoch, declared] += 1
                observed[method, "ok"] += row["succeeded"]
                observed[method, "miss"] += row["misses"]
        for (method, _), n in (needed - observed).items():
            gaps[method] += n
    config = run["manifest"]["config"]
    complete = (
        finished
        and bool(calls)
        and seen == expected
        and run.get("client_exit_codes") == [0] * clients
        and batches == config.get("batches", batches)
    )
    return calls, identities, gaps, complete, truncated


def _analyze(directory, run, start, end, event):
    from benchmark_report import _method

    bounds = _timeline(event, run, start, end)

    def segment(t):
        for name, (left, right) in bounds.items():
            if left <= t < right:
                return name
        raise ValueError("sample outside measurement")

    baseline = _engine_samples(directory / "l3-baseline.jsonl")
    affected = _engine_samples(directory / "l3-affected.jsonl")
    pairs = defaultdict(list)
    for key, row in affected.items():
        name = segment(_ns(row["start_ns"]))
        if key in baseline:
            if baseline[key]["input_sha256"] != row["input_sha256"]:
                raise ValueError(f"L3 input mismatch for {key}")
            pairs[name].append((baseline[key], row))

    evidence = _read_calls(directory, run, segment)
    calls, epochs, gaps, complete, truncated = evidence
    limits = {}
    scenario = run["manifest"]["config"]["scenario"]
    if (
        complete
        and run["run_kind"] == "normal"
        and scenario in ("read", "write", "mixed")
    ):
        limits = NORMAL_LIMITS
    if complete and run["run_kind"] == "revoke" and scenario == "revoke":
        limits = {REVOKE: LIMITS[REVOKE]}
    segments = {}
    for name, (left, right) in bounds.items():
        if left == right:
            segments[name] = None
            continue
        methods = {}
        crossings = 0
        seconds = (right - left) / 1e9
        for method in METHODS:
            rows = calls[name, method]
            limit = None
            if name in ("normal", "recovered") and not gaps[method]:
                limit = limits.get(method)
            methods[method] = _method(rows, seconds, limit)
            crossings += sum(
                row["start_ns"] + row["latency_ns"] > right for row in rows
            )
        segments[name] = {
            "start_ns": left,
            "end_ns": right,
            "crossing_rpcs": crossings,
            "epochs": [
                dict(address=a, epoch=e, declared_epoch=d, records=n)
                for (a, e, d), n in epochs[name].items()
            ],
            "methods": methods,
            "l3": _impact(pairs[name], baseline.keys() == affected.keys()),
        }
    stable = event.get("recovered_ns")
    recovery = None if stable is None else (stable - event["event_ns"]) / 1e6
    return {
        **event,
        "status": "observed" if complete and not gaps else "unverified",
        "whole_run_eligible": False,
        "missing_keys_by_method": gaps,
        "truncated_lines": truncated,
        "recovery_ms": recovery,
        "baseline_requests": len(baseline),
        "affected_requests": len(affected),
        "segments": segments,
    }


def analyze(directory, run, start_ns, end_ns):
    """Return None for a regular run without an event manifest."""
    directory = Path(directory)
    path = directory / "fault.json"
    if not path.exists():
        return None
    try:
        from benchmark_report import _unique

        event = json.loads(path.read_bytes(), object_pairs_hook=_unique)
        return _analyze(directory, run, start_ns, end_ns, event)
    except (KeyError, TypeError, OverflowError) as exc:
        raise ValueError(f"invalid fault evidence: {exc}") from exc


def main(argv=None):
    from benchmark_report import _unique

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--start-ns", type=int, required=True)
    parser.add_argument("--end-ns", type=int, required=True)
    parser.add_argument("--json", type=Path)
    args = parser.parse_args(argv)
    try:
        raw = (args.directory / "run.json").read_bytes()
        run = json.loads(raw, object_pairs_hook=_unique)
        data = analyze(args.directory, run, args.start_ns, args.end_ns)
        if data is None:
            raise ValueError("missing fault.json")
        output = json.dumps(data, indent=2)
        if args.json:
            with args.json.open("x") as stream:
                print(output, file=stream)
        print(output)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
