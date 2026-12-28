"""Verify routing inputs offline. Only --execute calls the C++ planner."""

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import random
import subprocess

import workload

CASES = ("random", "hot", "unaligned", "missing_head")
VARIANTS = ("hrw", "equal", "weighted")
SIZE = 4096


def synthetic(case, batches, window=128, seed=0):
    """Keep 4096 selected 128-byte keys regardless of the chain offset."""
    if case not in CASES or window not in (128, 256) or batches < 1:
        raise ValueError("invalid synthetic workload")
    rng = random.Random(seed)
    shared = SIZE // 2 if case == "hot" else 0
    prefix = [rng.randbytes(64).hex() for _ in range(shared)]
    offset = int(case in ("unaligned", "missing_head"))
    end = SIZE + offset
    for _ in range(batches):
        chain = prefix + [rng.randbytes(64).hex() for _ in range(end - shared)]
        hints = []
        for i in range(0, end, window):
            if not i and case == "missing_head":
                continue
            start = max(0, i - offset)
            hints.append([chain[i], start, min(i + window, end) - offset])
        yield {"keys": chain[offset:], "route_hints": hints}


def _key(value):
    return isinstance(value, str) and 0 < len(value.encode()) <= 65535


def _unique(items):
    row = dict(items)
    if len(row) != len(items):
        raise ValueError("duplicate JSON field")
    return row


def _request(row):
    if not isinstance(row, dict):
        raise ValueError("expected a batch object")
    keys, hints = row.get("keys"), row.get("route_hints")
    if not isinstance(keys, list) or not keys or not all(map(_key, keys)):
        raise ValueError("invalid keys")
    if not isinstance(hints, list):
        raise ValueError("expected route_hints")
    routes = list(keys)
    lower = 0
    for hint in hints:
        if not isinstance(hint, list) or len(hint) != 3:
            raise ValueError("expected [head, start, end]")
        head, start, end = hint
        if (
            not _key(head)
            or type(start) is not int
            or type(end) is not int
            or not lower <= start < end <= len(keys)
        ):
            raise ValueError("invalid window")
        routes[start:end] = [head] * (end - start)
        lower = end
    if len(set(keys)) != len(set(zip(keys, routes))):
        raise ValueError("conflicting routes for repeated key")
    return {"keys": keys, "route_hints": hints}


def read_requests(path):
    """Use only the measurement phase of M08, or preserve every L3 batch."""
    path = Path(path)
    if path.is_dir():
        for row in workload.iter_requests(path):
            if row["phase"] == "measure":
                yield _request(row)
    else:
        with path.open(encoding="utf-8") as stream:
            for line in stream:
                yield _request(json.loads(line, object_pairs_hook=_unique))


def _check_routes(reply, size, hints, count):
    if not isinstance(reply, dict) or not isinstance(reply.get("ns"), dict):
        raise ValueError("missing route timings")
    for name in VARIANTS:
        ns = reply["ns"].get(name)
        targets = reply.get(name)
        if (
            type(ns) is not int
            or ns < 0
            or not isinstance(targets, list)
            or len(targets) != size
            or any(type(i) is not int or not 0 <= i < count for i in targets)
        ):
            raise ValueError(f"invalid {name} result")
        for _, start, end in hints:
            if targets[start:end].count(targets[start]) != end - start:
                raise ValueError(f"{name} split a window")
    if reply["hrw"] != reply["equal"]:
        raise ValueError("equal weights differ from HRW")
    for old, new in zip(reply["equal"], reply["weighted"]):
        if old != new and new != 0:
            raise ValueError("migration to an unchanged node")


def _p99(histogram):
    rank = (sum(histogram.values()) * 99 + 99) // 100
    for value in sorted(histogram):
        rank -= histogram[value]
        if rank <= 0:
            return value


def summarize(requests, nodes, route):
    """One tool exchange per batch. Only counters survive between batches."""
    count = len(nodes)
    if not count or len(set(nodes)) != count:
        raise ValueError("expected distinct nodes")
    digest = hashlib.sha256()
    fanout = {m: Counter() for m in VARIANTS}
    busiest = {m: Counter() for m in VARIANTS}
    load = {m: Counter() for m in VARIANTS}
    elapsed = Counter()
    incoming, outgoing = [0] * count, [0] * count
    batches = keys = windows = fallback = moved = 0
    for row in requests:
        request = _request(row)
        digest.update((json.dumps(request, sort_keys=True) + "\n").encode())
        hints = request["route_hints"]
        size = len(request["keys"])
        batches += 1
        keys += size
        windows += len(hints)
        fallback += size - sum(end - start for _, start, end in hints)
        if route is None:
            continue
        reply = route(dict(request, nodes=nodes))
        _check_routes(reply, size, hints, count)
        for name in VARIANTS:
            hits = Counter(reply[name])
            fanout[name][len(hits)] += 1
            busiest[name][max(hits.values())] += 1
            load[name].update(hits)
            elapsed[name] += reply["ns"][name]
        old, new = reply["equal"], reply["weighted"]
        moved += sum(x != y for x, y in zip(old, new))
        # Gaps route per key. Only explicit ranges count as windows.
        for _, start, _ in hints:
            if old[start] != new[start]:
                outgoing[old[start]] += 1
                incoming[new[start]] += 1

    if not batches:
        raise ValueError("empty routing input")
    result = {
        "mode": "offline",
        "status": "dry-run" if route is None else "completed",
        "sha256": digest.hexdigest(),
        "nodes": nodes,
        "hash_seed": 0,
        "encoding": "B2 u32le length-prefixed UTF-8",
        "routing_namespace": "default",
        "batches": batches,
        "keys": keys,
        "windows": windows,
        "fallback_keys": fallback,
    }
    if route is None:
        return result
    variants = {}
    for name in VARIANTS:
        counts = [load[name][i] for i in range(count)]
        total = sum(v * n for v, n in fanout[name].items())
        variants[name] = {
            "weights": [2 if name == "weighted" else 1] + [1] * (count - 1),
            "fanout_mean": total / batches,
            "fanout_p99": _p99(fanout[name]),
            "busiest_keys_p99": _p99(busiest[name]),
            "keys_by_node": counts,
            "share_by_node": [n / keys for n in counts],
            "route_mean_us": elapsed[name] / batches / 1000,
        }
    result["variants"] = variants
    result["equal_verified"] = True
    result["migration"] = {
        "moved_windows": sum(incoming),
        "window_rate": sum(incoming) / windows if windows else None,
        "incoming": incoming,
        "outgoing": outgoing,
        "moved_keys": moved,
        "key_rate": moved / keys,
    }
    return result


def _execute(binary, requests, nodes):
    with subprocess.Popen(
        [binary.resolve()],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        encoding="utf-8",
    ) as child:

        def route(row):
            print(json.dumps(row), file=child.stdin, flush=True)
            line = child.stdout.readline()
            if not line:
                raise ValueError("planner stopped before replying")
            return json.loads(line, object_pairs_hook=_unique)

        try:
            result = summarize(requests, nodes, route)
            child.stdin.close()
            if child.stdout.read(1) or child.wait():
                raise ValueError("unexpected planner output or exit")
            return result
        finally:
            if child.poll() is None:
                child.kill()


def run(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--plan", type=Path)
    source.add_argument("--trace", type=Path)
    source.add_argument("--synthetic", choices=CASES, default="random")
    parser.add_argument("--nodes", type=int, choices=(10, 20), default=10)
    parser.add_argument("--window", type=int, choices=(128, 256))
    parser.add_argument("--batches", type=int)
    parser.add_argument("--seed", type=int)
    parser.add_argument("--binary", type=Path)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--json", type=Path)
    args = parser.parse_args(argv)
    nodes = [f"192.0.2.{101 + i}:50051" for i in range(args.nodes)]
    if args.execute and not args.binary:
        raise ValueError("--execute requires --binary")
    if args.json and (args.json.exists() or args.json.is_symlink()):
        raise FileExistsError(f"refusing to overwrite {args.json}")
    if args.plan or args.trace:
        if any(v is not None for v in (args.window, args.batches, args.seed)):
            raise ValueError("synthetic options cannot change an input trace")
        if args.plan and not args.plan.is_dir():
            raise ValueError("--plan requires a workload directory")
        if args.trace and not args.trace.is_file():
            raise ValueError("--trace requires a JSONL file")
        requests = read_requests(args.plan or args.trace)
        info = {"source": "plan" if args.plan else "trace"}
    else:
        seed, window = args.seed or 0, args.window or 128
        batches = 1 if args.batches is None else args.batches
        requests = synthetic(args.synthetic, batches, window, seed)
        info = {"source": args.synthetic, "seed": seed, "window": window}
    if args.execute:
        try:
            result = _execute(args.binary, requests, nodes)
        except BrokenPipeError as exc:
            raise ValueError("planner stopped reading requests") from exc
    else:
        result = summarize(requests, nodes, None)
    result.update(info)
    if args.json:
        with args.json.open("x") as output:
            print(json.dumps(result, indent=2), file=output)
    return result


if __name__ == "__main__":
    try:
        print(json.dumps(run(), indent=2))
    except (OSError, ValueError) as error:
        raise SystemExit(str(error))
