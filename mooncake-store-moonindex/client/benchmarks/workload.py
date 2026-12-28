"""Generate or check MoonIndex replay files without contacting a server.

Batch counts and intervals are global within each phase. Percentages are
sampling probabilities: read_pct applies to mixed, exist_pct to reads,
and miss_pct to individual read keys.
"""

import argparse
from dataclasses import asdict, dataclass
import hashlib
import json
from pathlib import Path
import random
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "mooncake-store" / "benchmarks"))
from store_kv_bench import (  # noqa: E402
    make_key,
    write_json_atomic,
    write_jsonl,
)

sys.path.pop(0)

SCENARIOS = ("read", "write", "mixed", "revoke", "start_full", "read_full")
ALIGNMENT = 4096
KEY_SPACE = 10**16  # make_key reserves 16 decimal digits for the object ID.


@dataclass(frozen=True)
class Config:
    scenario: str = "mixed"
    seed: int = 1
    clients: int = 2
    workers: int = 1
    batch_size: int = 4
    value_bytes: int = 4096
    batches: int = 16
    warmup_batches: int = 2
    prepare_batches: int = 2
    interval_us: int = 1000
    read_pct: int = 70
    exist_pct: int = 50
    miss_pct: int = 0
    window: int = 128
    key_size: int = 32
    max_write_bytes: int = 1 << 30


def _phases(c):
    return (
        ("prepare", c.prepare_batches),
        ("warmup", c.warmup_batches),
        ("measure", c.batches),
    )


def _validate(c):
    if c.scenario not in SCENARIOS:
        raise ValueError("unknown scenario")
    positive = ("clients", "workers", "batch_size", "value_bytes", "batches")
    for name, value in asdict(c).items():
        if name == "scenario":
            continue
        minimum = 1 if name in positive else 0
        maximum = 100 if name.endswith("_pct") else sys.maxsize
        if type(value) is not int or not minimum <= value <= maximum:
            raise ValueError(f"{name} must be in [{minimum}, {maximum}]")
    if not 16 <= c.key_size < 2**16 or c.value_bytes >= 2**32:
        raise ValueError("key_size or value_bytes out of range")
    if c.scenario in ("start_full", "read_full"):
        if c.clients < 2 or c.batches < 2:
            raise ValueError("isolation needs two clients and two batches")
    reads = c.scenario in ("read", "start_full", "read_full") or (
        c.scenario == "mixed" and c.read_pct > 0
    )
    if reads and c.miss_pct < 100 and not c.prepare_batches:
        raise ValueError("expected hits require prepare_batches")
    counts = [count for _, count in _phases(c)]
    if sum(counts) * c.batch_size > KEY_SPACE:
        raise ValueError("object IDs exceed the key space")
    if (max(counts) - 1) * c.interval_us > sys.maxsize:
        raise ValueError("at_us overflow")


def _operation(c, client, rng):
    if c.scenario == "revoke":
        return "revoke"
    write = (
        c.scenario == "write"
        or (c.scenario == "mixed" and rng.randrange(100) >= c.read_pct)
        or (c.scenario == "start_full" and client == 0)
        or (c.scenario == "read_full" and client != 0)
    )
    if write:
        return "put"
    return "exist" if rng.randrange(100) < c.exist_pct else "get"


def _schedule(c):
    # Keep operation sampling independent of key selection and batch size.
    rng = random.Random(c.seed)
    for phase, count in _phases(c):
        for i in range(count):
            client = i % c.clients
            op = "put" if phase == "prepare" else _operation(c, client, rng)
            yield phase, i, client, op


def _requests(c):
    rng = random.Random(c.seed)
    base = rng.randrange(KEY_SPACE)
    size = c.batch_size

    def key(batch, slot):
        # Reserve a distinct range for every write, revoke and forced miss.
        index = (base + batch * size + slot) % KEY_SPACE
        return make_key("moonindex", c.key_size, index)

    for rid, (phase, i, client, op) in enumerate(_schedule(c)):
        source = rid
        hits = [True] * size
        if op in ("get", "exist"):
            if c.prepare_batches:
                source = rng.randrange(c.prepare_batches)
            hits = [rng.randrange(100) >= c.miss_pct for _ in range(size)]
        keys = [key(source if hit else rid, j) for j, hit in enumerate(hits)]
        hints = []
        if c.window:
            # A miss at the window head must not reroute the other hits.
            for start in range(0, size, c.window):
                end = min(start + c.window, size)
                hints.append([key(source, start), start, end])
        yield {
            "id": rid,
            "phase": phase,
            "client": client,
            "worker": i // c.clients % c.workers,
            "at_us": i * c.interval_us,
            "op": op,
            "keys": keys,
            "route_hints": hints,
            "hits": hits,
        }


def _encoded(value):
    return json.dumps(value, sort_keys=True).encode()


def _config_digest(c):
    return hashlib.sha256(_encoded(asdict(c))).hexdigest()


def _manifest(c):
    # Check the whole reservation budget before writing the first row.
    aligned = (c.value_bytes + ALIGNMENT - 1) // ALIGNMENT * ALIGNMENT
    objects = 0
    for _, _, _, op in _schedule(c):
        if op in ("put", "revoke"):
            objects += c.batch_size
            if objects * aligned > c.max_write_bytes:
                raise ValueError("aligned writes exceed max_write_bytes")
    return {
        "schema_version": 1,
        "config": asdict(c),
        "config_sha256": _config_digest(c),
        "rows": sum(count for _, count in _phases(c)),
        "logical_write_bytes": objects * c.value_bytes,
        "aligned_write_bytes": objects * aligned,
    }


def save(directory, config):
    """Write the replay inputs and return the manifest."""
    _validate(config)
    directory = Path(directory)
    for name in ("manifest.json", "manifest.json.tmp", "requests.jsonl"):
        target = directory / name
        if target.exists() or target.is_symlink():
            raise FileExistsError(f"refusing to overwrite {target}")
    manifest = _manifest(config)
    path = directory / "requests.jsonl"
    write_jsonl(path, _requests(config))
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1 << 20), b""):
            digest.update(chunk)
    manifest["sha256"] = digest.hexdigest()
    write_json_atomic(directory / "manifest.json", manifest)
    return manifest


def _unique_fields(pairs):
    record = dict(pairs)
    if len(record) != len(pairs):
        raise ValueError("duplicate manifest field")
    return record


def _open(directory, expected=None):
    directory = Path(directory)
    try:
        raw = (directory / "manifest.json").read_bytes()
        manifest = json.loads(raw, object_pairs_hook=_unique_fields)
        config = Config(**manifest["config"])
    except (KeyError, TypeError) as exc:
        raise ValueError("invalid manifest config") from exc
    _validate(config)
    if manifest.get("config_sha256") != _config_digest(config):
        raise ValueError("invalid config_sha256")
    if expected is not None:
        _validate(expected)
        if expected != config:
            raise ValueError("unexpected workload config")
    return manifest, _verified_rows(directory, config, manifest)


def _verified_rows(directory, config, manifest):
    digest = hashlib.sha256()
    with (directory / "requests.jsonl").open("rb") as stream:
        for i, request in enumerate(_requests(config), 1):
            raw = stream.readline()
            # Schema v1 uses write_jsonl's canonical encoding. Compare bytes
            # to catch e.g. true vs 1 and duplicate fields, even if rehashed.
            if raw != _encoded(request) + b"\n":
                raise ValueError(f"invalid request at row {i}")
            digest.update(raw)
            yield request
        if stream.read(1):
            raise ValueError("extra request data")
    verified = _manifest(config)
    verified["sha256"] = digest.hexdigest()
    if _encoded(manifest) != _encoded(verified):
        raise ValueError("invalid manifest, budget or sha256")


def iter_requests(directory):
    """For offline analysis only. Exhaust the iterator to verify the digest."""
    return _open(directory)[1]


def load(directory, expected=None):
    """Validate all inputs before returning (manifest, requests) for replay."""
    manifest, requests = _open(directory, expected)
    return manifest, list(requests)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    generate = commands.add_parser("generate")
    generate.add_argument("directory")
    generate.add_argument(
        "--scenario",
        choices=SCENARIOS,
        default=Config.scenario,
        help="Operation mix or queue pressure direction",
    )
    for name in asdict(Config()):
        if name != "scenario":
            option = "--" + name.replace("_", "-")
            generate.add_argument(option, type=int, default=argparse.SUPPRESS)
    commands.add_parser("check").add_argument("directory")
    options = vars(parser.parse_args())
    directory = options.pop("directory")
    try:
        if options.pop("command") == "generate":
            # Use independent workers for pressure and progress probes.
            # Only measured queue rejections establish actual saturation.
            if options["scenario"] in ("start_full", "read_full"):
                options.setdefault("workers", 8)
                options.setdefault("interval_us", 0)
            manifest = save(directory, Config(**options))
        else:
            manifest, _ = load(directory)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    print(json.dumps(manifest, sort_keys=True))


if __name__ == "__main__":
    main()
