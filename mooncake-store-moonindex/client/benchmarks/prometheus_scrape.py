"""Collect the benchmark's evidence from live MoonIndex HTTP endpoints."""

from contextlib import contextmanager, ExitStack
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection
import json
import re
from threading import Event
from urllib.parse import urlsplit


# Names in offline reports are stable across the change of transport.
RESOURCES = {
    "rss_bytes": "process_rss_bytes",
    "peak_rss_bytes": "process_peak_rss_bytes",
    "cpu_us": "process_cpu_microseconds_total",
    "index_entries": "index_entries",
    "directory_bytes": "index_directory_bytes",
    "slab_size": "slab_size_bytes",
    "active_slabs": "slab_active",
    "cached_slabs": "slab_cached",
    "active_bytes": "slab_active_bytes",
    "cached_bytes": "slab_cached_bytes",
    "total_bytes": "slab_total_bytes",
    "os_allocated_slabs_total": "slab_allocated_total",
    "os_unmapped_slabs_total": "slab_unmapped_total",
    "reclaimed_bytes_total": "slab_reclaimed_bytes_total",
    "used_bytes": "arena_used_bytes",
    "fragmentation_bytes": "arena_fragmentation_bytes",
}
for field in (
    "lookup_batches",
    "lookup_keys",
    "lookup_ns",
    "cleanup_batches",
    "cleanup_scanned",
    "cleanup_removed",
    "cleanup_ns",
):
    RESOURCES[field] = f"index_{field}_total"


def decode(text, epoch):
    """Read the fixed, integer-valued families emitted by MoonIndex."""
    scalars, methods, lanes = {}, {}, {}
    seen = set()
    bounds = None
    for line in text.splitlines():
        if not line.startswith("moonindex_"):
            continue
        key, value = line.removeprefix("moonindex_").rsplit(" ", 1)
        if key in seen:
            raise ValueError(f"duplicate metric {key}")
        seen.add(key)
        name, _, suffix = key.partition("{")
        if not suffix:
            required = name.startswith(("rpc_", "snapshot_"))
            if required or name in RESOURCES.values():
                scalars[name] = int(value)
            continue
        labels = dict(re.findall(r'(\w+)="([^"]*)"', suffix))
        if name == "server_info":
            if labels.get("epoch") != epoch or value != "1":
                raise ValueError("unexpected snapshot epoch")
            scalars[name] = 1
        elif name == "rpc_write_lane_in_flight":
            lanes[int(labels["lane"])] = int(value)
        elif name.startswith("rpc_") and "method" in labels:
            method = methods.setdefault(labels["method"], {})
            if "stage" not in labels:
                method[name[4:]] = int(value)
                continue
            stage = method.setdefault(labels["stage"], {})
            if name.endswith("_bucket"):
                le = labels["le"]
                upper = 2**64 - 1 if le == "+Inf" else int(le)
                stage.setdefault("cumulative", {})[upper] = int(value)
            elif name.endswith("_sum"):
                stage["sum_us"] = int(value)
            elif name.endswith("_count"):
                stage["count"] = int(value)
            elif name.endswith("_max_microseconds"):
                stage["max_us"] = int(value)

    if not scalars.get("server_info") or not methods or not lanes:
        raise ValueError("incomplete MoonIndex metrics")
    for method in methods.values():
        for name in ("queue_wait", "handler_exec", "total"):
            stage = method[name]
            series = stage.pop("cumulative")
            upper = sorted(series)
            if bounds is None:
                bounds = upper
            if upper != bounds or upper[-1] != 2**64 - 1:
                raise ValueError("inconsistent latency boundaries")
            values = [0] + [series[le] for le in upper]
            if values[-1] != stage["count"] or values != sorted(values):
                raise ValueError("invalid cumulative histogram")
            stage["buckets"] = [b - a for a, b in zip(values, values[1:])]

    queues = {}
    for name, value in scalars.items():
        if name.startswith("rpc_"):
            queues[name[4:]] = value
    queues["write_lane_in_flight"] = [lanes[i] for i in range(len(lanes))]
    return {
        "epoch": epoch,
        "time_ns": scalars["snapshot_monotonic_ns"],
        "wall_ns": scalars["snapshot_wall_ns"],
        "resources": {k: scalars.get(v) for k, v in RESOURCES.items()},
        "queues": queues,
        "bucket_upper_us": bounds,
        "methods": methods,
    }


def endpoint(url):
    parts = urlsplit(url)
    if (
        parts.scheme != "http"
        or not parts.hostname
        or not parts.port
        or parts.username is not None
        or parts.path != "/metrics"
        or parts.query
        or parts.fragment
    ):
        raise ValueError("expected http://host:port/metrics")
    return parts


def scrape(url, epoch):
    parts = endpoint(url)
    conn = HTTPConnection(parts.hostname, parts.port, timeout=3)
    try:
        conn.request("GET", "/metrics")
        response = conn.getresponse()
        if response.status != 200:
            raise RuntimeError(f"metrics {url}: HTTP {response.status}")
        return decode(response.read().decode(), epoch)
    finally:
        conn.close()


@contextmanager
def collect(output, run, local_url=None):
    """Sample before and after the clients, plus one poller per server."""
    nodes = run.get("servers")
    if not nodes:
        nodes = [{"metrics": local_url, "epoch": run["epoch"]}]
    period = run["server_config"]["rpc_metrics_interval_ms"] / 1000
    stop = Event()

    def sample(node, stream):
        row = scrape(node["metrics"], node["epoch"])
        print(json.dumps(row), file=stream, flush=True)

    def poll(node, stream):
        while not stop.wait(period):
            sample(node, stream)

    with ExitStack() as stack:
        sources = []
        for i, node in enumerate(nodes):
            name = "server.jsonl" if local_url else f"server-{i}.jsonl"
            stream = stack.enter_context((output / name).open("x"))
            sample(node, stream)
            sources.append((node, stream))
        with ThreadPoolExecutor(max_workers=len(nodes)) as pool:
            jobs = [pool.submit(poll, *args) for args in sources]
            try:
                yield
            finally:
                stop.set()
            for job in jobs:
                job.result()
            for args in sources:
                sample(*args)
