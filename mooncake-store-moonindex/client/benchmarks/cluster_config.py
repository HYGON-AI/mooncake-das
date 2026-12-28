"""Configuration and evidence for a pre-existing, isolated test cluster."""

import base64
import ipaddress
import json
from pathlib import Path
import re
import shutil
import time
import uuid

from cluster_process import validate_host
from queue_metrics import parse_write_queue

MAX_SKEW_NS = 100_000_000


def _check(valid, reason):
    if not valid:
        raise ValueError(f"invalid deployment: {reason}")


def _address(value):
    host, _, port = value.rpartition(":")
    ip = ipaddress.ip_address(host.strip("[]"))
    address = f"[{ip}]" if ip.version == 6 else str(ip)
    _check(
        0 < int(port) < 65536 and value == f"{address}:{int(port)}",
        "address",
    )
    return value


def _unique(values, field):
    _check(len(set(values)) == len(values), f"duplicate {field}")
    return values


def configure(record, spec, usable):
    """Validate cluster declarations. Do not inspect live files here."""
    try:
        _configure(record, spec, usable)
    except (AttributeError, KeyError, TypeError) as exc:
        raise ValueError(f"invalid deployment field: {exc}") from exc
    return record


def _configure(record, spec, usable):
    servers, clients = spec["servers"], spec["clients"]
    _check(isinstance(servers, list) and servers, "no servers")
    _check(isinstance(clients, list), "clients")
    _check(len(clients) == record["clients"], "client count")
    _check(record["run_kind"] != "queue_pressure", "use local pressure")
    root = Path(spec["root"])
    _check(root.is_absolute() and root.name, "root")
    _check(re.fullmatch(r"[a-zA-Z0-9_.-]+", spec["cluster"]), "cluster")
    endpoints = spec["endpoints"].split(",")
    _unique([_address(s.removeprefix("http://")) for s in endpoints], "etcd")
    for role in ("server", "etcd"):
        _check(re.fullmatch("[a-f0-9]{64}", spec[role + "_sha256"]), role)
    hosts = [validate_host(c["host"]) for c in clients]
    addresses = [_address(c["address"]) for c in clients]
    nodes = [_address(s["address"]) for s in servers]
    _unique(addresses + nodes, "address")
    _unique([s["epoch"] for s in servers], "epoch")
    _unique([s["metrics"] for s in servers], "metrics")
    for node in servers:
        epoch = uuid.UUID(node["epoch"])
        _check(epoch.version == 4 and str(epoch) == node["epoch"], "epoch")
        _check(Path(node["metrics"]).is_absolute(), "metrics")
    lanes = spec.get("write_lanes", 8)
    threads = spec.get("dfs_write_threads", 1)
    gc = spec.get("gc_enabled", False)
    _check(type(gc) is bool, "gc_enabled")
    for value in (lanes, threads):
        _check(type(value) is int and 0 < value < 2**32, "lanes/threads")

    # Account for one active and two ready buckets per lane, plus up to
    # one new bucket per full usable payload even with skewed placement.
    cap = record["capacity"]
    written = record["manifest"]["aligned_write_bytes"]
    total = 3 * lanes * len(nodes) + (written + usable - 1) // usable
    _check(total * cap <= record["max_dfs_bytes"], "DFS budget")
    flags = record["server_config"]
    flags["write_lanes"] = lanes
    # The local M07 fixture overrides the real server's default pool size.
    for key, default in (
        ("read_pool_threads", 32),
        ("write_end_pool_threads", 4),
        ("object_index_shards", 16384),
    ):
        value = spec.get(key, default)
        _check(type(value) is int and 0 < value < 2**32, key)
        flags[key] = value
    record.update(
        profile="existing-cluster",
        deployment=spec,
        topology=dict(
            servers=nodes,
            client_hosts=hosts,
            client_addresses=addresses,
            etcd=endpoints,
        ),
        root=str(root),
        cluster=spec["cluster"],
        endpoints=spec["endpoints"],
        servers=servers,
        client_addresses=addresses,
        dfs_write_threads=threads,
        clock="unix",
        gc_enabled=gc,
        peak_dfs_bytes=total * cap,
    )


def check_storage(output, run):
    root = Path(run["root"])
    marker = root / ".mooncake_dfs_root_identity"
    if (
        root.resolve() != root
        or marker.is_symlink()
        or output.resolve().is_relative_to(root)
        or marker.read_text().splitlines()[:2]
        != ["mooncake-dfs-root-identity-v1", run["cluster"]]
    ):
        raise ValueError("invalid cluster root, marker or output")
    free = shutil.disk_usage(root).free
    if free < run["peak_dfs_bytes"]:
        raise ValueError("insufficient free cluster space")
    return free


def check_members(run, post, encode):
    """Read the whole prefix in one consistent Range. Never write etcd."""
    prefix = f"/moonindex/{run['cluster']}/servers/"
    query = {"key": encode(prefix), "range_end": encode(prefix[:-1] + "0")}
    for endpoint in run["endpoints"].split(","):
        try:
            url = "http://" + endpoint.removeprefix("http://")
            reply = post(url, "range", query)
            break
        except (OSError, RuntimeError):
            continue
    else:
        raise RuntimeError("no reachable etcd endpoint")
    actual = {}
    for pair in reply.get("kvs", []):
        key = base64.b64decode(pair["key"]).decode()
        value = json.loads(base64.b64decode(pair["value"]))
        if value["state"] == "READY":
            _check(int(pair.get("lease", 0)), "unleased server")
            _check(value.get("weight", 1) == 1, "unexpected weight")
            actual[key.removeprefix(prefix)] = value["server_epoch"]
    expected = {s["address"]: s["epoch"] for s in run["servers"]}
    if reply.get("more") or actual != expected:
        raise RuntimeError("READY membership or epoch changed")
    return reply["header"]["revision"]


def capture(output, run):
    """Copy complete rows through the first post-run snapshot per server."""
    cutoff = time.time_ns()
    period = run["server_config"]["rpc_metrics_interval_ms"] / 1000
    deadline = time.monotonic() + 3 * period + 3
    counts = []
    model = None
    for i, server in enumerate(run["servers"]):
        source = Path(server["metrics"])
        dest = output / f"server-{i}.jsonl"
        with source.open("rb") as src, dest.open("xb") as out:
            count = 0
            while True:
                pos = src.tell()
                raw = src.readline()
                if not raw.endswith(b"\n"):
                    if time.monotonic() >= deadline:
                        raise TimeoutError(f"missing final snapshot: {source}")
                    src.seek(pos)
                    time.sleep(0.05)
                    continue
                row = json.loads(raw)
                if row["epoch"] != server["epoch"]:
                    raise ValueError("unexpected snapshot epoch")
                if row["wall_ns"] < run["started_ns"]:
                    continue
                queue = parse_write_queue(row.get("queues"))
                _check(queue is not None, "missing write queue metrics")
                _check(
                    queue.lane_count == run["server_config"]["write_lanes"],
                    "observed Lane count",
                )
                if model is None:
                    model = queue.queue_model
                _check(model == queue.queue_model, "mixed write queue models")
                out.write(raw)
                count += 1
                if row["wall_ns"] >= cutoff:
                    break
            counts.append(count)
    run["server_snapshots"] = counts
