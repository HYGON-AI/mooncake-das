"""M13 topology coverage from a validated run and optional host inventory."""

from collections import Counter
import json
from pathlib import Path

from queue_metrics import parse_write_queue
from server_report import READS, START

C_LANE_PROFILES = {8: "default_8", 2: "control_2"}
REPLIES = {"Success", "Miss", "ItemError", "BatchError"}
ATTEMPTS = REPLIES | {"Timeout", "Disconnected", "InvalidResponse"}
LIVE_TARGET = 10**10


def _rows(path):
    if path.is_file():
        with path.open() as stream:
            for line in stream:
                yield json.loads(line)


def _label(value):
    return isinstance(value, str) and bool(value.strip())


def _unique(items):
    row = dict(items)
    if len(row) != len(items):
        raise ValueError("duplicate scale evidence field")
    return row


def _inventory(path, run, start, end):
    if not path.is_file():
        return {}
    data = json.loads(path.read_text(), object_pairs_hook=_unique)
    binding = dict(
        input_sha256=run["manifest"]["sha256"],
        started_ns=run["started_ns"],
        start_ns=start,
        end_ns=end,
    )
    if not isinstance(data, dict):
        raise ValueError("invalid scale inventory")
    for key, value in binding.items():
        actual = data.get(key)
        if actual != value or type(actual) is not type(value):
            raise ValueError("scale.json belongs to another run or phase")
    if data.get("mode") not in ("physical", "equivalent", "synthetic", "test"):
        raise ValueError("invalid scale evidence mode")
    count = data.get("live_keys")
    if count is not None and (type(count) is not int or count < 0):
        raise ValueError("invalid live key count")
    return data


def _mapping(data, role, addresses, field="address"):
    result = {}
    allowed = set(addresses)
    rows = data.get(role, [])
    if not isinstance(rows, list):
        raise ValueError(f"invalid {role} inventory")
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError(f"invalid {role} entry")
        key = row.get(field)
        if key not in allowed or key in result or not _label(row.get("host")):
            raise ValueError(f"invalid {role} inventory")
        result[key] = row
    return result


def _traffic(path, epochs, start, end):
    batches = set()
    attempts = False
    replies = set()
    for row in _rows(path):
        if row.get("phase") != "measure":
            continue
        tick = row.get("start_ns", 0)
        if not start <= tick <= tick + row.get("latency_ns", 0) <= end:
            continue
        if row["kind"] == "batch":
            batches.add(row["id"])
        elif row["kind"] == "rpc" and row["method"] in (START, *READS):
            # The recorder writes all batches before the RPCs in each phase.
            if "batch_id" in row and row["batch_id"] not in batches:
                raise ValueError("unknown scale batch")
            if epochs and epochs.get(row["address"]) != row["epoch"]:
                raise ValueError("unknown server or epoch")
            attempts |= row["outcome"] in ATTEMPTS
            if row["outcome"] in REPLIES:
                replies.add(row["address"])
    return bool(batches), attempts, replies


def _clients(path, run, inventory, start, end):
    tasks = attempts = replies = 0
    targets, processes = set(), set()
    aliases = {}
    epochs = {s["address"]: s["epoch"] for s in run.get("servers", [])}
    addresses = run.get("client_addresses", [])
    hosts = run.get("topology", {}).get("client_hosts", [])
    clients = _mapping(inventory, "clients", addresses)
    for i in range(run["clients"]):
        samples = path / f"client-{i}.jsonl"
        busy, tried, reached = _traffic(samples, epochs, start, end)
        tasks += busy
        attempts += busy and tried
        replies += busy and bool(reached)
        if not busy or not reached:
            continue
        targets.update(reached)
        info = clients.get(addresses[i]) if i < len(addresses) else None
        if not info or i >= len(hosts):
            continue
        host, pid = info["host"], info.get("pid")
        if aliases.setdefault(hosts[i], host) != host:
            raise ValueError("client host alias has multiple physical hosts")
        if type(pid) is not int or pid <= 0:
            continue
        seen = {
            row["pid"]
            for row in _rows(path / f"resources-{i}.jsonl")
            if type(row.get("pid")) is int
            and start <= row["time_ns"] <= row["end_ns"] <= end
        }
        if not seen:
            continue
        if seen != {pid} or (host, pid) in processes:
            raise ValueError("mismatched or reused client PID")
        processes.add((host, pid))
    per_host = Counter(host for host, _ in processes)
    return dict(
        clients_with_tasks=tasks,
        attempted_clients=attempts,
        reply_clients=replies,
        verified_processes=len(processes),
        inference_hosts=len(per_host),
        clients_per_host=dict(sorted(per_host.items())),
        reply_servers=len(targets),
    )


def _servers(path, run, inventory, start, end):
    servers = run.get("servers", [])
    nodes = _mapping(inventory, "servers", [s["address"] for s in servers])
    hosts, lanes, peaks = set(), [], []
    models = set()
    for i, server in enumerate(servers):
        info = nodes.get(server["address"])
        if info:
            if info.get("epoch") != server["epoch"]:
                raise ValueError("wrong server epoch in scale.json")
            hosts.add(info["host"])
        before = after = False
        widths = set()
        peak = None
        for row in _rows(path / f"server-{i}.jsonl"):
            if row.get("epoch") != server["epoch"]:
                raise ValueError("wrong server snapshot epoch")
            stamp = row["wall_ns"]
            entries = (row.get("resources") or {}).get("index_entries")
            if entries is not None:
                if type(entries) is not int or entries < 0:
                    raise ValueError("invalid server index entry count")
                # Bound the window with the nearest pre/post snapshots.
                if stamp <= start:
                    peak = entries
                elif not after:
                    peak = max(peak or 0, entries)
            before |= stamp <= start
            after |= stamp >= end
            # Missing or malformed samples cannot establish a stable width.
            try:
                queue = parse_write_queue(row.get("queues"))
            except ValueError:
                queue = None
            widths.add(queue.lane_count if queue else None)
            if queue:
                models.add(queue.queue_model)
        if before and after and len(widths) == 1 and None not in widths:
            lanes.append(widths.pop())
        if peak is not None:
            peaks.append(peak)
    # Peaks need not coincide, and index entries can include pending writes.
    # Use their sum only as a cross-check on external live-key evidence.
    total = sum(peaks) if servers and len(peaks) == len(servers) else None
    uniform = len(lanes) == len(servers) and len(models) == 1
    return dict(
        server_hosts=len(hosts),
        write_lanes=lanes,
        queue_model=models.pop() if uniform else None,
        index_entries_peak_sum=total,
    )


def _verdict(gaps):
    return {"status": "unverified" if gaps else "covered", "gaps": gaps}


def analyze(directory, run, start_ns, end_ns):
    """Keep configured slots, observed activity and physical proof separate."""
    path = Path(directory)
    data = _inventory(path / "scale.json", run, start_ns, end_ns)
    mode = data.get("mode", "unverified")
    binary = run.get("binaries", {}).get("client", {}).get("path", "")
    labels = {"fixture", "offline", "synthetic", "test"}
    if (
        run.get("synthetic")
        or run.get("test")
        or binary.endswith("_fixture")
        or any(run.get(k) in labels for k in ("cluster", "mode", "run_kind"))
    ):
        mode = "synthetic"
    endpoints = [s for s in run.get("endpoints", "").split(",") if s]
    etcd = _mapping(data, "etcd", endpoints, "endpoint")
    members = [r for r in etcd.values() if _label(r.get("member_id"))]
    topology = run.get("topology", {})
    config = dict(
        clients=run["clients"],
        workers_per_client=run["workers"],
        worker_slots=run["clients"] * run["workers"],
        servers=len(run.get("servers", [])) or topology.get("servers", 1),
        etcd_endpoints=len(endpoints) or topology.get("etcd", 1),
        write_lanes=run["server_config"].get("write_lanes"),
    )
    observed = _clients(path, run, data, start_ns, end_ns)
    observed.update(_servers(path, run, data, start_ns, end_ns))
    observed.update(
        etcd_members=len({r["member_id"] for r in members}),
        etcd_hosts=len({r["host"] for r in members}),
        live_keys=data.get("live_keys"),
        live_keys_kind=data.get("live_keys_kind"),
    )
    base = []
    if mode != "physical" or not _label(data.get("source")):
        base.append("physical inventory")
    if (
        run.get("profile") != "existing-cluster"
        or run.get("status") != "completed"
        or run.get("network") != "cluster-tcp"
        or not binary
    ):
        base.append("completed cluster run")
    before = str(run.get("revision_before", ""))
    after = str(run.get("revision_after", ""))
    numbered = before.isdecimal() and after.isdecimal()
    if not numbered or not 0 < int(before) <= int(after):
        base.append("READY checks")
    n = len(run.get("servers", []))
    width = config["write_lanes"]
    valid_width = type(width) is int and width > 0
    if not n or not valid_width or observed["write_lanes"] != [width] * n:
        base.append("server Lane snapshots")
    elif observed["queue_model"] is None:
        base.append("mixed write queue models")
    capacity = base.copy()
    if (
        data.get("live_keys_kind") != "observed"
        or not _label(data.get("live_keys_source"))
        or (data.get("live_keys") or 0) < LIVE_TARGET
    ):
        capacity.append("10 billion observed live keys")
    total = observed["index_entries_peak_sum"]
    if total is not None and total < LIVE_TARGET:
        capacity.append("server index peaks below 10 billion")
    if (
        len(endpoints) != 3
        or observed["etcd_members"] != 3
        or observed["etcd_hosts"] != 3
    ):
        base.append("3 distinct etcd members and hosts")
    if not n == observed["server_hosts"] == observed["reply_servers"]:
        base.append("server identities and replies")
    c_group = base.copy()
    profile = C_LANE_PROFILES.get(width) if valid_width else None
    if n != 3 or profile is None:
        c_group.append("3 servers with 8 or 2 Lanes each")
    if not config["clients"] == observed["verified_processes"] == 2:
        c_group.append("2 active client processes")
    if not 1 <= n <= 20:
        base.append("1 to 20 servers")
    if not config["clients"] == observed["verified_processes"] == 4000:
        base.append("4000 active client processes")
    if observed["inference_hosts"] != 500:
        base.append("500 physical inference hosts")
    if set(observed["clients_per_host"].values()) != {8}:
        base.append("8 active client processes per host")
    return dict(
        mode=mode,
        configured=config,
        observed=observed,
        source=data.get("source"),
        live_keys_source=data.get("live_keys_source"),
        c_group=dict(_verdict(c_group), lane_profile=profile),
        target_scale=_verdict(base),
        capacity=_verdict(capacity),
    )
