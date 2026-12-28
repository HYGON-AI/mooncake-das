"""Optional Linux client observations. Resource logs are separate from RPCs."""

from contextlib import contextmanager
import inspect
import json
from pathlib import Path


def settings(run):
    servers = [node["address"] for node in run.get("servers", [])]
    if not servers and run.get("server_address"):
        servers.append(run["server_address"])
    period = run["server_config"]["rpc_metrics_interval_ms"]
    return {
        "servers": servers,
        "clock": run.get("clock", "monotonic"),
        "interval_ms": max(250, period),
    }


def _targets(servers):
    import ipaddress
    import sys

    # /proc/net/tcp{,6} renders each 32-bit address word in host order.
    result = {}
    for address in servers:
        host, _, port = address.rpartition(":")
        try:
            ip = ipaddress.ip_address(host.strip("[]"))
            port = int(port)
        except ValueError:
            continue
        variants = [ip.packed]
        if ip.version == 4:
            variants.append(ipaddress.ip_address(f"::ffff:{ip}").packed)
        for raw in variants:
            words = (raw[i : i + 4] for i in range(0, len(raw), 4))
            numbers = (int.from_bytes(w, sys.byteorder) for w in words)
            code = "".join(f"{n:08X}" for n in numbers)
            result[f"{code}:{port:04X}"] = address
    return result


def _sample(proc, targets):
    import os

    row = {"cpu_ns": None, "rss_bytes": None, "tcp": None}
    try:
        # comm may contain spaces and closing parentheses. Tail starts at 3.
        fields = (proc / "stat").read_text().rsplit(")", 1)[1].split()
        ticks = int(fields[11]) + int(fields[12])
        row["cpu_ns"] = ticks * 10**9 // os.sysconf("SC_CLK_TCK")
        row["rss_bytes"] = int(fields[21]) * os.sysconf("SC_PAGE_SIZE")
    except (OSError, ValueError, IndexError):
        pass
    if not targets:
        return row
    # TCP tables cover the network namespace. Only count socket inodes
    # actually held by this process, once even if two FDs share a socket.
    sockets = {}
    try:
        for table in ("tcp", "tcp6"):
            path = proc / "net" / table
            if table == "tcp6" and not path.exists():
                continue
            with path.open() as stream:
                next(stream)
                for line in stream:
                    fields = line.split()
                    if fields[3] == "01" and fields[2] in targets:
                        sockets[fields[9]] = targets[fields[2]]
        owned = {}
        if sockets:
            for fd in (proc / "fd").iterdir():
                try:
                    link = os.readlink(fd)
                except FileNotFoundError:
                    continue
                if link.startswith("socket:[") and link[8:-1] in sockets:
                    owned[link[8:-1]] = sockets[link[8:-1]]
        row["tcp"] = owned
    except (OSError, ValueError, IndexError, StopIteration):
        pass
    return row


def _watch(directory, children, options):
    from contextlib import ExitStack
    import json
    from pathlib import Path
    import threading
    import time

    stop = threading.Event()
    targets = _targets(options["servers"])
    now = time.time_ns if options["clock"] == "unix" else time.monotonic_ns

    def collect():
        with ExitStack() as stack:
            logs = {}
            for index, child in children:
                path = Path(directory) / f"resources-{index}.jsonl"
                try:
                    logs[index] = stack.enter_context(path.open("x"))
                except OSError:
                    continue
            while not stop.is_set() and logs:
                for index, child in children:
                    if index not in logs or child.returncode is not None:
                        continue
                    stamp = now()
                    row = _sample(Path("/proc") / str(child.pid), targets)
                    row.update(time_ns=stamp, end_ns=now(), pid=child.pid)
                    try:
                        print(json.dumps(row), file=logs[index], flush=True)
                    except OSError:
                        del logs[index]
                stop.wait(options["interval_ms"] / 1000)

    worker = threading.Thread(target=collect, name="sampler", daemon=True)
    worker.start()

    def close():
        stop.set()
        worker.join(timeout=2)

    return close


def remote_source():
    """Ship the same collector with the wrapper, using the peer's /proc."""
    return "\n".join(inspect.getsource(f) for f in (_targets, _sample, _watch))


@contextmanager
def observe(directory, run, children):
    hosts = run.get("topology", {}).get("client_hosts")
    local = [
        (i, child)
        for i, child in enumerate(children)
        if (not hosts or hosts[i] == "local") and type(child.pid) is int
    ]
    close = _watch(directory, local, settings(run)) if local else None
    try:
        yield
    finally:
        if close:
            close()


def _summarize(index, rows, servers):
    cpus = [r for r in rows if r.get("cpu_ns") is not None]
    span = pct = None
    if len(cpus) >= 2:
        duration = cpus[-1]["time_ns"] - cpus[0]["time_ns"]
        consumed = cpus[-1]["cpu_ns"] - cpus[0]["cpu_ns"]
        if duration > 0 and consumed >= 0:
            span, pct = duration, 100 * consumed / duration
    rss = [r["rss_bytes"] for r in rows if r.get("rss_bytes") is not None]
    tcp = [r["tcp"] for r in rows if r.get("tcp") is not None]
    repeated = set()
    pairs = 0
    for a, b in zip(rows, rows[1:]):
        if a.get("tcp") is not None and b.get("tcp") is not None:
            pairs += 1
            repeated.update(a["tcp"].items() & b["tcp"].items())
    peaks = {}
    for host in servers:
        counts = (list(s.values()).count(host) for s in tcp)
        peaks[host] = max(counts, default=None)
    return {
        "client": index,
        "samples": len(rows),
        "cpu_pct": pct,
        "cpu_span_ns": span,
        "rss_peak_bytes": max(rss, default=None),
        "tcp_samples": len(tcp),
        "tcp_peak": max(map(len, tcp), default=None),
        "tcp_peak_by_server": peaks,
        "persistent_sockets": len(repeated) if pairs else None,
    }


def report(directory, run, start_ns, end_ns):
    options = settings(run)
    clients = []
    enabled = run.get("collect_resources", False)
    if enabled:
        for i in range(run["clients"]):
            path = Path(directory) / f"resources-{i}.jsonl"
            rows = []
            try:
                with path.open() as stream:
                    for line in stream:
                        row = json.loads(line)
                        stamp = row["time_ns"]
                        if start_ns <= stamp <= row["end_ns"] <= end_ns:
                            rows.append(row)
            except FileNotFoundError:
                pass
            clients.append(_summarize(i, rows, options["servers"]))
    return {
        **options,
        "enabled": enabled,
        "clients": clients,
        "cpu_unit": "100% = one CPU core",
        "tcp_note": "Same established socket observed in adjacent samples",
        "tcp_reuse_count": None,
    }
