"""Check a workload offline. Only --execute starts the real DFS clients."""

import argparse
from contextlib import nullcontext
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time

import cluster_config as cluster
from workload import ALIGNMENT, load, write_json_atomic

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tests"))
from server_process_test import (  # noqa: E402
    encode,
    isolated_etcd,
    post,
    server,
)

sys.path.pop(0)

CLIENT_ENV = {
    "MC_RPC_PROTOCOL": "tcp",
    "MOONCAKE_ENABLE_EXT": "0",
    "MOONCAKE_STORE_CHECKSUM": "1",
    "MOONCAKE_DFS_ALIGNMENT": str(ALIGNMENT),
    "GLOG_logtostderr": "1",
}
PHASES = ("prepare", "warmup", "measure")
START_DELAY_NS = 200_000_000
RUN_KINDS = {
    "read": "normal",
    "write": "normal",
    "mixed": "normal",
    "revoke": "revoke",
    "start_full": "queue_pressure",
    "read_full": "queue_pressure",
}
# The M07 server fixture already sets these flags.
FIXTURE_FLAGS = {"read_pool_threads": 2, "write_lanes": 1}


def parse(argv):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("plan", type=Path)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--collect-resources", action="store_true")
    parser.add_argument("--trace-write", action="store_true")
    parser.add_argument("--deployment", type=Path)
    for name in ("output", "etcd", "server", "client"):
        parser.add_argument("--" + name, type=Path)
    parser.add_argument("--client-version")
    parser.add_argument("--server-version")
    parser.add_argument("--build-options", help="build profile for A/B")
    parser.add_argument("--dfs-identity", help="stable filesystem label")
    parser.add_argument("--capacity", type=int, default=4 << 30)
    parser.add_argument("--buffer-bytes", type=int, default=256 << 20)
    parser.add_argument("--max-write-bytes", type=int, default=1 << 30)
    parser.add_argument("--max-dfs-bytes", type=int, default=16 << 30)
    parser.add_argument("--timeout-ms", type=int, default=30000)
    parser.add_argument("--run-timeout-s", type=int, default=300)
    parser.add_argument("--metrics-interval-ms", type=int, default=1000)
    parser.add_argument("--read-queue-size", type=int)
    parser.add_argument("--start-queue-size", type=int)
    parser.add_argument("--end-queue-size", type=int, default=2048)
    return parser.parse_args(argv)


def server_config(args, scenario):
    read = args.read_queue_size
    start = args.start_queue_size
    if read is None:
        read = 1 if scenario == "read_full" else 2048
    if start is None:
        start = 1 if scenario == "start_full" else 2048
    flags = {
        **FIXTURE_FLAGS,
        "write_end_pool_threads": 4,
        "read_pool_queue_size": read,
        "write_lane_queue_size": start,
        "write_end_queue_size": args.end_queue_size,
        "rpc_metrics_interval_ms": args.metrics_interval_ms,
    }
    for name, value in flags.items():
        if not 0 < value < 2**32:
            raise ValueError(f"invalid {name}")
    return flags


def preflight(args, manifest, deployment=None):
    config = manifest["config"]
    size = config["value_bytes"]
    aligned = (size + ALIGNMENT - 1) // ALIGNMENT * ALIGNMENT
    cap = args.capacity
    if not aligned <= cap <= ALIGNMENT << 32 or cap % ALIGNMENT:
        raise ValueError("invalid bucket capacity or object too large")
    if not aligned * config["batch_size"] <= args.buffer_bytes < 2**63:
        raise ValueError("invalid buffer size for an aligned batch")
    if not 0 < args.timeout_ms < 2**32:
        raise ValueError("invalid timeout_ms")
    timeout = args.run_timeout_s * 10**9
    counts = [config["prepare_batches"], config["warmup_batches"]]
    counts.append(config["batches"])
    scheduled = sum(max(0, n - 1) for n in counts) * config["interval_us"]
    minimum = scheduled * 1000 + START_DELAY_NS * len(PHASES)
    if deployment is not None:
        minimum = scheduled * 1000 + 10**9 * len(PHASES)
    minimum += args.metrics_interval_ms * 1_000_000
    if not minimum < timeout < 2**63 - time.monotonic_ns():
        raise ValueError("invalid run_timeout_s")

    # One lane starts with one active and two ready buckets. The unused
    # tail of a sealed bucket cannot hold a fraction of the next object.
    written = manifest["aligned_write_bytes"]
    usable = cap // aligned * aligned
    buckets = max(1, (written + usable - 1) // usable) + 2
    peak = buckets * cap
    if written > args.max_write_bytes:
        raise ValueError("aligned writes exceed --max-write-bytes")
    if peak > args.max_dfs_bytes or buckets >= 2**31:
        raise ValueError("logical bucket footprint exceeds DFS budget")
    record = {
        "status": "dry-run",
        "profile": "single-server-single-lane",
        "run_kind": RUN_KINDS[config["scenario"]],
        "server_config": server_config(args, config["scenario"]),
        "direct_io": True,
        "gc_enabled": False,
        "manifest": manifest,
        "clients": config["clients"],
        "workers": config["workers"],
        "value_bytes": size,
        "capacity": cap,
        "buffer_bytes": args.buffer_bytes,
        "timeout_ms": args.timeout_ms,
        "run_timeout_s": args.run_timeout_s,
        "max_write_bytes": args.max_write_bytes,
        "max_dfs_bytes": args.max_dfs_bytes,
        "peak_dfs_bytes": peak,
    }
    if deployment is not None:
        cluster.configure(record, deployment, usable)
    return record


def check_dfs(output, peak):
    parent = Path(os.getenv("MOONINDEX_TEST_DFS_PARENT", ""))
    marker = ".mooncake_dfs_root_identity"
    if (
        not parent.is_absolute()
        or parent != parent.resolve()
        or not parent.is_dir()
        or not parent.name
        or any(parent.iterdir())
        or output.resolve().is_relative_to(parent)
        or any((p / marker).exists() for p in parent.parents)
    ):
        raise ValueError("need a dedicated empty MOONINDEX_TEST_DFS_PARENT")
    free = shutil.disk_usage(parent).free
    if free < peak:
        raise ValueError(f"DFS has {free} free bytes, need {peak}")
    return free


def binary_info(path):
    path = path.resolve(strict=True)
    if not path.is_file() or not os.access(path, os.X_OK):
        raise ValueError(f"not an executable file: {path}")
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1 << 20), b""):
            digest.update(chunk)
    return {"path": str(path), "sha256": digest.hexdigest()}


def clients(output, run, proc):
    import client_evidence

    collect = run.get("collect_resources", False)
    children = []
    distributed = run["profile"] == "existing-cluster"
    clock = time.time_ns if distributed else time.monotonic_ns
    # All clients share the absolute limit. Leave time to save failures.
    deadline = time.monotonic() + run["run_timeout_s"] + 5

    def wait_for(event=None):
        stage = event or "exit"
        while True:
            if time.monotonic() >= deadline:
                raise TimeoutError(f"timeout waiting for {stage}")
            if proc is not None and proc.poll() is not None:
                raise RuntimeError(f"server exit={proc.returncode} at {stage}")
            complete = True
            for i, child in enumerate(children):
                code = child.poll()
                ready = code == 0
                if event:
                    ready = (output / f"{event}-{i}").is_file()
                if code is not None and (code or not ready):
                    raise RuntimeError(f"client {i} exit={code} at {stage}")
                complete &= ready
            if complete:
                return
            time.sleep(0.01)

    try:
        client = run["binaries"]["client"]["path"]
        settings = client_evidence.settings(run) if collect else None
        env = dict(os.environ, **run["client_env"])
        for i in range(run["clients"]):
            with (output / f"client-{i}.log").open("x") as log:
                if distributed:
                    from cluster_process import launch

                    child = launch(
                        run["topology"]["client_hosts"][i],
                        client,
                        output,
                        i,
                        run["client_env"],
                        log,
                        max(1, int(deadline - time.monotonic())),
                        run["binaries"]["client"]["sha256"],
                        evidence=settings,
                    )
                    children.append(child)
                    continue
                child = subprocess.Popen(
                    [client, str(output), str(i)],
                    env=env,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                )
                children.append(child)
        watcher = nullcontext()
        if collect:
            watcher = client_evidence.observe(output, run, children)
        with watcher:
            for phase in PHASES:
                wait_for(f"ready-{phase}")
                start = clock() + (10**9 if distributed else START_DELAY_NS)
                if phase == "measure":
                    # Leave a quiet interval for a post-warmup server snapshot.
                    run["warmup_done_ns"] = clock()
                    period = run["server_config"]["rpc_metrics_interval_ms"]
                    start += period * 1_000_000
                temp = output / f"go-{phase}.tmp"
                temp.write_text(str(start))
                temp.replace(output / f"go-{phase}")
                wait_for(f"done-{phase}")
            wait_for()
        for i in range(len(children)):
            path = output / f"client-{i}.jsonl"
            if not path.is_file() or not path.stat().st_size:
                raise RuntimeError(f"missing client {i} samples")
    finally:
        for child in children:
            if child.poll() is None:
                child.kill()
        run["client_exit_codes"] = [c.wait(timeout=5) for c in children]
        if distributed:
            for child in children:
                if child.stdin:
                    child.stdin.close()


def snapshot_count(path, epoch):
    if not path.is_file():
        raise RuntimeError("missing server snapshots")
    previous = count = 0
    with path.open("rb") as stream:
        for count, line in enumerate(stream, 1):
            row = json.loads(line)
            if not isinstance(row, dict) or row.get("epoch") != epoch:
                raise RuntimeError(f"wrong epoch in server snapshot {count}")
            stamp = row.get("time_ns")
            if type(stamp) is not int or stamp <= previous:
                raise RuntimeError(f"bad time_ns in server snapshot {count}")
            previous = stamp
    if not count:
        raise RuntimeError("empty server snapshots")
    return count


def execute(args, output, run):
    binaries = run["binaries"]
    metrics = output / "server.jsonl"
    flags = [
        f"--{name}={value}"
        for name, value in run["server_config"].items()
        if name not in FIXTURE_FLAGS
    ]
    with isolated_etcd(binaries["etcd"]["path"]) as endpoint:
        with server(
            binaries["server"]["path"],
            endpoint,
            capacity=args.capacity,
            extra_args=(*flags, f"--rpc_metrics_file={metrics}"),
            log_path=output / "server.log",
        ) as info:
            proc, root, cluster, member, _, epoch = info
            run.update(
                status="running",
                deadline_ns=time.monotonic_ns() + args.run_timeout_s * 10**9,
                root=str(root),
                cluster=cluster,
                endpoints=endpoint,
                epoch=epoch,
                server_address=member.rsplit("/", 1)[-1],
                server_argv=list(map(str, proc.args)),
            )
            write_json_atomic(output / "run.json", run)
            clients(output, run, proc)
        if proc.returncode != 0:
            raise RuntimeError(f"server shutdown failed: {proc.returncode}")
    run["server_snapshots"] = snapshot_count(metrics, epoch)


def execute_cluster(output, run):
    for node in run["servers"]:
        if not Path(node["metrics"]).is_file():
            raise ValueError(f"missing metrics for {node['address']}")
    run["revision_before"] = cluster.check_members(run, post, encode)
    run.update(
        status="running",
        deadline_ns=time.time_ns() + run["run_timeout_s"] * 10**9,
    )
    write_json_atomic(output / "run.json", run)
    clients(output, run, None)
    run["revision_after"] = cluster.check_members(run, post, encode)
    cluster.capture(output, run)


def run(argv):
    args = parse(argv)
    manifest = load(args.plan)[0]
    spec = None
    if args.deployment:
        spec = json.loads(args.deployment.read_text())
        if not isinstance(spec, dict) or args.server or args.etcd:
            raise ValueError("use a deployment instead of local services")
    record = preflight(args, manifest, spec)
    if not args.execute:
        return record
    if not args.output or not args.client:
        raise ValueError("supply --output and --client")
    if not spec and not (args.server and args.etcd):
        raise ValueError("supply --etcd and --server or --deployment")
    output = args.output.absolute()
    if spec:
        free = cluster.check_storage(output, record)
    else:
        free = check_dfs(output, record["peak_dfs_bytes"])
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    machine = os.uname()
    # Keep the environment snapshot limited to the benchmark knobs.
    knobs = (
        "MOONCAKE_DFS_ALLOWED_FS_TYPES",
        "MOONCAKE_DFS_BATCH_PUT_TIMEOUT_MS",
        "MOONCAKE_MOONINDEX_FD_READ_CAPACITY",
        "MOONCAKE_MOONINDEX_FD_WRITE_CAPACITY",
        "MOONCAKE_MOONINDEX_FD_IDLE_TIMEOUT_MS",
        "MOONCAKE_MOONINDEX_FD_SWEEP_INTERVAL_MS",
    )
    env = {k: os.environ[k] for k in knobs if k in os.environ}
    parent = record.get("root") or os.getenv("MOONINDEX_TEST_DFS_PARENT")
    record.update(
        status="starting",
        started_ns=time.time_ns(),
        command=[sys.executable, str(Path(__file__).resolve()), *argv],
        cwd=os.getcwd(),
        host=machine.nodename,
        kernel=machine.release,
        machine=machine.machine,
        cpu_count=os.cpu_count(),
        build_options=args.build_options,
        network="cluster-tcp" if spec else "loopback-tcp",
        dfs_identity=args.dfs_identity or parent,
        dfs_write_threads=record.get("dfs_write_threads", 1),
        client_settings={"mode": "DFS_ONLY", "allocator": "host"},
        python=sys.version,
        collect_resources=args.collect_resources,
        client_env={
            **env,
            **CLIENT_ENV,
            "MC_STORE_DFS_READ_TRACE": "1" if args.trace_write else "0",
        },
        dfs_free_bytes=free,
    )
    record.setdefault(
        "topology", {"servers": 1, "etcd": 1, "clients": record["clients"]}
    )
    try:
        for name in ("manifest.json", "requests.jsonl"):
            shutil.copyfile(args.plan / name, output / name)
        if load(output)[0] != manifest:
            raise ValueError("plan changed during copy")
        record["binaries"] = {}
        for name in ("etcd", "server", "client"):
            if spec and name != "client":
                binary = {"sha256": spec[name + "_sha256"], "declared": True}
            else:
                binary = binary_info(getattr(args, name))
            record["binaries"][name] = binary
            if name == "etcd":
                continue
            version = name + "_version"
            record[version] = getattr(args, version) or binary["sha256"]
        write_json_atomic(output / "run.json", record)
        if spec:
            execute_cluster(output, record)
        else:
            execute(args, output, record)
        record["status"] = "completed"
    except BaseException as exc:
        record.update(status="failed", error=f"{type(exc).__name__}: {exc}")
        raise
    finally:
        record["finished_ns"] = time.time_ns()
        write_json_atomic(output / "run.json", record)
    return record


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(128 + signal.SIGTERM))
    try:
        print(json.dumps(run(sys.argv[1:]), sort_keys=True))
    except (OSError, ValueError, RuntimeError) as error:
        sys.exit(str(error))
