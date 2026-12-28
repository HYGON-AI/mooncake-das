"""One serial functional test on the existing isolated M07 fixture."""

import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

from queue_metrics import parse_write_queue

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tests"))
from server_process_test import isolated_etcd, server  # noqa: E402


def check_resources(rows):
    final = rows[-1]["resources"]
    expected = {
        "index_entries": 1,
        "lookup_batches": 3,
        "lookup_keys": 6,
        "cleanup_batches": 0,
        "cleanup_removed": 0,
        "cleanup_scanned": 0,
        "cleanup_ns": 0,
    }
    for field, value in expected.items():
        if final[field] != value:
            raise RuntimeError(f"unexpected {field}: {final[field]}")
    positive = ("rss_bytes", "peak_rss_bytes", "directory_bytes", "lookup_ns")
    for field in positive:
        if not final[field] or final[field] < 0:
            raise RuntimeError(f"invalid {field}")
    if final["cpu_us"] < rows[0]["resources"]["cpu_us"]:
        raise RuntimeError("CPU time went backwards")
    active = final["used_bytes"] + final["fragmentation_bytes"]
    if final["active_bytes"] != active:
        raise RuntimeError("inconsistent slab usage after drain")


def check_metrics(path, epoch):
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    if len(rows) < 2:
        raise RuntimeError("no periodic RPC metrics")
    last = -1
    for row in rows:
        if row["time_ns"] <= last or row["epoch"] != epoch:
            raise RuntimeError("invalid metrics time or epoch")
        last = row["time_ns"]
        queue = parse_write_queue(row["queues"])
        if not queue or queue.queue_model != "shared" or queue.lane_count != 1:
            raise RuntimeError(f"unexpected single-Lane Start queue: {queue}")
    # The writer appends a final snapshot after the workers have joined.
    if queue.queue_depth or queue.in_flight or queue.lane_in_flight != (0,):
        raise RuntimeError(f"Start queue did not drain: {queue}")
    check_resources(rows)
    methods = rows[-1]["methods"]
    if "BatchPutEnd" in methods:
        raise RuntimeError("terminal calls would be double counted")
    expected = {
        "BatchPutStart": 3,
        "BatchPutEndV2": 1,
        "BatchPutRevokeV2": 1,
        "BatchGetReplicaList": 1,
        "BatchExistKey": 2,
    }
    for method, count in expected.items():
        stats = methods[method]
        if stats["completed_total"] != count:
            raise RuntimeError(f"wrong completion count for {method}")
        for stage in ("queue_wait", "handler_exec", "total"):
            if sum(stats[stage]["buckets"]) != count:
                raise RuntimeError(f"bad {stage} histogram for {method}")
    print("verified five server methods and terminal histograms")


def main():
    if not os.getenv("MOONINDEX_TEST_DFS_PARENT"):
        return 77
    etcd, binary, driver = sys.argv[1:]
    with tempfile.TemporaryDirectory() as work, isolated_etcd(etcd) as ep:
        path = Path(work) / "metrics.jsonl"
        flags = [f"--rpc_metrics_file={path}", "--rpc_metrics_interval_ms=25"]
        with server(binary, ep, capacity=4 << 20, extra_args=flags) as info:
            _, root, cluster, _, _, epoch = info
            env = dict(
                os.environ,
                MC_RPC_PROTOCOL="tcp",
                MC_STORE_DFS_READ_TRACE="1",
                GLOG_logtostderr="1",
                MOONCAKE_ENABLE_EXT="0",
                MOONCAKE_STORE_CHECKSUM="1",
                MI_TEST_ROOT=str(root),
                MI_TEST_CLUSTER=cluster,
                MI_TEST_ENDPOINT=ep,
            )
            result = subprocess.run(
                [driver], env=env, timeout=30, stderr=subprocess.PIPE
            )
            sys.stderr.buffer.write(result.stderr)
            result.check_returncode()
            timing = rb"DFS write timing: .*enqueued_ns=\d+"
            timing += rb".*enqueue_to_completion_us=\d+"
            if not re.search(timing, result.stderr):
                raise RuntimeError("missing DFS write completion timing")
        check_metrics(path, epoch)
    return 0


if __name__ == "__main__":
    sys.exit(main())
