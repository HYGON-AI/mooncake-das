"""One serial functional test on the existing isolated M07 fixture."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tests"))
from server_process_test import isolated_etcd, server  # noqa: E402


def check_metrics(path, epoch):
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    if len(rows) < 2:
        raise RuntimeError("no periodic RPC metrics")
    last = -1
    for row in rows:
        if row["time_ns"] <= last or row["epoch"] != epoch:
            raise RuntimeError("invalid metrics time or epoch")
        last = row["time_ns"]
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
                MOONCAKE_ENABLE_EXT="0",
                MOONCAKE_STORE_CHECKSUM="1",
                MI_TEST_ROOT=str(root),
                MI_TEST_CLUSTER=cluster,
                MI_TEST_ENDPOINT=ep,
            )
            subprocess.run([driver], env=env, timeout=30, check=True)
        check_metrics(path, epoch)
    return 0


if __name__ == "__main__":
    sys.exit(main())
