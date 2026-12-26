"""Verify publication across independent DFS clients on a real mount."""

import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tests"))
from server_process_test import entry, isolated_etcd, server  # noqa: E402


def clients(binary, work, endpoint, info):
    proc, root, cluster, member, owner, epoch = info
    before = [entry(endpoint, key) for key in (member, owner)]
    env = dict(
        os.environ,
        MC_RPC_PROTOCOL="tcp",
        MC_STORE_DFS_READ_TRACE="1",
        MOONCAKE_ENABLE_EXT="0",
        MOONCAKE_STORE_CHECKSUM="1",
        GLOG_logtostderr="1",
        GLOG_minloglevel="0",
    )
    children = {}
    logs = {}
    try:
        for role in ("reader", "writer"):
            args = [binary, role, root, cluster, endpoint, epoch, work]
            with (work / f"{role}.log").open("w") as stream:
                children[role] = subprocess.Popen(
                    args, env=env, stdout=stream, stderr=subprocess.STDOUT
                )
        if len({proc.pid, *(p.pid for p in children.values())}) != 3:
            raise RuntimeError("expected three separate processes")
        until = time.monotonic() + 55
        while time.monotonic() < until:
            if proc.poll() is not None:
                raise RuntimeError("server exited during the write")
            for role, child in children.items():
                if child.poll() not in (0, None):
                    raise RuntimeError(f"{role} exit={child.returncode}")
            if all(p.returncode == 0 for p in children.values()):
                break
            time.sleep(0.02)
        else:
            raise RuntimeError("client timeout")
    finally:
        for child in children.values():
            if child.poll() is None:
                child.kill()
        for role, child in children.items():
            child.wait(timeout=5)
            logs[role] = (work / f"{role}.log").read_text(errors="replace")
            print(logs[role], flush=True)

    # Returning from BatchPut only acknowledges staging. The writer emits
    # this trace after V2 completion, including any failed or unknown items.
    traces = re.findall(r"DFS write timing: keys=32,.*", logs["writer"])
    if len(traces) != 1 or "end_ok=32, revoke_ok=0," not in traces[0]:
        raise RuntimeError("missing successful EndV2 results for all keys")
    if [entry(endpoint, key) for key in (member, owner)] != before:
        raise RuntimeError("server ownership changed during the test")
    print("B32 passed, 4194304 bytes verified, EndV2 confirmed for 32 keys")


def main():
    parent = os.getenv("MOONINDEX_TEST_DFS_PARENT")
    if not parent:
        print("Set MOONINDEX_TEST_DFS_PARENT to a dedicated DFS test path")
        return 77
    if not Path(parent).is_absolute() or not Path(parent).is_dir():
        raise ValueError("DFS test parent must be an existing absolute path")
    etcd, server_binary, client_binary = sys.argv[1:]
    with isolated_etcd(etcd) as endpoint:
        with server(server_binary, endpoint, capacity=4 << 30) as info:
            # Only the event files and logs live outside the DFS test root.
            with tempfile.TemporaryDirectory(prefix="mi-events-") as work:
                clients(client_binary, Path(work), endpoint, info)
            proc = info[0]
            proc.terminate()
            if proc.wait(timeout=10) != 0:
                raise RuntimeError("server shutdown failed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
