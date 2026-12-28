"""Verify publication across independent DFS clients on a real mount."""

import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tests"))
from server_process_test import (  # noqa: E402
    check_collision,
    entry,
    isolated_etcd,
    server,
)


def environment():
    return dict(
        os.environ,
        MC_RPC_PROTOCOL="tcp",
        MC_STORE_DFS_READ_TRACE="1",
        MOONCAKE_ENABLE_EXT="0",
        MOONCAKE_STORE_CHECKSUM="1",
        GLOG_logtostderr="1",
        GLOG_minloglevel="0",
    )


def collide(binary, endpoint, info, collision_id):
    _, root, cluster, _, _, epoch = info
    with tempfile.TemporaryDirectory(prefix="mi-collision-") as work:
        (Path(work) / "sentinel").write_text(str(collision_id))
        subprocess.run(
            [
                binary,
                "writer",
                root,
                cluster,
                endpoint,
                epoch,
                work,
                "collision",
            ],
            env=environment(),
            check=True,
            timeout=30,
        )


def check_refill(directory):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        files = list(directory.glob("bucket_*.data"))
        sizes = [p.stat().st_size for p in files]
        if sizes == [4 << 20] * 4:
            print("rollover files_before_stop=4")
            return
        time.sleep(0.02)
    raise RuntimeError(f"refill failed, files={files}")


def clients(binary, work, endpoint, info, scenario):
    proc, root, cluster, member, owner, epoch = info
    before = [entry(endpoint, key) for key in (member, owner)]
    env = environment()
    children = {}
    logs = {}
    try:
        for role in ("reader", "writer"):
            args = [binary, role, root, cluster, endpoint, epoch, work]
            if scenario:
                args.append(scenario)
            with (work / f"{role}.log").open("w") as stream:
                children[role] = subprocess.Popen(
                    args, env=env, stdout=stream, stderr=subprocess.STDOUT
                )
        if len({proc.pid, *(p.pid for p in children.values())}) != 3:
            raise RuntimeError("expected three separate processes")
        until = time.monotonic() + 75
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

    if [entry(endpoint, key) for key in (member, owner)] != before:
        raise RuntimeError("server ownership changed during the test")
    if not (work / "verified").is_file():
        raise RuntimeError("no independent read verification")
    if scenario == "rollover":
        check_refill(root / f"epoch_{epoch}")
    if scenario in ("allocation", "expiry", "rollover"):
        # The C++ peers check the ordered per-item RPC results directly.
        print(f"{scenario} passed")
        return

    # BatchPut acknowledges staging. The timing trace follows V2 completion.
    traces = re.findall(
        r"DFS write timing: keys=(\d+), timed_out=false,.*?"
        r"end_ok=(\d+), revoke_ok=(\d+),",
        logs["writer"],
    )
    expected = [("32", "32", "0")]
    if scenario == "partial":
        expected = [("32", "31", "1"), ("1", "1", "0")]
    if traces != expected:
        raise RuntimeError(f"expected {expected} completions, got {traces}")
    if scenario:
        print(f"{scenario} passed, completions={traces}")
    else:
        print("B32 passed, 4194304 bytes verified, 32 EndV2 results")


def main():
    parent = os.getenv("MOONINDEX_TEST_DFS_PARENT")
    if not parent:
        print("Set MOONINDEX_TEST_DFS_PARENT to a dedicated DFS test path")
        return 77
    if not Path(parent).is_absolute() or not Path(parent).is_dir():
        raise ValueError("DFS test parent must be an existing absolute path")
    etcd, server_binary, client_binary = sys.argv[1:4]
    scenario = sys.argv[4] if len(sys.argv) > 4 else ""
    with isolated_etcd(etcd) as endpoint:
        if scenario == "collision":

            def trigger(info, slot):
                collide(client_binary, endpoint, info, slot)

            check_collision(server_binary, endpoint, trigger)
            return 0
        capacity = 4 << 20 if scenario == "rollover" else 4 << 30
        with server(server_binary, endpoint, capacity=capacity) as info:
            # Only the event files and logs live outside the DFS test root.
            with tempfile.TemporaryDirectory(prefix="mi-events-") as work:
                clients(client_binary, Path(work), endpoint, info, scenario)
                proc, root, _, _, _, epoch = info
                proc.terminate()
                if proc.wait(timeout=10) != 0:
                    raise RuntimeError("server shutdown failed")
                if scenario == "rollover":
                    used = {
                        int((Path(work) / event).read_text())
                        for event in ("full", "switched")
                    }
                    directory = root / f"epoch_{epoch}"
                    files = set(directory.glob("bucket_*.data"))
                    kept = {directory / f"bucket_{i:06d}.data" for i in used}
                    if files != kept or len(files) != 2:
                        raise RuntimeError("unexpected cleanup after rollover")
                    print("rollover retained both used buckets after stop")
    return 0


if __name__ == "__main__":
    sys.exit(main())
