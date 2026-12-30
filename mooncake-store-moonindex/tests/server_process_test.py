"""Launch the real MoonIndex binary and check both registration keys."""

import base64
from contextlib import contextmanager
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
import uuid

from etcd_test import isolated_etcd


def post(url, method, data):
    conn = HTTPConnection(url.split("://", 1)[1], timeout=3)
    try:
        conn.request(
            "POST",
            "/v3/kv/" + method,
            json.dumps(data),
            {"Content-Type": "application/json"},
        )
        response = conn.getresponse()
        if response.status != 200:
            raise RuntimeError(response.read())
        return json.load(response)
    finally:
        conn.close()


def encode(value):
    return base64.b64encode(value.encode()).decode()


def entry(url, key):
    rows = post(url, "range", {"key": encode(key)}).get("kvs", [])
    if not rows:
        return None, None
    return base64.b64decode(rows[0]["value"]).decode(), rows[0].get("lease")


def wait_ready(proc, log):
    until = time.monotonic() + 30
    while proc.poll() is None and time.monotonic() < until:
        match = re.search(
            r"MoonIndex READY address=(\S+) epoch=([0-9a-f-]{36})",
            log.read_text(),
        )
        if match:
            return match.groups()
        time.sleep(0.05)
    raise RuntimeError("No READY message: " + log.read_text()[-2000:])


@contextmanager
def server(
    binary,
    url,
    capacity=8192,
    grace_ms=400,
    *,
    extra_args=(),
    log_path=None,
):
    parent = os.getenv("MOONINDEX_TEST_DFS_PARENT")
    with tempfile.TemporaryDirectory(dir=parent, prefix="mi-") as workdir:
        work = Path(workdir)
        root = work / "buckets"
        root.mkdir()
        cluster = "test-" + uuid.uuid4().hex
        marker = root / ".mooncake_dfs_root_identity"
        marker.write_text(f"mooncake-dfs-root-identity-v1\n{cluster}\n11-22\n")
        env = os.environ.copy()
        if not parent:
            # Only the disposable test root may use a non-vendor filesystem.
            env["MOONCAKE_DFS_ALLOWED_FS_TYPES"] = subprocess.check_output(
                ["findmnt", "-n", "-o", "FSTYPE", "-T", str(root)], text=True
            ).strip()
        # Keep test management and Prometheus on one private, free port.
        metrics_host = "127.0.0.1"
        args = [
            binary,
            "--listen_address=127.0.0.1",
            "--listen_port=0",
            f"--metrics_host={metrics_host}",
            "--metrics_port=0",
            "--write_lanes=1",
            "--object_index_shards=16",
            "--read_pool_threads=2",
            f"--bucket_capacity={capacity}",
            f"--cluster_id={cluster}",
            f"--dfs_root={root}",
            f"--etcd_endpoints={url}",
            f"--terminal_grace_ms={grace_ms}",
            *extra_args,
        ]
        log = log_path or work / "server.log"
        with log.open("w") as stream:
            proc = subprocess.Popen(
                args, env=env, stdout=stream, stderr=subprocess.STDOUT
            )
        try:
            address, epoch = wait_ready(proc, log)
            for name in (".health1", ".health2"):
                probe = root / name / ".mooncake_dfs_read_probe"
                if not probe.is_file() or probe.stat().st_size != 1 << 20:
                    raise RuntimeError(f"READY without read probe {probe}")
            match = re.search(r"READY .* metrics_port=(\d+)", log.read_text())
            if not match or not int(match.group(1)):
                raise RuntimeError("Missing shared HTTP port in READY")
            proc.http_addr = f"{metrics_host}:{match.group(1)}"
            proc.metrics_url = f"http://{proc.http_addr}/metrics"
            prefix = f"/moonindex/{cluster}"
            member = f"{prefix}/servers/{address}"
            owner = f"{prefix}/epochs/{epoch}"
            value, lease = entry(url, member)
            if not lease or not value:
                raise RuntimeError("missing leased member")
            state = json.loads(value)
            if state["state"] != "READY" or state["server_epoch"] != epoch:
                raise RuntimeError("inconsistent member identity")
            if entry(url, owner) != (address, lease):
                raise RuntimeError("epoch and member have different owners")
            files = list((root / f"epoch_{epoch}").glob("bucket_*.data"))
            sizes = [p.stat().st_size for p in files]
            if sizes != [capacity] * 3:
                raise RuntimeError("READY without 1 active + 2 ready files")
            print(
                f"server_pid={proc.pid} endpoint={address} epoch={epoch} "
                f"cluster={cluster} root={root} lease={lease} files=3",
                flush=True,
            )
            yield proc, root, cluster, member, owner, epoch
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
            print(log.read_text()[-2000:], flush=True)


def check_collision(binary, endpoint, trigger):
    """Force an exclusive-create collision during a real bucket refill."""
    with server(binary, endpoint, capacity=4 << 20) as info:
        proc, root, _, _, _, epoch = info
        directory = root / f"epoch_{epoch}"

        def snapshot():
            files = {}
            for path in directory.glob("bucket_*.data"):
                st = path.lstat()
                files[path] = (st.st_dev, st.st_ino, st.st_size)
            return files

        # READY leaves one active bucket and two reserves. Creation order
        # can differ from ID order because the pool has two workers.
        initial = snapshot()
        if len(initial) != 3:
            raise RuntimeError("unexpected bucket count before collision")
        last_id = max(int(p.stem.split("_")[1]) for p in initial)
        collision_id = last_id + 1
        sentinel = directory / f"bucket_{collision_id:06d}.data"
        payload = f"collision sentinel for {epoch}\n".encode()
        with sentinel.open("xb") as stream:
            stream.write(payload)
        before = snapshot()

        trigger(info, collision_id)
        status = proc.wait(timeout=10)
        log = (root.parent / "server.log").read_text()
        failure = (
            "MoonIndex stopped without clean deregistration, "
            f"status=-1010 epoch={epoch}"
        )
        if status <= 0 or failure not in log:
            raise RuntimeError(f"expected bucket pool failure, exit={status}")
        if snapshot() != before or sentinel.read_bytes() != payload:
            raise RuntimeError("bucket or collision sentinel changed")
        print(
            f"collision epoch={epoch} bucket={collision_id} exit={status} "
            f"sentinel_inode={before[sentinel][1]} files_kept={len(before)}"
        )


def request_http(proc, path, status=200):
    conn = HTTPConnection(proc.http_addr, timeout=3)
    try:
        conn.request("GET", path)
        response = conn.getresponse()
        text = response.read().decode()
        if response.status != status:
            raise RuntimeError(f"{path}: {response.status}, {text[:120]}")
        if status == 200 and path.startswith("/metrics"):
            mime = response.getheader("Content-Type")
            if mime != "text/plain; version=0.0.4":
                raise RuntimeError("wrong Prometheus content type")
        return text
    finally:
        conn.close()


def check_metrics(binary, endpoint):
    with server(binary, endpoint) as (proc, root, _, _, _, epoch):
        if request_http(proc, "/health").strip() != "OK":
            raise RuntimeError("unexpected health response")
        summary = request_http(proc, "/metrics/summary")
        full = request_http(proc, "/metrics")
        for text in (summary, full):
            for expected in (
                f'moonindex_server_info{{epoch="{epoch}"}} 1\n',
                "moonindex_server_ready 1\n",
                "moonindex_registration_lease_valid 1\n",
                "moonindex_local_mem_budget_bytes 200000000000\n",
                "moonindex_reclaim_cleaning_backlog 0\n",
            ):
                if expected not in text:
                    raise RuntimeError(f"missing {expected}")
        if "moonindex_rpc_" in summary or "moonindex_rpc_" not in full:
            raise RuntimeError("wrong summary or full metrics")
        if "moonindex_gc_high_watermark_buckets" in full:
            raise RuntimeError("unspecified high watermark exported as zero")
        marker = root / ".mooncake_dfs_root_identity"
        original = marker.read_bytes()
        marker.write_text("invalid\n")
        try:
            until = time.monotonic() + 8
            while "moonindex_dfs_mount_healthy 0\n" not in request_http(
                proc, "/metrics/summary"
            ):
                if time.monotonic() > until:
                    raise RuntimeError("mount degradation not visible")
                time.sleep(0.1)
            request_http(proc, "/health", 503)
        finally:
            marker.write_bytes(original)
        until = time.monotonic() + 8
        while "moonindex_dfs_mount_healthy 1\n" not in request_http(
            proc, "/metrics/summary"
        ):
            if time.monotonic() > until:
                raise RuntimeError("mount recovery not visible")
            time.sleep(0.1)
        request_http(proc, "/health")
    with server(binary, endpoint, extra_args=["--noenable_metrics"]) as info:
        proc = info[0]
        request_http(proc, "/metrics", 404)
        request_http(proc, "/metrics/summary", 404)
        request_http(proc, "/health")
        response = json.loads(request_http(proc, "/list_params"))
        if response["server_epoch"] != info[-1]:
            raise RuntimeError("shared HTTP server reported another epoch")


def check_lifecycle(binary, endpoint):
    with server(binary, endpoint, grace_ms=1000) as (
        proc,
        root,
        _,
        member,
        owner,
        epoch,
    ):
        proc.terminate()
        deadline = time.monotonic() + 3
        while proc.poll() is None and time.monotonic() < deadline:
            value, lease = entry(endpoint, member)
            if value and json.loads(value)["state"] == "DRAINING":
                if not lease or entry(endpoint, owner)[1] != lease:
                    raise RuntimeError("lost ownership while draining")
                request_http(proc, "/health", 503)
                break
            time.sleep(0.02)
        else:
            raise RuntimeError("missing DRAINING transition")
        if proc.wait(timeout=10) != 0:
            raise RuntimeError("graceful exit failed")
        if any(entry(endpoint, k)[0] for k in (member, owner)):
            raise RuntimeError("registration still present")
        if len(list((root / f"epoch_{epoch}").glob("bucket_*.data"))) != 1:
            raise RuntimeError("incorrect cleanup of unassigned files")
        print("DRAINING observed, both keys released, active file retained")

    with server(binary, endpoint) as (proc, root, _, member, owner, epoch):
        # Keep the value, drop its lease. Comparing just the value is unsafe.
        value, lease = entry(endpoint, owner)
        post(endpoint, "put", {"key": encode(owner), "value": encode(value)})
        status = proc.wait(timeout=20)
        if status <= 0 or entry(endpoint, owner) != (value, None):
            raise RuntimeError("failed to fence a replaced epoch")
        if len(list((root / f"epoch_{epoch}").glob("bucket_*.data"))) != 3:
            raise RuntimeError("deleted files after ownership loss")
        print(f"lost original lease={lease}, exit={status}, all files kept")


if __name__ == "__main__":
    with isolated_etcd(sys.argv[1]) as url:
        check_metrics(sys.argv[2], url)
        check_lifecycle(sys.argv[2], url)
