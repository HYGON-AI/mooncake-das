"""Run one test command against a fresh loopback-only etcd instance."""

from contextlib import ExitStack, contextmanager
from http.client import HTTPConnection, HTTPException
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time


def endpoints():
    with ExitStack() as stack:
        addresses = []
        for _ in range(2):
            sock = stack.enter_context(socket.socket())
            sock.bind(("127.0.0.1", 0))
            addresses.append(f"http://127.0.0.1:{sock.getsockname()[1]}")
        return addresses


def ready(url):
    conn = HTTPConnection(url.split("://", 1)[1], timeout=1)
    try:
        conn.request("GET", "/health")
        response = conn.getresponse()
        return response.status == 200 and json.load(response)["health"] in (
            "true",
            True,
        )
    except (OSError, HTTPException, ValueError, KeyError):
        return False
    finally:
        conn.close()


@contextmanager
def isolated_etcd(executable):
    with tempfile.TemporaryDirectory(prefix="moonindex-etcd-") as directory:
        url, peer = endpoints()
        args = [
            executable,
            "--name=local",
            f"--data-dir={directory}/data",
            f"--listen-client-urls={url}",
            f"--advertise-client-urls={url}",
            f"--listen-peer-urls={peer}",
            f"--initial-advertise-peer-urls={peer}",
            f"--initial-cluster=local={peer}",
        ]
        log = Path(directory) / "etcd.log"
        with log.open("w") as stream:
            proc = subprocess.Popen(args, stdout=stream, stderr=stream)
        try:
            until = time.monotonic() + 15
            while proc.poll() is None and time.monotonic() < until:
                if ready(url):
                    yield url
                    return
                time.sleep(0.1)
            raise RuntimeError(log.read_text()[-2000:])
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


if __name__ == "__main__":
    with isolated_etcd(sys.argv[1]) as endpoint:
        env = dict(os.environ, MOONINDEX_TEST_ETCD_ENDPOINTS=endpoint)
        subprocess.run(sys.argv[2:], env=env, check=True, timeout=60)
