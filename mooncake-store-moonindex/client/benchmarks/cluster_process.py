"""Launch one local or SSH client and keep its control pipe open."""

import json
import os
from pathlib import Path
import re
import select
import shlex
import subprocess
import time


CLIENT_KNOBS = (
    "MOONCAKE_DFS_ALLOWED_FS_TYPES",
    "MOONCAKE_DFS_BATCH_PUT_TIMEOUT_MS",
    "MOONCAKE_MOONINDEX_FD_READ_CAPACITY",
    "MOONCAKE_MOONINDEX_FD_WRITE_CAPACITY",
    "MOONCAKE_MOONINDEX_FD_IDLE_TIMEOUT_MS",
    "MOONCAKE_MOONINDEX_FD_SWEEP_INTERVAL_MS",
    "MOONCAKE_MOONINDEX_ETCD_POLL_INTERVAL_MS",
    "MOONCAKE_MOONINDEX_RETRY_INTERVAL_MS",
)

ENV_KEYS = {
    "MC_RPC_PROTOCOL",
    "MC_STORE_DFS_READ_TRACE",
    "MOONCAKE_ENABLE_EXT",
    "MOONCAKE_STORE_CHECKSUM",
    "MOONCAKE_DFS_ALIGNMENT",
    "GLOG_logtostderr",
    *CLIENT_KNOBS,
}

# Executed by the peer's python3. Only this wrapper reads SSH stdin.
# stdout carries the startup handshake. All diagnostics use stderr.
WORKER = """
import hashlib, json, os, select, signal, subprocess, sys, time

client, output, index, env, timeout, digest, evidence = sys.argv[1:]
deadline = time.monotonic() + int(timeout)
stopping = False

def stop(*args):
    global stopping
    stopping = True

for sig in (signal.SIGHUP, signal.SIGTERM, signal.SIGINT):
    signal.signal(sig, stop)

h = hashlib.sha256()
with open(client, "rb") as stream:
    for data in iter(lambda: stream.read(1 << 20), b""):
        h.update(data)
if h.hexdigest() != digest:
    sys.exit("remote client SHA256 mismatch")

os.write(1, b"R")
child = None
stop_sampling = None
try:
    while not stopping and time.monotonic() < deadline:
        if child is not None and child.poll() is not None:
            sys.exit(child.returncode)
        if not select.select([0], [], [], 0.1)[0]:
            continue
        command = os.read(0, 1)
        if child is not None or not command:
            sys.exit("controller disconnected")
        if command == b"T":
            os.write(1, time.time_ns().to_bytes(8, "big"))
        elif command == b"G":
            child = subprocess.Popen(
                [client, output, index],
                env=dict(os.environ, **json.loads(env)),
                stdin=subprocess.DEVNULL, stdout=sys.stderr,
                start_new_session=True,
            )
            if evidence:
                options = json.loads(evidence)
                stop_sampling = _watch(output, [(index, child)], options)
        else:
            sys.exit("invalid control byte")
    sys.exit("remote client timed out or interrupted")
finally:
    if child is not None and child.poll() is None:
        os.killpg(child.pid, signal.SIGKILL)
        child.wait()
    if stop_sampling:
        stop_sampling()
"""


def validate_host(host):
    if not isinstance(host, str) or not re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9_.-]*", host
    ):
        raise ValueError("expected local or an SSH host alias")
    return host


def _receive(stream, size, deadline):
    data = b""
    while len(data) < size:
        left = deadline - time.monotonic()
        if left <= 0 or not select.select([stream], [], [], left)[0]:
            raise TimeoutError("SSH client handshake timeout")
        part = stream.read(size - len(data))
        if not part:
            raise RuntimeError("SSH client startup failed, see client log")
        data += part
    return data


def _synchronize(proc, deadline, max_skew_ms, log):
    if _receive(proc.stdout, 1, deadline) != b"R":
        raise RuntimeError("unexpected SSH client greeting")
    for _ in range(3):
        begin = time.time_ns()
        proc.stdin.write(b"T")
        remote = int.from_bytes(_receive(proc.stdout, 8, deadline), "big")
        end = time.time_ns()
        # The peer sampled its clock between begin and end. Bound the
        # offset without assuming symmetric network delays.
        bound = max(abs(remote - begin), abs(remote - end))
        print(
            f"clock_offset_ns={remote - (begin + end) // 2} "
            f"rtt_ns={end - begin} skew_bound_ns={bound}",
            file=log,
            flush=True,
        )
        if begin <= end and bound <= max_skew_ms * 1_000_000:
            proc.stdin.write(b"G")
            return
    raise RuntimeError(f"cannot bound remote clock skew to {max_skew_ms} ms")


def launch(
    host,
    client,
    output,
    index,
    env,
    log,
    timeout_s,
    digest,
    *,
    max_skew_ms=100,
    evidence=None,
):
    """Keep the returned SSH process's stdin open until the client exits."""
    validate_host(host)
    argv = [str(client), str(output), str(index)]
    if host == "local":
        return subprocess.Popen(
            argv,
            env=dict(os.environ, **env),
            stdout=log,
            stderr=subprocess.STDOUT,
        )
    if not Path(client).is_absolute() or not Path(output).is_absolute():
        raise ValueError("SSH requires absolute shared paths")
    if env.keys() - ENV_KEYS or any(type(v) is not str for v in env.values()):
        raise ValueError("unexpected remote client environment")
    if type(timeout_s) is not int or timeout_s <= 0 or max_skew_ms <= 0:
        raise ValueError("invalid SSH timeout or clock tolerance")
    script = WORKER
    if evidence:
        from client_evidence import remote_source

        script = remote_source() + script
    peer = ["exec", "python3", "-I", "-u", "-c", script, *argv]
    peer.extend([json.dumps(env), str(timeout_s), digest])
    peer.append(json.dumps(evidence) if evidence else "")
    command = [
        "ssh",
        "-T",
        "-o",
        "BatchMode=yes",
        "-o",
        "ConnectTimeout=10",
        "-o",
        "ClearAllForwardings=yes",
        "--",
        host,
        shlex.join(peer),
    ]
    proc = subprocess.Popen(
        command,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=log,
        bufsize=0,
    )
    try:
        deadline = time.monotonic() + min(timeout_s, 30)
        _synchronize(proc, deadline, max_skew_ms, log)
        return proc
    except BaseException:
        proc.stdin.close()
        if proc.poll() is None:
            proc.kill()
        proc.wait()
        raise
    finally:
        proc.stdout.close()
