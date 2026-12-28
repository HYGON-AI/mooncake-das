"""Exercise the SSH wrapper over local pipes. No SSH command is run."""

import fcntl
import hashlib
from io import BytesIO
import json
import os
from pathlib import Path
import shlex
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

import cluster_process

POPEN = subprocess.Popen


class ClusterProcessTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="peer's dir ")
        self.addCleanup(temp.cleanup)
        self.output = Path(temp.name).resolve()
        self.client = self.output / "client 1"
        self.log = (self.output / "client.log").open("w")
        self.addCleanup(self.log.close)
        self.marker = self.output / "started"
        self.env = {"MOONCAKE_DFS_ALLOWED_FS_TYPES": "x ' $HOME ; y"}
        # Always intercept Popen, including when a validation test fails.
        intercept = patch.object(subprocess, "Popen", side_effect=self.peer)
        self.addCleanup(intercept.stop)
        self.spawn = intercept.start()

    def peer(self, argv, **kwargs):
        self.assertEqual(argv[:2], ["ssh", "-T"])
        self.assertEqual(argv[-3:-1], ["--", "client-1"])
        self.assertIn("BatchMode=yes", argv)
        self.assertNotIn("controller-only", argv[-1])
        parts = shlex.split(argv[-1])
        self.assertEqual(parts[:2], ["exec", "python3"])
        proc = POPEN([sys.executable, *parts[2:]], env={}, **kwargs)
        self.addCleanup(proc.wait, timeout=5)
        self.addCleanup(proc.stdin.close)
        return proc

    def launch(
        self,
        program="",
        timeout=10,
        digest=None,
        host="client-1",
        evidence=None,
    ):
        self.client.write_text(f"#!{sys.executable}\n" + program)
        self.client.chmod(0o700)
        checksum = hashlib.sha256(self.client.read_bytes()).hexdigest()
        return cluster_process.launch(
            host,
            self.client,
            self.output,
            3,
            self.env,
            self.log,
            timeout,
            digest or checksum,
            evidence=evidence,
        )

    def test_local_uses_direct_argv_and_inherits_environment(self):
        self.spawn.side_effect = None
        with patch.dict(os.environ, LOCAL_ONLY="local"):
            self.launch(host="local")
        args, kwargs = self.spawn.call_args
        self.assertEqual(args[0], [str(self.client), str(self.output), "3"])
        self.assertEqual(kwargs["env"]["LOCAL_ONLY"], "local")
        self.assertIs(kwargs["stdout"], self.log)

    def test_untrusted_host_or_environment_rejected_before_launch(self):
        for host in ("", "-oProxyCommand=x", "node 1", "x;y", "x\ny"):
            with self.subTest(host=host), self.assertRaises(ValueError):
                self.launch(host=host)
        self.env["PATH"] = "/other"
        with self.assertRaises(ValueError):
            self.launch()
        self.spawn.assert_not_called()

    def test_remote_quoting_environment_logs_and_exit_code(self):
        self.env["MOONCAKE_MOONINDEX_ETCD_POLL_INTERVAL_MS"] = "212"
        self.env["MOONCAKE_MOONINDEX_RETRY_INTERVAL_MS"] = "313"
        program = """
import json, os, sys
from pathlib import Path
assert "LOCAL_ONLY" not in os.environ
assert os.environ["MOONCAKE_MOONINDEX_ETCD_POLL_INTERVAL_MS"] == "212"
assert os.environ["MOONCAKE_MOONINDEX_RETRY_INTERVAL_MS"] == "313"
args = [sys.argv[1:], os.environ["MOONCAKE_DFS_ALLOWED_FS_TYPES"]]
(Path(sys.argv[1]) / "started").write_text(json.dumps(args))
print("worker stdout")
print("worker stderr", file=sys.stderr)
sys.exit(7)
"""
        with patch.dict(os.environ, LOCAL_ONLY="controller-only"):
            proc = self.launch(program)
        self.assertEqual(proc.wait(timeout=5), 7)
        args, value = json.loads(self.marker.read_text())
        self.assertEqual(args, [str(self.output), "3"])
        self.assertEqual(value, self.env["MOONCAKE_DFS_ALLOWED_FS_TYPES"])
        log = Path(self.log.name).read_text()
        for item in ("skew_bound_ns=", "worker stdout", "worker stderr"):
            self.assertIn(item, log)

    def test_hash_and_clock_must_pass_before_start(self):
        program = f"open({str(self.marker)!r}, 'w').close()"
        with self.assertRaises(RuntimeError):
            self.launch(program, digest="0" * 64)
        self.assertIn("SHA256 mismatch", Path(self.log.name).read_text())
        with patch.object(time, "time_ns", return_value=0):
            with self.assertRaisesRegex(RuntimeError, "clock skew"):
                self.launch(program)
        self.assertFalse(self.marker.exists())

    def test_remote_sampling_tracks_the_client_not_the_wrapper(self):
        program = """
import os, sys, time
from pathlib import Path
assert os.environ["MC_STORE_DFS_READ_TRACE"] == "1"
(Path(sys.argv[1]) / "started").write_text(str(os.getpid()))
time.sleep(0.35)
"""
        self.env["MC_STORE_DFS_READ_TRACE"] = "1"
        options = dict(servers=[], interval_ms=250, clock="unix")
        start = time.time_ns()
        proc = self.launch(program, evidence=options)
        self.assertEqual(proc.wait(timeout=5), 0)
        log = self.output / "resources-3.jsonl"
        first = json.loads(log.read_text().splitlines()[0])
        self.assertEqual(first["pid"], int(self.marker.read_text()))
        self.assertNotEqual(first["pid"], proc.pid)
        self.assertGreaterEqual(first["time_ns"], start)

    def test_uncertain_clock_retries_and_accepts_exact_limit(self):
        # A 220 ms RTT gives a 110 ms bound despite zero midpoint skew.
        # The second peer timestamp is exactly 100 ms ahead of send.
        times = [ms * 10**6 for ms in (0, 220, 300, 320)]
        timestamps = [(ms * 10**6).to_bytes(8, "big") for ms in (110, 400)]
        replies = [b"R", *timestamps]
        peer = Mock(stdin=BytesIO())
        with (
            patch.object(time, "time_ns", side_effect=times),
            patch.object(cluster_process, "_receive", side_effect=replies),
        ):
            cluster_process._synchronize(peer, 10, 100, self.log)
        self.assertEqual(peer.stdin.getvalue(), b"TTG")

    def test_disconnect_hangup_and_deadline_reap_the_peer(self):
        program = """
import fcntl, sys, time
from pathlib import Path
with (Path(sys.argv[1]) / "started").open("w") as stream:
    fcntl.flock(stream, fcntl.LOCK_EX)
    print("locked", file=stream, flush=True)
    time.sleep(10)
"""
        for action in ("eof", "hangup", "timeout"):
            with self.subTest(action=action):
                timeout = 2 if action == "timeout" else 10
                proc = self.launch(program, timeout=timeout)
                until = time.monotonic() + 3
                while time.monotonic() < until:
                    if self.marker.exists() and self.marker.stat().st_size:
                        break
                    time.sleep(0.01)
                with self.marker.open("r+") as stream:
                    exclusive = fcntl.LOCK_EX | fcntl.LOCK_NB
                    with self.assertRaises(BlockingIOError):
                        fcntl.flock(stream, exclusive)
                    if action == "eof":
                        proc.stdin.close()
                    if action == "hangup":
                        proc.send_signal(signal.SIGHUP)
                    self.assertNotEqual(proc.wait(timeout=5), 0)
                    fcntl.flock(stream, exclusive)
                self.marker.unlink()


if __name__ == "__main__":
    unittest.main()
