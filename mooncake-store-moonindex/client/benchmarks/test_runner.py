"""Exercise the launcher with a temporary workload and no real processes."""

import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import prometheus_scrape as metrics_http
import run_benchmark as runner
from workload import Config, save


class MetricsScrapeTest(unittest.TestCase):
    def test_controller_captures_both_boundaries(self):
        run = {"server_config": {"rpc_metrics_interval_ms": 60000}}
        run["servers"] = [
            {"metrics": "http://host-a:9104/metrics", "epoch": "a"},
            {"metrics": "http://host-b:9104/metrics", "epoch": "b"},
        ]
        with tempfile.TemporaryDirectory() as work:
            folder = Path(work)
            with patch.object(metrics_http, "scrape") as scrape:
                scrape.side_effect = lambda _, epoch: {"epoch": epoch}
                with metrics_http.collect(folder, run):
                    self.assertEqual(scrape.call_count, 2)
                self.assertEqual(scrape.call_count, 4)
            for i, epoch in enumerate(("a", "b")):
                path = folder / f"server-{i}.jsonl"
                rows = [json.loads(s) for s in path.read_text().splitlines()]
                self.assertEqual(rows, [{"epoch": epoch}] * 2)

    def test_rejects_files_wrong_epochs_and_corrupt_samples(self):
        with self.assertRaises(ValueError):
            metrics_http.endpoint("/shared/node.jsonl")
        with self.assertRaises(ValueError):
            metrics_http.endpoint("http://node:9104/health")
        info = 'moonindex_server_info{epoch="a"} 1\n'
        with self.assertRaisesRegex(ValueError, "epoch"):
            metrics_http.decode(info, "b")
        with self.assertRaisesRegex(ValueError, "duplicate"):
            metrics_http.decode(info + info, "a")
        with self.assertRaisesRegex(ValueError, "incomplete"):
            metrics_http.decode(info, "a")


class RunnerTest(unittest.TestCase):
    def mocked(self, context):
        self.addCleanup(context.stop)
        return context.start()

    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        base = Path(scratch.name).resolve()
        self.dfs = base / "dfs"
        self.dfs.mkdir()
        self.output = base / "out"
        self.plan = base / "plan"
        # Three 8 KiB allocations each need their own 12 KiB bucket.
        config = Config(
            scenario="write",
            batch_size=1,
            prepare_batches=0,
            warmup_batches=0,
            batches=3,
            value_bytes=4097,
        )
        self.manifest = save(self.plan, config)
        self.args = [str(self.plan), "--capacity", "12288"]
        self.execute = self.args + ["--execute", "--output", str(self.output)]
        for name in ("client", "etcd", "server"):
            binary = base / name
            binary.write_text(name)
            binary.chmod(0o700)
            self.execute.extend(["--" + name, str(binary)])
        env = {"MOONINDEX_TEST_DFS_PARENT": str(self.dfs)}
        self.mocked(patch.dict(os.environ, env))
        self.popen = self.mocked(patch.object(runner.subprocess, "Popen"))
        self.etcd = self.mocked(patch.object(runner, "isolated_etcd"))
        self.server = self.mocked(patch.object(runner, "server"))
        self.collect = self.mocked(patch.object(runner, "collect"))
        self.etcd.return_value.__enter__.return_value = "loopback"
        proc = Mock(args=["server"], returncode=0)
        proc.poll.return_value = None
        self.server.return_value.__enter__.return_value = (
            proc,
            self.dfs / "buckets",
            "test",
            "member",
            "owner",
            "epoch",
        )

    def recorded(self):
        return json.loads((self.output / "run.json").read_text())

    def test_dry_run_counts_tail_space_and_starts_nothing(self):
        del os.environ["MOONINDEX_TEST_DFS_PARENT"]
        result = runner.run(self.args + ["--output", str(self.output)])
        self.assertEqual(result["status"], "dry-run")
        self.assertEqual(result["peak_dfs_bytes"], 5 * 12288)
        self.assertFalse(self.output.exists())
        self.etcd.assert_not_called()
        self.popen.assert_not_called()

    def test_only_the_target_queue_defaults_to_one(self):
        for scenario, kind, read, start in (
            ("mixed", "normal", 2048, 2048),
            ("revoke", "revoke", 2048, 2048),
            ("read_full", "queue_pressure", 1, 2048),
            ("start_full", "queue_pressure", 2048, 1),
        ):
            with self.subTest(scenario=scenario):
                plan = self.plan.parent / scenario
                save(plan, Config(scenario=scenario, batches=2))
                run = runner.run([str(plan)])
                self.assertEqual(run["run_kind"], kind)
                config = run["server_config"]
                self.assertEqual(config["read_pool_queue_size"], read)
                self.assertEqual(config["write_lane_queue_size"], start)
                self.assertEqual(config["write_end_queue_size"], 2048)
                self.assertEqual(config["rpc_metrics_interval_ms"], 1000)
        target = self.plan.parent / "start_full"
        override = runner.run([str(target), "--start-queue-size", "9"])
        self.assertEqual(override["server_config"]["write_lane_queue_size"], 9)

    def test_rejects_bad_limits_before_launch(self):
        for option, value in (
            ("--max-dfs-bytes", 5 * 12288 - 1),
            ("--max-write-bytes", 3 * 8192 - 1),
            ("--buffer-bytes", 8191),
            ("--capacity", 4096),
            ("--capacity", 8193),
            ("--run-timeout-s", 0),
            ("--timeout-ms", 2**32),
            ("--metrics-interval-ms", 0),
            ("--read-queue-size", 2**32),
            ("--start-queue-size", 0),
            ("--end-queue-size", -1),
        ):
            with self.subTest(option=option), self.assertRaises(ValueError):
                runner.run(self.execute + [option, str(value)])
        self.etcd.assert_not_called()

    def test_requires_isolation_and_free_space(self):
        with patch.object(runner.shutil, "disk_usage") as usage:
            usage.return_value.free = 5 * 12288 - 1
            with self.assertRaisesRegex(ValueError, "free bytes"):
                runner.run(self.execute)
        marker = self.dfs.parent / ".mooncake_dfs_root_identity"
        marker.touch()
        with self.assertRaises(ValueError):
            runner.run(self.execute)
        marker.unlink()
        (self.dfs / "existing").touch()
        with self.assertRaises(ValueError):
            runner.run(self.execute)
        del os.environ["MOONINDEX_TEST_DFS_PARENT"]
        with self.assertRaises(ValueError):
            runner.run(self.execute)
        self.etcd.assert_not_called()

    def test_never_reuses_existing_output(self):
        self.output.mkdir()
        with self.assertRaises(FileExistsError):
            runner.run(self.execute)
        self.assertFalse(any(self.output.iterdir()))
        self.etcd.assert_not_called()

    def test_rechecks_copied_workload(self):
        with patch.object(runner.shutil, "copyfile") as copy:
            copy.side_effect = lambda src, dst: dst.write_bytes(b"{}")
            with self.assertRaises(ValueError):
                runner.run(self.execute)
        self.assertEqual(self.recorded()["status"], "failed")
        self.etcd.assert_not_called()

    def peer(self, argv, **kwargs):
        _, path, index = argv
        self.assertEqual(Path(path), self.output)
        self.assertEqual(kwargs["env"]["MOONCAKE_STORE_CHECKSUM"], "1")
        self.assertEqual(kwargs["env"]["MOONCAKE_ENABLE_EXT"], "0")
        self.assertEqual(self.recorded()["endpoints"], "loopback")

        def poll():
            for phase in ("prepare", "warmup", "measure"):
                (self.output / f"ready-{phase}-{index}").touch()
                gate = self.output / f"go-{phase}"
                if not gate.exists():
                    return None
                self.assertGreater(int(gate.read_text()), 0)
                (self.output / f"done-{phase}-{index}").touch()
            (self.output / f"client-{index}.jsonl").write_text("{}\n")
            return 0

        child = Mock()
        child.poll.side_effect = poll
        child.wait.return_value = 0
        return child

    def test_all_phases_including_empty_phases(self):
        knobs = {
            "MOONCAKE_MOONINDEX_ETCD_POLL_INTERVAL_MS": "212",
            "MOONCAKE_MOONINDEX_RETRY_INTERVAL_MS": "313",
        }
        self.mocked(patch.dict(os.environ, knobs))
        metrics = self.output / "server.jsonl"

        def flush_metrics(*args):
            with metrics.open("w") as stream:
                for stamp in (10, 20):
                    row = {"epoch": "epoch", "time_ns": stamp}
                    print(json.dumps(row), file=stream)

        self.collect.return_value.__exit__.side_effect = flush_metrics
        self.popen.side_effect = self.peer
        runner.run(
            self.execute
            + [
                "--metrics-interval-ms",
                "200",
                "--build-options",
                "release",
                "--dfs-identity",
                "test-volume",
                "--read-queue-size",
                "3",
                "--start-queue-size",
                "4",
                "--end-queue-size",
                "5",
            ]
        )
        result = self.recorded()
        self.assertEqual(result["topology"]["servers"], 1)
        self.assertEqual(result["build_options"], "release")
        for key, value in knobs.items():
            self.assertEqual(result["client_env"][key], value)
        self.assertEqual(result["dfs_identity"], "test-volume")
        self.assertEqual(result["dfs_write_threads"], 1)
        self.assertEqual(result["server_config"]["read_pool_threads"], 2)
        self.assertEqual(result["server_config"]["write_lanes"], 1)
        self.assertEqual(result["server_config"]["write_end_pool_threads"], 4)
        self.assertEqual(result["server_snapshots"], 2)
        flags = self.server.call_args.kwargs["extra_args"]
        self.collect.assert_called_once()
        self.assertFalse(any("--rpc_metrics_" in f for f in flags))
        flags_config = result["server_config"]
        self.assertEqual(flags_config["rpc_metrics_interval_ms"], 200)
        for name, value in (
            ("read_pool_queue_size", 3),
            ("write_lane_queue_size", 4),
            ("write_end_queue_size", 5),
        ):
            self.assertIn(f"--{name}={value}", flags)
            self.assertEqual(result["server_config"][name], value)
        self.assertEqual(result["manifest"], self.manifest)
        self.assertEqual(result["status"], "completed")
        self.assertEqual(result["client_exit_codes"], [0, 0])
        self.assertEqual(self.popen.call_count, 2)
        digest = hashlib.sha256(b"client").hexdigest()
        self.assertEqual(result["binaries"]["client"]["sha256"], digest)
        self.assertEqual(len(list(self.output.glob("go-*"))), 3)

    def test_missing_snapshots_fail_a_clean_exit(self):
        self.popen.side_effect = self.peer
        with self.assertRaisesRegex(RuntimeError, "missing server snapshots"):
            runner.run(self.execute)
        self.assertEqual(self.recorded()["status"], "failed")

    def test_invalid_snapshots(self):
        path = self.output.parent / "server.jsonl"
        path.touch()
        with self.assertRaisesRegex(RuntimeError, "empty server snapshots"):
            runner.snapshot_count(path, "epoch")
        first = '{"epoch":"epoch","time_ns":10}\n'
        for row in (
            {"epoch": "other", "time_ns": 11},
            {"epoch": "epoch"},
            {"epoch": "epoch", "time_ns": 10},
            {"epoch": "epoch", "time_ns": 9},
            {"epoch": "epoch", "time_ns": 11.0},
        ):
            with self.subTest(row=row), self.assertRaises(RuntimeError):
                path.write_text(first + json.dumps(row))
                runner.snapshot_count(path, "epoch")

    def test_client_failure_reaps_peer_and_preserves_evidence(self):
        failed, peer = Mock(), Mock()
        failed.poll.return_value = failed.wait.return_value = 3
        peer.poll.return_value = None
        peer.wait.return_value = -9
        self.popen.side_effect = [failed, peer]
        with self.assertRaisesRegex(RuntimeError, "client 0 exit=3"):
            runner.run(self.execute)
        peer.kill.assert_called_once()
        self.assertEqual(self.recorded()["client_exit_codes"], [3, -9])
        self.assertTrue((self.output / "client-0.log").exists())
        self.server.return_value.__exit__.assert_called_once()
        self.etcd.return_value.__exit__.assert_called_once()

    def test_partial_launch_failure_reaps_existing_client(self):
        peer = Mock()
        peer.poll.return_value = None
        peer.wait.return_value = -9
        self.popen.side_effect = [peer, OSError("spawn failed")]
        with self.assertRaisesRegex(OSError, "spawn failed"):
            runner.run(self.execute)
        peer.kill.assert_called_once()
        self.assertEqual(self.recorded()["client_exit_codes"], [-9])

    def test_exit_zero_before_ready_does_not_pass(self):
        child = self.popen.return_value
        child.poll.return_value = child.wait.return_value = 0
        with self.assertRaisesRegex(RuntimeError, "ready-prepare"):
            runner.run(self.execute)
        self.assertFalse((self.output / "go-prepare").exists())

    def test_timeout_reaps_all_clients(self):
        child = self.popen.return_value
        child.poll.return_value = None
        child.wait.return_value = -9
        with patch.object(runner.time, "monotonic", side_effect=[0, 306]):
            with self.assertRaises(TimeoutError):
                runner.run(self.execute)
        self.assertEqual(child.kill.call_count, 2)
        self.assertEqual(child.wait.call_count, 2)
        self.assertIn("ready-prepare", self.recorded()["error"])


if __name__ == "__main__":
    unittest.main()
