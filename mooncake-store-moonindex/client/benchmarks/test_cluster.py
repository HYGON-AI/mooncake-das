"""Two scheduled processes on synthetic I/O. No SSH, etcd or DFS server."""

from copy import deepcopy
import json
from pathlib import Path
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

import benchmark_report
import run_benchmark as runner
from test_server_report import sample, shared_queue
from workload import Config, save, write_json_atomic, write_jsonl

EPOCH = "00000000-0000-4000-8000-000000000001"


class ClusterTest(unittest.TestCase):
    binary = ""

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        base = Path(temp.name).resolve()
        self.output = base / "out"
        self.path = base / "deployment.json"
        root = base / "root"
        root.mkdir()
        (root / ".mooncake_dfs_root_identity").write_text(
            "mooncake-dfs-root-identity-v1\noffline\n11-22\n"
        )
        self.file = base / "node.jsonl"
        self.file.touch()
        self.spec = {
            "cluster": "offline",
            "root": str(root),
            "endpoints": "127.0.0.1:2379",
            "server_sha256": "a" * 64,
            "etcd_sha256": "b" * 64,
            "dfs_write_threads": 2,
            "servers": [
                dict(
                    address="127.0.0.1:50051",
                    epoch=EPOCH,
                    metrics=str(self.file),
                )
            ],
            "clients": [
                dict(host="local", address=f"127.0.0.1:{port}")
                for port in (50111, 50112)
            ],
        }
        plan = base / "plan"
        save(plan, Config(batches=4))
        self.argv = [
            str(plan),
            "--capacity",
            str(4 << 20),
            "--deployment",
            str(self.path),
            "--metrics-interval-ms",
            "10",
        ]

    def run_plan(self, *args):
        write_json_atomic(self.path, self.spec)
        return runner.run(self.argv + list(args))

    def test_preflight_has_no_side_effects(self):
        with patch.object(runner, "post") as post:
            self.spec["clients"][0]["host"] = "remote"
            run = self.run_plan()
            post.assert_not_called()
        self.assertEqual(run["profile"], "existing-cluster")
        self.assertEqual(run["server_config"]["write_lanes"], 8)
        self.assertEqual(run["clock"], "unix")
        self.assertFalse(self.output.exists())
        for field in ("servers", "clients"):
            duplicate = deepcopy(self.spec[field][0])
            self.spec[field].append(duplicate)
            with self.assertRaises(ValueError):
                self.run_plan()
            self.spec[field].pop()
        with self.assertRaisesRegex(ValueError, "budget"):
            self.run_plan("--max-dfs-bytes", str(4 * (4 << 20)))
        self.spec["clients"][0]["host"] = "-oProxyCommand"
        with self.assertRaises(ValueError):
            self.run_plan()

    def membership(self, epoch):
        encode = runner.encode
        row = dict(state="READY", server_epoch=epoch)
        pair = dict(
            key=encode("/moonindex/offline/servers/127.0.0.1:50051"),
            lease="11",
            value=encode(json.dumps(row)),
        )
        return dict(kvs=[pair], header=dict(revision="12"))

    def test_wrong_owner_and_root_rejected(self):
        with patch.object(runner, "post", return_value=self.membership("old")):
            with self.assertRaisesRegex(RuntimeError, "epoch"):
                config = runner.cluster
                config.check_members(self.spec, runner.post, runner.encode)
        self.spec["cluster"] = "different"
        with self.assertRaisesRegex(ValueError, "marker"):
            runner.cluster.check_storage(self.output, self.run_plan())

    def test_lane_count_from_snapshot(self):
        run = self.run_plan()
        run["started_ns"] = 1
        self.output.mkdir()
        row = sample(10, 0)
        row.update(wall_ns=time.time_ns(), epoch=EPOCH)
        row["queues"]["write_lane_queue_depths"] = [0]
        write_jsonl(self.file, [row])
        with self.assertRaisesRegex(ValueError, "Lane"):
            runner.cluster.capture(self.output, run)

    def test_capture_preserves_legacy_and_shared_samples(self):
        legacy = {"write_lane_queue_depths": [1, 0]}
        for width, queues in ((2, legacy), (8, shared_queue())):
            self.spec["write_lanes"] = width
            run = self.run_plan()
            run["started_ns"] = 1
            dest = self.output / str(width)
            dest.mkdir(parents=True)
            row = dict(sample(10, 0), epoch=EPOCH, wall_ns=10, queues=queues)
            write_jsonl(self.file, [row])
            with patch("cluster_config.time.time_ns", return_value=10):
                runner.cluster.capture(dest, run)
            self.assertEqual(run["server_snapshots"], [1])
            self.assertEqual(
                (dest / "server-0.jsonl").read_bytes(), self.file.read_bytes()
            )

    def test_capture_rejects_missing_write_metrics(self):
        run = self.run_plan()
        run["started_ns"] = 1
        self.output.mkdir()
        row = dict(sample(10, 0), epoch=EPOCH, wall_ns=10, queues={})
        write_jsonl(self.file, [row])
        with self.assertRaisesRegex(ValueError, "missing write queue"):
            runner.cluster.capture(self.output, run)

    def test_capture_rejects_mixed_models_across_servers(self):
        self.spec["write_lanes"] = 2
        run = self.run_plan()
        run["started_ns"] = 1
        self.output.mkdir()
        other = self.file.with_name("second.jsonl")
        second = dict(run["servers"][0], metrics=str(other), epoch="other")
        run["servers"].append(second)
        write_jsonl(self.file, [dict(sample(10, 0), epoch=EPOCH, wall_ns=10)])
        row = dict(sample(10, 0), epoch="other", wall_ns=10)
        row["queues"] = shared_queue(2)
        write_jsonl(other, [row])
        with patch("cluster_config.time.time_ns", return_value=10):
            with self.assertRaisesRegex(ValueError, "mixed write queue"):
                runner.cluster.capture(self.output, run)

    def test_abort_reaps_client(self):
        run = self.run_plan()
        run.update(
            client_env={},
            binaries=dict(client=dict(path="offline", sha256="d" * 64)),
        )
        self.output.mkdir()
        with patch("cluster_process.launch") as launch:
            child = unittest.mock.Mock(stdin=None)
            child.poll.return_value = None
            launch.side_effect = [child, RuntimeError("interrupted")]
            with self.assertRaisesRegex(RuntimeError, "interrupted"):
                runner.clients(self.output, run, None)
            child.kill.assert_called_once()
            child.wait.assert_called_once()

    def test_two_process_replay(self):
        if Path(self.binary).name != "moonindex_replay_fixture":
            self.skipTest("requires offline replay fixture")
        original = runner.cluster.capture

        def snapshots(output, run):
            first = run["warmup_done_ns"]
            final = time.time_ns() + 50_000_000
            rows = []
            for n, stamp in enumerate((first, final)):
                row = sample(stamp - 10**17, n)
                row.update(wall_ns=stamp, epoch=EPOCH, queues=shared_queue())
                rows.append(row)
            write_jsonl(self.file, rows)
            original(output, run)

        with (
            patch.object(runner, "post", return_value=self.membership(EPOCH)),
            patch.object(runner.cluster, "capture", snapshots),
        ):
            run = self.run_plan(
                "--execute",
                "--collect-resources",
                "--client",
                self.binary,
                "--output",
                str(self.output),
            )
        self.assertEqual(run["status"], "completed")
        self.assertEqual(run["client_exit_codes"], [0, 0])
        result = benchmark_report.report(self.output)
        phases = result["phases"]
        for phase in runner.PHASES:
            gate = int((self.output / f"go-{phase}").read_text())
            self.assertEqual(phases[phase]["start_ns"], gate)
            self.assertGreater(gate, run["started_ns"])
        self.assertEqual(phases["measure"]["keys"]["accuracy"], 1)
        self.assertEqual(run["server_snapshots"], [2])
        self.assertTrue(phases["measure"]["resources"]["enabled"])
        self.assertEqual(result["environment"]["queue_model"], "shared")
        coverage = result["coverage"]
        self.assertEqual(coverage["mode"], "synthetic")
        self.assertEqual(coverage["observed"]["write_lanes"], [8])
        self.assertEqual(coverage["c_group"]["lane_profile"], "default_8")
        self.assertEqual(coverage["c_group"]["status"], "unverified")
        # Both snapshots lie outside the measurement window.
        address = self.spec["servers"][0]["address"]
        queue = result["server"]["nodes"][address]["write_queue"]
        self.assertEqual(queue["samples"], [])
        self.assertIsNone(queue["lane_utilization"]["mean"])


if __name__ == "__main__":
    if len(sys.argv) > 1:
        ClusterTest.binary = sys.argv.pop()
    unittest.main()
