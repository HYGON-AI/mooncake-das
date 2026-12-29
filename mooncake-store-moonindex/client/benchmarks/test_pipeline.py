"""Only the offline CTest engine runs. Never open a store or start etcd."""

from contextlib import contextmanager, nullcontext
import json
from pathlib import Path
import sys
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

import benchmark_report
import run_benchmark as runner
from test_server_report import sample, shared_queue
from workload import Config, save

EPOCH = "00000000-0000-4000-8000-000000000001"


class Pipeline(unittest.TestCase):
    binary = ""

    def setUp(self):
        if Path(self.binary).name != "moonindex_replay_fixture":
            self.skipTest("requires the CTest replay fixture")
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.output = self.root / "out"
        self.cluster = "offline"

    @contextmanager
    def server(self, *args, **kwargs):
        proc = Mock(args=["offline"], returncode=0)
        proc.poll.return_value = None
        yield proc, self.root, self.cluster, "", "", EPOCH
        meta = json.loads((self.output / "run.json").read_text())
        with (self.output / "server.jsonl").open("w") as stream:
            start = meta["deadline_ns"] - meta["run_timeout_s"] * 10**9
            for stamp in (start, time.monotonic_ns()):
                row = sample(stamp, 0)
                row.update(epoch=EPOCH, queues=shared_queue(1))
                print(json.dumps(row), file=stream)

    def launch(self, config):
        plan = self.root / "plan"
        save(plan, config)
        args = [
            str(plan),
            "--execute",
            "--output",
            str(self.output),
            "--metrics-interval-ms",
            "5",
        ]
        for flag in ("--client", "--server", "--etcd"):
            args.extend([flag, self.binary])
        fake = nullcontext("x")
        with (
            patch.object(runner, "check_dfs", return_value=2**40),
            patch.object(runner, "server", self.server),
            patch.object(runner, "collect", return_value=nullcontext()),
            patch.object(runner, "isolated_etcd", return_value=fake),
        ):
            runner.run(args)

    def test_round_trip(self):
        config = Config(batches=20, workers=2, miss_pct=50)
        self.launch(config)
        result = benchmark_report.report(self.output)
        self.assertEqual(result["environment"]["queue_model"], "shared")
        self.assertEqual(result["server"]["write_queue"]["lane_count"], 1)
        phase = result["phases"]["measure"]
        self.assertEqual(phase["keys"]["accuracy"], 1)
        self.assertEqual(phase["batches"]["samples"], 20)
        route = phase["routing_and_io"]
        self.assertEqual(route["linked_batches"], 20)
        self.assertEqual(route["fanout"]["p99"], 1)
        self.assertEqual(result["manifest"]["rows"], 24)

    def test_detached_callback_prevents_following_phase(self):
        self.cluster = "detached"
        with self.assertRaises(RuntimeError):
            self.launch(Config())
        self.assertFalse((self.output / "go-warmup").exists())

    def test_abort_preserves_finished_and_unfinished_ids(self):
        self.cluster = "stop"
        config = Config(
            scenario="write",
            clients=1,
            prepare_batches=0,
            warmup_batches=0,
            batches=3,
        )
        with self.assertRaises(RuntimeError):
            self.launch(config)
        self.assertFalse((self.output / "done-measure-0").exists())
        lines = (self.output / "client-0.jsonl").read_text().splitlines()
        batches = [json.loads(line) for line in lines]
        self.assertEqual(
            [x["kind"] for x in batches if "id" in x],
            ["batch", "unfinished", "unfinished"],
        )
        with self.assertRaises(ValueError):
            benchmark_report.report(self.output)


if __name__ == "__main__":
    Pipeline.binary = sys.argv.pop()
    unittest.main()
