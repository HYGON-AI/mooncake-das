"""Only synthetic monotonic counters. No service is launched."""

import json
from pathlib import Path
import tempfile
import unittest

from server_report import (
    COUNTERS,
    END,
    FULL,
    METHODS,
    READS,
    START,
    server_summary,
    stage,
)


def sample(stamp, count, full=0, target=START):
    part = {"count": count, "sum_us": count * 5, "buckets": [count, 0]}
    item = {
        **dict.fromkeys(COUNTERS, 0),
        "completed_total": count,
        "queue_wait": part,
        "handler_exec": part,
        "total": part,
    }
    methods = {m: dict(item) for m in METHODS}
    methods[target][FULL] = full
    return {
        "time_ns": stamp,
        "epoch": "e",
        "bucket_upper_us": [16, 2**64 - 1],
        "methods": methods,
        "queues": {"write_lane_queue_depths": [0, 2]},
    }


class ServerReportTest(unittest.TestCase):
    def measure(self, rows, calls, scenario="start_full"):
        run = {
            "clients": 1,
            "server_snapshots": len(rows),
            "epoch": "e",
            "warmup_done_ns": 10,
            "manifest": {"config": {"scenario": scenario}},
        }
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            with (root / "server.jsonl").open("w") as stream:
                for row in rows:
                    print(json.dumps(row), file=stream)
            with (root / "client-0.jsonl").open("w") as stream:
                for stamp, method, outcome in calls:
                    rpc = dict(
                        kind="rpc",
                        phase="measure",
                        method=method,
                        start_ns=stamp,
                        latency_ns=1,
                        outcome=outcome,
                        epoch="e",
                    )
                    print(json.dumps(rpc), file=stream)
            return server_summary(root, run, 20, 90)

    def test_isolation_requires_rejection_in_same_period(self):
        rows = [
            sample(5, 0),
            sample(13, 7),
            sample(50, 9, 1),
            sample(100, 12, 1),
        ]
        calls = [(22, READS[0], "Miss"), (60, END, "Success")]
        report = self.measure(rows, calls)
        self.assertEqual(report["coverage_ns"], 70)
        self.assertEqual(report["methods"][END]["completed_total"], 5)
        self.assertEqual(report["sampled_peaks"]["write_lane_queue_depths"], 2)
        self.assertFalse(report["isolation"]["progress"])
        calls.append((26, END, "Success"))
        self.assertTrue(self.measure(rows, calls)["isolation"]["progress"])

    def test_short_phase_and_read_pressure(self):
        rows = [sample(11, 0), sample(110, 3, 1, READS[1])]
        calls = [(25, START, "Success"), (46, END, "Success")]
        result = self.measure(rows, calls, "read_full")
        self.assertTrue(result["isolation"]["progress"])
        self.assertEqual(result["sampled_peaks"], {})
        self.assertEqual(result["methods"][END]["total"]["mean_us"], 5)
        self.assertIsNone(self.measure(rows[1:], [])["isolation"]["progress"])
        rows[0]["epoch"] = "stale"
        with self.assertRaises(ValueError):
            self.measure(rows, [])

    def test_open_tail_and_torn_counter(self):
        a = {"count": 0, "sum_us": 0, "buckets": [0, 0]}
        b = {"count": 1, "sum_us": 27, "buckets": [0, 1]}
        limits = [16, 2**64 - 1]
        self.assertIsNone(stage(a, b, limits)["p99_upper_us"])
        b["count"] += 1
        self.assertFalse(stage(a, b, limits)["consistent"])
        with self.assertRaises(ValueError):
            stage(b, a, limits)


if __name__ == "__main__":
    unittest.main()
