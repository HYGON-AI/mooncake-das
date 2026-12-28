"""Only synthetic monotonic counters. No service is launched."""

import json
from pathlib import Path
import tempfile
import unittest

from queue_metrics import parse_write_queue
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


def shared_queue(lanes=8):
    return {
        "write_start_queue_depth": 30,
        "write_start_in_flight": 1,
        "write_lane_in_flight": [1] + [0] * (lanes - 1),
    }


class WriteQueueTest(unittest.TestCase):
    def test_missing_metrics_do_not_infer_idle_workers(self):
        self.assertIsNone(parse_write_queue({}))
        self.assertIsNone(parse_write_queue({"read_queue_depth": 0}))

    def test_legacy_with_and_without_worker_samples(self):
        raw = {"write_lane_queue_depths": [10, 20]}
        queue = parse_write_queue(raw)
        self.assertEqual(queue.queue_model, "per_lane")
        self.assertEqual(queue.lane_count, 2)
        self.assertEqual(queue.queue_depth, 30)
        self.assertIsNone(queue.in_flight)
        self.assertIsNone(queue.lane_in_flight)
        self.assertIsNone(queue.lane_utilization)
        raw["write_lane_in_flight"] = [1, 0]
        queue = parse_write_queue(raw)
        self.assertEqual(queue.queue_model, "per_lane")
        self.assertEqual(queue.queue_depth, 30)
        self.assertEqual(queue.in_flight, 1)
        self.assertEqual(queue.lane_in_flight, (1, 0))
        self.assertEqual(queue.lane_utilization, 0.5)

    def test_shared_non_atomic_total_and_lanes(self):
        raw = shared_queue()
        raw["write_start_in_flight"] = 2
        queue = parse_write_queue(raw)
        self.assertEqual(queue.queue_model, "shared")
        self.assertEqual(queue.lane_count, 8)
        self.assertEqual(queue.queue_depth, 30)
        self.assertEqual(queue.in_flight, 2)
        self.assertEqual(queue.lane_utilization, 1 / 8)

    def test_incomplete_or_conflicting_layouts(self):
        shared = shared_queue(2)
        old = {"write_lane_queue_depths": [1, 2]}
        for field in shared:
            raw = shared.copy()
            raw.pop(field)
            with self.subTest(field=field), self.assertRaises(ValueError):
                parse_write_queue(raw)
        for raw in (
            None,
            {"write_lane_in_flight": [0]},
            {**old, **shared},
            dict(old, write_lane_in_flight=[1]),
            dict(old, write_lane_in_flight=None),
        ):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                parse_write_queue(raw)

    def test_counter_types_and_bounds(self):
        shared = shared_queue(2)
        for bad in (False, 1.5, None, "1", -1, 2**64):
            for raw in (
                dict(shared, write_start_queue_depth=bad),
                dict(shared, write_start_in_flight=bad),
                dict(shared, write_lane_in_flight=[0, bad]),
                {"write_lane_queue_depths": [bad]},
            ):
                with self.subTest(raw=raw), self.assertRaises(ValueError):
                    parse_write_queue(raw)
        for raw in (
            {"write_lane_queue_depths": []},
            {"write_lane_queue_depths": 2},
            dict(shared, write_lane_in_flight=[]),
            dict(shared, write_lane_in_flight=[2, 0]),
            dict(shared, write_start_in_flight=3),
        ):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                parse_write_queue(raw)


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

    def test_shared_timeline_preserves_raw_counters(self):
        rows = [sample(t, i) for i, t in enumerate((15, 50, 100))]
        for row in rows:
            row["queues"] = shared_queue()
        result = self.measure(rows, [])
        self.assertEqual(result["intervals"][0]["queues"], shared_queue())
        peaks = result["sampled_peaks"]
        self.assertEqual(peaks["write_start_queue_depth"], 30)
        self.assertEqual(peaks["write_start_in_flight"], 1)
        self.assertNotIn("write_lane_queue_depths", peaks)

    def test_only_in_window_samples_contribute_to_gauges(self):
        rows = [sample(t, i) for i, t in enumerate((13, 20, 90, 110))]
        for row in rows:
            row["queues"] = dict(
                shared_queue(2),
                write_start_in_flight=2,
                write_lane_in_flight=[1, 1],
            )
        rows[1]["queues"] = dict(
            shared_queue(2),
            write_start_queue_depth=4,
            write_start_in_flight=0,
        )
        rows[2]["queues"] = dict(
            shared_queue(2),
            write_start_queue_depth=0,
            write_lane_in_flight=[0, 0],
        )
        queue = self.measure(rows, [])["write_queue"]
        self.assertEqual(queue["lane_count"], 2)
        self.assertEqual(queue["queue_model"], "shared")
        self.assertTrue(queue["layout_complete"])
        self.assertEqual([r["time_ns"] for r in queue["samples"]], [20, 90])
        first = queue["samples"][0]
        self.assertEqual(first["lane_in_flight"], (1, 0))
        self.assertEqual(first["in_flight"], 0)
        self.assertEqual(first["lane_utilization"], 0.5)
        self.assertEqual(queue["queue_depth"], dict(samples=2, peak=4, mean=2))
        self.assertEqual(queue["in_flight"], dict(samples=2, peak=1, mean=0.5))
        self.assertEqual(
            queue["lane_utilization"], dict(samples=2, peak=0.5, mean=0.25)
        )

    def test_legacy_depth_uses_simultaneous_sum_and_known_workers(self):
        rows = [sample(t, i) for i, t in enumerate((20, 90))]
        rows[0]["queues"] = {"write_lane_queue_depths": [10, 1]}
        rows[1]["queues"] = {
            "write_lane_queue_depths": [0, 9],
            "write_lane_in_flight": [0, 1],
        }
        result = self.measure(rows, [])
        peaks = result["sampled_peaks"]
        self.assertEqual(peaks["write_lane_queue_depths"], 10)
        queue = result["write_queue"]
        self.assertEqual(queue["queue_model"], "per_lane")
        self.assertEqual(queue["queue_depth"]["peak"], 11)
        self.assertEqual(queue["queue_depth"]["mean"], 10)
        self.assertIsNone(queue["samples"][0]["in_flight"])
        self.assertIsNone(queue["samples"][0]["lane_utilization"])
        self.assertEqual(queue["in_flight"]["samples"], 1)
        self.assertEqual(queue["lane_utilization"]["mean"], 0.5)

    def test_one_epoch_has_one_queue_layout(self):
        first = dict(sample(15, 0), queues=shared_queue(2))
        legacy = sample(100, 1)
        for last in (legacy, dict(legacy, queues=shared_queue())):
            with self.subTest(last=last), self.assertRaises(ValueError):
                self.measure([first, last], [])

    def test_historical_read_only_queue_metrics(self):
        rows = [sample(t, i) for i, t in enumerate((15, 50, 100))]
        for row in rows:
            row["queues"] = {"read_queue_depth": 3}
        result = self.measure(rows, [])
        self.assertEqual(result["sampled_peaks"], {"read_queue_depth": 3})
        queue = result["write_queue"]
        self.assertFalse(queue["layout_complete"])
        self.assertIsNone(queue["queue_model"])
        self.assertIsNone(queue["queue_depth"]["peak"])

    def test_short_phase_and_read_pressure(self):
        rows = [sample(11, 0), sample(110, 3, 1, READS[1])]
        calls = [(25, START, "Success"), (46, END, "Success")]
        result = self.measure(rows, calls, "read_full")
        self.assertTrue(result["isolation"]["progress"])
        self.assertEqual(result["sampled_peaks"], {})
        queue = result["write_queue"]
        self.assertEqual(queue["queue_model"], "per_lane")
        self.assertEqual(queue["samples"], [])
        self.assertIsNone(queue["queue_depth"]["mean"])
        self.assertIsNone(queue["lane_utilization"]["peak"])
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
