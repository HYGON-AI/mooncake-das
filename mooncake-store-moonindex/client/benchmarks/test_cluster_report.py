"""Verify multi-node evidence from synthetic files, without any services."""

from copy import deepcopy
import json
import unittest

from benchmark_report import _verify_run, report
from cluster_config import MAX_SKEW_NS
from comparison import summarize
import run_benchmark as runner
from server_report import FULL
import test_report
from test_report import GET, MS, rpc
from test_server_report import sample, shared_queue
from workload import write_json_atomic, write_jsonl

WALL = 1_800_000_000_000_000_000


def _read(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


class ClusterReportTest(unittest.TestCase):
    fixture = test_report.ReportTest.fixture

    def setUp(self):
        self.path = self.fixture(
            [rpc(GET, 10), rpc(GET, 0, "NotSent")],
            [rpc(GET, ms, key_count=1, succeeded=1) for ms in (20, 30)],
        )
        self.servers = [
            {
                "address": f"192.0.2.{i}:50051",
                "epoch": f"00000000-0000-4000-8000-{i:012}",
                "metrics": f"http://127.0.0.1:{9004 + i}/metrics",
            }
            for i in range(1, 4)
        ]
        spec = {
            "root": "/test/dfs",
            "cluster": "fixture",
            "endpoints": "127.0.0.1:2379",
            "servers": self.servers,
            "clients": [
                {"host": "local", "address": f"127.0.0.1:{port}"}
                for port in (50111, 50112)
            ],
            "server_sha256": "a" * 64,
            "etcd_sha256": "a" * 64,
        }
        self.record = self.path / "run.json"
        self.run = json.loads(self.record.read_text())
        del self.run["epoch"]
        args = runner.parse([str(self.path), "--max-dfs-bytes", str(1 << 40)])
        self.run.update(runner.preflight(args, self.run["manifest"], spec))
        self.run.update(
            status="completed",
            warmup_done_ns=WALL + 8200 * MS,
            server_snapshots=[3, 3, 3],
        )
        write_json_atomic(self.record, self.run)
        for i in range(2):
            path = self.path / f"client-{i}.jsonl"
            rows = _read(path)
            targets = iter([i, 0])
            for row in rows:
                if "start_ns" in row:
                    row["start_ns"] += WALL
                if row["kind"] == "rpc":
                    idx = next(targets) if row["phase"] == "measure" else i
                    node = self.servers[idx]
                    row.update(address=node["address"], epoch=node["epoch"])
            write_jsonl(path, rows)

        # Wall times align but each server booted at a different time.
        for i, server in enumerate(self.servers):
            rows = []
            for j, t in enumerate((8300, 9700, 11200)):
                tick = (i * 100000 + t) * MS
                row = sample(tick, j * (i + 1), i * j, GET)
                row.update(
                    epoch=server["epoch"],
                    wall_ns=WALL + t * MS,
                    queues=shared_queue(),
                )
                rows.append(row)
            write_jsonl(self.path / f"server-{i}.jsonl", rows)

    def test_target_totals_and_independent_server_windows(self):
        result = report(self.path)
        coverage = result["coverage"]
        self.assertEqual(result["environment"]["queue_model"], "shared")
        self.assertEqual(coverage["observed"]["write_lanes"], [8, 8, 8])
        self.assertEqual(coverage["observed"]["queue_model"], "shared")
        self.assertEqual(coverage["c_group"]["lane_profile"], "default_8")
        self.assertEqual(coverage["c_group"]["status"], "unverified")
        phase = result["phases"]["measure"]
        self.assertEqual(phase["rpc"]["samples"], 3)
        self.assertEqual(phase["methods"][GET]["keys"], 4)
        self.assertEqual(phase["rpc"]["latency_ns"], 60 * MS)
        self.assertEqual(phase["rpc"]["mean_ms"], 20)
        a, b, idle = [s["address"] for s in self.servers]
        targets = phase["targets"]
        self.assertEqual(targets[a]["methods"][GET]["samples"], 2)
        self.assertEqual(targets[a]["not_sent"], 1)
        self.assertEqual(targets[a]["keys"], 3)
        self.assertEqual(targets[b]["latency_ns"], 20 * MS)
        self.assertEqual(targets[idle]["samples"], 0)
        self.assertIsNone(targets[idle]["mean_ms"])
        server = result["server"]
        self.assertTrue(server["complete"])
        self.assertEqual(server["coverage_ns"], 2000 * MS)
        self.assertEqual(server["methods"][GET], {FULL: 6})
        for i, address in enumerate((a, b, idle)):
            node = server["nodes"][address]
            queue = node["write_queue"]
            self.assertEqual(queue["lane_count"], 8)
            self.assertEqual(queue["lane_utilization"]["mean"], 1 / 8)
            self.assertEqual(len(queue["samples"]), 1)
            self.assertEqual(queue["samples"][0]["wall_ns"], WALL + 9700 * MS)
            self.assertEqual(node["epoch"], self.servers[i]["epoch"])
            self.assertEqual(node["clock_drift_ns"], 0)
            start = node["intervals"][0]["start_ns"]
            total = node["methods"][GET]["total"]
            self.assertEqual(start, WALL + 9000 * MS)
            self.assertEqual(total["count"], 2 * (i + 1))
        # A queue rejection on any node excludes a normal latency grade.
        status = summarize([result])["methods"][GET]["status"]
        self.assertEqual(status, "unverified")

    def test_server_queue_model_and_width_must_agree(self):
        path = self.path / "server-1.jsonl"
        rows = _read(path)
        for queues, reason in (
            (shared_queue(2), "Lane count"),
            ({"write_lane_queue_depths": [0] * 8}, "mixed write queue"),
        ):
            write_jsonl(path, [dict(row, queues=queues) for row in rows])
            with self.subTest(reason=reason), self.assertRaisesRegex(
                ValueError, reason
            ):
                report(self.path)

        rows[1]["queues"] = {"read_queue_depth": 2}
        write_jsonl(path, rows)
        result = report(self.path)
        self.assertIsNone(result["environment"]["queue_model"])
        self.assertIsNone(result["coverage"]["observed"]["queue_model"])

    def test_rpc_requires_both_address_and_epoch(self):
        path = self.path / "client-0.jsonl"
        rows = _read(path)
        rpc_row = next(r for r in rows if r["kind"] == "rpc")
        for address in (self.servers[1]["address"], "192.0.2.50:50051"):
            rpc_row["address"] = address
            write_jsonl(path, rows)
            with self.assertRaises(ValueError):
                report(self.path)

    def historical_run(self, lanes=2, queue_size=1024):
        # Generate the saved fields, then omit the old deployment default.
        args = runner.parse([str(self.path), "--max-dfs-bytes", str(1 << 40)])
        args.start_queue_size = queue_size
        spec = dict(self.run["deployment"], write_lanes=lanes)
        run = runner.preflight(args, self.run["manifest"], spec)
        del run["deployment"]["write_lanes"]
        return {**self.run, **run, "status": "completed"}

    def test_old_implicit_lanes_replay_without_changing_inputs(self):
        for i in range(len(self.servers)):
            path = self.path / f"server-{i}.jsonl"
            rows = _read(path)
            for row in rows:
                row["queues"] = {"write_lane_queue_depths": [0, 0]}
            write_jsonl(path, rows)

        for size in (1024, 17):
            run = self.historical_run(queue_size=size)
            # Tight enough to fail if the current eight-Lane default leaks.
            run["max_dfs_bytes"] = run["peak_dfs_bytes"]
            original = deepcopy(run)
            _verify_run(run, run["manifest"])
            self.assertEqual(run, original)
            write_json_atomic(self.record, run)
            raw = self.record.read_bytes()
            result = report(self.path)
            self.assertEqual(self.record.read_bytes(), raw)
            self.assertEqual(result["environment"]["queue_model"], "per_lane")
            flags = result["environment"]["server_config"]
            self.assertEqual(flags["write_lanes"], 2)
            self.assertEqual(flags["write_lane_queue_size"], size)
            observed = result["coverage"]["observed"]
            self.assertEqual(observed["write_lanes"], [2, 2, 2])
            group = result["coverage"]["c_group"]
            self.assertEqual(group["lane_profile"], "control_2")

    def test_replay_recomputes_legacy_footprint_and_budget(self):
        run = self.historical_run()
        peak = run["peak_dfs_bytes"]
        for field in ("peak_dfs_bytes", "max_dfs_bytes"):
            write_json_atomic(self.record, dict(run, **{field: peak - 1}))
            with self.subTest(field=field), self.assertRaises(ValueError):
                report(self.path)

    def test_replay_rejects_conflict_and_unknown_defaults(self):
        conflict = self.historical_run()
        conflict["deployment"]["write_lanes"] = 8
        for run in (conflict, self.historical_run(lanes=4)):
            write_json_atomic(self.record, run)
            with self.assertRaisesRegex(ValueError, "server_config"):
                report(self.path)
        for value in (True, 2.0, "2", 0):
            run = self.historical_run()
            run["server_config"]["write_lanes"] = value
            write_json_atomic(self.record, run)
            with self.subTest(value=value), self.assertRaises(ValueError):
                report(self.path)

    def test_server_file_requires_matching_epoch_and_count(self):
        path = self.path / "server-1.jsonl"
        rows = _read(path)
        for changed in (rows[:-1], [dict(r, epoch="old") for r in rows]):
            write_jsonl(path, changed)
            with self.assertRaises(ValueError):
                report(self.path)

    def test_inconsistent_deployment_or_clock(self):
        for field, value in (
            ("clock", "monotonic"),
            ("servers", self.servers[::-1]),
            ("server_snapshots", [3, 3]),
        ):
            write_json_atomic(self.record, dict(self.run, **{field: value}))
            with self.subTest(field=field), self.assertRaises(ValueError):
                report(self.path)

    def test_no_coverage_and_clock_discontinuity(self):
        path = self.path / "server-2.jsonl"
        rows = _read(path)
        for field, offset in (
            ("time_ns", -2000 * MS),
            ("wall_ns", -2000 * MS),
            ("wall_ns", MAX_SKEW_NS + 1),
        ):
            changed = dict(rows[1], **{field: rows[1][field] + offset})
            write_jsonl(path, [rows[0], changed, rows[2]])
            with self.subTest(field=field), self.assertRaises(ValueError):
                report(self.path)
        for row in rows:
            row["wall_ns"] -= 5000 * MS
        write_jsonl(path, rows)
        with self.assertRaisesRegex(ValueError, "coverage"):
            report(self.path)

    def test_partial_coverage_and_visible_drift(self):
        path = self.path / "server-1.jsonl"
        rows = _read(path)
        rows[0]["wall_ns"] += 1000 * MS
        rows[0]["time_ns"] += 1000 * MS
        rows[-1]["wall_ns"] += MAX_SKEW_NS
        write_jsonl(path, rows)
        server = report(self.path)["server"]
        self.assertFalse(server["complete"])
        self.assertEqual(server["coverage_ns"], 1700 * MS)
        node = server["nodes"][self.servers[1]["address"]]
        self.assertEqual(node["clock_drift_ns"], MAX_SKEW_NS)


if __name__ == "__main__":
    unittest.main()
