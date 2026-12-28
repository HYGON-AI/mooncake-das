"""Synthetic fault timelines and paired engine samples. No services."""

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import fault_report
import test_comparison
import test_report
from test_report import GET, MS, REVOKE, START, rpc
from workload import write_json_atomic, write_jsonl


def call(ms, latency=1, method=GET, outcome="Success"):
    return dict(
        rpc(method, latency, outcome),
        phase="measure",
        start_ns=ms * MS,
    )


def engine(key, prefix, recomputed, ttft):
    return dict(
        request_id=key,
        input_sha256=key * 64,
        prefix_tokens=prefix,
        recomputed_tokens=recomputed,
        ttft_ms=ttft,
    )


class FaultTest(unittest.TestCase):
    fixture = test_report.ReportTest.fixture

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name)
        self.run = dict(
            status="completed",
            clients=1,
            client_exit_codes=[0],
            run_kind="normal",
            epoch="epoch",
            started_ns=123,
            manifest={"sha256": "a" * 64, "config": {"scenario": "read"}},
        )
        self.event = dict(
            clock="monotonic",
            started_ns=123,
            input_sha256="a" * 64,
            event="fault",
            node="127.0.0.1:1234",
            node_class="ordinary",
            event_ns=100 * MS,
            recovery_ns=200 * MS,
            recovered_ns=300 * MS,
        )
        self.client = self.path / "client-0.jsonl"
        self.before = self.path / "l3-baseline.jsonl"
        self.after = self.path / "l3-affected.jsonl"
        write_jsonl(self.client, [call(301)])

    def analyze(self, **fields):
        write_json_atomic(self.path / "fault.json", dict(self.event, **fields))
        return fault_report.analyze(self.path, self.run, 0, 400 * MS)

    def test_start_time_half_open_and_recovery_only_grades(self):
        rows = [
            call(90, 20),
            call(100, 50, outcome="Timeout"),
            call(110, 0, outcome="Throttled"),
            call(200, 30),
            call(300, 21),
            call(320, method=REVOKE),
            dict(call(10), phase="warmup"),
        ]
        write_jsonl(self.client, rows)
        result = self.analyze(node_class="hottest", event="failover")
        self.assertFalse(result["whole_run_eligible"])
        self.assertEqual(result["node_class"], "hottest")
        self.assertEqual(result["recovery_ms"], 200)
        parts = result["segments"]
        self.assertEqual(parts["normal"]["crossing_rpcs"], 1)
        self.assertTrue(parts["normal"]["methods"][GET]["passed"])
        fault = parts["failover"]["methods"][GET]
        self.assertEqual(fault["samples"], 1)
        self.assertEqual(fault["timeout_rate"], 1)
        self.assertEqual(fault["throttled"], 1)
        self.assertIsNone(fault["limit_ms"])
        self.assertIsNone(parts["recovering"]["methods"][GET]["passed"])
        self.assertIs(parts["recovered"]["methods"][GET]["passed"], False)
        self.assertIsNone(parts["recovered"]["methods"][REVOKE]["passed"])

    def test_only_dedicated_revoke_is_eligible(self):
        self.run["run_kind"] = "revoke"
        self.run["manifest"]["config"]["scenario"] = "revoke"
        write_jsonl(self.client, [call(300, 100, REVOKE), call(301, 1, START)])
        methods = self.analyze()["segments"]["recovered"]["methods"]
        self.assertIs(methods[REVOKE]["passed"], True)
        self.assertIsNone(methods[START]["passed"])

    def test_engine_pairs_by_id_and_reports_actual_token_change(self):
        before = [engine("a", 384, 10, 4), engine("b", 128, 5, 6)]
        after = [engine("b", 128, 3, 5), engine("a", 128, 30, 9)]
        write_jsonl(self.before, before)
        write_jsonl(self.after, [dict(r, start_ns=100 * MS) for r in after])
        parts = self.analyze()["segments"]
        fault = parts["fault"]["l3"]
        self.assertEqual(fault["status"], "observed")
        self.assertEqual(fault["pairs"], 2)
        self.assertEqual(fault["prefix_truncation_rate"], 0.5)
        self.assertEqual(fault["recomputed_tokens_delta"], 18)
        self.assertEqual(fault["ttft_p99_increase_pct"], 50)
        self.assertEqual(parts["normal"]["l3"]["status"], "unverified")

    def test_missing_data_or_zero_baseline_never_implies_no_loss(self):
        parts = self.analyze(recovered_ns=None)
        self.assertIsNone(parts["segments"]["recovered"])
        self.assertIsNone(parts["recovery_ms"])
        before = engine("a", 128, None, 0)
        write_jsonl(self.before, [before])
        partial = self.analyze()["segments"]["fault"]["l3"]
        self.assertIsNone(partial["prefix_truncation_rate"])
        write_jsonl(self.after, [dict(before, start_ns=101 * MS, ttft_ms=5)])
        partial = self.analyze()["segments"]["fault"]["l3"]
        self.assertEqual(partial["status"], "unverified")
        self.assertIsNone(partial["ttft_p99_increase_pct"])
        self.assertIsNone(partial["recomputed_tokens_delta"])

    def test_duplicate_or_different_engine_inputs_are_rejected(self):
        row = engine("b", 12, 4, 10)
        write_jsonl(self.before, [row])
        for rows in ([row, row], [dict(row, input_sha256="c" * 64)]):
            write_jsonl(self.after, [dict(r, start_ns=110 * MS) for r in rows])
            with self.assertRaises(ValueError):
                self.analyze()

    def test_identity_clock_and_bounds_are_checked(self):
        self.assertIsNone(fault_report.analyze(self.path, self.run, 0, 1))
        for fields in (
            dict(clock="unix"),
            dict(event_ns=400 * MS),
            dict(recovery_ns=50 * MS),
            dict(recovered_ns=150 * MS),
            dict(recovered_ns=True),
            dict(node_class="unknown"),
            dict(input_sha256="b" * 64),
            dict(started_ns=456),
        ):
            with self.subTest(**fields), self.assertRaises(ValueError):
                self.analyze(**fields)
        write_jsonl(self.client, [call(400)])
        with self.assertRaises(ValueError):
            self.analyze()

    def test_partial_failed_run_is_still_inspectable(self):
        self.run.update(status="failed", client_exit_codes=[1])
        write_json_atomic(self.path / "run.json", self.run)
        write_json_atomic(self.path / "fault.json", self.event)
        with self.client.open("a") as stream:
            stream.write('{"kind":')
        output = subprocess.check_output(
            [
                sys.executable,
                "-B",
                fault_report.__file__,
                str(self.path),
                "--start-ns",
                "0",
                "--end-ns",
                str(400 * MS),
            ]
        )
        result = json.loads(output)
        self.assertEqual(result["status"], "unverified")
        self.assertEqual(result["truncated_lines"], 1)
        stats = result["segments"]["recovered"]["methods"][GET]
        self.assertEqual(stats["samples"], 1)
        self.assertIsNone(stats["passed"])

    def test_completed_requires_declared_epoch_failed_retains_both(self):
        self.run["servers"] = [{"address": self.event["node"], "epoch": "old"}]
        rows = [dict(call(301), epoch=v) for v in ("old", "new")]
        write_jsonl(self.client, rows)
        with self.assertRaises(ValueError):
            self.analyze()
        self.run["status"] = "failed"
        part = self.analyze()["segments"]["recovered"]
        self.assertIsNone(part["methods"][GET]["passed"])
        self.assertEqual([r["epoch"] for r in part["epochs"]], ["old", "new"])
        self.assertEqual(part["epochs"][1]["declared_epoch"], "old")
        write_jsonl(self.client, [dict(rows[0], epoch="")])
        with self.assertRaises(ValueError):
            self.analyze()

    def test_missing_or_unanswered_calls_never_pass(self):
        write_jsonl(self.client, [])
        self.assertEqual(self.analyze()["status"], "unverified")
        batch = dict(phase="measure", kind="batch", op="get", ok=4, miss=0)
        for rows in ([batch, call(301)], [call(301, outcome="Timeout")]):
            write_jsonl(self.client, rows)
            part = self.analyze()["segments"]["recovered"]
            self.assertIsNone(part["methods"][GET]["passed"])

    def test_full_report_cli_excludes_fault_run(self):
        artifact = test_comparison.ComparisonTest.artifact
        path = artifact(self, "read", [rpc(GET, 1)])
        run = json.loads((path / "run.json").read_text())
        run["started_ns"] = 123
        write_json_atomic(path / "run.json", run)
        event = dict(
            self.event,
            input_sha256=run["manifest"]["sha256"],
            event_ns=9001 * MS,
            recovery_ns=9200 * MS,
            recovered_ns=9900 * MS,
        )
        write_json_atomic(path / "fault.json", event)
        output = path / "summary.json"
        script = Path(__file__).with_name("benchmark_report.py")
        command = [sys.executable, "-B", str(script), str(path)]
        subprocess.check_output(command + ["--json", str(output)])
        result = json.loads(output.read_text())
        self.assertEqual(result["run_kind"], "fault")
        overall = result["phases"]["measure"]["methods"][GET]
        self.assertIsNone(overall["passed"])
        parts = result["fault"]["segments"]
        self.assertEqual(parts["fault"]["methods"][GET]["samples"], 2)


if __name__ == "__main__":
    unittest.main()
