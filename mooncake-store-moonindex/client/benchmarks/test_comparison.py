"""M13 comparisons from synthetic M08 runs. No services are started."""

from collections import Counter
from contextlib import redirect_stderr, redirect_stdout
from copy import deepcopy
from io import StringIO
import json
import unittest

from benchmark_report import compare, main, report
from comparison import summarize
from server_report import FULL
import test_report
from test_report import END, EXIST, GET, MS, REVOKE, START, rpc
from test_server_report import sample, shared_queue
from workload import write_json_atomic, write_jsonl


class ComparisonTest(unittest.TestCase):
    fixture = test_report.ReportTest.fixture

    def artifact(self, scenario, first, second=None, workers=1):
        # With seed 1 these two batches are Exist/Get in a read run,
        # Get/Put in a mixed run and Put/Exist under Start pressure.
        path = self.fixture(
            first,
            second,
            scenario=scenario,
            exist_pct=50,
            warmup_batches=0,
            workers=workers,
        )
        run = json.loads((path / "run.json").read_text())
        run.update(
            host="node1",
            machine="x86_64",
            kernel="Linux",
            cpu_count=8,
            python="3.10",
            topology={"servers": 1, "etcd": 1, "clients": 2},
            network="loopback-tcp",
            dfs_identity="test-volume",
            build_options="Release",
            dfs_write_threads=1,
            client_settings={"mode": "DFS_ONLY", "allocator": "host"},
            server_snapshots=2,
        )
        write_json_atomic(path / "run.json", run)
        snapshots = [sample(9000 * MS, 0), sample(11000 * MS, 0)]
        calls = first + (first if second is None else second)
        for method, n in Counter(r["method"] for r in calls).items():
            stats = sample(0, n)["methods"][method]
            stats["accepted_total"] = n
            snapshots[-1]["methods"][method] = stats
        for row in snapshots:
            row["epoch"] = run["epoch"]
            row["queues"] = {"write_lane_queue_depths": [0]}
        write_jsonl(path / "server.jsonl", snapshots)
        return path

    def read(self, ms=20):
        return self.artifact("read", [rpc(EXIST, 20)], [rpc(GET, ms)])

    def normal_paths(self, revoke_workers=1, read_ms=20):
        write = self.artifact("write", [rpc(START, 100), rpc(END, 100)])
        # The Start in a dedicated revoke run must not score as a normal put.
        events = [rpc(START, 120), rpc(REVOKE, 100)]
        revoke = self.artifact("revoke", events, workers=revoke_workers)
        return [self.read(read_ms), write, revoke]

    def test_version_delta_and_improvement_use_the_baseline(self):
        before, after = report(self.read()), report(self.read(15))
        after["versions"].update(client_version="v2", client_sha256="b" * 64)
        diff = compare(before, after)
        self.assertEqual(diff["status"], "comparable")
        versions = diff["version_changes"]
        self.assertEqual(versions["client_version"], ["v1", "v2"])
        get = diff["methods"][GET]
        self.assertEqual(get["before"]["samples"], 1)
        self.assertEqual(get["after"]["mean_ms"], 15)
        self.assertEqual(get["delta"]["mean_ms"], -5)
        self.assertEqual(get["mean_improvement_pct"], 25)
        zero = compare(report(self.read(0)), after)
        self.assertIsNone(zero["methods"][GET]["mean_improvement_pct"])

    def test_changed_conditions_suppress_improvement(self):
        before = report(self.read())
        for field, key, value in (
            ("environment", "host", "node2"),
            ("environment", "timeout_ms", 1000),
            ("environment", "gc_enabled", True),
            ("environment", "profile", "three-servers"),
            ("environment", "dfs_identity", "other-volume"),
            ("environment", "network", "rdma"),
            ("versions", "etcd_sha256", "e" * 64),
        ):
            with self.subTest(key=key):
                after = deepcopy(before)
                after[field][key] = value
                diff = compare(before, after)
                self.assertEqual(diff["status"], "reference_only")
                self.assertTrue(diff["reasons"])
                self.assertIsNone(diff["methods"][GET]["mean_improvement_pct"])

    def read_with_queue(self, queues):
        path = self.read(15)
        file = path / "server.jsonl"
        rows = [json.loads(line) for line in file.read_text().splitlines()]
        write_jsonl(file, [dict(row, queues=queues) for row in rows])
        return report(path)

    def test_queue_model_is_distinct_from_width_and_capacity(self):
        before = report(self.read())
        after = self.read_with_queue(shared_queue(1))
        diff = compare(before, after)
        models = ["per_lane", "shared"]
        self.assertEqual(diff["environment_changes"], {"queue_model": models})
        self.assertEqual(diff["status"], "reference_only")
        self.assertEqual(diff["deltas"][GET]["mean_ms"], -5)
        self.assertIsNone(diff["methods"][GET]["mean_improvement_pct"])
        self.assertEqual(compare(after, after)["status"], "comparable")
        for key in ("write_lanes", "write_lane_queue_size"):
            changed = deepcopy(before)
            changed["environment"]["server_config"][key] += 1
            result = compare(before, changed)
            self.assertEqual(result["status"], "reference_only")
            self.assertIsNone(result["methods"][GET]["mean_improvement_pct"])
            del changed["environment"]["server_config"][key]
            status = compare(changed, changed)["status"]
            self.assertEqual(status, "insufficient")

        suite = [report(p) for p in self.normal_paths()]
        suite[0] = after
        summary = summarize(suite)
        self.assertEqual(summary["status"], "unverified")
        reason = "different candidate environment.queue_model"
        self.assertIn(reason, summary["reasons"])

    def test_missing_queue_evidence_never_counts_as_same_environment(self):
        with self.assertRaisesRegex(ValueError, "Lane count"):
            self.read_with_queue(shared_queue(2))
        before = self.read_with_queue({"read_queue_depth": 0})
        self.assertIsNone(before["environment"]["queue_model"])
        for after in (before, report(self.read())):
            diff = compare(before, after)
            self.assertEqual(diff["status"], "insufficient")
            self.assertIsNone(diff["methods"][GET]["mean_improvement_pct"])
        status = summarize([before])["methods"][GET]["status"]
        self.assertEqual(status, "unverified")
        after = deepcopy(before)
        after["environment"]["gc_enabled"] = True
        after["capacity"]["gc"] = dict(status="observed", rounds=[{}])
        effect = compare(before, after)["gc_effect"]
        self.assertEqual(effect["status"], "unverified")
        self.assertIsNone(effect["on_minus_off"])

    def test_partial_server_interval_disables_improvement(self):
        baseline = report(self.read())
        current = report(self.read(12))
        current["server"]["complete"] = False
        comparison = compare(baseline, current)
        self.assertEqual(comparison["status"], "insufficient")
        self.assertIsNone(comparison["methods"][GET]["mean_improvement_pct"])

    def test_missing_and_failed_samples_are_insufficient(self):
        before = report(self.read())
        for events in ([], [rpc(GET, 1, "Timeout")]):
            with self.subTest(events=events):
                path = self.artifact("read", [rpc(EXIST, 1)], events)
                after = report(path)
                method = compare(before, after)["methods"][GET]
                self.assertEqual(method["status"], "insufficient")
                self.assertIsNone(method["mean_improvement_pct"])
                verdict = summarize([after])["methods"][GET]
                self.assertEqual(verdict["status"], "unverified")

    def test_incorrect_keys_cannot_earn_an_improvement(self):
        before, after = report(self.read()), report(self.read(1))
        measured = after["phases"]["measure"]
        measured["keys"].update(ok=3, failed=1, accuracy=0.75)
        measured["batches"].update(correct=1, failed=1, accuracy=0.5)
        diff = compare(before, after)
        self.assertEqual(diff["status"], "insufficient")
        self.assertIsNone(diff["methods"][GET]["mean_improvement_pct"])

    def test_missing_get_does_not_hide_slow_exist(self):
        run = report(self.artifact("read", [rpc(EXIST, 21)], []))
        summary = summarize([run])
        self.assertEqual(summary["methods"][GET]["status"], "unverified")
        self.assertEqual(summary["methods"][EXIST]["status"], "exceeded")
        self.assertEqual(summary["status"], "exceeded")

    def test_five_independent_inclusive_limits(self):
        summary = summarize([report(p) for p in self.normal_paths()])
        self.assertEqual(summary["status"], "passed")
        limits = {GET: 20, EXIST: 20, START: 100, END: 100, REVOKE: 100}
        self.assertEqual(set(summary["methods"]), set(limits))
        for method, limit in limits.items():
            with self.subTest(method=method):
                row = summary["methods"][method]
                self.assertEqual(row["limit_ms"], limit)
                self.assertEqual(row["status"], "passed")

    def test_accidental_revoke_does_not_replace_a_dedicated_run(self):
        events = [rpc(START, 10), rpc(END, 10), rpc(REVOKE, 1)]
        write = report(self.artifact("write", events))
        summary = summarize([report(self.read()), write])
        self.assertEqual(summary["status"], "unverified")
        self.assertEqual(summary["methods"][REVOKE]["status"], "unverified")

    def test_slow_mixed_run_is_not_averaged_with_fast_pure_reads(self):
        write = [rpc(START, 1), rpc(END, 2)]
        mixed = report(self.artifact("mixed", [rpc(GET, 21)], write))
        summary = summarize([report(self.read(1)), mixed])
        self.assertEqual(summary["methods"][GET]["status"], "exceeded")
        self.assertEqual(summary["methods"][REVOKE]["status"], "unverified")
        self.assertEqual(summary["status"], "exceeded")

    def test_queue_pressure_and_fault_periods_are_not_normal(self):
        writer = [rpc(START, 110), rpc(END, 120)]
        path = self.artifact("start_full", writer, [rpc(EXIST, 50)])
        pressure = report(path)
        fault = report(self.read(50))
        fault["run_kind"] = "fault"
        full = report(self.read(50))
        full["server"]["methods"][GET][FULL] = 1
        diff = compare(report(self.read()), full)
        self.assertEqual(diff["status"], "reference_only")
        self.assertIsNone(diff["methods"][GET]["mean_improvement_pct"])
        for run in (pressure, fault, full):
            with self.subTest(kind=run["run_kind"]):
                summary = summarize([run])
                self.assertEqual(summary["status"], "unverified")
                for method in summary["methods"].values():
                    self.assertEqual(method["status"], "unverified")

    def test_summary_cli_pairs_runs_but_checks_the_whole_suite(self):
        for change in (None, "server_version", "host", "workers"):
            with self.subTest(change=change):
                # Each A/B pair replays identical input. Concurrency may
                # still differ between the revoke and read/write scenarios.
                workers = 2 if change == "workers" else 1
                before = self.normal_paths(workers)
                after = self.normal_paths(workers, read_ms=15)
                if change in ("server_version", "host"):
                    path = after[-1] / "run.json"
                    run = json.loads(path.read_text())
                    run[change] = "changed"
                    write_json_atomic(path, run)
                argv = ["--summary", *map(str, after)]
                for baseline in before:
                    argv.extend(["--baseline", str(baseline)])
                output = after[0] / "summary.json"
                with redirect_stdout(StringIO()):
                    main([*argv, "--json", str(output)])
                summary = json.loads(output.read_text())
                expected = "unverified" if change else "passed"
                self.assertEqual(summary["status"], expected)
                if change:
                    self.assertIn(change, " ".join(summary["reasons"]))
                pairs = summary["comparisons"]
                self.assertEqual(len(pairs), 3)
                self.assertEqual(pairs[0]["deltas"][GET]["mean_ms"], -5)
                for pair, baseline in zip(pairs, before):
                    raw = (baseline / "manifest.json").read_text()
                    digest = json.loads(raw)["sha256"]
                    self.assertEqual(pair["baseline_sha256"], digest)

    def test_summary_rejects_an_unpaired_candidate(self):
        paths = self.normal_paths()
        output = paths[0] / "summary.json"
        argv = ["--summary", *map(str, paths), "--baseline", str(paths[0])]
        with redirect_stderr(StringIO()), self.assertRaises(SystemExit) as exc:
            main([*argv, "--json", str(output)])
        self.assertEqual(exc.exception.code, 2)
        self.assertFalse(output.exists())

    def test_gc_comparison_needs_rounds_and_only_one_change(self):
        baseline = report(self.read())
        enabled = report(self.read(16))
        enabled["environment"]["gc_enabled"] = True
        self.assertEqual(
            compare(baseline, enabled)["gc_effect"]["status"], "unverified"
        )
        enabled["capacity"]["gc"] = dict(status="observed", rounds=[{}])
        diff = compare(baseline, enabled)
        self.assertEqual(diff["status"], "reference_only")
        self.assertIsNone(diff["methods"][GET]["mean_improvement_pct"])
        self.assertEqual(diff["gc_effect"]["status"], "observed")
        self.assertEqual(diff["gc_effect"]["on_minus_off"][GET]["mean_ms"], -4)
        enabled["versions"]["server_version"] = "v2"
        changed = compare(baseline, enabled)
        self.assertIsNone(changed["gc_effect"]["on_minus_off"])

    def test_fault_timeline_suppresses_whole_run_score(self):
        path = self.read()
        run = json.loads((path / "run.json").read_text())
        run["started_ns"] = 1
        write_json_atomic(path / "run.json", run)
        event = dict(
            started_ns=1,
            input_sha256=run["manifest"]["sha256"],
            event="fault",
            node="127.0.0.1:1234",
            node_class="ordinary",
            clock="monotonic",
            event_ns=9100 * MS,
            recovery_ns=9500 * MS,
            recovered_ns=9900 * MS,
        )
        write_json_atomic(path / "fault.json", event)
        result = report(path)
        self.assertEqual(result["run_kind"], "fault")
        methods = result["phases"]["measure"]["methods"]
        self.assertIsNone(methods[GET]["passed"])
        self.assertEqual(result["fault"]["recovery_ms"], 800)
        self.assertEqual(summarize([result])["status"], "unverified")

    def test_single_run_cli_keeps_the_m08_comparison(self):
        baseline = self.read()
        current = self.read(17)
        output = current / "comparison.json"
        argv = [str(current), "--baseline", str(baseline)]
        with redirect_stdout(StringIO()) as stdout:
            main([*argv, "--json", str(output)])
        self.assertIn("queue_model per_lane write_lanes 1", stdout.getvalue())
        self.assertIn("lane_profile None", stdout.getvalue())
        result = json.loads(output.read_text())
        diff = result["comparison"]
        self.assertEqual(diff["kind"], "same_input")
        self.assertEqual(diff["deltas"][GET]["p99_ms"], -3)
        self.assertEqual(diff["status"], "comparable")


if __name__ == "__main__":
    unittest.main()
