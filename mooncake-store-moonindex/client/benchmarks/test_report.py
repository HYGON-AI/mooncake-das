"""Verify client reports from synthetic replay artifacts, without RPCs."""

from dataclasses import replace
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from benchmark_report import compare, report
import run_benchmark
import workload

GET, EXIST = "BatchGetReplicaList", "BatchExistKey"
START, END, REVOKE = "BatchPutStart", "BatchPutEndV2", "BatchPutRevokeV2"
MS = 1_000_000
BASE = workload.Config(scenario="read", batch_size=2, batches=2, exist_pct=0)


def rpc(method, ms, outcome="Success", **fields):
    row = dict(
        kind="rpc",
        method=method,
        outcome=outcome,
        address="127.0.0.1:1234",
        epoch="epoch",
        latency_ns=ms * MS,
        key_count=2,
        status=0,
        succeeded=2 if outcome == "Success" else 0,
        misses=0,
        failed=0,
    )
    return dict(row, **fields)


def batch(request, start):
    op = request["op"]
    ok = sum(request["hits"])
    return dict(
        kind="batch",
        id=request["id"],
        op=op,
        start_ns=start + request["at_us"] * 1000 + MS,
        lag_ns=MS,
        latency_ns=250 * MS,
        ok=ok,
        miss=len(request["keys"]) - ok,
        failed=0,
        error=0,
        bytes=ok * BASE.value_bytes if op in ("put", "get") else 0,
        accepted=ok if op == "put" else 0,
        accepted_ns=2 * MS if op == "put" else 0,
    )


def samples(client, requests, measured):
    # Both clients start together. The slower one finishes after two seconds.
    for i, phase in enumerate(("prepare", "warmup", "measure"), 1):
        start = i * 3000 * MS
        elapsed = (client + 1) * 1000 * MS
        timing = dict(start_ns=start, elapsed_ns=elapsed)
        yield dict(kind="phase", phase=phase, **timing)
        ios = {False: 0, True: 0}
        for req in requests:
            if req["client"] == client and req["phase"] == phase:
                row = batch(req, start)
                ios[row["op"] == "put"] += row["bytes"]
                yield dict(row, phase=phase)
        if phase == "prepare":
            events = [rpc(START, 1), rpc(END, 2)]
        elif phase == "warmup":
            events = [rpc(GET, 90)] if ios[False] else []
        else:
            events = measured
        for event in events:
            yield dict(event, phase=phase, start_ns=start + 2 * MS)
        for write, size in ios.items():
            yield dict(
                kind="io",
                phase=phase,
                write=write,
                calls=int(bool(size)),
                bytes=size,
                latency_us=100 if size else 0,
                failed=0,
            )


def first_batch(directory):
    path = directory / "client-0.jsonl"
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    index = next(
        i
        for i, row in enumerate(rows)
        if row["phase"] == "measure" and row["kind"] == "batch"
    )
    return path, rows, index


class ReportTest(unittest.TestCase):
    def setUp(self):
        server = patch("benchmark_report.server_summary", return_value={})
        self.addCleanup(server.stop)
        server.start()

    def fixture(self, first=(), second=None, **options):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        path = Path(temp.name)
        workload.save(path, replace(BASE, **options))
        run = run_benchmark.run([str(path)])
        run.update(
            status="completed",
            epoch="epoch",
            client_exit_codes=[0, 0],
            client_env=run_benchmark.CLIENT_ENV,
            client_version="v1",
            server_version="v1",
            binaries={
                name: {"path": "/test/" + name, "sha256": "a" * 64}
                for name in ("etcd", "client", "server")
            },
        )
        workload.write_json_atomic(path / "run.json", run)
        _, requests = workload.load(path)
        clients = (first, first if second is None else second)
        for i, events in enumerate(clients):
            rows = samples(i, requests, events)
            workload.write_jsonl(path / f"client-{i}.jsonl", rows)
        return path

    def test_merge_before_percentiles_and_exclude_warmup(self):
        # Per-client P99 values are 20 and 200, but pooled ranks are 99/100.
        first = [rpc(GET, 1)] * 49 + [rpc(GET, 20)]
        second = [rpc(GET, 1)] * 49 + [rpc(GET, 200)]
        config = dict(batches=100, workers=50, interval_us=0)
        path = self.fixture(first, second, **config)
        phases = report(path)["phases"]
        warmup = phases["warmup"]["methods"][GET]
        self.assertEqual(warmup["mean_ms"], 90)
        self.assertIsNone(warmup["passed"])
        self.assertEqual(phases["prepare"]["methods"][END]["samples"], 2)
        phase = phases["measure"]
        self.assertEqual(phase["elapsed_ns"], 2000 * MS)
        get = phase["methods"][GET]
        self.assertEqual(get["samples"], 100)
        self.assertEqual(get["rpc_per_s"], 50)
        self.assertAlmostEqual(get["mean_ms"], 3.18)
        self.assertEqual(get["p99_ms"], 20)
        self.assertEqual(get["p999_ms"], 200)
        self.assertIs(get["passed"], True)
        self.assertEqual(phase["batches"]["samples"], 100)
        self.assertEqual(phase["keys"]["samples"], 200)
        self.assertEqual(phase["readback"]["keys_per_s"], 100)
        self.assertEqual(phase["io"]["read"]["calls"], 2)

    def test_attempts_include_timeouts_and_business_errors(self):
        first = [
            rpc(GET, 1),
            rpc(GET, 40, "Timeout"),
            rpc(GET, 0, "Throttled"),
        ]
        second = [
            rpc(GET, 3),
            rpc(GET, 60, "BatchError", status=-1600, failed=2),
            rpc(GET, 0, "NotSent"),
        ]
        result = report(self.fixture(first, second))
        get = result["phases"]["measure"]["methods"][GET]
        self.assertEqual(get["samples"], 4)
        self.assertEqual(get["mean_ms"], 26)
        self.assertEqual(get["timeout_rate"], 0.25)
        self.assertEqual(get["failures"], 2)
        self.assertEqual(get["business_errors"], 1)
        self.assertEqual(get["throttled"], 1)
        self.assertEqual(get["not_sent"], 1)
        self.assertIs(get["passed"], False)

    def test_expected_miss_is_correct_and_limit_is_inclusive(self):
        events = [rpc(GET, 20, "Miss", misses=2)]
        path = self.fixture(events, miss_pct=100)
        phase = report(path)["phases"]["measure"]
        self.assertEqual(phase["batches"]["correct"], 2)
        self.assertEqual(phase["keys"]["miss"], 4)
        self.assertEqual(phase["keys"]["failed"], 0)
        self.assertIs(phase["methods"][GET]["passed"], True)

    def test_missing_or_incomplete_coverage_is_unverified(self):
        # Extra samples on client zero cannot fill the other client's gap.
        for events in ([], [rpc(GET, 1)], [rpc(GET, 1)] * 2):
            with self.subTest(count=len(events)):
                result = report(self.fixture(events, []))
                get = result["phases"]["measure"]["methods"][GET]
                self.assertIsNone(get["passed"])
                if not events:
                    self.assertIsNone(get["mean_ms"])
                    self.assertIsNone(get["timeout_rate"])

    def test_partial_publication_keeps_distinct_denominators(self):
        failed = rpc(END, 2, "ItemError", status=-1010, succeeded=1, failed=1)
        first = [rpc(START, 1), failed]
        second = [rpc(START, 1), rpc(END, 2)]
        run = self.fixture(first, second, scenario="write", warmup_batches=0)
        path, rows, idx = first_batch(run)
        rows[idx].update(ok=1, failed=1, error=-1010, bytes=BASE.value_bytes)
        workload.write_jsonl(path, rows)
        phase = report(run)["phases"]["measure"]
        self.assertEqual(phase["batches"]["accuracy"], 0.5)
        self.assertEqual(phase["keys"]["accuracy"], 0.75)
        self.assertEqual(phase["accepted"]["keys"], 4)
        self.assertEqual(phase["published"]["keys"], 3)
        self.assertEqual(phase["accepted"]["mean_ms"], 2)
        self.assertEqual(phase["published"]["mean_ms"], 250)
        self.assertEqual(phase["methods"][END]["business_errors"], 1)

    def test_revoke_is_not_an_end(self):
        events = [rpc(START, 3), rpc(REVOKE, 101)]
        path = self.fixture(events, scenario="revoke", warmup_batches=0)
        methods = report(path)["phases"]["measure"]["methods"]
        self.assertEqual(methods[REVOKE]["limit_ms"], 100)
        self.assertIs(methods[REVOKE]["passed"], False)
        self.assertIsNone(methods[START]["passed"])
        self.assertEqual(methods[END]["samples"], 0)
        self.assertIsNone(methods[END]["passed"])

    def test_rejects_missing_duplicate_or_corrupt_batches(self):
        directory = self.fixture()
        path, rows, idx = first_batch(directory)
        row = rows[idx]
        for changes in ([], [row, row], [dict(row, id=1)], [dict(row, ok=1)]):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                altered = rows[:idx] + changes + rows[idx + 1 :]
                workload.write_jsonl(path, altered)
                report(directory)

    def test_compare_discloses_changed_conditions(self):
        before = report(self.fixture([rpc(GET, 10)]))
        path = self.fixture([rpc(GET, 7)])
        run = json.loads((path / "run.json").read_text())
        run.update(timeout_ms=1000, client_version="v2")
        workload.write_json_atomic(path / "run.json", run)
        after = report(path)
        diff = compare(before, after)
        self.assertEqual(diff["kind"], "same_input")
        self.assertIn("timeout_ms", diff["environment_changes"])
        self.assertIn("client_version", diff["version_changes"])
        self.assertEqual(diff["deltas"][GET]["p99_ms"], -3)
        other = report(self.fixture(seed=99))
        with self.assertRaises(ValueError):
            compare(before, other)

    def test_read_vs_start_pressure_only_compares_query_tails(self):
        config = dict(batches=4, warmup_batches=0, exist_pct=50)
        pure = [rpc(EXIST, 3), rpc(GET, 8)]
        writer = [rpc(START, 1), rpc(END, 1)] * 2
        reader = [rpc(EXIST, 4), rpc(GET, 10)]
        before = report(self.fixture(pure, pure[::-1], **config))
        path = self.fixture(writer, reader, scenario="start_full", **config)
        after = report(path)
        self.assertIsNone(after["phases"]["measure"]["methods"][GET]["passed"])
        diff = compare(before, after)
        self.assertEqual(diff["kind"], "read_vs_start_full")
        self.assertIn("scenario", diff["config_changes"])
        expected = {GET: {"p99_ms": 2}, EXIST: {"p99_ms": 1}}
        self.assertEqual(diff["deltas"], expected)


if __name__ == "__main__":
    unittest.main()
