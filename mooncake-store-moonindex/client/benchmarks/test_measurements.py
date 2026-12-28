"""Synthetic Store traces, server snapshots and per-batch samples."""

import json
from pathlib import Path
import tempfile
import unittest

import measurements as m
from server_report import server_resources
from test_report import GET, START, rpc


class Measurements(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name)

    def test_batch_zero_and_partial_links(self):
        batches = [dict(id=0, op="get", query_ns=8, dfs_read_ns=11)]
        rows = [
            rpc(GET, 1, batch_id=0),
            rpc(GET, 2, batch_id=0, address="other"),
            rpc(GET, 0, "NotSent", batch_id=0, address="third"),
            rpc(START, 1),
        ]
        stats = m.stages(batches, rows)
        self.assertEqual(stats["fanout"]["mean"], 2)
        self.assertEqual(stats["busiest_keys"]["p99"], 2)
        self.assertEqual(stats["unlinked_requests"], 1)
        self.assertEqual(stats["stage_ns"]["dfs_read_ns"]["mean"], 11)
        with self.assertRaises(ValueError):
            m.validate_link(rows[-1], batches[0])

    def test_trace_filters_enqueue_instead_of_delivery(self):
        run = dict(client_env={"MC_STORE_DFS_READ_TRACE": "1"})
        phases = [dict(start_ns=200, elapsed_ns=100, clock_offset_ns=50)]
        fields = ", ".join(f"{key}=10" for key in m.STAGES)
        log = self.path / "client-0.log"
        with log.open("w") as stream:
            print("DFS write timing: phase=before_completion", file=stream)
            for t in (149, 150, 249, 250):
                line = f"DFS write timing: enqueued_ns={t}, {fields}"
                print(line, file=stream)
        report = m.write_trace(self.path, run, phases)
        self.assertEqual(report["chunks"], 2)
        self.assertEqual(report["stage_us"]["queue_wait_us"]["mean"], 10)
        run["client_env"] = {}
        self.assertIsNone(m.write_trace(self.path, run, phases))

    def test_cpu_uses_monotonic_and_missing_cleanup_is_not_zero(self):
        before = dict(cpu_us=10, lookup_batches=1, lookup_ns=100)
        after = dict(cpu_us=60, lookup_batches=3, lookup_ns=350)
        rows = [
            dict(resources=before, time_ns=1, wall_ns=10),
            dict(resources=after, time_ns=100001, wall_ns=200010),
        ]
        stats = server_resources(rows, "wall_ns")
        self.assertEqual(stats["cpu_pct"], 50)
        self.assertEqual(stats["lookup"]["mean_ns"], 125)
        self.assertIsNone(stats["cleanup"]["mean_ns"])
        after["cpu_us"] = 1
        with self.assertRaises(ValueError):
            server_resources(rows, "wall_ns")

    def test_physical_counters_cannot_be_substituted(self):
        run = dict(started_ns=1, manifest=dict(sha256="test"))
        end = 2_000_000_001
        self.assertFalse(m.file_io(self.path, run, 1, end))
        read = dict(ops=4, bytes=8192, errors=1)
        write = dict(ops=0, bytes=0, errors=0)
        data = dict(unit="syscalls", source="trace", read=read, write=write)
        raw = dict(
            started_ns=1,
            input_sha256="test",
            start_ns=1,
            end_ns=end,
            measurements=[data],
        )
        file = self.path / "io-evidence.json"
        file.write_text(json.dumps(raw))
        result = m.file_io(self.path, run, 1, end)
        self.assertNotIn("device_ops", result)
        self.assertEqual(result["syscalls"]["read"]["ops_per_s"], 2)
        self.assertEqual(result["syscalls"]["read"]["error_rate"], 0.25)
        with self.assertRaises(ValueError):
            m.file_io(self.path, run, 2, end)
        data["unit"] = "adapter"
        file.write_text(json.dumps(raw))
        with self.assertRaises(ValueError):
            m.file_io(self.path, run, 1, end)


if __name__ == "__main__":
    unittest.main()
