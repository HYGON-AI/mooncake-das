"""Synthetic server snapshots and attributed GC rounds. No services."""

from pathlib import Path
import tempfile
import unittest

from capacity import analyze
from workload import write_jsonl


def snapshot(stamp, **changes):
    resources = dict(
        index_entries=10,
        directory_bytes=1024,
        slab_size=4096,
        active_slabs=1,
        cached_slabs=1,
        active_bytes=4096,
        cached_bytes=4096,
        total_bytes=8192,
        used_bytes=1024,
        fragmentation_bytes=3072,
        rss_bytes=16000,
        peak_rss_bytes=99000,
        cleanup_batches=1,
        cleanup_scanned=3,
        cleanup_removed=2,
        cleanup_ns=800,
        reclaimed_bytes_total=4096,
        os_allocated_slabs_total=3,
        os_unmapped_slabs_total=1,
    )
    resources.update(changes)
    return dict(time_ns=stamp, epoch="a1", resources=resources)


def event(host="a", **changes):
    data = dict(
        input_sha256="plan",
        started_ns=1,
        time_ns=20,
        address=host,
        epoch=host + "1",
        term=1,
        round=3,
        summary_bytes=60,
        decision_ns=30,
        selected=3,
        retired=2,
        skipped=1,
        cleared=2,
        deleted=1,
        released_bytes=2000,
    )
    return dict(data, **changes)


class CapacityTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name)
        self.run = dict(
            server_address="a",
            epoch="a1",
            started_ns=1,
            manifest=dict(sha256="plan", config=dict(key_size=65)),
        )

    def cluster(self):
        self.run.update(
            profile="existing-cluster",
            clock="unix",
            servers=[dict(address=h, epoch=h + "1") for h in ("a", "b")],
        )

    def analyze(self, events=None):
        if events is not None:
            write_jsonl(self.path / "gc.jsonl", events)
        return analyze(self.path, self.run, 10, 30)

    def test_sampled_peaks_and_pool_release_are_not_model_or_disk_bytes(self):
        rows = [
            snapshot(9, rss_bytes=95000),
            snapshot(10),
            snapshot(15, rss_bytes=42000, index_entries=14),
            snapshot(
                30,
                index_entries=9,
                cleanup_batches=2,
                cleanup_scanned=10,
                cleanup_removed=7,
                cleanup_ns=1000,
                reclaimed_bytes_total=8192,
            ),
            snapshot(40, rss_bytes=90000),
        ]
        write_jsonl(self.path / "server.jsonl", rows)
        result = self.analyze()
        model = result["model"]
        self.assertEqual(model["reference_record_bytes"], 96)
        self.assertEqual(model["configured_record_bytes"], 104)
        self.assertIsNone(model["indexed_key_bytes"])
        node = result["nodes"]["a"]
        self.assertEqual(node["status"], "observed")
        self.assertEqual(node["samples"], 3)
        self.assertEqual(node["first"]["index_entries"], 10)
        self.assertEqual(node["peak"]["rss_bytes"], 42000)
        self.assertEqual(node["drop_from_peak"]["rss_bytes"], 26000)
        self.assertEqual(node["last"]["fragmentation_bytes"], 3072)
        self.assertEqual(node["delta"]["reclaimed_bytes_total"], 4096)
        self.assertEqual(node["delta"]["os_unmapped_slabs_total"], 0)
        self.assertEqual(node["delta"]["cleanup_removed"], 5)
        self.assertEqual(result["gc"]["status"], "unverified")

    def test_layout_uses_actual_directory_and_slabs(self):
        rows = [
            snapshot(11, index_entries=0),
            snapshot(
                29,
                used_bytes=300,
                fragmentation_bytes=100,
                index_entries=10,
                total_bytes=600,
                directory_bytes=400,
            ),
        ]
        write_jsonl(self.path / "server.jsonl", rows)
        node = self.analyze()["nodes"]["a"]
        layout = node["final_layout"]
        self.assertEqual(layout["arena_slack_ratio"], 0.25)
        self.assertEqual(layout["directory_and_slab_bytes_per_entry"], 100)

    def test_cluster_uses_wall_time_and_preserves_partial_coverage(self):
        self.cluster()
        for i, host in enumerate(("a", "b")):
            rows = [
                dict(snapshot(500 + i), epoch=host + "1", wall_ns=10),
                dict(snapshot(900 + i), epoch=host + "1", wall_ns=30),
            ]
            if i:
                rows[0]["resources"].update(used_bytes=None, cleanup_ns=None)
            write_jsonl(self.path / f"server-{i}.jsonl", rows)
        nodes = self.analyze()["nodes"]
        self.assertEqual(nodes["a"]["coverage_ns"], 20)
        self.assertEqual(nodes["b"]["status"], "partial")
        self.assertIsNone(nodes["b"]["drop_from_peak"]["used_bytes"])
        self.assertIsNone(nodes["b"]["delta"]["cleanup_ns"])

    def test_legacy_or_short_series_never_implies_reclamation(self):
        del self.run["server_address"]
        node = self.analyze()["nodes"]["local"]
        self.assertEqual(node["status"], "unverified")
        write_jsonl(self.path / "server.jsonl", [snapshot(15)])
        node = self.analyze()["nodes"]["local"]
        self.assertEqual(node["status"], "partial")
        self.assertIsNone(node["delta"]["reclaimed_bytes_total"])

    def test_intermediate_counter_reset_is_rejected(self):
        rows = [snapshot(10), snapshot(15, cleanup_removed=1), snapshot(30)]
        write_jsonl(self.path / "server.jsonl", rows)
        with self.assertRaises(ValueError):
            self.analyze()

    def test_gc_counts_each_owner_and_leader_decision_once_per_term(self):
        self.cluster()
        rows = [event(), event("b"), event(), event(time_ns=31)]
        rows += [event(host, term=2) for host in ("a", "b")]
        gc = self.analyze(rows)["gc"]
        self.assertEqual(gc["status"], "observed")
        self.assertEqual(gc["duplicates"], 1)
        self.assertEqual([r["term"] for r in gc["rounds"]], [1, 2])
        first = gc["rounds"][0]
        self.assertEqual(first["decision_ns"], 30)
        totals = first["totals"]
        self.assertEqual(totals["summary_bytes"], 120)
        self.assertEqual(totals["selected"], 6)
        self.assertEqual(totals["retired"], 4)
        self.assertEqual(totals["skipped"], 2)
        self.assertEqual(totals["cleared"], 4)
        self.assertEqual(totals["deleted"], 2)
        self.assertEqual(totals["released_bytes"], 4000)

    def test_unknown_results_and_absent_nodes_are_not_zero(self):
        item = event(selected=4, released_bytes=None)
        gc = self.analyze([item])["gc"]
        self.assertEqual(gc["status"], "partial")
        totals = gc["rounds"][0]["totals"]
        self.assertEqual(totals["unresolved"], 1)
        self.assertIsNone(totals["released_bytes"])
        self.cluster()
        row = self.analyze([event()])["gc"]["rounds"][0]
        self.assertEqual(row["missing_nodes"], ["b"])
        self.assertIsNone(row["totals"]["selected"])
        self.assertEqual(row["nodes"]["a"]["selected"], 3)

    def test_gc_rejects_mismatched_runs_epochs_and_contradictions(self):
        self.cluster()
        for extra in (
            event(input_sha256="other"),
            event(started_ns=11),
            event(epoch="old"),
            event("c"),
            event(term=0),
            event(selected=True),
            event(selected=1),
            event(summary_bytes=42),
            event("b", decision_ns=50),
        ):
            with self.subTest(extra=extra), self.assertRaises(ValueError):
                self.analyze([event(), extra])


if __name__ == "__main__":
    unittest.main()
