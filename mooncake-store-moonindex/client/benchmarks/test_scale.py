"""Offline evidence checks. Synthetic records never certify a deployment."""

import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scale import analyze
from server_report import READS, START


class ScaleTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.nodes = []
        for i in range(1, 4):
            server = dict(address=f"192.0.2.{i}:50051", epoch=f"epoch-{i}")
            self.nodes.append(server)
        endpoints = [f"192.0.2.{i}:2379" for i in range(1, 4)]
        addresses = [f"192.0.2.{i}:51001" for i in (4, 5)]
        self.run = dict(
            profile="existing-cluster",
            network="cluster-tcp",
            status="completed",
            revision_before="11",
            revision_after="12",
            started_ns=1,
            manifest={"sha256": "a" * 64},
            client_addresses=addresses,
            topology={"client_hosts": ["node-a", "node-b"]},
            server_config={"write_lanes": 2},
            clients=2,
            workers=2000,
            endpoints=",".join(endpoints),
            servers=self.nodes,
            binaries={"client": {"path": "moonindex_replay_fixture"}},
        )
        self.proof = dict(
            input_sha256="a" * 64,
            started_ns=1,
            start_ns=20,
            end_ns=50,
            mode="synthetic",
            source="fixture",
            clients=[
                dict(address=a, host=f"client-{i}", pid=101)
                for i, a in enumerate(addresses)
            ],
            servers=[dict(s, host=s["address"]) for s in self.nodes],
            etcd=[
                dict(endpoint=e, host=f"etcd-{i}", member_id=str(i))
                for i, e in enumerate(endpoints)
            ],
        )
        for i, node in enumerate(self.nodes):
            self.write(
                f"server-{i}",
                [
                    dict(
                        epoch=node["epoch"],
                        wall_ns=t,
                        queues={"write_lane_queue_depths": [0, 0]},
                    )
                    for t in (15, 55)
                ],
            )
        for i in range(2):
            row = dict(time_ns=25, end_ns=26, pid=101)
            self.write(f"resources-{i}", [row])
            self.write(f"client-{i}", [self.batch(i), self.rpc(i)])

    def write(self, name, rows):
        path = self.root / (name + ".jsonl")
        path.write_text("".join(json.dumps(row) + "\n" for row in rows))

    def batch(self, i):
        return dict(kind="batch", phase="measure", start_ns=20, id=i)

    def rpc(self, i, outcome="Success", node=None):
        return dict(
            self.nodes[i if node is None else node],
            kind="rpc",
            method=READS[0],
            phase="measure",
            batch_id=i,
            outcome=outcome,
            start_ns=25,
            latency_ns=2,
        )

    def check(self):
        (self.root / "scale.json").write_text(json.dumps(self.proof))
        return analyze(self.root, self.run, 20, 50)

    def test_idle_workers_and_missing_inventory(self):
        warmup = dict(self.rpc(1), phase="warmup")
        self.write("client-1", [warmup])
        report = analyze(self.root, self.run, 20, 50)
        self.assertEqual(report["configured"]["worker_slots"], 4000)
        self.assertEqual(report["observed"]["clients_with_tasks"], 1)
        self.assertEqual(report["observed"]["attempted_clients"], 1)
        self.assertEqual(report["observed"]["verified_processes"], 0)
        self.assertEqual(report["target_scale"]["status"], "unverified")

    def test_attempts_are_not_confirmed_delivery(self):
        self.write(
            "client-0",
            [
                self.batch(0),
                self.rpc(0, "NotSent"),
                self.rpc(0, "Throttled"),
                dict(self.rpc(0), start_ns=60),
                dict(self.rpc(0), method="BatchPutEndV2"),
            ],
        )
        self.write("client-1", [self.batch(1), self.rpc(1, "Timeout")])
        obs = self.check()["observed"]
        self.assertEqual(obs["clients_with_tasks"], 2)
        self.assertEqual(obs["attempted_clients"], 1)
        self.assertEqual(obs["reply_clients"], 0)
        self.assertEqual(obs["verified_processes"], 0)

    def test_all_targets_but_only_synthetic_or_equivalent(self):
        self.write(
            "client-0",
            [
                self.batch(0),
                self.rpc(0, "Miss"),
                dict(self.rpc(0, "BatchError", 2), method=START),
            ],
        )
        self.proof.update(live_keys=10**10, live_keys_source="model")
        for mode in ("physical", "synthetic", "equivalent", "test"):
            self.proof["mode"] = mode
            if mode != "physical":
                self.run["binaries"]["client"]["path"] = "client"
            report = self.check()
            obs = report["observed"]
            self.assertEqual(obs["verified_processes"], 2)
            self.assertEqual(obs["inference_hosts"], 2)
            self.assertEqual(obs["reply_servers"], 3)
            self.assertEqual(obs["write_lanes"], [2, 2, 2])
            self.assertEqual(obs["etcd_members"], 3)
            for name in ("target_scale", "c_group", "capacity"):
                self.assertEqual(report[name]["status"], "unverified")

    def test_unrelated_or_contradictory_evidence(self):
        self.proof["end_ns"] += 1
        with self.assertRaisesRegex(ValueError, "another run"):
            self.check()
        self.proof["end_ns"] -= 1
        self.proof["servers"][1]["epoch"] = "retired"
        with self.assertRaisesRegex(ValueError, "epoch"):
            self.check()
        self.proof["servers"][1]["epoch"] = self.nodes[1]["epoch"]
        self.proof["clients"][0]["pid"] += 1
        with self.assertRaisesRegex(ValueError, "PID"):
            self.check()

    def test_old_resource_files_and_duplicate_identity(self):
        self.proof["clients"][1]["host"] = "client-0"
        with self.assertRaisesRegex(ValueError, "reused client PID"):
            self.check()
        self.write("resources-1", [dict(time_ns=30, end_ns=35)])
        self.proof["etcd"][1]["member_id"] = "0"
        obs = self.check()["observed"]
        self.assertEqual(obs["verified_processes"], 1)
        self.assertEqual(obs["etcd_members"], 2)
        self.assertIsNone(obs["live_keys"])

    def test_population_and_per_host_counts_are_independent(self):
        counts = {f"node-{i}": 8 for i in range(500)}
        self.run.update(clients=4000, workers=1)
        observed = dict(
            reply_servers=3,
            verified_processes=4000,
            inference_hosts=500,
            clients_per_host=counts,
        )
        with patch("scale._clients", return_value=observed):
            target = self.check()["target_scale"]
            self.assertEqual(target["status"], "unverified")
            self.assertEqual(target["gaps"], ["physical inventory"])
            counts.update({"node-0": 7, "node-1": 9})
            gaps = self.check()["target_scale"]["gaps"]
            self.assertIn("8 active client processes per host", gaps)
            observed.update(verified_processes=3999, inference_hosts=499)
            gaps = self.check()["target_scale"]["gaps"]
            self.assertIn("500 physical inference hosts", gaps)
            self.assertIn("4000 active client processes", gaps)

    def test_capacity_requires_observations_and_checks_complete_peaks(self):
        self.proof.update(
            live_keys=10**10, live_keys_kind="model", live_keys_source="model"
        )
        gap = "10 billion observed live keys"
        self.assertIn(gap, self.check()["capacity"]["gaps"])
        self.proof.update(live_keys_kind="observed", live_keys_source="")
        self.assertIn(gap, self.check()["capacity"]["gaps"])
        self.proof["live_keys_source"] = "count export"
        result = self.check()
        self.assertNotIn(gap, result["capacity"]["gaps"])
        self.assertIsNone(result["observed"]["index_entries_peak_sum"])
        for i in range(3):
            path = self.root / f"server-{i}.jsonl"
            rows = [json.loads(s) for s in path.read_text().splitlines()]
            for j, row in enumerate(rows):
                row["resources"] = {"index_entries": i + j}
            self.write(f"server-{i}", rows)
        result = self.check()
        self.assertEqual(result["observed"]["index_entries_peak_sum"], 6)
        gaps = result["capacity"]["gaps"]
        self.assertIn("server index peaks below 10 billion", gaps)
        self.assertEqual(result["capacity"]["status"], "unverified")


if __name__ == "__main__":
    unittest.main()
