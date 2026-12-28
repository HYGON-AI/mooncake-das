"""Check production routing with the independent M09 migration vectors."""

import json
import subprocess
import sys
import unittest
from pathlib import Path

from route_replay import _execute

NODES = [f"10.0.0.{i}:50051" for i in range(1, 21)]


class RouteVectors(unittest.TestCase):
    binary = None

    def execute(self, *rows, valid=True):
        if not self.binary:
            self.skipTest("requires the CTest route replay executable")
        proc = subprocess.run(
            [self.binary],
            input="".join(json.dumps(r) + "\n" for r in rows),
            capture_output=True,
            text=True,
            timeout=10,
        )
        if valid:
            self.assertEqual(proc.returncode, 0, proc.stderr)
            return [json.loads(row) for row in proc.stdout.splitlines()]
        self.assertNotEqual(proc.returncode, 0)

    def test_sparse_ranges_and_migration(self):
        # K1 and K641 come from outside this batch. The gap uses K2177.
        row = dict(
            keys=["K3", "K4", "K2177", "K642", "K2433"],
            route_hints=[["K1", 0, 2], ["K641", 3, 4]],
            nodes=NODES[:10],
        )
        ten, twenty = self.execute(row, dict(row, nodes=NODES))
        self.assertEqual(ten["equal"], [9, 9, 1, 8, 9])
        self.assertEqual(ten["weighted"], [0, 0, 1, 0, 9])
        self.assertEqual(twenty["equal"], [18, 18, 19, 14, 19])
        for result in (ten, twenty):
            self.assertEqual(result["hrw"], result["equal"])
            self.assertEqual(set(result["ns"]), {"hrw", "equal", "weighted"})
            self.assertTrue(all(v >= 0 for v in result["ns"].values()))
        nodes = row.pop("nodes")
        report = _execute(Path(self.binary), [row, row], nodes)
        self.assertEqual(report["migration"]["window_rate"], 1)
        self.assertEqual(report["migration"]["key_rate"], 3 / 5)
        self.assertEqual(report["variants"]["equal"]["fanout_p99"], 3)

    def test_invalid_input(self):
        row = dict(keys=["K1"], route_hints=[], nodes=NODES)
        self.execute(dict(row, nodes=[]), valid=False)
        self.execute(dict(row, nodes=NODES[:1] * 2), valid=False)
        self.execute(dict(row, route_hints=[["K1", 0, 2]]), valid=False)


if __name__ == "__main__":
    RouteVectors.binary = sys.argv.pop()
    unittest.main()
