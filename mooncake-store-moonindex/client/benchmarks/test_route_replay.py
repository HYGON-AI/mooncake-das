"""Exercise the offline routing report with fixed, hand-counted replies."""

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

import route_replay as replay
from workload import Config, load, save, write_jsonl

NODES = [f"127.0.0.1:{port}" for port in (10001, 10002, 10003)]
FIRST = dict(keys=list("abcde"), route_hints=[["a", 0, 3], ["d", 3, 5]])
SECOND = dict(keys=list("fghi"), route_hints=[["h", 2, 4]])
TOOL = """for line in sys.stdin:
    row = json.loads(line)
    assert len(row["nodes"]) == 10
    methods = ["hrw", "equal", "weighted"]
    result = dict.fromkeys(methods, [0] * len(row["keys"]))
    result["ns"] = dict.fromkeys(methods, 1000)
    print(json.dumps(result), flush=True)
"""


def reply(equal, weighted):
    return {
        "hrw": list(equal),
        "equal": equal,
        "weighted": weighted,
        "ns": {"hrw": 1000, "equal": 2000, "weighted": 3000},
    }


class RouteReplayTest(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)

    def test_batch_fanout_busiest_load_and_migration_units(self):
        # A three-key window and a single fallback key migrate to node 0.
        a = reply([1, 1, 1, 0, 0], [0, 0, 0, 0, 0])
        b = reply([2, 2, 2, 2], [0, 2, 2, 2])
        b["ns"]["equal"] = 5000
        route = Mock(side_effect=[a, b])
        result = replay.summarize([FIRST, SECOND], NODES, route)
        self.assertEqual(route.call_count, 2)
        self.assertTrue(result["equal_verified"])
        self.assertEqual(result["batches"], 2)
        self.assertEqual(result["keys"], 9)
        self.assertEqual(result["windows"], 3)
        self.assertEqual(result["fallback_keys"], 2)
        equal = result["variants"]["equal"]
        self.assertEqual(equal["fanout_mean"], 1.5)
        self.assertEqual(equal["fanout_p99"], 2)
        self.assertEqual(equal["busiest_keys_p99"], 4)
        self.assertEqual(equal["route_mean_us"], 3.5)
        self.assertEqual(equal["keys_by_node"], [2, 3, 4])
        weighted = result["variants"]["weighted"]
        self.assertEqual(weighted["busiest_keys_p99"], 5)
        self.assertEqual(weighted["keys_by_node"], [6, 0, 3])
        self.assertAlmostEqual(weighted["share_by_node"][0], 6 / 9)
        moves = result["migration"]
        self.assertEqual(moves["incoming"], [1, 0, 0])
        self.assertEqual(moves["outgoing"], [0, 1, 0])
        self.assertEqual(moves["moved_windows"], 1)
        self.assertEqual(moves["moved_keys"], 4)
        self.assertAlmostEqual(moves["window_rate"], 1 / 3)
        self.assertAlmostEqual(moves["key_rate"], 4 / 9)

    def test_p99_uses_one_maximum_per_batch(self):
        # Per-batch rank 99 is 2. Pooling node loads gives 1, max gives 3.
        request = dict(keys=list("abc"), route_hints=[])
        targets = [[0, 1, 2]] * 98 + [[0, 0, 1], [0, 0, 0]]
        route = Mock(side_effect=[reply(t, t) for t in targets])
        result = replay.summarize([request] * 100, NODES, route)
        self.assertEqual(result["variants"]["equal"]["busiest_keys_p99"], 2)

    def test_fallback_only_has_no_window_denominator(self):
        request = dict(keys=["a", "b"], route_hints=[])
        route = Mock(return_value=reply([1, 2], [1, 0]))
        result = replay.summarize([request], NODES, route)
        self.assertIsNone(result["migration"]["window_rate"])
        self.assertEqual(result["migration"]["key_rate"], 0.5)

    def test_invalid_assignments_or_timings_are_rejected(self):
        valid = reply([1] * 5, [0] * 5)
        for change in (
            dict(hrw=[0] * 5),
            dict(weighted=[0] * 4),
            dict(weighted=[0, 1, 1, 0, 0]),
            dict(weighted=[2] * 5),
            dict(weighted=[-1] * 5),
            dict(weighted=[3] * 5),
            dict(weighted=[False] * 5),
            dict(ns=dict(valid["ns"], hrw=-1)),
            dict(ns={}),
        ):
            with self.subTest(change=change), self.assertRaises(ValueError):
                route = Mock(return_value=dict(valid, **change))
                replay.summarize([FIRST], NODES, route)

    def test_window_boundaries_and_missing_external_head(self):
        aligned = next(replay.synthetic("random", 1))
        wide = next(replay.synthetic("random", 1, window=256))
        self.assertEqual(len(aligned["keys"]), 4096)
        self.assertEqual({len(k.encode()) for k in aligned["keys"]}, {128})
        self.assertEqual(len(aligned["route_hints"]), 32)
        self.assertEqual(len(wide["route_hints"]), 16)
        shifted = next(replay.synthetic("unaligned", 1))
        missing = next(replay.synthetic("missing_head", 1))
        self.assertEqual(shifted["keys"], missing["keys"])
        hints = shifted["route_hints"]
        self.assertEqual(len(hints), 33)
        self.assertNotIn(hints[0][0], shifted["keys"])
        self.assertEqual(list(hints[0][1:]), [0, 127])
        self.assertEqual(list(hints[-1][1:]), [4095, 4096])
        self.assertEqual(missing["route_hints"], hints[1:])

    def test_hot_prefix_is_shared_and_reproducible(self):
        a, b = replay.synthetic("hot", 2, seed=7)
        self.assertEqual(a["keys"][:2048], b["keys"][:2048])
        self.assertTrue(set(a["keys"][2048:]).isdisjoint(b["keys"][2048:]))
        self.assertEqual(a, next(replay.synthetic("hot", 1, seed=7)))
        self.assertNotEqual(a, next(replay.synthetic("hot", 1, seed=8)))

    def test_plan_excludes_prepare_and_warmup_and_verifies_digest(self):
        save(self.root, Config(batches=2, batch_size=3, window=2))
        _, rows = load(self.root)
        actual = list(replay.read_requests(self.root))
        expected = [
            dict(keys=row["keys"], route_hints=row["route_hints"])
            for row in rows
            if row["phase"] == "measure"
        ]
        self.assertEqual(actual, expected)
        (self.root / "requests.jsonl").write_text("{}\n")
        with self.assertRaises(ValueError):
            list(replay.read_requests(self.root))

    def test_default_is_offline_and_does_not_invoke_tool(self):
        with patch.object(subprocess, "Popen") as start:
            result = replay.run([])
            with self.assertRaises(ValueError):
                replay.run(["--execute"])
        start.assert_not_called()
        self.assertEqual(result["status"], "dry-run")
        self.assertEqual(result["source"], "random")
        self.assertNotIn("migration", result)

    def test_bad_trace_fails_even_in_dry_run(self):
        trace = self.root / "trace.jsonl"
        for hints in (
            [["a", 0, 3], ["b", 2, 4]],
            [["a", 0, 6]],
            [["a", 1, 1]],
            [["a", False, 2]],
        ):
            with self.subTest(hints=hints), self.assertRaises(ValueError):
                write_jsonl(trace, [dict(FIRST, route_hints=hints)])
                replay.run(["--trace", str(trace)])

    def fake_tool(self, code):
        binary = self.root / "fake-route"
        binary.write_text(f"#!{sys.executable}\nimport json, sys\n" + code)
        binary.chmod(0o700)
        return str(binary)

    def test_trace_cli_round_trip_with_fake_tool(self):
        trace = self.root / "trace.jsonl"
        output = self.root / "result.json"
        write_jsonl(trace, [FIRST, SECOND])
        binary = self.fake_tool(TOOL)
        args = ["--trace", str(trace), "--nodes", "10"]
        with self.assertRaises(ValueError):
            replay.run(args + ["--window", "256"])
        plan = replay.run(args)
        result = replay.run(
            args + ["--execute", "--binary", binary, "--json", str(output)]
        )
        self.assertEqual(result["status"], "completed")
        self.assertEqual(result["source"], "trace")
        self.assertEqual(result["sha256"], plan["sha256"])
        self.assertEqual(result["fallback_keys"], 2)
        self.assertEqual(result["migration"]["moved_keys"], 0)
        self.assertEqual(json.loads(output.read_text()), result)
        with self.assertRaises(FileExistsError):
            replay.run(args + ["--json", str(output)])

    def test_failed_or_malformed_tool_has_no_success_report(self):
        trace = self.root / "trace.jsonl"
        output = self.root / "result.json"
        write_jsonl(trace, [FIRST])
        for code in (
            TOOL + "sys.exit(3)",
            TOOL + "print('extra')",
            "input()\nprint('not json')",
        ):
            with self.subTest(code=code):
                binary = self.fake_tool(code)
                args = ["--trace", str(trace), "--binary", binary]
                with self.assertRaises(ValueError):
                    replay.run(args + ["--execute", "--json", str(output)])
                self.assertFalse(output.exists())


if __name__ == "__main__":
    unittest.main()
