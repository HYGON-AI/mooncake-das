"""Check offline workload generation and replay without starting a client."""

import hashlib
import json
import tempfile
import unittest
from dataclasses import asdict, replace
from pathlib import Path

from workload import Config, iter_requests, load, save


class WorkloadTest(unittest.TestCase):
    def fresh_path(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        return Path(scratch.name) / "plan"

    def plan(self, config):
        path = self.fresh_path()
        saved = save(path, config)
        manifest, rows = load(path, expected=config)
        self.assertEqual(manifest, saved)
        return path, manifest, rows

    def test_seed_and_replay(self):
        config = Config(seed=23, batches=5)
        path, manifest, rows = self.plan(config)
        other, _, _ = self.plan(config)
        raw = (path / "requests.jsonl").read_bytes()
        self.assertEqual(raw, (other / "requests.jsonl").read_bytes())
        self.assertEqual(manifest["schema_version"], 1)
        self.assertEqual(manifest["config"], asdict(config))
        params = json.dumps(asdict(config), sort_keys=True).encode()
        digest = hashlib.sha256(params).hexdigest()
        self.assertEqual(manifest["config_sha256"], digest)
        self.assertEqual(manifest["rows"], len(rows))
        self.assertEqual(manifest["sha256"], hashlib.sha256(raw).hexdigest())
        self.assertEqual(rows, [json.loads(line) for line in raw.splitlines()])
        changed = replace(config, seed=24)
        _, _, different = self.plan(changed)
        self.assertNotEqual(rows[0]["keys"], different[0]["keys"])
        with self.assertRaises(ValueError):
            load(path, expected=changed)

    def test_phase_boundaries_and_worker_rotation(self):
        config = Config(
            scenario="write",
            clients=2,
            workers=2,
            batch_size=3,
            prepare_batches=2,
            warmup_batches=3,
            batches=7,
            interval_us=17,
            key_size=16,
        )
        _, _, rows = self.plan(config)
        _, _, serial = self.plan(replace(config, workers=1))
        self.assertEqual([dict(r, worker=0) for r in rows], serial)
        self.assertEqual([r["id"] for r in rows], list(range(12)))
        self.assertEqual(len({k for r in rows for k in r["keys"]}), 36)
        for phase, group in (
            ("prepare", rows[:2]),
            ("warmup", rows[2:5]),
            ("measure", rows[5:]),
        ):
            for i, row in enumerate(group):
                self.assertEqual(row["phase"], phase)
                self.assertEqual(row["op"], "put")
                self.assertEqual(row["client"], i % 2)
                self.assertEqual(row["worker"], i // 2 % 2)
                self.assertEqual(row["at_us"], i * 17)
                self.assertEqual(row["hits"], [True] * 3)
                self.assertEqual([len(k) for k in row["keys"]], [16] * 3)

    def test_mixed_reads_match_only_prepared_keys(self):
        config = Config(
            prepare_batches=1,
            warmup_batches=0,
            batches=32,
            batch_size=5,
            read_pct=50,
            miss_pct=50,
            window=2,
        )
        _, _, rows = self.plan(config)
        prepared = rows[0]["keys"]
        hints = [
            [prepared[0], 0, 2],
            [prepared[2], 2, 4],
            [prepared[4], 4, 5],
        ]
        self.assertEqual(rows[0]["route_hints"], hints)
        self.assertEqual({r["op"] for r in rows[1:]}, {"put", "get", "exist"})
        seen = set(prepared)
        head_hits = set()
        for row in rows[1:]:
            keys, hits = row["keys"], row["hits"]
            self.assertEqual(len(keys), 5)
            self.assertEqual(len(hits), 5)
            if row["op"] != "put":
                # Preserve the original window head even on a head miss.
                self.assertEqual(row["route_hints"], hints)
                self.assertEqual(hits, [key in prepared for key in keys])
                head_hits.update(hits[::2])
            for i, key in enumerate(keys):
                if row["op"] != "put" and hits[i]:
                    self.assertEqual(key, prepared[i])
                else:
                    self.assertNotIn(key, seen)
                    seen.add(key)
        self.assertEqual(head_hits, {False, True})

    def test_all_misses_without_prefill_or_hints(self):
        config = Config(
            scenario="read",
            prepare_batches=0,
            warmup_batches=0,
            batches=2,
            batch_size=1,
            miss_pct=100,
            exist_pct=100,
            window=0,
            max_write_bytes=0,
        )
        _, manifest, rows = self.plan(config)
        self.assertEqual(manifest["aligned_write_bytes"], 0)
        self.assertEqual(len(rows), 2)
        for row in rows:
            self.assertEqual(row["op"], "exist")
            self.assertEqual(row["hits"], [False])
            self.assertEqual(row["route_hints"], [])

    def test_opposite_queue_pressure(self):
        for scenario, ops in (
            ("start_full", ["put", "get"]),
            ("read_full", ["get", "put"]),
        ):
            with self.subTest(scenario=scenario):
                config = Config(scenario=scenario, batches=4, exist_pct=0)
                _, _, rows = self.plan(config)
                self.assertEqual([r["op"] for r in rows[-4:]], ops * 2)

    def test_budget_counts_each_aligned_reservation(self):
        for scenario, count in (("read", 3), ("write", 12), ("revoke", 12)):
            with self.subTest(scenario=scenario):
                budget = count * 8192
                config = Config(
                    scenario=scenario,
                    prepare_batches=1,
                    warmup_batches=1,
                    batches=2,
                    batch_size=3,
                    value_bytes=4097,
                    max_write_bytes=budget,
                )
                _, manifest, rows = self.plan(config)
                self.assertEqual(manifest["logical_write_bytes"], count * 4097)
                self.assertEqual(manifest["aligned_write_bytes"], budget)
                if scenario == "revoke":
                    self.assertEqual(rows[0]["op"], "put")
                    ops = [r["op"] for r in rows[1:]]
                    self.assertEqual(ops, ["revoke"] * 3)
                short = replace(config, max_write_bytes=budget - 1)
                path = self.fresh_path()
                with self.assertRaises(ValueError):
                    save(path, short)
                self.assertFalse((path / "requests.jsonl").exists())

    def test_invalid_inputs(self):
        for changes in (
            dict(workers=0),
            dict(clients=True),
            dict(batch_size=0),
            dict(batches=0),
            dict(key_size=15),
            dict(key_size=65536),
            dict(miss_pct=101),
            dict(read_pct=-1),
            dict(window=-1),
            dict(scenario="read", prepare_batches=0),
            dict(scenario="start_full", clients=1),
            dict(scenario="read_full", batches=1),
        ):
            with self.subTest(**changes), self.assertRaises(ValueError):
                save(self.fresh_path(), Config(**changes))

    def test_save_preserves_existing_artifacts(self):
        for name in ("manifest.json", "requests.jsonl", "manifest.json.tmp"):
            with self.subTest(name=name):
                path = self.fresh_path()
                path.mkdir()
                original = path / name
                original.write_bytes(b"keep")
                with self.assertRaises(FileExistsError):
                    save(path, Config())
                self.assertEqual(list(path.iterdir()), [original])
                self.assertEqual(original.read_bytes(), b"keep")

    def test_stream_checks_trailing_rows_and_digest(self):
        path, meta, rows = self.plan(Config())
        self.assertEqual(list(iter_requests(path)), rows)
        meta["sha256"] = "0" * 64
        (path / "manifest.json").write_text(json.dumps(meta))
        with self.assertRaisesRegex(ValueError, "sha256"):
            list(iter_requests(path))
        with (path / "requests.jsonl").open("ab") as out:
            out.write(b"{}\n")
        with self.assertRaisesRegex(ValueError, "extra request"):
            list(iter_requests(path))

    def test_missing_files(self):
        for name in ("manifest.json", "requests.jsonl"):
            with self.subTest(name=name):
                path, _, _ = self.plan(Config())
                (path / name).unlink()
                with self.assertRaises(FileNotFoundError):
                    load(path)

    def test_invalid_manifest(self):
        path, manifest, _ = self.plan(Config())
        for field, value in (
            ("schema_version", 2),
            ("rows", manifest["rows"] - 1),
            ("aligned_write_bytes", 0),
            ("sha256", "0" * 64),
            ("config_sha256", "0" * 64),
        ):
            with self.subTest(field=field):
                altered = dict(manifest)
                altered[field] = value
                (path / "manifest.json").write_text(json.dumps(altered))
                with self.assertRaises(ValueError):
                    load(path)

    def test_modified_requests_even_with_updated_digest(self):
        path, manifest, _ = self.plan(Config())
        requests = path / "requests.jsonl"
        raw = requests.read_bytes()
        changed = raw.replace(b'"put"', b'"get"', 1)
        self.assertNotEqual(raw, changed)
        requests.write_bytes(changed)
        with self.assertRaises(ValueError):
            load(path)
        manifest["sha256"] = hashlib.sha256(changed).hexdigest()
        (path / "manifest.json").write_text(json.dumps(manifest))
        with self.assertRaises(ValueError):
            load(path)


if __name__ == "__main__":
    unittest.main()
