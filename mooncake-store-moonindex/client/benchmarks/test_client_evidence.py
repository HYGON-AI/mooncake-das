"""Use fake procfs files and fixed counters, without opening connections."""

import json
import os
from pathlib import Path
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import client_evidence as evidence
from workload import write_jsonl

IPV4 = "127.0.0.1:8080"
IPV6 = "[::1]:8080"


def observation(stamp, cpu, rss, sockets):
    return dict(
        time_ns=stamp,
        end_ns=stamp,
        cpu_ns=cpu,
        rss_bytes=rss,
        tcp=sockets,
    )


class ClientEvidenceTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.record = {
            "clients": 2,
            "server_config": {"rpc_metrics_interval_ms": 10},
            "server_address": IPV4,
            "collect_resources": True,
        }

    def test_cpu_rss_and_owned_established_sockets_only(self):
        fields = ["0"] * 22
        fields[11], fields[12], fields[21] = "30", "5", "20"
        (self.root / "stat").write_text("1 (worker ) 1) " + " ".join(fields))
        fds = self.root / "fd"
        fds.mkdir()
        for i, inode in enumerate((11, 11, 12, 13, 14, 15)):
            (fds / str(i)).symlink_to(f"socket:[{inode}]")
        net = self.root / "net"
        net.mkdir()
        (net / "tcp").write_text(
            "header\n"
            "0: - 0100007F:1F90 01 - - - - - 11\n"
            "1: - 0100007F:1F90 06 - - - - - 12\n"
            "2: - 0100007F:0001 01 - - - - - 13\n"
            "3: - 0100007F:1F90 01 - - - - - 99\n"
        )
        (net / "tcp6").write_text(
            "header\n"
            "0: - 00000000000000000000000001000000:1F90 01 - - - - - 14\n"
            "1: - 0000000000000000FFFF00000100007F:1F90 01 - - - - - 15\n"
        )
        targets = evidence._targets([IPV4, IPV6])
        row = evidence._sample(self.root, targets)
        ticks = os.sysconf("SC_CLK_TCK")
        self.assertEqual(row["cpu_ns"], 35 * 10**9 // ticks)
        self.assertEqual(row["rss_bytes"], 20 * os.sysconf("SC_PAGE_SIZE"))
        self.assertEqual(row["tcp"], {"11": IPV4, "14": IPV6, "15": IPV4})

    def test_missing_values_are_distinct_from_zero(self):
        row = evidence._sample(self.root, evidence._targets([IPV4]))
        self.assertIsNone(row["cpu_ns"])
        self.assertIsNone(row["rss_bytes"])
        self.assertIsNone(row["tcp"])
        path = self.root / "resources-0.jsonl"
        write_jsonl(path, [observation(100, 0, 0, {})])
        result = evidence.report(self.root, self.record, 100, 200)
        one, missing = result["clients"]
        self.assertEqual(one["tcp_peak"], 0)
        self.assertIsNone(one["persistent_sockets"])
        self.assertIsNone(one["cpu_pct"])
        self.assertEqual(missing["samples"], 0)
        self.assertIsNone(missing["tcp_peak"])

    def test_measurement_only_and_no_reuse_claim(self):
        servers = [{"address": IPV4}, {"address": IPV6}]
        self.record.update(clock="unix", servers=servers)
        rows = [
            observation(90, 0, 999, {}),
            observation(100, 20, 12, {"1": IPV4, "2": IPV4}),
            observation(200, 150, 15, {"1": IPV4, "3": IPV6}),
            observation(300, 240, 10, None),
            observation(400, 620, 13, {"3": IPV6}),
            dict(observation(410, 710, 999, {}), end_ns=420),
        ]
        write_jsonl(self.root / "resources-0.jsonl", rows)
        report = evidence.report(self.root, self.record, 100, 415)
        client = report["clients"][0]
        self.assertEqual(report["clock"], "unix")
        self.assertEqual(client["samples"], 4)
        self.assertEqual(client["cpu_span_ns"], 300)
        self.assertEqual(client["cpu_pct"], 200)
        self.assertEqual(client["rss_peak_bytes"], 15)
        self.assertEqual(client["tcp_samples"], 3)
        self.assertEqual(client["tcp_peak"], 2)
        self.assertEqual(client["tcp_peak_by_server"], {IPV4: 2, IPV6: 1})
        self.assertEqual(client["persistent_sockets"], 1)
        self.assertIsNone(report["tcp_reuse_count"])

    def test_local_monitor_skips_ssh_and_stops_on_error(self):
        self.record["topology"] = {"client_hosts": ["local", "remote"]}
        children = [SimpleNamespace(pid=i, returncode=None) for i in (42, 43)]
        started = threading.Event()

        def fake(proc, targets):
            started.set()
            return {"tcp": None}

        with patch.object(evidence, "_sample", side_effect=fake):
            with self.assertRaisesRegex(RuntimeError, "client failure"):
                with evidence.observe(self.root, self.record, children):
                    self.assertTrue(started.wait(2))
                    raise RuntimeError("client failure")
        path = self.root / "resources-0.jsonl"
        first = json.loads(path.read_text().splitlines()[0])
        self.assertEqual(first["pid"], 42)
        self.assertFalse((self.root / "resources-1.jsonl").exists())


if __name__ == "__main__":
    unittest.main()
