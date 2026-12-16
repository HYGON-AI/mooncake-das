#!/usr/bin/env python3
"""Scrape the master's /metrics plus process RSS and write jsonl per second (a time series, not aggregates).

Usage:
  python3 metrics_sampler.py --out <run_root>/metrics.jsonl [--interval 1]

Design notes:
- runs on the node under test and only accesses 127.0.0.1:9003, so it does not require cross-node HTTP reachability;
- RSS is not in /metrics, so it can only be read from VmRSS in /proc/<pid>/status;
- a temporarily unavailable endpoint does not exit the sampler; it records an error line and keeps sampling (jitter should not invalidate a whole run);
- exits cleanly on SIGTERM; the driver stops it when the case ends.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import time
import urllib.request

# Keep only the metrics the checks need. Storing everything turns the file into noise that nobody reads.
KEEP = (
    "master_key_count",
    "master_soft_pin_key_count",
    "master_active_clients",
    "master_client_liveness_suspected_clients",
    "master_client_liveness_offline_clients",
    "master_allocated_bytes",
    "master_total_capacity_bytes",
    "master_evicted_key_count",
    "master_evicted_size_bytes",
    "master_successful_evictions_total",
    "master_attempted_evictions_total",
    "master_put_start_requests_total",
    "master_put_start_failures_total",
)

_STOP = False


def _on_signal(_sig, _frame):
    global _STOP
    _STOP = True


def parse_metrics(text):
    """Prometheus text -> dict. Only unlabeled samples are kept."""
    out = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        if len(parts) < 2:
            continue
        name = parts[0]
        if "{" in name or name not in KEEP:
            continue
        try:
            out[name] = float(parts[1])
        except ValueError:
            continue
    return out


def find_pid(pattern):
    try:
        p = subprocess.Popen(["pgrep", "-f", pattern],
                             stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                             universal_newlines=True)
        out, _ = p.communicate(timeout=5)
    except Exception:  # noqa: BLE001
        return None
    for tok in out.split():
        if tok.isdigit():
            return int(tok)
    return None


def rss_mb(pid):
    if not pid:
        return None
    try:
        with open("/proc/%d/status" % pid, "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return round(int(line.split()[1]) / 1024.0, 1)
    except OSError:
        return None
    return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default="http://127.0.0.1:9003/metrics")
    ap.add_argument("--out", required=True)
    ap.add_argument("--interval", type=float, default=1.0)
    ap.add_argument("--max-seconds", type=float, default=3600.0)
    ap.add_argument("--pattern", default="[m]ooncake_master --rpc_address")
    args = ap.parse_args()

    signal.signal(signal.SIGTERM, _on_signal)
    signal.signal(signal.SIGINT, _on_signal)

    d = os.path.dirname(args.out)
    if d:
        os.makedirs(d, exist_ok=True)

    start = time.time()
    pid = None
    with open(args.out, "w", encoding="utf-8", buffering=1) as out:
        while not _STOP:
            elapsed = time.time() - start
            if elapsed >= args.max_seconds:
                break
            rec = {"t": round(time.time(), 3), "elapsed": round(elapsed, 3)}
            try:
                with urllib.request.urlopen(args.url, timeout=2) as resp:
                    rec["metrics"] = parse_metrics(resp.read().decode("utf-8", "replace"))
            except Exception as exc:  # noqa: BLE001
                rec["metrics"] = {}
                rec["error"] = type(exc).__name__
            if not pid or not os.path.exists("/proc/%d" % pid):
                pid = find_pid(args.pattern)
            rec["rss_mb"] = rss_mb(pid)
            out.write(json.dumps(rec, separators=(",", ":")) + "\n")
            time.sleep(max(0.05, args.interval))
    return 0


if __name__ == "__main__":
    sys.exit(main())
