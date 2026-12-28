#!/usr/bin/env python3
"""Scrape the master's /metrics, per-process TransferEngine /metrics and RSS
into jsonl at a fixed interval (a time series, not aggregates).

Usage:
  python3 metrics_sampler.py --out <run_root>/metrics.jsonl [--interval 1]
  python3 metrics_sampler.py --out <run_root>/metrics.jsonl \
      --te-target client-1=http://127.0.0.1:19100/metrics

Design notes:
- one sampler runs per node and only accesses 127.0.0.1, so it does not require
  cross-node HTTP reachability;
- `--url` (repeatable) scrapes the master metrics into rec["metrics"]; when no
  --url/--te-target is supplied the default master URL is used, preserving the
  old single-master behavior;
- `--te-target NAME=URL` (repeatable) scrapes a process-local TransferEngine
  `/metrics` endpoint (enabled with MC_TE_METRIC=1 MC_TE_METRIC_HTTP_PORT=...)
  and stores the parsed gauges in rec["te"][NAME]; extra gauges include
  mooncake_te_endpoints_active / mooncake_te_qps_active /
  mooncake_te_endpoints_waiting;
- RSS is not in /metrics, so it is read from VmRSS in /proc/<pid>/status;
- a temporarily unavailable endpoint does not exit the sampler; it records an
  empty dict (and an error field) and keeps sampling;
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
    "master_client_liveness_active_clients",
    "master_client_liveness_suspected_clients",
    "master_client_liveness_offline_clients",
    "master_client_liveness_suspected_transitions_total",
    "master_client_liveness_recoveries_total",
    "master_client_liveness_offline_transitions_total",
    "master_remount_segment_requests_total",
    "master_remount_segment_failures_total",
    "master_ping_requests_total",
    "master_ping_failures_total",
    "master_allocated_bytes",
    "master_total_capacity_bytes",
    "master_allocated_file_size_bytes",
    "master_total_file_capacity_bytes",
    "master_evicted_key_count",
    "master_evicted_size_bytes",
    "master_successful_evictions_total",
    "master_attempted_evictions_total",
    "master_offload_enqueued_total",
    "master_offload_completed_total",
    "master_offload_failed_total",
    "master_offload_cancelled_total",
    "master_offload_enqueue_rejected_total",
    "master_put_start_requests_total",
    "master_put_start_failures_total",
    "master_put_start_discard_cnt",
    "master_put_start_release_cnt",
    "master_put_start_discarded_staging_size",
    # TransferEngine resource gauges (one process per TE metrics port)
    "mooncake_te_endpoints_active",
    "mooncake_te_qps_active",
    "mooncake_te_endpoints_waiting",
)

TE_KEEP = (
    "mooncake_te_endpoints_active",
    "mooncake_te_qps_active",
    "mooncake_te_endpoints_waiting",
)

_STOP = False


def _on_signal(_sig, _frame):
    global _STOP
    _STOP = True


def parse_metrics(text, keep=KEEP):
    """Prometheus text -> dict.

    Unlabeled samples are kept as-is.  Labeled families in KEEP (the offload
    counters carry a client_id label) are summed over labels so checks can judge
    the cluster-wide total.
    """
    out = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        if len(parts) < 2:
            continue
        raw_name = parts[0]
        name = raw_name.split("{", 1)[0]
        if name not in keep:
            continue
        try:
            value = float(parts[1])
        except ValueError:
            continue
        if "{" in raw_name:
            out[name] = out.get(name, 0.0) + value
        else:
            out[name] = value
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


def _scrape(url):
    with urllib.request.urlopen(url, timeout=2) as resp:
        return resp.read().decode("utf-8", "replace")


def _parse_te_targets(items):
    targets = []
    for item in items or []:
        if "=" not in item:
            raise SystemExit("bad --te-target %r (expected NAME=URL)" % item)
        name, url = item.split("=", 1)
        name = name.strip()
        url = url.strip()
        if not name or not url:
            raise SystemExit("bad --te-target %r (expected NAME=URL)" % item)
        targets.append((name, url))
    return targets


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", action="append", default=[],
                    help="master /metrics URL (repeatable; default master URL "
                         "when neither --url nor --te-target is given)")
    ap.add_argument("--te-target", action="append", default=[],
                    help="NAME=URL of a process-local TransferEngine /metrics")
    ap.add_argument("--out", required=True)
    ap.add_argument("--interval", type=float, default=1.0)
    ap.add_argument("--max-seconds", type=float, default=3600.0)
    ap.add_argument("--pattern", default="[m]ooncake_master --rpc_address")
    args = ap.parse_args()

    urls = list(args.url)
    te_targets = _parse_te_targets(args.te_target)
    if not urls and not te_targets:
        urls = ["http://127.0.0.1:9003/metrics"]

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
            if urls:
                merged = {}
                errors = []
                for url in urls:
                    try:
                        merged.update(parse_metrics(_scrape(url)))
                    except Exception as exc:  # noqa: BLE001
                        errors.append(type(exc).__name__)
                rec["metrics"] = merged
                if errors:
                    rec["error"] = ",".join(errors)
            else:
                rec["metrics"] = {}
            if te_targets:
                te = {}
                te_errors = {}
                for name, turl in te_targets:
                    try:
                        te[name] = parse_metrics(_scrape(turl), TE_KEEP)
                    except Exception as exc:  # noqa: BLE001
                        te[name] = {}
                        te_errors[name] = type(exc).__name__
                rec["te"] = te
                if te_errors:
                    rec["te_errors"] = te_errors
            if urls:
                if not pid or not os.path.exists("/proc/%d" % pid):
                    pid = find_pid(args.pattern)
                rec["rss_mb"] = rss_mb(pid)
            else:
                rec["rss_mb"] = None
            out.write(json.dumps(rec, separators=(",", ":")) + "\n")
            time.sleep(max(0.05, args.interval))
    return 0


if __name__ == "__main__":
    sys.exit(main())
