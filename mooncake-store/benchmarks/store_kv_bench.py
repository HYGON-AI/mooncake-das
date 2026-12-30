#!/usr/bin/env python3
"""Mooncake Store end-to-end KV benchmark."""

from __future__ import annotations

import argparse
import ctypes
import importlib
import json
import logging
import math
import os
import random
import re
import signal
import statistics
import struct
import threading
import time
from collections import Counter
from dataclasses import dataclass, field
from typing import Callable, Iterable, List, Optional


def load_store_module(backend: str):
    # The facade picks its implementation on first import, so select first.
    os.environ["MOONCAKE_STORE_BACKEND"] = backend
    return importlib.import_module(
        os.environ.get("MOONCAKE_STORE_MODULE", "mooncake.store")
    )


LOG = logging.getLogger("store_kv_bench")

# Set by the SIGUSR1 handler for RT010 (graceful close): worker lanes stop at
# the next safe point, the main thread joins them, then closes the store
# explicitly so the mounted segment is unmounted gracefully (not SIGKILL).
GRACEFUL_CLOSE = threading.Event()


def _install_signal_handlers() -> None:
    if not hasattr(signal, "SIGUSR1"):
        return

    def _on_graceful_close(signum, _frame):
        LOG.warning("received signal %s: requesting graceful store close",
                    signum)
        GRACEFUL_CLOSE.set()

    signal.signal(signal.SIGUSR1, _on_graceful_close)


# Scenario-internal cross-node sync points. Keep in sync with the driver's
# private SYNC_POINTS_BY_SCENARIO map in driver/mcs_ctl.py. Case files never
# mention these: sync is an implementation detail of these scenarios and is
# enabled only when the driver injects MCS_SYNC_DIR / MCS_SYNC_CLIENT_ID for a
# multi-client round.
SYNC_POINTS_BY_SCENARIO = {
    "remove_perf": ("start", "remove_start"),
    "mixed_metadata": ("start",),
    "mixed_rw": ("start",),
    "namespace_isolation": ("start", "written"),
    "offload_conservation": ("start", "written", "removed_one",
                             "before_remove_all", "after_remove_all"),
    "offload_scale_in": ("start", "offloaded", "running"),
    "eviction_with_offload_tiering": ("start", "written", "verified"),
    "steady_rw": ("start", "done"),
    "write_perf": ("start",),
    "allocation_strategy": ("start",),
    "lease_ttl": ("start", "basic_written", "basic_done", "expire_written"),
    "lease_network_partition": ("start", "key_written", "lease_acquired",
                                "lease_removed"),
    "replica_verify": ("start", "written"),
    "write_verify_after_fault": ("start", "written"),
    "put_crash_after_rdma": ("start", "during_rdma", "after_rdma"),
    "byte_watermark_eviction": ("start",),
    "cross_node_steady_rw": ("start", "warmed"),
    "lease_contention": ("start", "prefilled"),
    "tiered_cross_node_read": ("start", "done"),
    "scale_wave_audit": ("start", "warmed"),
}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Mooncake Store end-to-end KV benchmark",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--scenario",
        required=True,
        choices=[
            "verify_write",
            "fill",
            "write_perf",
            "mixed_rw",
            "mixed_metadata",
            "remove_perf",
            "shared_verify",
            "allocation_strategy",
            "namespace_isolation",
            "offload_conservation",
            "offload_scale_in",
            "eviction_with_offload_tiering",
            "lease_ttl",
            "lease_network_partition",
            "replica_verify",
            "steady_rw",
            "write_verify_after_fault",
            "put_crash_after_rdma",
            "byte_watermark_eviction",
            "cross_node_steady_rw",
            "lease_contention",
            "tiered_cross_node_read",
            "scale_wave_audit",
        ],
        help="Benchmark scenario to execute.",
    )

    parser.add_argument(
        "--store-backend",
        choices=["cpp", "rs"],
        default="cpp",
        help="Store implementation to drive: the C++ Store (cpp) or Store-RS (rs).",
    )
    parser.add_argument(
        "--rs-metadata-url",
        default="redis://127.0.0.1:6380",
        help="Store-RS metadata backend. Accepts redis:// or etcd://.",
    )
    parser.add_argument(
        "--rs-transport-metadata-url",
        default="P2PHANDSHAKE",
        help="Store-RS transfer engine metadata. Accepts P2PHANDSHAKE or redis://.",
    )
    parser.add_argument(
        "--rs-keyspace",
        default="",
        help="Store-RS metadata keyspace prefix. Empty uses the backend default.",
    )
    parser.add_argument(
        "--rs-route-control",
        choices=["embedded_wrh", "metadata_only"],
        default="embedded_wrh",
        help="Store-RS route control mode.",
    )

    parser.add_argument("--local-hostname", default="127.0.0.1:50071")
    parser.add_argument("--metadata-server", default="http://127.0.0.1:8080/metadata")
    parser.add_argument("--master-server", default="127.0.0.1:50051")
    parser.add_argument("--protocol", default="tcp")
    parser.add_argument("--device-name", default="")
    parser.add_argument("--global-segment-size", type=int, default=64 * 1024 * 1024)
    parser.add_argument("--local-buffer-size", type=int, default=32 * 1024 * 1024)
    parser.add_argument("--enable-ssd-offload", action="store_true")
    parser.add_argument(
        "--ssd-offload-path",
        default="",
        help="Absolute local directory for SSD offload (required when enable_ssd_offload is set).",
    )
    parser.add_argument(
        "--offload-wait-sec",
        type=int,
        default=30,
        help="offload_conservation: max seconds to wait for all keys to be offloaded.",
    )
    parser.add_argument(
        "--offload-settle-sec",
        type=float,
        default=5.0,
        help="offload_conservation: seconds to wait after RemoveAll for disk cleanup; "
             "eviction_with_offload_tiering: seconds to settle before final audit.",
    )
    parser.add_argument(
        "--eviction-write-timeout-sec",
        type=float,
        default=120.0,
        help="eviction_with_offload_tiering: max seconds to retry transient "
             "capacity-pressure put failures while filling beyond memory.",
    )
    parser.add_argument(
        "--eviction-min-disk-only-ratio",
        type=float,
        default=0.05,
        help="eviction_with_offload_tiering eviction mode: minimum fraction "
             "of keys that must be LOCAL_DISK-only before the wait succeeds.",
    )
    parser.add_argument(
        "--reader-timeout-sec",
        type=float,
        default=600.0,
        help="byte_watermark_eviction reader: max seconds to keep probing "
             "when no writer-done stop file appears.",
    )
    parser.add_argument(
        "--lease-ttl-ms",
        type=int,
        default=100,
        help="lease_ttl: master default_kv_lease_ttl in milliseconds (must match master arg).",
    )
    parser.add_argument(
        "--lease-overwrite-gap-ms",
        type=int,
        default=50,
        help="lease_ttl: extra wait after lease expiry before the writer upserts in place.",
    )
    parser.add_argument(
        "--lease-partition-sec",
        type=float,
        default=12.0,
        help="lease_network_partition: duration of the client network partition; "
             "must match the [fault.N] network_partition duration.",
    )
    parser.add_argument(
        "--lease-recovery-margin-sec",
        type=float,
        default=2.5,
        help="lease_network_partition: extra wait after the partition should "
             "have ended before the lease holder's post-recovery read.",
    )
    parser.add_argument(
        "--io-api",
        choices=["plain", "zcopy"],
        default="plain",
        help="plain uses put/get/put_batch/get_batch, zcopy uses put_from/get_into/batch_put_from/batch_get_into",
    )

    parser.add_argument("--numjobs", type=int, default=1)
    parser.add_argument("--iodepth", type=int, default=1)
    parser.add_argument("--batch-size", type=int, default=1)
    parser.add_argument(
        "--runtime", type=int, default=0, help="Seconds. 0 means object-count based."
    )
    parser.add_argument("--nr-objects", type=int, default=128)
    parser.add_argument("--write-objects", type=int, default=0)
    parser.add_argument(
        "--prepare-objects",
        type=int,
        default=0,
        help="Object count used by the prepare phase. 0 means reuse nr-objects.",
    )
    parser.add_argument("--object-id-start", type=int, default=0)
    parser.add_argument("--key-prefix", default="kvbench")
    parser.add_argument("--key-size", type=int, default=20)
    parser.add_argument("--value-size", type=int, default=4096)
    parser.add_argument("--rand-seed", type=int, default=1)
    parser.add_argument("--put-pct", type=int, default=40)
    parser.add_argument("--get-pct", type=int, default=40)
    parser.add_argument("--exist-pct", type=int, default=10)
    parser.add_argument("--remove-pct", type=int, default=10)
    parser.add_argument("--latency-sample-rate", type=int, default=100)
    parser.add_argument("--output-dir", default="")
    parser.add_argument(
        "--journal", choices=["none", "failures", "all"], default="failures"
    )
    parser.add_argument("--summary-json", default="")
    parser.add_argument("--tenant-id", default="default")
    parser.add_argument("--shared-total-objects", type=int, default=0,
                        help="shared keyspace global pool size for cross-node scenarios")
    parser.add_argument("--remote-read-ratio", type=float, default=0.8,
                        help="cross_node_steady_rw / tiered_cross_node_read remote key ratio")
    parser.add_argument("--join-running", action="store_true",
                        help="scale_wave_audit: dynamic client joins an already-warmed pool")
    parser.add_argument("--hotspot-objects", type=int, default=4096,
                        help="lease_contention shared hotspot key count")

    parser.add_argument("--memory-replica-num", type=int, default=1)
    parser.add_argument("--nof-replica-num", type=int, default=0)
    parser.add_argument("--dfs-replica-num", type=int, default=0)

    parser.add_argument("--verify", action="store_true")
    parser.add_argument("--pattern", default="")
    parser.add_argument(
        "--prepare-mode", choices=["auto", "none", "write"], default="auto"
    )
    parser.add_argument("--rwmixread", type=int, default=70)

    parser.add_argument(
        "--shared-role",
        choices=["writer", "reader"],
        default="writer",
        help="shared_verify only: writer writes its own id range, reader reads "
             "a range written by other clients and verifies every payload",
    )

    parser.add_argument(
        "--phase-gap-mode",
        choices=["none", "sleep", "manual", "file"],
        default="none",
    )
    parser.add_argument("--phase-gap-sec", type=int, default=0)
    parser.add_argument("--phase-gap-file", default="")
    parser.add_argument("--phase-gap-timeout-sec", type=int, default=600)
    parser.add_argument(
        "--write-wrap", action="store_true",
        help="write_perf: when the per-client write budget is exhausted before "
             "--runtime, wrap back to object-id-start and keep overwriting until "
             "the runtime deadline",
    )
    parser.add_argument(
        "--post-audit", action="store_true",
        help="after the workload (write_perf / mixed_rw) or post-fault read "
             "(write_verify_after_fault reader), inspect replica status and "
             "record scenario_data.replica_audit",
    )
    parser.add_argument(
        "--post-audit-start", type=int, default=-1,
        help="optional first object id for --post-audit; default uses the "
             "client's object-id-start",
    )
    parser.add_argument(
        "--post-audit-objects", type=int, default=0,
        help="optional object count for --post-audit; default uses nr-objects",
    )
    parser.add_argument(
        "--post-audit-settle-sec", type=float, default=0.0,
        help="mixed_rw post_audit: seconds to wait after the workload before "
             "auditing, so peers finish their own workload and key_count is stable",
    )
    parser.add_argument(
        "--post-verify-keys", type=int, default=0,
        help="write_perf post_audit: verify payload bytes of up to N evenly "
             "spaced keys after the workload and record scenario_data.post_verify",
    )
    parser.add_argument(
        "--victim-id-start", type=int, default=-1,
        help="offload_scale_in: first object id owned by the closing client",
    )
    parser.add_argument(
        "--victim-objects", type=int, default=0,
        help="offload_scale_in: number of object ids owned by the closing client",
    )
    parser.add_argument(
        "--put-crash-phase", choices=["after_rdma", "mid_rdma"],
        default="after_rdma",
        help="put_crash_after_rdma: after_rdma stops after the RDMA transfer "
             "completes; mid_rdma keeps RDMA transfers running and signals "
             "during_rdma while the transfer is still in flight",
    )
    parser.add_argument(
        "--post-fault-wait-sec", type=float, default=0.0,
        help="write_verify_after_fault/put_crash_after_rdma: seconds to wait "
             "after the sync barrier that follows fault injection",
    )
    parser.add_argument(
        "--probe-interval-sec", type=float, default=0.0,
        help="write_verify_after_fault: if > 0, probe all keys every N seconds "
             "while waiting after fault injection",
    )
    parser.add_argument("--log-level", default="INFO")
    return parser


def setup_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


@dataclass
class PhaseStats:
    name: str
    request_latencies: List[float] = field(default_factory=list)
    requests: int = 0
    successful_requests: int = 0
    failed_requests: int = 0
    kvs: int = 0
    successful_kvs: int = 0
    failed_kvs: int = 0
    misses: int = 0
    verify_failures: int = 0
    bytes_processed: int = 0
    error_counts: Counter = field(default_factory=Counter)
    # wall-clock epoch second -> {error_code: count}, excluding baseline MISS.
    # Lets the driver attribute transient isolation errors to the exact fault
    # window instead of judging one round-wide aggregate.
    error_times: dict = field(default_factory=dict)
    start_time: float = 0.0
    end_time: float = 0.0
    dataset_exhausted: bool = False
    latency_seen: int = 0
    max_latency: float = 0.0


@dataclass
class RequestResult:
    request_ok: bool
    kv_successes: int
    kv_failures: int
    bytes_processed: int = 0
    successful_object_ids: List[int] = field(default_factory=list)
    misses: int = 0
    verify_failures: int = 0
    error_counts: Counter = field(default_factory=Counter)


METADATA_OPERATIONS = ("put", "get", "exist", "remove")


def validate_operation_percentages(weights: dict) -> None:
    if set(weights) != set(METADATA_OPERATIONS):
        raise ValueError(f"operation percentages require {METADATA_OPERATIONS}")
    if any(not isinstance(value, int) or value < 0 for value in weights.values()):
        raise ValueError("operation percentages must be non-negative integers")
    if sum(weights.values()) != 100:
        raise ValueError("operation percentages must sum to 100")


def choose_metadata_operations(
    seed: int, lane: int, count: int, weights: dict
) -> List[str]:
    validate_operation_percentages(weights)
    rng = random.Random(seed + lane)
    boundaries = []
    total = 0
    for operation in METADATA_OPERATIONS:
        total += weights[operation]
        boundaries.append((total, operation))
    result = []
    for _ in range(count):
        choice = rng.randrange(100)
        result.append(
            next(operation for limit, operation in boundaries if choice < limit)
        )
    return result


class MetadataLaneModel:
    def __init__(self):
        self._present = set()

    def is_present(self, object_id: int) -> bool:
        return object_id in self._present

    def record(self, object_id: int, operation: str, success: bool) -> None:
        if not success:
            return
        if operation == "put":
            self._present.add(object_id)
        elif operation == "remove":
            self._present.discard(object_id)


def write_jsonl(path, records: Iterable[dict]) -> None:
    os.makedirs(os.path.dirname(os.fspath(path)) or ".", exist_ok=True)
    with open(path, "w", encoding="utf-8") as output:
        for record in records:
            output.write(json.dumps(record, sort_keys=True) + "\n")


def write_json_atomic(path, value: dict) -> None:
    path = os.fspath(path)
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    temporary = path + ".tmp"
    with open(temporary, "w", encoding="utf-8") as output:
        json.dump(value, output, sort_keys=True)
        output.write("\n")
    os.replace(temporary, path)


class PayloadFactory:
    def __init__(self, value_size: int, pattern: bytes):
        self.value_size = value_size
        self.pattern = pattern
        self._default_cache: dict[int, bytes] = {}
        self._pattern_payload = self._repeat(pattern) if pattern else b""

    def _repeat(self, token: bytes) -> bytes:
        repeat = (self.value_size + len(token) - 1) // len(token)
        return (token * repeat)[: self.value_size]

    def size_for(self, object_id: int) -> int:
        return self.value_size

    def build(self, object_id: int) -> bytes:
        if self.pattern:
            return self._pattern_payload
        # Embed the whole id: keying the payload on `id & 0xFF` made
        # "byte-for-byte" verify only the low 8 bits, so an object written under
        # id+256, a truncated value, or a shifted payload could still match.
        head = struct.pack("<Q", object_id)
        if self.value_size <= len(head):
            return head[:self.value_size]
        fill_byte = object_id & 0xFF
        tail = self._default_cache.get(fill_byte)
        if tail is None:
            tail = bytes([fill_byte]) * (self.value_size - len(head))
            self._default_cache[fill_byte] = tail
        return head + tail

    def verify_payload(self, object_id: int, payload: bytes) -> bool:
        return payload == self.build(object_id)


class DatasetState:
    def __init__(self, object_id_start: int):
        self.write_lock = threading.Lock()
        self.ids_lock = threading.Lock()
        self.cursor_lock = threading.Lock()
        self.next_write_id = object_id_start
        self.prepared_ids: List[int] = []
        self.written_ids: List[int] = []
        self.read_cursor = 0

    def reserve_write_ids(self, count: int, upper_bound: int) -> List[int]:
        with self.write_lock:
            if self.next_write_id >= upper_bound:
                return []
            end = min(self.next_write_id + count, upper_bound)
            ids = list(range(self.next_write_id, end))
            self.next_write_id = end
            return ids

    def reserve_write_ids_wrap(self, count: int, lower_bound: int,
                               upper_bound: int) -> List[int]:
        """Reserve ids, wrapping back to lower_bound after upper_bound.

        Used by time-based write_perf with --write-wrap so a bounded key pool
        can be overwritten continuously for the whole runtime.
        """
        with self.write_lock:
            if (self.next_write_id >= upper_bound
                    or self.next_write_id < lower_bound):
                self.next_write_id = lower_bound
            end = min(self.next_write_id + count, upper_bound)
            ids = list(range(self.next_write_id, end))
            self.next_write_id = end
            return ids

    def mark_prepared(self, ids: Iterable[int]) -> None:
        ids = tuple(ids)
        if not ids:
            return
        with self.ids_lock:
            # Concatenating tuples is O(history) per batch; a long steady-state
            # write would degrade to O(n^2).
            self.prepared_ids.extend(ids)
            self.written_ids.extend(ids)

    def mark_runtime_written(self, ids: Iterable[int]) -> None:
        ids = tuple(ids)
        if not ids:
            return
        with self.ids_lock:
            self.written_ids.extend(ids)


    def snapshot_written_ids(self) -> List[int]:
        with self.ids_lock:
            return list(self.written_ids)

    def next_read_ids(
        self,
        count: int,
        *,
        loop: bool,
        sequential: bool,
        rng,
        source: str = "written",
    ) -> List[int]:
        with self.ids_lock:
            readable_ids = (
                self.prepared_ids if source == "prepared" else self.written_ids
            )
        if not readable_ids:
            return []
        if sequential:
            with self.cursor_lock:
                result = []
                for _ in range(count):
                    if self.read_cursor >= len(readable_ids):
                        if not loop:
                            break
                        self.read_cursor = 0
                    result.append(readable_ids[self.read_cursor])
                    self.read_cursor += 1
                return result
        return [readable_ids[rng.randrange(len(readable_ids))] for _ in range(count)]


def parse_pattern(pattern_text: str) -> bytes:
    if not pattern_text:
        return b""
    if pattern_text.startswith("0x"):
        hex_text = pattern_text[2:]
        if len(hex_text) % 2 != 0:
            raise ValueError("hex pattern length must be even")
        return bytes.fromhex(hex_text)
    return pattern_text.encode("utf-8")


def make_key(prefix: str, key_size: int, object_id: int) -> str:
    suffix = f"{object_id:016d}"
    if key_size < len(suffix):
        raise ValueError(
            f"key_size={key_size} is smaller than suffix length {len(suffix)}"
        )
    prefix_space = key_size - len(suffix)
    prefix_part = prefix[:prefix_space].ljust(prefix_space, "_")
    return f"{prefix_part}{suffix}"


def _pad_payloads(payloads, count: int) -> List[Optional[bytes]]:
    """Normalize get_batch return values to exactly count entries.

    A shorter-than-requested batch must be treated as missing entries, not
    silently dropped by zip(); callers then count them as MISS/errors.
    """
    if payloads is None:
        return [None] * count  # type: ignore[list-item]
    out = list(payloads)
    if len(out) < count:
        out.extend([None] * (count - len(out)))  # type: ignore[list-item]
    return out[:count]


class StoreSession:
    def __init__(
        self,
        args: argparse.Namespace,
        lane_id: int,
        payload_factory: PayloadFactory,
        store_obj,
        replica_config,
        zcopy: Optional["ZcopyBufferView"] = None,
    ):
        self.args = args
        self.lane_id = lane_id
        self.payload_factory = payload_factory
        self.store = store_obj
        self.config = replica_config
        self._zcopy = zcopy

    def close(self) -> None:
        self._zcopy = None

    def put_ids(self, object_ids: List[int]) -> RequestResult:
        keys = [
            make_key(self.args.key_prefix, self.args.key_size, object_id)
            for object_id in object_ids
        ]
        ret_codes = self._put_keys(keys, object_ids)

        errors: Counter = Counter()
        success_ids: List[int] = []
        if self.args.io_api == "plain" and not (
            len(object_ids) == 1 and self.args.batch_size == 1
        ):
            ret = ret_codes[0]
            if ret == 0:
                success_ids.extend(object_ids)
            else:
                errors[ret] += 1
        else:
            for object_id, ret in zip(object_ids, ret_codes):
                if ret == 0:
                    success_ids.append(object_id)
                else:
                    errors[ret] += 1
        request_ok = len(success_ids) == len(object_ids)
        return RequestResult(
            request_ok=request_ok,
            kv_successes=len(success_ids),
            kv_failures=len(object_ids) - len(success_ids),
            bytes_processed=sum(self.payload_factory.size_for(oid)
                                for oid in success_ids),
            successful_object_ids=success_ids,
            error_counts=errors,
        )

    def get_ids(self, object_ids: List[int], verify: bool) -> RequestResult:
        keys = [
            make_key(self.args.key_prefix, self.args.key_size, object_id)
            for object_id in object_ids
        ]
        errors: Counter = Counter()
        kv_successes = 0
        bytes_ok = 0
        misses = 0
        verify_failures = 0
        if self.args.io_api == "plain":
            payloads = _pad_payloads(self._get_payloads_plain(keys), len(keys))
            for object_id, payload in zip(object_ids, payloads):
                if payload in (None, b""):
                    misses += 1
                    errors["MISS"] += 1
                    continue
                if verify and not self.payload_factory.verify_payload(
                    object_id, payload
                ):
                    verify_failures += 1
                    errors["VERIFY_FAIL"] += 1
                    continue
                kv_successes += 1
                bytes_ok += len(payload)
        else:
            assert self._zcopy is not None
            raw_lengths = self._get_lengths_zcopy(keys, len(object_ids))
            lengths = list(raw_lengths) if raw_lengths is not None else []
            if len(lengths) < len(object_ids):
                # A short batch result is missing entries, not a valid payload.
                short = len(object_ids) - len(lengths)
                lengths.extend([-999] * short)
            for slot, (object_id, length) in enumerate(zip(object_ids, lengths)):
                if length == -999:
                    misses += 1
                    errors["SHORT_BATCH"] += 1
                    continue
                if length < 0:
                    if self.store.is_exist(keys[slot]) == 0:
                        misses += 1
                        errors["MISS"] += 1
                    else:
                        errors[length] += 1
                    continue
                payload = self._zcopy.read_bytes(slot, length)
                if verify:
                    if length != self.payload_factory.size_for(object_id):
                        verify_failures += 1
                        errors["VERIFY_SIZE_MISMATCH"] += 1
                        continue
                    if not self.payload_factory.verify_payload(object_id, payload):
                        verify_failures += 1
                        errors["VERIFY_FAIL"] += 1
                        continue
                kv_successes += 1
                bytes_ok += length

        kv_failures = len(object_ids) - kv_successes
        return RequestResult(
            request_ok=(kv_failures == 0),
            kv_successes=kv_successes,
            kv_failures=kv_failures,
            bytes_processed=bytes_ok,
            misses=misses,
            verify_failures=verify_failures,
            error_counts=errors,
        )

    def metadata_operation(
        self, operation: str, object_id: int, expected_present: bool
    ):
        key = make_key(self.args.key_prefix, self.args.key_size, object_id)
        result_code = 0
        actual_present = expected_present
        bytes_processed = 0
        success = False
        verify_failures = 0

        if operation == "put":
            payload = self.payload_factory.build(object_id)
            result_code = self.store.put(key, payload, config=self.config)
            # Do not trust the return code alone: a put that reports 0 but leaves
            # nothing behind used to count as success (the old code short-circuited
            # on result_code == 0 and never asked the store).
            existence_result = self.store.is_exist(key)
            actual_present = existence_result == 1
            success = actual_present and (result_code == 0 or expected_present)
            if existence_result < 0:
                result_code = existence_result
            bytes_processed = len(payload) if success else 0
        elif operation == "get":
            payload = self.store.get(key)
            actual_present = payload not in (None, b"")
            if actual_present:
                if not self.payload_factory.verify_payload(object_id, payload):
                    success = False
                    verify_failures = 1
                    result_code = "VERIFY_FAIL"
                elif not expected_present:
                    success = False
                    result_code = "PRESENCE_MISMATCH"
                else:
                    success = True
            else:
                # None is ambiguous: a real miss (is_exist == 0) or a transport
                # error (negative code). Treating every None as a correct MISS
                # turned failed reads into passes.
                existence_result = self.store.is_exist(key)
                if existence_result < 0:
                    success = False
                    result_code = existence_result
                else:
                    success = (existence_result == 0 and not expected_present)
                    if not success:
                        result_code = "PRESENCE_MISMATCH"
            bytes_processed = len(payload) if actual_present else 0
        elif operation == "exist":
            result_code = self.store.is_exist(key)
            actual_present = result_code == 1
            success = result_code >= 0 and actual_present == expected_present
        elif operation == "remove":
            result_code = self.store.remove(key)
            existence_result = self.store.is_exist(key)
            actual_present = existence_result == 1
            success = existence_result == 0 and (
                result_code == 0 or not expected_present
            )
            if existence_result < 0:
                result_code = existence_result
        else:
            raise ValueError(f"unsupported metadata operation: {operation}")

        errors = Counter()
        if not success:
            errors[result_code] += 1
        return (
            RequestResult(
                request_ok=success,
                kv_successes=int(success),
                kv_failures=int(not success),
                bytes_processed=bytes_processed,
                verify_failures=verify_failures,
                error_counts=errors,
            ),
            actual_present,
            result_code,
        )

    def _put_keys(self, keys: List[str], object_ids: List[int]) -> List[int]:
        values = [self.payload_factory.build(object_id) for object_id in object_ids]
        if self.args.io_api == "plain":
            if len(object_ids) == 1 and self.args.batch_size == 1:
                return [self.store.put(keys[0], values[0], config=self.config)]
            return [self.store.put_batch(keys, values, config=self.config)]

        assert self._zcopy is not None
        ptrs = self._zcopy.fill_write_buffers(values)
        sizes = [len(value) for value in values]
        if len(object_ids) == 1 and self.args.batch_size == 1:
            return [self.store.put_from(keys[0], ptrs[0], sizes[0], config=self.config)]
        return list(self.store.batch_put_from(keys, ptrs, sizes, config=self.config))

    def _get_payloads_plain(self, keys: List[str]) -> List[bytes]:
        if len(keys) == 1 and self.args.batch_size == 1:
            return [self.store.get(keys[0])]
        return list(self.store.get_batch(keys))

    def _get_lengths_zcopy(self, keys: List[str], slot_count: int) -> List[int]:
        assert self._zcopy is not None
        ptrs = self._zcopy.prepare_read_buffers(slot_count)
        sizes = [self.args.value_size] * slot_count
        if slot_count == 1 and self.args.batch_size == 1:
            return [self.store.get_into(keys[0], ptrs[0], sizes[0])]
        return list(self.store.batch_get_into(keys, ptrs, sizes))


class ZcopyBufferPool:
    def __init__(
        self,
        store_obj,
        buffer_pool,
        value_size: int,
        slots: int,
        local_buffer_size: int,
        external: bool = False,
    ):
        self.store = store_obj
        self.external = external
        self.value_size = value_size
        self.slots = slots
        self.total_size = self.value_size * self.slots
        self._pool = None
        self._lease = None
        self._external = None
        self.base_ptr = 0

        if external:
            # Store-RS tracks put_from buffers in a tenant-scoped registration
            # table, and its local scratch pool is already registered with the
            # transfer engine. Allocate and register a dedicated region.
            self._external = ctypes.create_string_buffer(self.total_size)
            self.base_ptr = ctypes.addressof(self._external)
            ret = self.store.register_buffer(self.base_ptr, self.total_size)
            if ret != 0:
                self.base_ptr = 0
                self._external = None
                raise RuntimeError(f"register_buffer failed: {ret}")
            return

        if self.total_size > local_buffer_size:
            raise ValueError(
                "zcopy pool requires "
                f"{self.total_size} bytes, but --local-buffer-size is "
                f"{local_buffer_size}; increase --local-buffer-size"
            )
        self._pool = buffer_pool(self.store, max_bytes=local_buffer_size, max_regions=1)
        try:
            self._lease = self._pool.acquire(self.total_size, block=False)
        except Exception:
            self._pool.close()
            self._pool = None
            raise
        self.base_ptr = self._lease.ptr

    def close(self) -> None:
        if self.external:
            if self.base_ptr:
                try:
                    self.store.unregister_buffer(self.base_ptr)
                except Exception:
                    LOG.debug("unregister_buffer failed", exc_info=True)
            self.base_ptr = 0
            self._external = None
            return
        self.base_ptr = 0
        if self._lease is not None:
            self._lease.release()
            self._lease = None
        if self._pool is not None:
            self._pool.close()
            self._pool = None

    def slot_ptr(self, slot: int) -> int:
        if slot < 0 or slot >= self.slots:
            raise IndexError(f"zcopy slot {slot} is out of range [0, {self.slots})")
        return self.base_ptr + slot * self.value_size


class ZcopyBufferView:
    def __init__(self, pool: ZcopyBufferPool, slot_offset: int, slots: int):
        self.pool = pool
        self.slot_offset = slot_offset
        self.slots = slots

    def _slot_ptr(self, slot: int) -> int:
        if slot < 0 or slot >= self.slots:
            raise IndexError(
                f"zcopy view slot {slot} is out of range [0, {self.slots})"
            )
        return self.pool.slot_ptr(self.slot_offset + slot)

    def fill_write_buffers(self, payloads: List[bytes]) -> List[int]:
        ptrs: List[int] = []
        for slot, payload in enumerate(payloads):
            if len(payload) > self.pool.value_size:
                raise ValueError(
                    f"Payload size {len(payload)} exceeds slot size {self.pool.value_size}"
                )
            ptr = self._slot_ptr(slot)
            ctypes.memmove(ptr, payload, len(payload))
            ptrs.append(ptr)
        return ptrs

    def prepare_read_buffers(self, slot_count: int) -> List[int]:
        ptrs: List[int] = []
        for slot in range(slot_count):
            ptr = self._slot_ptr(slot)
            ctypes.memset(ptr, 0, self.pool.value_size)
            ptrs.append(ptr)
        return ptrs

    def read_bytes(self, slot: int, size: int) -> bytes:
        if size > self.pool.value_size:
            raise ValueError(
                f"Read size {size} exceeds slot size {self.pool.value_size}"
            )
        return ctypes.string_at(self._slot_ptr(slot), size)


class StoreRuntime:
    def __init__(self, args: argparse.Namespace, lane_count: int):
        self.lane_count = lane_count
        self.is_rs = args.store_backend == "rs"
        self.module = load_store_module(args.store_backend)
        self.store = self.module.MooncakeDistributedStore()
        setup_ret = self._setup(args)
        if setup_ret != 0:
            raise RuntimeError(f"setup failed: {setup_ret}")
        self.replica_config = self._replica_config(args)

        self.zcopy_pool: Optional[ZcopyBufferPool] = None
        if args.io_api == "zcopy":
            slots = max(1, args.batch_size) * lane_count
            self.zcopy_pool = ZcopyBufferPool(
                self.store,
                self.module.BufferPool,
                args.value_size,
                slots,
                args.local_buffer_size,
                external=self.is_rs,
            )

    def _replica_config(self, args: argparse.Namespace):
        config = self.module.ReplicateConfig()
        config.replica_num = args.memory_replica_num
        # Store-RS exposes only replica_num; NoF and DFS are C++ only.
        if hasattr(config, "nof_replica_num"):
            config.nof_replica_num = args.nof_replica_num
        if hasattr(config, "dfs_replica_num"):
            config.dfs_replica_num = args.dfs_replica_num
        return config

    def _setup(self, args: argparse.Namespace) -> int:
        if self.is_rs:
            LOG.info(
                "store-rs setup: metadata_url=%s transport_metadata_url=%s "
                "keyspace=%s route_control=%s replica_count=%d",
                args.rs_metadata_url,
                args.rs_transport_metadata_url,
                args.rs_keyspace or "<default>",
                args.rs_route_control,
                args.memory_replica_num,
            )
            return self.store.setup(
                args.local_hostname,
                args.rs_transport_metadata_url,
                args.global_segment_size,
                args.local_buffer_size,
                args.protocol,
                args.device_name,
                args.rs_metadata_url,
                tenant=args.tenant_id,
                replica_count=args.memory_replica_num,
                keyspace=args.rs_keyspace or None,
                route_control=args.rs_route_control,
            )
        LOG.info(
            "cpp store setup: metadata_server=%s master=%s protocol=%s",
            args.metadata_server,
            args.master_server,
            args.protocol,
        )
        return self.store.setup(
            args.local_hostname,
            args.metadata_server,
            args.global_segment_size,
            args.local_buffer_size,
            args.protocol,
            args.device_name,
            args.master_server,
            enable_ssd_offload=args.enable_ssd_offload,
            ssd_offload_path=args.ssd_offload_path,
        )

    def make_session(
        self,
        args: argparse.Namespace,
        lane_id: int,
        payload_factory: PayloadFactory,
    ) -> StoreSession:
        zcopy_view: Optional[ZcopyBufferView] = None
        if self.zcopy_pool is not None:
            slots_per_lane = max(1, args.batch_size)
            zcopy_view = ZcopyBufferView(
                self.zcopy_pool, lane_id * slots_per_lane, slots_per_lane
            )
        return StoreSession(
            args,
            lane_id,
            payload_factory,
            self.store,
            self.replica_config,
            zcopy_view,
        )

    def close(self) -> None:
        if self.zcopy_pool is not None:
            self.zcopy_pool.close()
            self.zcopy_pool = None
        if hasattr(self.store, "close"):
            try:
                self.store.close()
            except Exception:
                LOG.debug("shared store close failed", exc_info=True)
        elif hasattr(self.store, "tearDownAll"):
            try:
                self.store.tearDownAll()
            except Exception:
                LOG.debug("shared tearDownAll failed", exc_info=True)


def summarize_backend(args: argparse.Namespace) -> dict:
    """Describe the backend and workload settings needed to reproduce a run."""
    common = {
        "protocol": args.protocol,
        "tenant": args.tenant_id,
        "replica_num": args.memory_replica_num,
        "global_segment_size": args.global_segment_size,
        "local_buffer_size": args.local_buffer_size,
    }
    if args.store_backend == "rs":
        return {
            "store": "rs",
            "metadata": args.rs_metadata_url,
            "transport_metadata": args.rs_transport_metadata_url,
            "routing": args.rs_route_control,
            "keyspace": args.rs_keyspace or None,
            **common,
        }
    return {
        "store": "cpp",
        "metadata_server": args.metadata_server,
        "master_server": args.master_server,
        "routing": "master",
        "keyspace": None,
        **common,
    }


def merge_stats(name: str, stats_list: List[PhaseStats]) -> PhaseStats:
    merged = PhaseStats(name=name)
    if not stats_list:
        return merged
    merged.start_time = min(
        (s.start_time for s in stats_list if s.start_time), default=0.0
    )
    merged.end_time = max((s.end_time for s in stats_list if s.end_time), default=0.0)
    for stats in stats_list:
        merged.request_latencies.extend(stats.request_latencies)
        merged.latency_seen += stats.latency_seen
        merged.max_latency = max(merged.max_latency, stats.max_latency)
        merged.requests += stats.requests
        merged.successful_requests += stats.successful_requests
        merged.failed_requests += stats.failed_requests
        merged.kvs += stats.kvs
        merged.successful_kvs += stats.successful_kvs
        merged.failed_kvs += stats.failed_kvs
        merged.misses += stats.misses
        merged.verify_failures += stats.verify_failures
        merged.bytes_processed += stats.bytes_processed
        merged.error_counts.update(stats.error_counts)
        for sec, row in (stats.error_times or {}).items():
            dst = merged.error_times.setdefault(sec, {})
            for code, cnt in row.items():
                dst[code] = dst.get(code, 0) + int(cnt)
        merged.dataset_exhausted = merged.dataset_exhausted or stats.dataset_exhausted
    return merged


def percentile(values: List[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    rank = (len(ordered) - 1) * p
    low = math.floor(rank)
    high = math.ceil(rank)
    if low == high:
        return ordered[low]
    return ordered[low] + (ordered[high] - ordered[low]) * (rank - low)


def summarize_stats(stats: PhaseStats) -> dict:
    duration = max(stats.end_time - stats.start_time, 0.0)
    return {
        "requests": stats.requests,
        "successful_requests": stats.successful_requests,
        "failed_requests": stats.failed_requests,
        "kvs": stats.kvs,
        "successful_kvs": stats.successful_kvs,
        "failed_kvs": stats.failed_kvs,
        "misses": stats.misses,
        "verify_failures": stats.verify_failures,
        "bytes": stats.bytes_processed,
        "duration_sec": duration,
        "req_per_sec": (stats.requests / duration) if duration > 0 else 0.0,
        "kv_per_sec": (stats.kvs / duration) if duration > 0 else 0.0,
        "MiB_per_sec": (stats.bytes_processed / duration / (1024 * 1024))
        if duration > 0
        else 0.0,
        "lat_mean_ms": statistics.mean(stats.request_latencies) * 1000
        if stats.request_latencies
        else 0.0,
        "lat_p50_ms": percentile(stats.request_latencies, 0.50) * 1000,
        "lat_p95_ms": percentile(stats.request_latencies, 0.95) * 1000,
        "lat_p99_ms": percentile(stats.request_latencies, 0.99) * 1000,
        "lat_max_ms": stats.max_latency * 1000,
        "latency_samples": len(stats.request_latencies),
        "dataset_exhausted": stats.dataset_exhausted,
        "error_counts": dict(stats.error_counts),
        "error_times": {
            str(sec): dict(row)
            for sec, row in sorted((stats.error_times or {}).items())
        },
    }


def log_phase_stats(stats: PhaseStats) -> None:
    summary = summarize_stats(stats)
    LOG.info("=== phase %s ===", stats.name)
    LOG.info(
        "requests=%d successful_requests=%d failed_requests=%d kvs=%d successful_kvs=%d failed_kvs=%d",
        summary["requests"],
        summary["successful_requests"],
        summary["failed_requests"],
        summary["kvs"],
        summary["successful_kvs"],
        summary["failed_kvs"],
    )
    LOG.info(
        "misses=%d verify_failures=%d bytes=%d duration=%.3fs req/s=%.2f kv/s=%.2f MiB/s=%.2f",
        summary["misses"],
        summary["verify_failures"],
        summary["bytes"],
        summary["duration_sec"],
        summary["req_per_sec"],
        summary["kv_per_sec"],
        summary["MiB_per_sec"],
    )
    LOG.info(
        "lat_mean=%.3fms lat_p50=%.3fms lat_p95=%.3fms lat_p99=%.3fms lat_max=%.3fms dataset_exhausted=%s",
        summary["lat_mean_ms"],
        summary["lat_p50_ms"],
        summary["lat_p95_ms"],
        summary["lat_p99_ms"],
        summary["lat_max_ms"],
        summary["dataset_exhausted"],
    )
    if summary["error_counts"]:
        LOG.info("errors=%s", summary["error_counts"])


class BenchmarkRunner:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.pattern = parse_pattern(args.pattern)
        self.payload_factory = PayloadFactory(args.value_size, self.pattern)
        self.dataset = DatasetState(args.object_id_start)
        self.lane_count = args.numjobs * args.iodepth
        self._sessions: Optional[List[StoreSession]] = None
        self._runtime: Optional[StoreRuntime] = None
        self._journal_records: List[List[dict]] = [[] for _ in range(self.lane_count)]
        self.scenario_data: dict = {}
        self._graceful_closed = False
        self._validate_args()

    def _validate_args(self) -> None:
        if self.args.numjobs <= 0 or self.args.iodepth <= 0:
            raise ValueError("numjobs and iodepth must be > 0")
        if self.args.batch_size <= 0:
            raise ValueError("batch-size must be > 0")
        if self.args.value_size <= 0:
            raise ValueError("value-size must be > 0")
        if self.args.key_size <= 0:
            raise ValueError("key-size must be > 0")
        if self.args.nr_objects <= 0:
            raise ValueError("nr-objects must be > 0")
        if self.args.write_objects < 0:
            raise ValueError("write-objects must be >= 0")
        if self.args.prepare_objects < 0:
            raise ValueError("prepare-objects must be >= 0")
        if self.args.rwmixread < 0 or self.args.rwmixread > 100:
            raise ValueError("rwmixread must be within [0, 100]")
        validate_operation_percentages(
            {
                "put": self.args.put_pct,
                "get": self.args.get_pct,
                "exist": self.args.exist_pct,
                "remove": self.args.remove_pct,
            }
        )
        if self.args.latency_sample_rate <= 0:
            raise ValueError("latency-sample-rate must be > 0")
        if self.args.tenant_id != "default":
            raise ValueError("only --tenant-id=default is currently supported")
        if (self.args.verify and not self.pattern
                and self.args.scenario != "mixed_rw"):
            raise ValueError("verify mode currently requires --pattern")
        if (
            self.args.memory_replica_num == 0
            and self.args.nof_replica_num == 0
            and self.args.dfs_replica_num == 0
        ):
            raise ValueError("at least one memory, NoF, or DFS replica is required")
        if self.args.store_backend == "rs":
            if not self.args.rs_metadata_url:
                raise ValueError("rs backend requires --rs-metadata-url")
            if self.args.nof_replica_num != 0:
                raise ValueError("rs backend does not support --nof-replica-num")
        if self.args.phase_gap_mode == "sleep" and self.args.phase_gap_sec <= 0:
            raise ValueError("phase-gap-sec must be > 0 when phase-gap-mode=sleep")
        if self.args.phase_gap_mode == "file" and not self.args.phase_gap_file:
            raise ValueError("phase-gap-file must be set when phase-gap-mode=file")
        if self.args.scenario in ("mixed_rw", "steady_rw") and self.args.runtime <= 0:
            raise ValueError("%s requires --runtime > 0" % self.args.scenario)
        if (self._scenario_has_write()
                and self.args.io_api == "zcopy"
                and self.args.value_size % 64 != 0):
            raise ValueError(
                "zcopy requires value-size to be 64B aligned; "
                "use io_api = plain for unaligned values"
            )
        if self.args.scenario in ("offload_conservation", "offload_scale_in",
                                  "eviction_with_offload_tiering"):
            if not self.args.enable_ssd_offload:
                raise ValueError(
                    "%s requires --enable-ssd-offload" % self.args.scenario)
            if (not self.args.ssd_offload_path
                    or not os.path.isabs(self.args.ssd_offload_path)):
                raise ValueError(
                    "%s requires an absolute --ssd-offload-path"
                    % self.args.scenario)
        if getattr(self.args, "post_verify_keys", 0) < 0:
            raise ValueError("post-verify-keys must be >= 0")
        if self.args.scenario in ("lease_ttl", "lease_network_partition"):
            if self.args.lease_ttl_ms <= 0:
                raise ValueError("%s requires --lease-ttl-ms > 0"
                                 % self.args.scenario)
            if self.args.io_api != "zcopy":
                raise ValueError("%s requires io_api = zcopy"
                                 % self.args.scenario)
            if self.args.value_size < 4096:
                raise ValueError("%s requires value_size >= 4096"
                                 % self.args.scenario)
        if self.args.scenario == "lease_ttl":
            if self.args.lease_overwrite_gap_ms < 0:
                raise ValueError("lease_ttl requires --lease-overwrite-gap-ms >= 0")
        if self.args.scenario == "lease_network_partition":
            if self.args.lease_partition_sec <= 0:
                raise ValueError(
                    "lease_network_partition requires --lease-partition-sec > 0")
            if self.args.lease_recovery_margin_sec < 0:
                raise ValueError(
                    "lease_network_partition requires "
                    "--lease-recovery-margin-sec >= 0")
        if getattr(self.args, "post_fault_wait_sec", 0.0) < 0:
            raise ValueError("post-fault-wait-sec must be >= 0")
        if getattr(self.args, "probe_interval_sec", 0.0) < 0:
            raise ValueError("probe-interval-sec must be >= 0")
        if self.args.scenario == "put_crash_after_rdma":
            if self.args.io_api != "zcopy":
                raise ValueError("put_crash_after_rdma requires io_api = zcopy")
            if getattr(self.args, "put_crash_phase", "after_rdma") == "mid_rdma":
                if self.args.value_size < 1024 * 1024:
                    raise ValueError(
                        "put_crash_after_rdma mid_rdma needs a large value_size "
                        "(>= 1MiB) so the RDMA transfer window is observable")
        if getattr(self.args, "eviction_min_disk_only_ratio", 0.0) < 0:
            raise ValueError("eviction-min-disk-only-ratio must be >= 0")
        if getattr(self.args, "reader_timeout_sec", 1.0) <= 0:
            raise ValueError("reader-timeout-sec must be > 0")
        if self.args.scenario == "byte_watermark_eviction":
            if self.args.io_api != "zcopy":
                raise ValueError("byte_watermark_eviction requires io_api = zcopy "
                                 "(reader uses get_into with registered buffers)")
        if getattr(self.args, "post_audit_settle_sec", 0.0) < 0:
            raise ValueError("post-audit-settle-sec must be >= 0")
        if getattr(self.args, "post_audit_objects", 0) < 0:
            raise ValueError("post-audit-objects must be >= 0")
        make_key(self.args.key_prefix, self.args.key_size, self.args.object_id_start)

    def _scenario_has_write(self) -> bool:
        return self.args.scenario in {
            "verify_write",
            "fill",
            "write_perf",
            "mixed_rw",
            "mixed_metadata",
            "remove_perf",
            "shared_verify",
            "allocation_strategy",
            "namespace_isolation",
            "offload_conservation",
            "offload_scale_in",
            "eviction_with_offload_tiering",
            "lease_ttl",
            "lease_network_partition",
            "replica_verify",
            "steady_rw",
            "write_verify_after_fault",
            "put_crash_after_rdma",
            "byte_watermark_eviction",
            "cross_node_steady_rw",
            "lease_contention",
            "tiered_cross_node_read",
            "scale_wave_audit",
        }

    def _write_budget(self) -> int:
        return (
            self.args.write_objects
            if self.args.write_objects > 0
            else self.args.nr_objects
        )

    def _prepare_budget(self) -> int:
        return (
            self.args.prepare_objects
            if self.args.prepare_objects > 0
            else self.args.nr_objects
        )

    def _make_sessions(self) -> List[StoreSession]:
        if self._sessions is None:
            self._runtime = StoreRuntime(self.args, self.lane_count)
            self._sessions = [
                self._runtime.make_session(self.args, lane_id, self.payload_factory)
                for lane_id in range(self.lane_count)
            ]
        return self._sessions

    def close(self) -> None:
        if self._sessions is not None:
            for session in self._sessions:
                session.close()
            self._sessions = None
        if self._runtime is not None:
            self._runtime.close()
            self._runtime = None

    def _phase_gap(self, label: str) -> None:
        mode = self.args.phase_gap_mode
        if mode == "none":
            return
        LOG.info("phase gap before %s, mode=%s", label, mode)
        if mode == "sleep":
            LOG.info("sleeping %d seconds before %s", self.args.phase_gap_sec, label)
            time.sleep(self.args.phase_gap_sec)
            return
        if mode == "manual":
            input(
                f"phase '{label}' is waiting, finish external operations then press Enter to continue..."
            )
            return
        deadline = time.time() + self.args.phase_gap_timeout_sec
        while time.time() < deadline:
            if os.path.exists(self.args.phase_gap_file):
                LOG.info(
                    "detected phase gap file %s, continuing to %s",
                    self.args.phase_gap_file,
                    label,
                )
                return
            time.sleep(1.0)
        raise TimeoutError(
            f"timed out waiting for phase gap file {self.args.phase_gap_file}"
        )

    def _sync_enabled(self) -> bool:
        return bool(
            os.environ.get("MCS_SYNC_DIR")
            and os.environ.get("MCS_SYNC_CLIENT_ID")
        )

    def _post_audit_allowed(self) -> bool:
        """Gate post_audit on an optional actor client when several clients run.

        Without MCS_POST_AUDIT_ACTOR every client that requests an audit does
        it (standalone / existing writer-only behavior). With the env set, only
        that sync-client id records replica_audit, so an observer can audit the
        shared key range once without duplicating the counts.
        """
        actor = os.environ.get("MCS_POST_AUDIT_ACTOR", "").strip()
        if not actor:
            return True
        cid = os.environ.get("MCS_SYNC_CLIENT_ID", "").strip()
        if cid and cid != actor:
            return False
        return True

    def _barrier(self, point: str) -> None:
        """Wait at a scenario-internal cross-node phase boundary.

        Sync is enabled only when the driver injects MCS_SYNC_DIR and
        MCS_SYNC_CLIENT_ID for a multi-client round; a standalone bench run
        is a no-op. Each client writes `<point>.ready.<id>` in its node-local
        sync dir and waits for `<point>.go`. On a failed peer the driver writes
        `<point>.abort` so waiters fail fast instead of hanging.
        """
        sync_dir = os.environ.get("MCS_SYNC_DIR")
        client_id = os.environ.get("MCS_SYNC_CLIENT_ID")
        if not sync_dir or not client_id:
            LOG.debug("cross-node sync not configured, skipping point=%s", point)
            return
        timeout_sec = int(os.environ.get("MCS_SYNC_TIMEOUT_SEC", "120"))
        os.makedirs(sync_dir, exist_ok=True)
        ready_path = os.path.join(
            sync_dir, "%s.ready.%s" % (point, client_id)
        )
        go_path = os.path.join(sync_dir, "%s.go" % point)
        abort_path = os.path.join(sync_dir, "%s.abort" % point)
        tmp_path = "%s.tmp.%d" % (ready_path, os.getpid())
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(
                {
                    "point": point,
                    "id": client_id,
                    "pid": os.getpid(),
                    "ts": time.time(),
                },
                f,
            )
        os.replace(tmp_path, ready_path)
        LOG.info("sync ready point=%s id=%s", point, client_id)
        deadline = time.time() + timeout_sec
        while True:
            if os.path.exists(abort_path):
                raise RuntimeError(
                    "sync aborted at point=%s id=%s "
                    "(a peer failed before reaching the barrier)"
                    % (point, client_id)
                )
            if os.path.exists(go_path):
                break
            if time.time() >= deadline:
                raise TimeoutError(
                    "timed out waiting for sync go file %s (point=%s, id=%s)"
                    % (go_path, point, client_id)
                )
            time.sleep(0.02)
        LOG.info("sync released point=%s id=%s", point, client_id)

    def _sync_announce(self, point: str) -> None:
        """Publish a ready marker without waiting for `go`.

        Used by offload_scale_in: after every client enters its continuous
        phase the driver triggers grace_close (at_sync=running) while clients
        keep running instead of blocking at a barrier.
        """
        sync_dir = os.environ.get("MCS_SYNC_DIR")
        client_id = os.environ.get("MCS_SYNC_CLIENT_ID")
        if not sync_dir or not client_id:
            return
        os.makedirs(sync_dir, exist_ok=True)
        ready_path = os.path.join(sync_dir, "%s.ready.%s" % (point, client_id))
        tmp_path = "%s.tmp.%d" % (ready_path, os.getpid())
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(
                {
                    "point": point,
                    "id": client_id,
                    "pid": os.getpid(),
                    "ts": time.time(),
                    "announce_only": True,
                },
                f,
            )
        os.replace(tmp_path, ready_path)
        LOG.info("sync announced point=%s id=%s", point, client_id)

    def _run_threads(
        self,
        phase_name: str,
        worker_builder: Callable[[StoreSession, int], Callable[[PhaseStats], None]],
    ) -> PhaseStats:
        sessions = self._make_sessions()
        per_lane_stats: List[Optional[PhaseStats]] = [None] * self.lane_count
        threads: List[threading.Thread] = []
        errors: List[Optional[BaseException]] = [None] * self.lane_count

        def runner(index: int, session: StoreSession) -> None:
            stats = PhaseStats(name=f"{phase_name}/lane{index}")
            stats.start_time = time.perf_counter()
            try:
                worker_builder(session, index)(stats)
            except BaseException as exc:
                errors[index] = exc
                return
            stats.end_time = time.perf_counter()
            per_lane_stats[index] = stats

        for lane_id, session in enumerate(sessions):
            thread = threading.Thread(
                target=runner,
                args=(lane_id, session),
                name=f"{phase_name}-lane{lane_id}",
            )
            threads.append(thread)
            thread.start()

        # Poll instead of one blocking join per thread: the main thread must
        # stay responsive to signals (SIGUSR1 graceful close) while it waits.
        while any(thread.is_alive() for thread in threads):
            for thread in threads:
                thread.join(timeout=0.1)

        # Join every lane before allowing the caller to release shared buffers.
        for lane_id, error in enumerate(errors):
            if error is not None:
                raise RuntimeError(f"{phase_name} lane {lane_id} failed") from error

        merged = merge_stats(phase_name, [s for s in per_lane_stats if s is not None])
        log_phase_stats(merged)
        return merged

    def _record(
        self, stats: PhaseStats, latency: float, request: RequestResult, kv_count: int
    ) -> None:
        # Track the true worst-case latency on every request, independent of
        # the percentile sampling rate below.
        if latency > stats.max_latency:
            stats.max_latency = latency
        if (
            self.args.runtime <= 0
            or stats.latency_seen % self.args.latency_sample_rate == 0
        ):
            stats.request_latencies.append(latency)
        stats.latency_seen += 1
        stats.requests += 1
        stats.kvs += kv_count
        if request.request_ok:
            stats.successful_requests += 1
        else:
            stats.failed_requests += 1
        stats.successful_kvs += request.kv_successes
        stats.failed_kvs += request.kv_failures
        stats.misses += request.misses
        stats.verify_failures += request.verify_failures
        stats.bytes_processed += request.bytes_processed
        # Error codes come back from C++ as ints; the MISS the bench adds itself
        # is a str. Mixing them makes json.dump(sort_keys=True) raise TypeError.
        errs = dict((str(k), v) for k, v in request.error_counts.items())
        stats.error_counts.update(errs)
        # Record non-MISS error timing sparsely (only seconds that saw an
        # error) so a multi-fault round can be judged per fault window.
        timed = dict((k, int(v)) for k, v in errs.items()
                     if k != "MISS" and int(v) > 0)
        if timed:
            sec = int(time.time())
            row = stats.error_times.get(sec)
            if row is None:
                row = stats.error_times[sec] = {}
            for k, v in timed.items():
                row[k] = row.get(k, 0) + v

    def _run_metadata_operations(
        self, phase_name: str, operations_by_lane
    ) -> PhaseStats:
        def worker(session: StoreSession, lane_id: int) -> Callable[[PhaseStats], None]:
            def run(stats: PhaseStats) -> None:
                model = MetadataLaneModel()
                for op_id, (operation, object_id) in enumerate(
                    operations_by_lane(lane_id)
                ):
                    expected_present = model.is_present(object_id)
                    invoke_ns = time.time_ns()
                    start = time.perf_counter()
                    result, actual_present, result_code = session.metadata_operation(
                        operation, object_id, expected_present
                    )
                    return_ns = time.time_ns()
                    self._record(
                        stats,
                        time.perf_counter() - start,
                        result,
                        1,
                    )
                    model.record(object_id, operation, result.request_ok)
                    if self.args.journal == "all" or (
                        self.args.journal == "failures" and not result.request_ok
                    ):
                        self._journal_records[lane_id].append(
                            {
                                "schema_version": 1,
                                "op_id": op_id,
                                "lane": lane_id,
                                "op": operation,
                                "object_id": object_id,
                                "key": make_key(
                                    self.args.key_prefix,
                                    self.args.key_size,
                                    object_id,
                                ),
                                "invoke_ns": invoke_ns,
                                "return_ns": return_ns,
                                "result": result_code,
                                "ok": result.request_ok,
                                "expected_present": expected_present,
                                "actual_present": actual_present,
                            }
                        )

            return run

        return self._run_threads(phase_name, worker)

    def _mixed_metadata(self) -> PhaseStats:
        weights = {
            "put": self.args.put_pct,
            "get": self.args.get_pct,
            "exist": self.args.exist_pct,
            "remove": self.args.remove_pct,
        }

        def operations(lane_id: int):
            object_ids = list(
                range(
                    self.args.object_id_start + lane_id,
                    self.args.object_id_start + self.args.nr_objects,
                    self.lane_count,
                )
            )
            if not object_ids:
                return []
            count = len(object_ids)
            choices = choose_metadata_operations(
                self.args.rand_seed, lane_id, count, weights
            )
            return [
                (operation, object_ids[index % len(object_ids)])
                for index, operation in enumerate(choices)
            ]

        return self._run_metadata_operations("mixed_metadata", operations)

    def _remove_prepared(self) -> PhaseStats:
        object_ids = self.dataset.snapshot_written_ids()

        def operations(lane_id: int):
            return [
                ("remove", object_id)
                for index, object_id in enumerate(object_ids)
                if index % self.lane_count == lane_id
            ]

        return self._run_metadata_operations("remove_perf", operations)

    def write_outputs(self, phases: List[PhaseStats]) -> None:
        records = sorted(
            (record for lane in self._journal_records for record in lane),
            key=lambda record: (
                record["invoke_ns"],
                record["lane"],
                record["op_id"],
            ),
        )
        if self.args.output_dir:
            os.makedirs(self.args.output_dir, exist_ok=True)
        if self.args.journal != "none" and self.args.output_dir:
            write_jsonl(os.path.join(self.args.output_dir, "journal.jsonl"), records)
        summary_path = self.args.summary_json
        if not summary_path and self.args.output_dir:
            summary_path = os.path.join(self.args.output_dir, "summary.json")
        if summary_path:
            overall = merge_stats("overall", phases)
            write_json_atomic(
                summary_path,
                {
                    "schema_version": 1,
                    "scenario": self.args.scenario,
                    "backend": summarize_backend(self.args),
                    "ok": overall.failed_kvs == 0 and overall.verify_failures == 0,
                    "phases": {phase.name: summarize_stats(phase) for phase in phases},
                    "overall": summarize_stats(overall),
                    # Shared-keyspace evidence: the driver checks that every process
                    # agreed on prefix / key_size / tenant and that the written ranges
                    # tile [0, nr) without gaps, so a silently wrong range cannot pass.
                    "keyspace": {
                        "role": self.args.shared_role,
                        "key_prefix": self.args.key_prefix,
                        "key_size": self.args.key_size,
                        "tenant": self.args.tenant_id,
                        "object_id_start": self.args.object_id_start,
                        "nr_objects": self.args.nr_objects,
                        "key_first": make_key(
                            self.args.key_prefix, self.args.key_size,
                            self.args.object_id_start),
                        "key_last": make_key(
                            self.args.key_prefix, self.args.key_size,
                            self.args.object_id_start
                            + max(0, self.args.nr_objects - 1)),
                    },
                    "journal_records": len(records),
                    "scenario_data": self.scenario_data,
                },
            )

    def _run_fixed_write(
        self,
        phase_name: str,
        total_objects: int,
        *,
        strict: bool,
        write_scope: str = "runtime",
    ) -> PhaseStats:
        write_upper = self.dataset.next_write_id + total_objects

        def worker(
            session: StoreSession, _lane_id: int
        ) -> Callable[[PhaseStats], None]:
            def run(stats: PhaseStats) -> None:
                while True:
                    object_ids = self.dataset.reserve_write_ids(
                        self.args.batch_size, write_upper
                    )
                    if not object_ids:
                        break
                    start = time.perf_counter()
                    result = session.put_ids(object_ids)
                    latency = time.perf_counter() - start
                    self._record(stats, latency, result, len(object_ids))
                    if result.successful_object_ids:
                        if write_scope == "prepared":
                            self.dataset.mark_prepared(result.successful_object_ids)
                        else:
                            self.dataset.mark_runtime_written(
                                result.successful_object_ids
                            )

            return run

        stats = self._run_threads(phase_name, worker)
        expected = total_objects
        if stats.successful_kvs < expected:
            stats.dataset_exhausted = True
        if strict and (stats.failed_kvs > 0 or stats.successful_kvs != expected):
            raise RuntimeError(
                f"{phase_name} strict write failed: expected {expected} objects, "
                f"got success={stats.successful_kvs}, failed={stats.failed_kvs}"
            )
        return stats

    def _run_time_based_write(self, phase_name: str, total_objects: int) -> PhaseStats:
        deadline = time.time() + self.args.runtime
        write_upper = self.dataset.next_write_id + total_objects
        stop_event = threading.Event()

        def worker(
            session: StoreSession, _lane_id: int
        ) -> Callable[[PhaseStats], None]:
            def run(stats: PhaseStats) -> None:
                while time.time() < deadline and not stop_event.is_set():
                    if self.args.write_wrap:
                        object_ids = self.dataset.reserve_write_ids_wrap(
                            self.args.batch_size,
                            self.args.object_id_start,
                            write_upper,
                        )
                    else:
                        object_ids = self.dataset.reserve_write_ids(
                            self.args.batch_size, write_upper
                        )
                    if not object_ids:
                        stats.dataset_exhausted = True
                        stop_event.set()
                        break
                    start = time.perf_counter()
                    result = session.put_ids(object_ids)
                    latency = time.perf_counter() - start
                    self._record(stats, latency, result, len(object_ids))
                    if result.successful_object_ids and not self.args.write_wrap:
                        # With write-wrap the same bounded key range is
                        # overwritten for the whole runtime; appending every
                        # repeat would grow written_ids without bound and no
                        # read phase consumes it.
                        self.dataset.mark_runtime_written(result.successful_object_ids)

            return run

        return self._run_threads(phase_name, worker)

    def _run_read_phase(
        self,
        phase_name: str,
        *,
        verify: bool,
        sequential: bool,
        loop: bool,
        runtime_sec: int = 0,
    ) -> PhaseStats:
        seed_base = self.args.rand_seed
        if runtime_sec > 0:
            deadline = time.time() + runtime_sec

            def worker(
                session: StoreSession, lane_id: int
            ) -> Callable[[PhaseStats], None]:
                rng = random.Random(seed_base + lane_id)

                def run(stats: PhaseStats) -> None:
                    while time.time() < deadline:
                        object_ids = self.dataset.next_read_ids(
                            self.args.batch_size,
                            loop=True,
                            sequential=sequential,
                            rng=rng,
                            source="prepared",
                        )
                        if not object_ids:
                            stats.dataset_exhausted = True
                            break
                        start = time.perf_counter()
                        result = session.get_ids(object_ids, verify)
                        latency = time.perf_counter() - start
                        self._record(stats, latency, result, len(object_ids))

                return run

            return self._run_threads(phase_name, worker)

        def worker(session: StoreSession, lane_id: int) -> Callable[[PhaseStats], None]:
            rng = random.Random(seed_base + lane_id)

            def run(stats: PhaseStats) -> None:
                while True:
                    object_ids = self.dataset.next_read_ids(
                        self.args.batch_size,
                        loop=loop,
                        sequential=sequential,
                        rng=rng,
                        source="prepared",
                    )
                    if not object_ids:
                        break
                    start = time.perf_counter()
                    result = session.get_ids(object_ids, verify)
                    latency = time.perf_counter() - start
                    self._record(stats, latency, result, len(object_ids))

            return run

        return self._run_threads(phase_name, worker)

    def _run_read_range(self, phase_name: str, start: int, count: int) -> PhaseStats:
        """Read an explicit id range (shared_verify reader).

        Unlike _run_read_phase this does not rely on ids written by this process:
        the range was written by other clients, which is the whole point of the
        shared-keyspace case. Every payload is verified against the object id.
        """
        end = start + count

        def worker(session: StoreSession, lane_id: int) -> Callable[[PhaseStats], None]:
            def run(stats: PhaseStats) -> None:
                ids = list(range(start + lane_id, end, self.lane_count))
                step = max(1, self.args.batch_size)
                for offset in range(0, len(ids), step):
                    batch = ids[offset:offset + step]
                    begin = time.perf_counter()
                    result = session.get_ids(batch, True)
                    self._record(stats, time.perf_counter() - begin, result,
                                 len(batch))

            return run

        return self._run_threads(phase_name, worker)

    def _run_mixed_phase(self, phase_name: str, extra_write_budget: int) -> PhaseStats:
        deadline = time.time() + self.args.runtime
        write_upper = self.dataset.next_write_id + extra_write_budget
        stop_event = threading.Event()
        seed_base = self.args.rand_seed

        def worker(session: StoreSession, lane_id: int) -> Callable[[PhaseStats], None]:
            rng = random.Random(seed_base + lane_id)

            def run(stats: PhaseStats) -> None:
                while (time.time() < deadline and not stop_event.is_set()
                       and not GRACEFUL_CLOSE.is_set()):
                    do_read = rng.randrange(100) < self.args.rwmixread
                    if do_read:
                        object_ids = self.dataset.next_read_ids(
                            self.args.batch_size,
                            loop=True,
                            sequential=False,
                            rng=rng,
                            source="prepared",
                        )
                        if not object_ids:
                            continue
                        start = time.perf_counter()
                        result = session.get_ids(object_ids, verify=self.args.verify)
                        latency = time.perf_counter() - start
                        self._record(stats, latency, result, len(object_ids))
                        continue

                    object_ids = self.dataset.reserve_write_ids(
                        self.args.batch_size, write_upper
                    )
                    if not object_ids:
                        stats.dataset_exhausted = True
                        stop_event.set()
                        break
                    start = time.perf_counter()
                    result = session.put_ids(object_ids)
                    latency = time.perf_counter() - start
                    self._record(stats, latency, result, len(object_ids))
                    if result.successful_object_ids:
                        self.dataset.mark_runtime_written(result.successful_object_ids)

            return run

        return self._run_threads(phase_name, worker)

    @staticmethod
    def _count_files(path: str) -> int:
        """Count storage payload/metadata files, ignoring backend dot files.

        BucketStorageBackend keeps an empty `.mooncake_local_disk.lock` file
        (owner lock) for the lifetime of the client, so counting it made an
        empty or removed store look non-empty.
        """
        if not path or not os.path.isdir(path):
            return 0
        count = 0
        for _root, _dirs, files in os.walk(path):
            for name in files:
                if name.startswith("."):
                    continue
                count += 1
        return count

    @staticmethod
    def _ret_code(ret):
        if isinstance(ret, (list, tuple)):
            return int(ret[0]) if ret else -1
        try:
            return int(ret)
        except (TypeError, ValueError):
            return -1

    def _inspect_allocation(self) -> PhaseStats:
        """Check every written object's replica count and holder placement."""
        self._make_sessions()
        store = self._runtime.store
        start = self.args.object_id_start
        total = self.args.nr_objects
        expected = self.args.memory_replica_num
        lock = threading.Lock()
        agg = {
            "objects": 0,
            "replicas_expected": expected,
            "replica_counts": Counter(),
            "bad_count": 0,
            "shared_endpoint_objects": 0,
            "endpoint_counts": Counter(),
            "examples": [],
        }

        def worker(session, lane_id):
            def run(stats: PhaseStats) -> None:
                for oid in range(start + lane_id, start + total, self.lane_count):
                    key = make_key(self.args.key_prefix, self.args.key_size, oid)
                    eps = []
                    errs = Counter()
                    ok = False
                    begin = time.perf_counter()
                    try:
                        descs = store.get_replica_desc(key)
                        if descs is None:
                            descs = []
                        if not isinstance(descs, (list, tuple)):
                            descs = [descs]
                        mem = [d for d in descs
                               if getattr(d, "is_memory_replica", lambda: False)()]
                        for d in mem:
                            try:
                                ep = d.get_memory_descriptor().buffer_descriptor.transport_endpoint
                            except Exception:  # noqa: BLE001
                                ep = "?"
                            eps.append(str(ep))
                        ok = len(mem) == expected and len(eps) == len(set(eps))
                    except Exception as exc:  # noqa: BLE001
                        errs[str(exc)] += 1
                    latency = time.perf_counter() - begin
                    if not ok and not errs:
                        errs["BAD_REPLICA_LAYOUT"] += 1
                    req = RequestResult(
                        request_ok=ok,
                        kv_successes=int(ok),
                        kv_failures=int(not ok),
                        bytes_processed=(len(self.payload_factory.build(oid))
                                         if ok else 0),
                        error_counts=errs,
                    )
                    self._record(stats, latency, req, 1)
                    with lock:
                        agg["objects"] += 1
                        agg["replica_counts"][str(len(eps))] += 1
                        if len(set(eps)) < len(eps):
                            agg["shared_endpoint_objects"] += 1
                        for ep in eps:
                            agg["endpoint_counts"][ep] += 1
                        if not ok:
                            agg["bad_count"] += 1
                            if len(agg["examples"]) < 5:
                                agg["examples"].append({
                                    "key": key, "replicas": len(eps),
                                    "endpoints": eps})
            return run

        stats = self._run_threads("allocation_inspect", worker)
        self.scenario_data["allocation"] = {
            "objects": agg["objects"],
            "replicas_expected": expected,
            "replica_counts": dict(agg["replica_counts"]),
            "bad_count": agg["bad_count"],
            "shared_endpoint_objects": agg["shared_endpoint_objects"],
            "endpoint_counts": dict(agg["endpoint_counts"]),
            "examples": agg["examples"],
        }
        return stats

    def _inspect_replica_placement_batch(self):
        """Check every key's memory replica count and endpoint distribution.

        Used by replica_verify on the writer after all readers finish. Uses
        batch_get_replica_desc so checking 200k keys does not take a metadata
        RPC per key.
        """
        self._make_sessions()
        store = self._runtime.store
        start = self.args.object_id_start
        total = self.args.nr_objects
        expected = self.args.memory_replica_num
        chunk = max(128, min(512, int(self.args.batch_size) * 32))
        stats_lock = threading.Lock()
        stats = PhaseStats(name="replica_inspect")
        stats.start_time = time.perf_counter()
        agg = {
            "objects": 0,
            "replicas_expected": expected,
            "replica_counts": Counter(),
            "bad_count": 0,
            "shared_endpoint_objects": 0,
            "endpoint_counts": Counter(),
            "examples": [],
        }
        keys = [make_key(self.args.key_prefix, self.args.key_size, oid)
                for oid in range(start, start + total)]
        for off in range(0, len(keys), chunk):
            part = keys[off:off + chunk]
            begin = time.perf_counter()
            lookup = {}
            query_error = None
            try:
                desc_map = store.batch_get_replica_desc(part)
                if isinstance(desc_map, dict):
                    lookup = desc_map
                elif isinstance(desc_map, (list, tuple)):
                    lookup = {key: (desc_map[index] if index < len(desc_map)
                                    else [])
                              for index, key in enumerate(part)}
                else:
                    query_error = "unexpected batch_get_replica_desc result"
            except Exception as exc:  # noqa: BLE001
                query_error = str(exc)
            chunk_bad = 0
            for key in part:
                descs = lookup.get(key) or []
                if descs is None:
                    descs = []
                if not isinstance(descs, (list, tuple)):
                    descs = [descs]
                mem = [d for d in descs
                       if getattr(d, "is_memory_replica", lambda: False)()]
                eps = []
                for desc in mem:
                    try:
                        ep = desc.get_memory_descriptor().buffer_descriptor.transport_endpoint
                    except Exception:  # noqa: BLE001
                        ep = "?"
                    eps.append(str(ep))
                ok = (query_error is None and len(mem) == expected
                      and len(eps) == len(set(eps)))
                with stats_lock:
                    agg["objects"] += 1
                    agg["replica_counts"][str(len(eps))] += 1
                    if len(set(eps)) < len(eps):
                        agg["shared_endpoint_objects"] += 1
                    for ep in eps:
                        agg["endpoint_counts"][ep] += 1
                    if not ok:
                        agg["bad_count"] += 1
                        chunk_bad += 1
                        if len(agg["examples"]) < 5:
                            agg["examples"].append({
                                "key": key, "replicas": len(eps),
                                "endpoints": eps,
                                "error": query_error,
                            })
            chunk_ok = query_error is None and chunk_bad == 0
            errors = Counter()
            if not chunk_ok:
                errors[query_error or "BAD_REPLICA_LAYOUT"] = max(1, chunk_bad)
            self._record(
                stats, time.perf_counter() - begin,
                RequestResult(
                    request_ok=chunk_ok,
                    kv_successes=max(0, len(part) - chunk_bad),
                    kv_failures=chunk_bad,
                    error_counts=errors,
                ),
                len(part),
            )
        stats.end_time = time.perf_counter()
        log_phase_stats(stats)
        allocation = {
            "objects": agg["objects"],
            "replicas_expected": expected,
            "replica_counts": dict(agg["replica_counts"]),
            "bad_count": agg["bad_count"],
            "shared_endpoint_objects": agg["shared_endpoint_objects"],
            "endpoint_counts": dict(agg["endpoint_counts"]),
            "examples": agg["examples"],
        }
        return stats, allocation

    def _replica_verify(self):
        """One shared-key writer, then every client reads the whole range.

        The writer (shared_role=writer) writes [0, nr_objects) with the configured
        replica count. After the written barrier all clients, including the
        writer, read the whole range with byte verification. Because every key's
        two memory replicas live on holder-a (node2) and holder-b (node3), the
        reader on node2 prefers the local holder-a copy and the reader on node3
        prefers the local holder-b copy: both replicas are actually read and
        checked. The writer also runs batch_get_replica_desc over every key to
        assert the replica count and distinct endpoint placement.
        """
        total = max(1, self.args.nr_objects)
        start = self.args.object_id_start
        role = self.args.shared_role
        phases = []
        write_stats = None
        placement = None
        inspect_stats = None
        if role == "writer":
            write_stats = self._run_fixed_write(
                "replica_write",
                self._write_budget(),
                strict=True,
                write_scope="prepared",
            )
            phases.append(write_stats)
        self._barrier("written")
        read_stats = self._run_read_range("replica_read", start, total)
        phases.append(read_stats)
        if role == "writer":
            inspect_stats, placement = self._inspect_replica_placement_batch()
            phases.append(inspect_stats)
            self.scenario_data["allocation"] = placement

        write_ok = (write_stats is not None
                    and write_stats.successful_kvs == self._write_budget()
                    and write_stats.failed_kvs == 0)
        read_ok = (read_stats.successful_kvs == total
                   and read_stats.failed_kvs == 0
                   and read_stats.misses == 0
                   and read_stats.verify_failures == 0)
        block = {
            "role": role,
            "objects_expected": total,
            "read_objects": read_stats.kvs,
            "read_successful": read_stats.successful_kvs,
            "read_failed": read_stats.failed_kvs,
            "read_misses": read_stats.misses,
            "read_verify_failures": read_stats.verify_failures,
            "read_ok": read_ok,
        }
        if role == "writer":
            block.update({
                "write_expected": self._write_budget(),
                "write_successful": (write_stats.successful_kvs
                                     if write_stats is not None else 0),
                "write_failed": (write_stats.failed_kvs
                                 if write_stats is not None else 0),
                "write_ok": write_ok,
                "placement": placement,
            })
        self.scenario_data["replica_verify"] = block
        return phases

    def _status_classifier(self):
        """Return a function classifying ReplicaDescriptor.status."""
        module = self._runtime.module
        rs = getattr(module, "ReplicaStatus", None)

        def _value(obj):
            val = getattr(obj, "value", obj)
            try:
                return int(val)
            except (TypeError, ValueError):
                return None

        proc_v = _value(getattr(rs, "PROCESSING", None)) if rs else 2
        comp_v = _value(getattr(rs, "COMPLETE", None)) if rs else 3

        def classify(status):
            name = str(getattr(status, "name", status)).upper()
            if "PROCESS" in name:
                return "processing"
            if "COMPLETE" in name:
                return "complete"
            val = _value(status)
            if proc_v is not None and val == proc_v:
                return "processing"
            if comp_v is not None and val == comp_v:
                return "complete"
            return "other"

        return classify

    def _audit_replica_status(self, phase_name: str, keys: List[str],
                              collect_local_disk_only: bool = False) -> dict:
        """Inspect per-key replica status/endpoint counts via batch_get_replica_desc.

        Records scenario_data-compatible counts:
          objects, present, complete/processing/other replicas,
          complete_counts / processing_counts (histogram over keys),
          endpoints_complete, query_errors, examples.
        """
        self._make_sessions()
        store = self._runtime.store
        classify = self._status_classifier()
        chunk = max(128, min(512, int(self.args.batch_size) * 32))
        complete_counts: Counter = Counter()
        processing_counts: Counter = Counter()
        local_disk_counts: Counter = Counter()
        endpoints_complete: Counter = Counter()
        examples = []
        objects = present = query_errors = 0
        complete = processing = other = 0
        memory_keys = local_disk_replicas = local_disk_keys = 0
        local_disk_only_keys = 0
        local_disk_only_key_list: List[str] = []
        for off in range(0, len(keys), chunk):
            part = keys[off:off + chunk]
            objects += len(part)
            lookup = {}
            query_error = None
            try:
                desc_map = store.batch_get_replica_desc(part)
                if isinstance(desc_map, dict):
                    lookup = desc_map
                elif isinstance(desc_map, (list, tuple)):
                    lookup = {key: (desc_map[index] if index < len(desc_map)
                                    else []) for index, key in enumerate(part)}
                else:
                    query_error = "unexpected batch_get_replica_desc result"
            except Exception as exc:  # noqa: BLE001
                query_error = str(exc)
            if query_error is not None:
                query_errors += 1
                if len(examples) < 5:
                    examples.append({"keys": len(part), "error": query_error})
                for key in part:
                    complete_counts["0"] += 1
                    processing_counts["0"] += 1
                continue
            for key in part:
                descs = lookup.get(key) or []
                if descs is None:
                    descs = []
                if not isinstance(descs, (list, tuple)):
                    descs = [descs]
                if descs:
                    present += 1
                mem = [d for d in descs
                       if getattr(d, "is_memory_replica", lambda: False)()]
                disk = [d for d in descs
                        if getattr(d, "is_local_disk_replica", lambda: False)()]
                if mem:
                    memory_keys += 1
                if disk:
                    local_disk_keys += 1
                    local_disk_replicas += len(disk)
                    if not mem:
                        local_disk_only_keys += 1
                        if collect_local_disk_only:
                            local_disk_only_key_list.append(key)
                local_disk_counts[str(len(disk))] += 1
                key_complete = key_processing = 0
                for desc in mem:
                    kind = classify(getattr(desc, "status", None))
                    if kind == "complete":
                        complete += 1
                        key_complete += 1
                        try:
                            ep = str(desc.get_memory_descriptor()
                                     .buffer_descriptor.transport_endpoint)
                        except Exception:  # noqa: BLE001
                            ep = "?"
                        endpoints_complete[ep] += 1
                    elif kind == "processing":
                        processing += 1
                        key_processing += 1
                    else:
                        other += 1
                complete_counts[str(key_complete)] += 1
                processing_counts[str(key_processing)] += 1
        result = {
            "source": phase_name,
            "objects": objects,
            "present": present,
            "complete_replicas": complete,
            "processing_replicas": processing,
            "other_replicas": other,
            "complete_counts": dict(complete_counts),
            "processing_counts": dict(processing_counts),
            "local_disk_counts": dict(local_disk_counts),
            "endpoints_complete": dict(endpoints_complete),
            "memory_keys": memory_keys,
            "local_disk_keys": local_disk_keys,
            "local_disk_replicas": local_disk_replicas,
            "local_disk_only_keys": local_disk_only_keys,
            "query_errors": query_errors,
            "examples": examples,
        }
        if collect_local_disk_only:
            result["local_disk_only_key_list"] = local_disk_only_key_list
        return result

    def _probe_reads_into(self, stats: PhaseStats, keys: List[str],
                          ids: List[int], verify: bool = True) -> dict:
        """Read each key with raw get_into and record codes/payload checks."""
        self._make_sessions()
        store = self._runtime.store
        sessions = self._make_sessions()
        if not sessions or sessions[0]._zcopy is None:
            raise RuntimeError("raw read probe requires the zcopy buffer pool")
        zview = sessions[0]._zcopy
        ptr = zview.pool.slot_ptr(zview.slot_offset)
        size = int(self.args.value_size)
        error_codes: Counter = Counter()
        exists_counts: Counter = Counter()
        read_success = read_verified_ok = 0
        read_failed = misses = verify_failures = dirty_reads = 0
        for key, oid in zip(keys, ids):
            ctypes.memset(ptr, 0, size)
            begin = time.perf_counter()
            try:
                rc = self._ret_code(store.get_into(key, ptr, size))
            except Exception:  # noqa: BLE001
                rc = -9999
            latency = time.perf_counter() - begin
            payload_ok = False
            if rc == size:
                read_success += 1
                payload = ctypes.string_at(ptr, size)
                payload_ok = self.payload_factory.verify_payload(oid, payload)
                if payload_ok:
                    read_verified_ok += 1
                else:
                    verify_failures += 1
                    dirty_reads += 1
                    error_codes["VERIFY_FAIL"] += 1
            else:
                read_failed += 1
                code_key = str(rc)
                error_codes[code_key] += 1
            try:
                exists = int(store.is_exist(key))
            except Exception:  # noqa: BLE001
                exists = -9999
            exists_counts[str(exists)] += 1
            if rc != size and (exists == 0 or rc == -704):
                misses += 1
            ok = rc == size and payload_ok
            errors = Counter()
            if not ok:
                errors[code_key if rc != size else "VERIFY_FAIL"] += 1
            self._record(
                stats, latency,
                RequestResult(
                    request_ok=ok,
                    kv_successes=int(ok),
                    kv_failures=int(not ok),
                    bytes_processed=size if ok else 0,
                    misses=int(rc != size and (exists == 0 or rc == -704)),
                    verify_failures=int(rc == size and not payload_ok),
                    error_counts=errors,
                ),
                1,
            )
        return {
            "objects": len(keys),
            "read_success": read_success,
            "read_verified_ok": read_verified_ok,
            "read_failed": read_failed,
            "read_misses": misses,
            "read_verify_failures": verify_failures,
            "dirty_reads": dirty_reads,
            "read_error_codes": dict(error_codes),
            "exists_counts": dict(exists_counts),
        }

    def _probe_reads_raw(self, phase_name: str, keys: List[str],
                         ids: List[int], verify: bool = True):
        stats = PhaseStats(name=phase_name)
        stats.start_time = time.perf_counter()
        summary = self._probe_reads_into(stats, keys, ids, verify=verify)
        stats.end_time = time.perf_counter()
        log_phase_stats(stats)
        return stats, summary

    def _write_verify_after_fault(self):
        """Write the shared range strictly, cross the 'written' barrier (the
        driver injects its fault before releasing it), then verify reads in the
        post-fault state and (writer) audit replica status."""
        self._make_sessions()
        role = self.args.shared_role
        phases: List[PhaseStats] = []
        if role == "writer":
            phases.append(self._run_fixed_write(
                "write", self._write_budget(), strict=True,
                write_scope="prepared"))
        self._barrier("written")
        start = self.args.object_id_start
        total = max(1, self.args.nr_objects)
        ids = list(range(start, start + total))
        keys = [make_key(self.args.key_prefix, self.args.key_size, oid)
                for oid in ids]
        wait_sec = max(0.0, float(self.args.post_fault_wait_sec or 0.0))
        probe_interval = max(0.0, float(self.args.probe_interval_sec or 0.0))
        transient = None
        if wait_sec > 0:
            if probe_interval > 0:
                probe_stats = PhaseStats(name="post_fault_probe")
                probe_stats.start_time = time.perf_counter()
                agg = {
                    "rounds": 0, "objects": 0, "read_success": 0,
                    "read_verified_ok": 0, "read_failed": 0,
                    "read_misses": 0, "read_verify_failures": 0,
                    "dirty_reads": 0,
                }
                agg_codes: Counter = Counter()
                deadline = time.time() + wait_sec
                while time.time() < deadline:
                    one = self._probe_reads_into(
                        probe_stats, keys, ids, verify=True)
                    agg["rounds"] += 1
                    agg["objects"] += one["objects"]
                    for k in ("read_success", "read_verified_ok",
                              "read_failed", "read_misses",
                              "read_verify_failures", "dirty_reads"):
                        agg[k] += one[k]
                    agg_codes.update(one["read_error_codes"])
                    sleep_for = min(probe_interval,
                                    max(0.0, deadline - time.time()))
                    if sleep_for > 0:
                        time.sleep(sleep_for)
                probe_stats.end_time = time.perf_counter()
                agg["read_error_codes"] = dict(agg_codes)
                log_phase_stats(probe_stats)
                transient = agg
                if probe_stats.requests:
                    phases.append(probe_stats)
            else:
                time.sleep(wait_sec)
        final_stats, final_summary = self._probe_reads_raw(
            "post_fault_read", keys, ids, verify=True)
        phases.append(final_stats)
        block = {
            "role": role,
            "objects_expected": total,
            "read_successful": final_summary["read_success"],
            "read_verified_ok": final_summary["read_verified_ok"],
            "read_failed": final_summary["read_failed"],
            "read_misses": final_summary["read_misses"],
            "read_verify_failures": final_summary["read_verify_failures"],
            "dirty_reads": final_summary["dirty_reads"],
            "read_error_counts": final_summary["read_error_codes"],
            "exists_counts": final_summary["exists_counts"],
        }
        if transient is not None:
            block["transient_probe"] = transient
        self.scenario_data["post_fault_read"] = block
        if role == "writer":
            self.scenario_data["replica_audit"] = self._audit_replica_status(
                "post_fault_audit", keys)
        elif self.args.post_audit and self._post_audit_allowed():
            # RT008: the writer was killed at the written barrier, so a
            # surviving observer audits the shared range instead.
            self.scenario_data["replica_audit"] = self._audit_replica_status(
                "post_fault_audit_observer", keys)
        return phases

    def _put_crash_after_rdma(self):
        """Writer performs PutStart + RDMA transfer but no PutEnd, signals a
        barrier (driver kills it while it waits there); observer clients check
        PROCESSING/non-readable state, wait for the master reaper, then verify
        metadata/space cleanup.

        --put-crash-phase=after_rdma: retained bench mode for a completed RDMA
        transfer before PutEnd.  --put-crash-phase=mid_rdma (RT009): all keys complete PutStart
        and a worker keeps RDMA transfers running in a loop; the writer blocks
        at the 'during_rdma' barrier while transfers are in flight, so the
        SIGKILL lands between PutStart and PutEnd with RDMA still ongoing and
        possibly partial payload written.
        """
        self._make_sessions()
        role = self.args.shared_role
        start = self.args.object_id_start
        total = max(1, self.args.nr_objects)
        ids = list(range(start, start + total))
        keys = [make_key(self.args.key_prefix, self.args.key_size, oid)
                for oid in ids]
        phase = getattr(self.args, "put_crash_phase", "after_rdma") or "after_rdma"
        barrier_point = "during_rdma" if phase == "mid_rdma" else "after_rdma"
        if role == "writer":
            store = self._runtime.store
            config = self._runtime.replica_config
            sessions = self._make_sessions()
            if not sessions or sessions[0]._zcopy is None:
                raise RuntimeError("put_crash_after_rdma requires zcopy buffers")
            zview = sessions[0]._zcopy
            chunk = max(1, min(int(self.args.batch_size), zview.slots))
            if phase == "mid_rdma":
                # PutStart every key first, then keep RDMA writes looping on
                # those PROCESSING objects until the driver kills us.
                sizes_all = [int(self.args.value_size)] * len(keys)
                rc_start = store.batch_put_session_start(
                    keys, sizes_all, config=config)
                start_codes = (list(rc_start)
                               if isinstance(rc_start, (list, tuple))
                               else [rc_start] * len(keys))
                if len(start_codes) != len(keys) or any(
                        int(x) != 0 for x in start_codes):
                    raise RuntimeError(
                        "put_crash_after_rdma(mid_rdma) PutStart failed: %s"
                        % start_codes)
                chunks = []
                for off in range(0, len(keys), chunk):
                    ks = keys[off:off + chunk]
                    chunk_ids = ids[off:off + chunk]
                    vals = [self.payload_factory.build(i)
                            for i in chunk_ids]
                    chunks.append((ks, vals, [len(v) for v in vals]))
                started = threading.Event()
                stop_rdma = threading.Event()

                def rdma_loop() -> None:
                    started.set()
                    while not stop_rdma.is_set():
                        for ks, vals, sizes in chunks:
                            if stop_rdma.is_set():
                                break
                            try:
                                ptrs = zview.fill_write_buffers(vals)
                                store.batch_put_from_multi_buffer_ranges(
                                    ks,
                                    [[p] for p in ptrs],
                                    [[s] for s in sizes],
                                    [[0] for _s in sizes],
                                )
                            except Exception:  # noqa: BLE001
                                LOG.warning(
                                    "mid_rdma transfer iteration failed",
                                    exc_info=True)
                                time.sleep(0.05)

                worker = threading.Thread(
                    target=rdma_loop, name="put_crash_mid_rdma", daemon=True)
                worker.start()
                if not started.wait(timeout=10.0):
                    raise RuntimeError(
                        "put_crash_after_rdma(mid_rdma) RDMA worker did not start")
                # Give the worker a moment to be inside the RDMA call before
                # the barrier reports ready.
                time.sleep(0.05)
                LOG.info(
                    "put_crash_after_rdma: %s PutStart + RDMA loop running for "
                    "%d keys; waiting at during_rdma barrier WITHOUT PutEnd",
                    phase, len(keys))
                self._barrier("during_rdma")
                stop_rdma.set()
                raise RuntimeError(
                    "put_crash_after_rdma(mid_rdma) writer survived "
                    "during_rdma barrier; PutEnd intentionally not sent")
            for off in range(0, len(keys), chunk):
                ks = keys[off:off + chunk]
                chunk_ids = ids[off:off + chunk]
                vals = [self.payload_factory.build(i) for i in chunk_ids]
                ptrs = zview.fill_write_buffers(vals)
                sizes = [len(v) for v in vals]
                rc_start = store.batch_put_session_start(
                    ks, sizes, config=config)
                start_codes = (list(rc_start)
                               if isinstance(rc_start, (list, tuple))
                               else [rc_start])
                if any(int(x) != 0 for x in start_codes):
                    raise RuntimeError(
                        "put_crash_after_rdma PutStart failed: %s" % start_codes)
                rc_xfer = store.batch_put_from_multi_buffer_ranges(
                    ks,
                    [[p] for p in ptrs],
                    [[s] for s in sizes],
                    [[0] for _s in sizes],
                )
                xfer_codes = (list(rc_xfer)
                              if isinstance(rc_xfer, (list, tuple))
                              else [rc_xfer])
                if len(xfer_codes) != len(sizes) or any(
                        int(x) not in (0, sizes[index])
                        for index, x in enumerate(xfer_codes)):
                    # batch_put_from_multi_buffer_ranges reports the number of
                    # bytes transferred per key (the object size on success),
                    # while older/simpler paths return 0; negatives are errors.
                    raise RuntimeError(
                        "put_crash_after_rdma RDMA transfer failed: %s"
                        % xfer_codes)
            LOG.info(
                "put_crash_after_rdma: PutStart + RDMA transfer done for %d keys; "
                "waiting at after_rdma barrier WITHOUT PutEnd",
                len(keys))
            self._barrier("after_rdma")
            # Fault injection must kill the writer while it waits above. If we
            # ever reach here the fault failed: never call PutEnd.
            raise RuntimeError(
                "put_crash_after_rdma writer survived after_rdma barrier; "
                "PutEnd intentionally not sent")
        self._barrier(barrier_point)
        during_audit = self._audit_replica_status(
            "during_processing_audit", keys)
        during_stats, during_read = self._probe_reads_raw(
            "during_processing_read", keys, ids, verify=True)
        during = {
            "objects": total,
            "after_rdma_barrier": True,
            "barrier_point": barrier_point,
            "put_crash_phase": phase,
            "present": during_audit["present"],
            "complete_replicas": during_audit["complete_replicas"],
            "processing_replicas": during_audit["processing_replicas"],
            "other_replicas": during_audit["other_replicas"],
            "complete_counts": during_audit["complete_counts"],
            "processing_counts": during_audit["processing_counts"],
            "query_errors": during_audit["query_errors"],
            "read_success": during_read["read_success"],
            "read_verified_ok": during_read["read_verified_ok"],
            "read_failed": during_read["read_failed"],
            "read_misses": during_read["read_misses"],
            "read_verify_failures": during_read["read_verify_failures"],
            "dirty_reads": during_read["dirty_reads"],
            "read_error_codes": during_read["read_error_codes"],
            "exists_counts": during_read["exists_counts"],
        }
        wait_sec = max(0.0, float(self.args.post_fault_wait_sec or 0.0))
        if wait_sec > 0:
            time.sleep(wait_sec)
        after_audit = self._audit_replica_status("after_reap_audit", keys)
        after_stats, after_read = self._probe_reads_raw(
            "after_reap_read", keys, ids, verify=True)
        after = {
            "objects": total,
            "present": after_audit["present"],
            "complete_replicas": after_audit["complete_replicas"],
            "processing_replicas": after_audit["processing_replicas"],
            "other_replicas": after_audit["other_replicas"],
            "complete_counts": after_audit["complete_counts"],
            "processing_counts": after_audit["processing_counts"],
            "query_errors": after_audit["query_errors"],
            "read_success": after_read["read_success"],
            "read_verified_ok": after_read["read_verified_ok"],
            "read_failed": after_read["read_failed"],
            "read_misses": after_read["read_misses"],
            "read_verify_failures": after_read["read_verify_failures"],
            "dirty_reads": after_read["dirty_reads"],
            "read_error_codes": after_read["read_error_codes"],
            "exists_counts": after_read["exists_counts"],
        }
        self.scenario_data["put_crash"] = {
            "role": role,
            "objects_expected": total,
            "put_crash_phase": phase,
            "barrier_point": barrier_point,
            "during": during,
            "after": after,
        }
        return [during_stats, after_stats]

    def _namespace_isolation(self) -> PhaseStats:
        """Write two key-prefix namespaces, delete one with RemoveByRegex, verify
        the other namespace is untouched and the deleted one is empty.

        Note: with master ``enable_multi_tenants=false`` (the default) the
        client API's ``remove_all`` is tenant-wide (the global default tenant),
        so it cannot isolate a single prefix.  Prefix-scoped RemoveByRegex is
        the namespace operation available without a tenant quota file; the
        scenario asserts that deleting one prefix does not touch the sibling.
        """
        self._make_sessions()
        store = self._runtime.store
        config = self._runtime.replica_config
        start = self.args.object_id_start
        total = max(2, self.args.nr_objects)
        n_a = total // 2
        n_b = total - n_a
        ids_a = list(range(start, start + n_a))
        ids_b = list(range(start + n_a, start + n_a + n_b))
        prefix_a = self.args.key_prefix + "-nsa"
        prefix_b = self.args.key_prefix + "-nsb"
        keys_a = [prefix_a + f"{oid:016d}" for oid in ids_a]
        keys_b = [prefix_b + f"{oid:016d}" for oid in ids_b]
        batch = max(1, self.args.batch_size)
        stats = PhaseStats(name="namespace_isolation")
        stats.start_time = time.perf_counter()

        def put_range(keys, ids):
            for off in range(0, len(keys), batch):
                ks = keys[off:off + batch]
                ids_chunk = ids[off:off + batch]
                vals = [self.payload_factory.build(i) for i in ids_chunk]
                begin = time.perf_counter()
                if len(ks) == 1 and self.args.batch_size == 1:
                    ret = self._ret_code(store.put(ks[0], vals[0], config=config))
                else:
                    ret = self._ret_code(store.put_batch(ks, vals, config=config))
                ok = ret == 0
                errs = Counter() if ok else Counter({str(ret): 1})
                self._record(
                    stats, time.perf_counter() - begin,
                    RequestResult(request_ok=ok,
                                  kv_successes=len(ks) if ok else 0,
                                  kv_failures=0 if ok else len(ks),
                                  bytes_processed=(sum(len(v) for v in vals)
                                                   if ok else 0),
                                  error_counts=errs),
                    len(ks))

        def verify_range(keys, ids, expect_present):
            missing = 0
            mismatches = 0
            short_batches = 0
            for off in range(0, len(keys), batch):
                ks = keys[off:off + batch]
                ids_chunk = ids[off:off + batch]
                begin = time.perf_counter()
                if len(ks) == 1 and self.args.batch_size == 1:
                    raw_payloads = [store.get(ks[0])]
                else:
                    raw_payloads = store.get_batch(ks)
                raw_list = list(raw_payloads) if raw_payloads is not None else []
                short = max(0, len(ks) - len(raw_list))
                payloads = _pad_payloads(raw_list, len(ks))
                chunk_missing = 0
                chunk_mismatch = 0
                short_batches += short
                for index, (oid, payload) in enumerate(zip(ids_chunk, payloads)):
                    if index >= len(raw_list):
                        # Placeholder added because get_batch returned fewer
                        # entries than requested; count as a batch error once.
                        if expect_present:
                            missing += 1
                            chunk_missing += 1
                        else:
                            mismatches += 1
                            chunk_mismatch += 1
                        continue
                    if payload in (None, b""):
                        if expect_present:
                            missing += 1
                            chunk_missing += 1
                    elif not expect_present:
                        mismatches += 1
                        chunk_mismatch += 1
                    elif not self.payload_factory.verify_payload(oid, payload):
                        mismatches += 1
                        chunk_mismatch += 1
                bad = chunk_missing + chunk_mismatch
                errs = Counter()
                if chunk_missing:
                    errs["MISS"] = chunk_missing
                if chunk_mismatch:
                    errs["VERIFY_OR_RESIDUE"] = chunk_mismatch
                if short > 0:
                    errs["SHORT_BATCH"] = short
                self._record(
                    stats, time.perf_counter() - begin,
                    RequestResult(request_ok=bad == 0,
                                  kv_successes=max(0, len(ks) - bad),
                                  kv_failures=bad,
                                  misses=chunk_missing,
                                  verify_failures=chunk_mismatch,
                                  error_counts=errs),
                    len(ks))
            return missing, mismatches, short_batches

        put_range(keys_a, ids_a)
        put_range(keys_b, ids_b)
        verify_range(keys_a, ids_a, expect_present=True)
        verify_range(keys_b, ids_b, expect_present=True)
        self._barrier("written")

        # Delete only namespace A.
        pattern = "^" + re.escape(prefix_a)
        begin = time.perf_counter()
        try:
            try:
                rc = self._ret_code(store.remove_by_regex(pattern, False))
            except TypeError:
                # Older/narrower bindings may not accept the force argument.
                rc = self._ret_code(store.remove_by_regex(pattern))
        except Exception:  # noqa: BLE001
            rc = -1
        # remove_by_regex returns the number of removed keys (>= 0), not 0.
        ok_del = rc >= 0
        self._record(
            stats, time.perf_counter() - begin,
            RequestResult(request_ok=ok_del,
                          kv_successes=n_a if ok_del else 0,
                          kv_failures=0 if ok_del else n_a,
                          error_counts=Counter() if ok_del
                          else Counter({str(rc): 1})),
            n_a)

        # Namespace A must be gone; namespace B must still be byte-identical.
        leftover = 0
        for key in keys_a:
            try:
                if store.is_exist(key) == 1:
                    leftover += 1
            except Exception:  # noqa: BLE001
                leftover += 1
        missing_b, mismatch_b, short_b = verify_range(
            keys_b, ids_b, expect_present=True)
        # verify_range on present=True counts missing in `missing`; reuse it.
        stats.end_time = time.perf_counter()
        log_phase_stats(stats)
        self.scenario_data["namespace"] = {
            "objects_a": n_a,
            "objects_b": n_b,
            "remove_ok": ok_del,
            "remove_rc": rc,
            "removed_leftover": leftover,
            "kept_missing": missing_b,
            "kept_mismatches": mismatch_b,
            "short_batches": short_b,
        }
        return stats

    def _verify_key_range(self, ids: List[int], keys: List[str]) -> dict:
        """Read keys back in batches and verify every payload byte for byte."""
        self._make_sessions()
        store = self._runtime.store
        chunk = max(1, min(len(keys), max(8, int(self.args.batch_size) * 32)))
        missing = mismatch = short_batch = verified = 0
        errors: Counter = Counter()
        for off in range(0, len(keys), chunk):
            part_keys = keys[off:off + chunk]
            part_ids = ids[off:off + chunk]
            try:
                if len(part_keys) == 1:
                    raw = [store.get(part_keys[0])]
                else:
                    raw = store.get_batch(part_keys)
                raw_list = list(raw) if raw is not None else []
                if len(raw_list) < len(part_keys):
                    short_batch += len(part_keys) - len(raw_list)
                payloads = _pad_payloads(raw_list, len(part_keys))
                for oid, payload in zip(part_ids, payloads):
                    if payload in (None, b""):
                        missing += 1
                        errors["MISS"] += 1
                    elif self.payload_factory.verify_payload(oid, payload):
                        verified += 1
                    else:
                        mismatch += 1
                        errors["VERIFY_FAIL"] += 1
            except Exception:  # noqa: BLE001
                short_batch += len(part_keys)
                errors["READ_EXCEPTION"] += len(part_keys)
        return {
            "objects": len(keys),
            "verified_ok": verified,
            "missing": missing,
            "mismatch": mismatch,
            "short_batch": short_batch,
            "error_codes": dict(errors),
        }

    def _probe_absent_keys(self, keys: List[str]) -> dict:
        """Probe keys after their only owner left; classify MISS/-704 vs data."""
        self._make_sessions()
        store = self._runtime.store
        codes: Counter = Counter()
        absent = dirty = errors = 0
        max_ms = 0.0
        for key in keys:
            began = time.perf_counter()
            try:
                payload = store.get(key)
            except Exception:  # noqa: BLE001
                payload = None
            elapsed_ms = (time.perf_counter() - began) * 1000.0
            if elapsed_ms > max_ms:
                max_ms = elapsed_ms
            if payload not in (None, b""):
                dirty += 1
                codes["PRESENT"] += 1
                continue
            try:
                rc = int(store.is_exist(key))
            except Exception:  # noqa: BLE001
                rc = -9999
            if rc == 0:
                absent += 1
                codes["MISS"] += 1
            elif rc == -704:
                absent += 1
                codes["-704"] += 1
            else:
                errors += 1
                codes[str(rc)] += 1
        return {
            "objects": len(keys),
            "absent_ok": absent,
            "dirty_reads": dirty,
            "error_count": errors,
            "max_probe_ms": round(max_ms, 2),
            "codes": dict(codes),
        }

    def _post_verify_sample(self, start: int, total: int,
                            sample_count: int):
        """Payload-verify a deterministic sample of keys after write_perf."""
        self._make_sessions()
        store = self._runtime.store
        stats = PhaseStats(name="post_verify")
        stats.start_time = time.perf_counter()
        n = max(1, min(int(sample_count), int(total)))
        if n >= total:
            ids = list(range(start, start + total))
        else:
            step = max(1, total // n)
            ids = [start + i * step for i in range(n)]
            ids = [oid for oid in ids if oid < start + total]
        keys = [make_key(self.args.key_prefix, self.args.key_size, oid)
                for oid in ids]
        chunk = max(1, min(len(keys), max(8, int(self.args.batch_size) * 32)))
        errors: Counter = Counter()
        verified = missing = mismatch = short_batch = read_errors = 0
        for off in range(0, len(keys), chunk):
            part_keys = keys[off:off + chunk]
            part_ids = ids[off:off + chunk]
            try:
                if len(part_keys) == 1:
                    raw = [store.get(part_keys[0])]
                else:
                    raw = store.get_batch(part_keys)
                raw_list = list(raw) if raw is not None else []
                if len(raw_list) < len(part_keys):
                    short_batch += len(part_keys) - len(raw_list)
                payloads = _pad_payloads(raw_list, len(part_keys))
                for oid, payload in zip(part_ids, payloads):
                    if payload in (None, b""):
                        missing += 1
                        errors["MISS"] += 1
                    elif self.payload_factory.verify_payload(oid, payload):
                        verified += 1
                    else:
                        mismatch += 1
                        errors["VERIFY_FAIL"] += 1
            except Exception:  # noqa: BLE001
                read_errors += len(part_keys)
                errors["READ_EXCEPTION"] += len(part_keys)
        stats.kvs = len(ids)
        stats.successful_kvs = verified
        stats.failed_kvs = missing + mismatch + short_batch + read_errors
        stats.misses = missing
        stats.verify_failures = mismatch
        stats.error_counts = errors
        stats.end_time = time.perf_counter()
        log_phase_stats(stats)
        block = {
            "objects": len(ids),
            "verified_ok": verified,
            "missing": missing,
            "mismatch": mismatch,
            "short_batch": short_batch,
            "read_errors": read_errors,
            "error_codes": dict(errors),
        }
        return stats, block

    def _offload_scale_in(self):
        """SSD-offload client scale-in under continuous survivor mixed_rw.

        All clients own a memory segment + local SSD offload directory
        (master --enable_offload=true, allocation_strategy=local_first). Each
        client writes its own shared-range initial keys and waits until they
        have LOCAL_DISK replicas. After the `offloaded` barrier all clients run
        continuous mixed read/write; the closing client announces `running`
        and exits via SIGUSR1 -> store.close(). Survivors verify their own keys
        afterwards, and the auditor probes the closed client's whole range and
        audits it for stale LOCAL_DISK metadata.
        """
        self._make_sessions()
        store = self._runtime.store
        start = self.args.object_id_start
        nr = max(1, int(self.args.nr_objects))
        wb = max(1, int(self.args.write_objects or nr))
        role = os.environ.get("MCS_OFFLOAD_SCALE_ROLE", "").strip() or "auditor"
        victim_start = int(getattr(self.args, "victim_id_start", -1) or -1)
        victim_objects = int(getattr(self.args, "victim_objects", 0) or 0)

        phases: List[PhaseStats] = []
        phases.append(self._run_fixed_write(
            "offload_scale_write", nr, strict=True, write_scope="prepared"))

        initial_ids = list(range(start, start + nr))
        initial_keys = [make_key(self.args.key_prefix, self.args.key_size, oid)
                        for oid in initial_ids]
        deadline = time.time() + max(1, int(self.args.offload_wait_sec))
        last_audit = None
        while True:
            last_audit = self._audit_replica_status(
                "offload_pre_audit", initial_keys)
            if int(last_audit.get("local_disk_keys") or 0) >= nr:
                break
            if time.time() >= deadline:
                break
            time.sleep(0.5)
        pre_audit = last_audit or self._audit_replica_status(
            "offload_pre_audit", initial_keys)
        offloaded_keys = int(pre_audit.get("local_disk_keys") or 0)
        peak_files = self._count_files(self.args.ssd_offload_path)
        pre_read = self._verify_key_range(initial_ids, initial_keys)

        block = {
            "role": role,
            "initial_objects": nr,
            "write_pool_objects": wb,
            "objects": nr,
            "offloaded_keys": offloaded_keys,
            "offload_ready": offloaded_keys >= nr,
            "local_disk_keys": int(pre_audit.get("local_disk_keys") or 0),
            "local_disk_replicas": int(
                pre_audit.get("local_disk_replicas") or 0),
            "local_disk_only_keys": int(
                pre_audit.get("local_disk_only_keys") or 0),
            "memory_keys": int(pre_audit.get("memory_keys") or 0),
            "peak_files": peak_files,
            "pre_read_ok": (pre_read["missing"] == 0
                            and pre_read["mismatch"] == 0
                            and pre_read["short_batch"] == 0),
            "pre_read_verified": pre_read["verified_ok"],
            "pre_read_missing": pre_read["missing"],
            "pre_read_mismatch": pre_read["mismatch"],
            "pre_read_error_codes": pre_read["error_codes"],
        }

        # Wait until every client's initial keys are offloaded, then enter the
        # continuous phase together.
        self._barrier("offloaded")

        deadline = time.time() + max(1, int(self.args.runtime))
        prepared_ids = list(range(start, start + nr))
        write_pool = list(range(start + nr, start + nr + wb))
        announce_lock = threading.Lock()
        announced = threading.Event()
        active_lanes = [0]

        def mark_active_then_announce() -> None:
            if announced.is_set():
                return
            should_announce = False
            with announce_lock:
                if not announced.is_set():
                    active_lanes[0] += 1
                    if active_lanes[0] >= max(1, self.lane_count):
                        announced.set()
                        should_announce = True
            if should_announce:
                self._sync_announce("running")

        def worker(session, lane_id):
            def run(stats: PhaseStats) -> None:
                rng = random.Random(self.args.rand_seed + lane_id)
                n_pool = len(write_pool)
                lane_count = max(1, self.lane_count)
                base, extra = divmod(n_pool, lane_count)
                # Contiguous, disjoint slice of the write pool per lane when
                # there are at least as many keys as lanes (the common case).
                start_idx = lane_id * base + min(lane_id, extra)
                count_lane = base + (1 if lane_id < extra else 0)
                if count_lane > 0:
                    lane_pool = [write_pool[(start_idx + i) % n_pool]
                                 for i in range(count_lane)]
                else:
                    lane_pool = [write_pool[lane_id % n_pool]]
                cursor = 0
                did_op = False
                while time.time() < deadline and not GRACEFUL_CLOSE.is_set():
                    do_read = rng.randrange(100) < self.args.rwmixread
                    if do_read:
                        count = max(1, self.args.batch_size)
                        ids = [prepared_ids[rng.randrange(len(prepared_ids))]
                               for _ in range(count)]
                        began = time.perf_counter()
                        result = session.get_ids(ids, verify=True)
                        self._record(stats, time.perf_counter() - began,
                                     result, len(ids))
                    else:
                        count = max(1, self.args.batch_size)
                        ids = [lane_pool[(cursor + i) % len(lane_pool)]
                               for i in range(count)]
                        cursor = (cursor + count) % len(lane_pool)
                        began = time.perf_counter()
                        result = session.put_ids(ids)
                        self._record(stats, time.perf_counter() - began,
                                     result, len(ids))
                    if not did_op:
                        did_op = True
                        # Announce only after every lane has performed real
                        # work, so at_sync=running fires while mixed_rw is
                        # actually in flight rather than before the loop.
                        mark_active_then_announce()
            return run

        mixed_stats = self._run_threads("offload_scale_mixed", worker)
        phases.append(mixed_stats)
        block["mixed_kvs"] = mixed_stats.kvs
        block["mixed_failed_kvs"] = mixed_stats.failed_kvs

        if GRACEFUL_CLOSE.is_set():
            self._perform_graceful_close()
            block["closed"] = True
            block["graceful_close"] = self.scenario_data.get("graceful_close")
        else:
            block["closed"] = False

        if role == "closing" or GRACEFUL_CLOSE.is_set():
            block["final_files"] = self._count_files(
                self.args.ssd_offload_path)
            self.scenario_data["offload_scale_in"] = block
            return phases

        settle = max(0.0, float(
            getattr(self.args, "post_audit_settle_sec", 0.0) or 0.0))
        if settle > 0:
            time.sleep(settle)

        own_ids = list(range(start, start + nr + wb))
        own_keys = [make_key(self.args.key_prefix, self.args.key_size, oid)
                    for oid in own_ids]
        own_read = self._verify_key_range(own_ids, own_keys)
        own_audit = self._audit_replica_status(
            "offload_post_own_audit", own_keys)
        block.update({
            "own_objects": len(own_ids),
            "own_read_ok": (own_read["missing"] == 0
                            and own_read["mismatch"] == 0
                            and own_read["short_batch"] == 0),
            "own_read_verified": own_read["verified_ok"],
            "own_read_missing": own_read["missing"],
            "own_read_mismatch": own_read["mismatch"],
            "own_read_error_codes": own_read["error_codes"],
            "own_present": int(own_audit.get("present") or 0),
            "own_processing_replicas": int(
                own_audit.get("processing_replicas") or 0),
            "own_other_replicas": int(
                own_audit.get("other_replicas") or 0),
            "own_query_errors": int(own_audit.get("query_errors") or 0),
            "own_local_disk_keys": int(
                own_audit.get("local_disk_keys") or 0),
            "final_files": self._count_files(self.args.ssd_offload_path),
        })

        if role == "auditor" and victim_start >= 0 and victim_objects > 0:
            victim_ids = list(range(victim_start,
                                    victim_start + victim_objects))
            victim_keys = [make_key(self.args.key_prefix,
                                    self.args.key_size, oid)
                           for oid in victim_ids]
            v_audit = self._audit_replica_status(
                "offload_post_victim_audit", victim_keys)
            v_probe = self._probe_absent_keys(victim_keys)
            block.update({
                "victim_range_start": victim_start,
                "victim_objects": victim_objects,
                "victim_present": int(v_audit.get("present") or 0),
                "victim_processing_replicas": int(
                    v_audit.get("processing_replicas") or 0),
                "victim_other_replicas": int(
                    v_audit.get("other_replicas") or 0),
                "victim_memory_keys": int(
                    v_audit.get("memory_keys") or 0),
                "victim_local_disk_replicas": int(
                    v_audit.get("local_disk_replicas") or 0),
                "victim_query_errors": int(
                    v_audit.get("query_errors") or 0),
                "victim_probe": v_probe,
            })

        self.scenario_data["offload_scale_in"] = block
        return phases

    def _offload_conservation(self):
        """Write -> offload -> verify -> upsert -> delete one -> RemoveAll ->
        wait for heartbeats, then verify no master key remains.

        Ordinary-object SSD buckets are intentionally not physically wiped by
        RemoveAll: the product keeps them until disk watermark eviction, so
        retained bucket files are expected here.  Master's
        master_allocated_file_size_bytes gauge (checked by the driver) must
        still return to zero after RemoveAll."""
        self._make_sessions()
        store = self._runtime.store
        config = self._runtime.replica_config
        start = self.args.object_id_start
        total = max(1, self.args.nr_objects)
        ids = list(range(start, start + total))
        keys = [make_key(self.args.key_prefix, self.args.key_size, oid)
                for oid in ids]
        write_stats = self._run_fixed_write(
            "offload_write", total, strict=True, write_scope="prepared")
        self._barrier("written")

        stats = PhaseStats(name="offload_checks")
        stats.start_time = time.perf_counter()

        deadline = time.time() + max(1, self.args.offload_wait_sec)
        offloaded = 0
        while True:
            offloaded = 0
            for key in keys:
                try:
                    descs = store.get_replica_desc(key) or []
                    if not isinstance(descs, (list, tuple)):
                        descs = [descs]
                    if any(getattr(d, "is_local_disk_replica",
                                   lambda: False)() for d in descs):
                        offloaded += 1
                except Exception:  # noqa: BLE001
                    pass
            if offloaded == len(keys) or time.time() >= deadline:
                break
            time.sleep(0.5)
        peak_files = self._count_files(self.args.ssd_offload_path)

        # Read back every key from memory/offload path and verify bytes.
        missing = 0
        mismatch = 0
        short_batch = 0
        bytes_read_ok = 0
        try:
            if len(keys) == 1:
                raw_payloads = [store.get(keys[0])]
            else:
                raw_payloads = store.get_batch(keys)
            raw_list = list(raw_payloads) if raw_payloads is not None else []
        except Exception:  # noqa: BLE001
            raw_list = []
        short_batch = max(0, len(keys) - len(raw_list))
        payloads = _pad_payloads(raw_list, len(keys))
        begin = time.perf_counter()
        for index, (oid, payload) in enumerate(zip(ids, payloads)):
            if index >= len(raw_list):
                missing += 1
            elif payload in (None, b""):
                missing += 1
            elif not self.payload_factory.verify_payload(oid, payload):
                mismatch += 1
            else:
                bytes_read_ok += len(payload)
        read_ok = missing == 0 and mismatch == 0 and short_batch == 0
        rerrs = Counter()
        if missing:
            rerrs["MISS"] = missing
        if mismatch:
            rerrs["VERIFY_FAIL"] = mismatch
        if short_batch:
            rerrs["SHORT_BATCH"] = short_batch
        self._record(
            stats, time.perf_counter() - begin,
            RequestResult(request_ok=read_ok,
                          kv_successes=len(keys) - missing - mismatch,
                          kv_failures=missing + mismatch,
                          misses=missing,
                          verify_failures=mismatch,
                          bytes_processed=bytes_read_ok,
                          error_counts=rerrs),
            len(keys))

        # Upsert must not block and must keep the value readable.
        # The read-back above granted the default 10s KV read lease; while any
        # file-backed replica exists UpsertStart rejects with OBJECT_HAS_LEASE
        # (-706) until the lease expires, so retry that retryable rejection.
        upsert_ok = False
        upsert_rc = None
        upsert_attempts = 0
        try:
            payload0 = self.payload_factory.build(ids[0])
            upsert_deadline = time.time() + 15.0
            while True:
                upsert_attempts += 1
                upsert_rc = self._ret_code(
                    store.upsert(keys[0], payload0, config=config))
                if upsert_rc == 0 or upsert_rc != -706 or \
                        time.time() >= upsert_deadline:
                    break
                time.sleep(0.5)
            got = store.get(keys[0])
            upsert_ok = upsert_rc == 0 and got == payload0
        except Exception:  # noqa: BLE001
            upsert_ok = False
        self._record(
            stats, 0.0,
            RequestResult(request_ok=upsert_ok,
                          kv_successes=int(upsert_ok),
                          kv_failures=int(not upsert_ok),
                          error_counts=Counter() if upsert_ok
                          else Counter({"UPSERT_FAIL": 1})),
            1)

        # Delete one key, wait past the heartbeat, confirm it does not come back.
        resurrected = 0
        try:
            try:
                store.remove(keys[0], force=True)
            except TypeError:
                store.remove(keys[0])
        except Exception:  # noqa: BLE001
            pass
        self._barrier("removed_one")
        # Wait at least two heartbeat intervals (or the classic 2.5s when no
        # shortened heartbeat was configured) so a stale offload entry has a
        # chance to resurrect before we judge removal.
        hb_raw = os.environ.get("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "")
        try:
            hb_sec = float(hb_raw) if hb_raw else 0.0
        except ValueError:
            hb_sec = 0.0
        time.sleep(max(2.5, hb_sec * 2.0 + 0.5))
        try:
            resurrected = 1 if store.is_exist(keys[0]) == 1 else 0
        except Exception:  # noqa: BLE001
            resurrected = 1
        removed_one_ok = resurrected == 0
        self._record(
            stats, 0.0,
            RequestResult(request_ok=removed_one_ok,
                          kv_successes=int(removed_one_ok),
                          kv_failures=int(resurrected),
                          error_counts=Counter() if removed_one_ok
                          else Counter({"RESURRECTED": 1})),
            1)

        # One client clears the tenant; everyone waits for it, then for disk GC.
        # The driver supplies an explicit actor name so this does not depend on
        # a brittle process-name suffix; a standalone run acts on its own.
        self._barrier("before_remove_all")
        client_id = os.environ.get("MCS_SYNC_CLIENT_ID", "")
        actor = os.environ.get("MCS_OFFLOAD_REMOVE_ALL_ACTOR", "")
        remove_all_rc = 0
        if not actor or not client_id or client_id == actor:
            try:
                try:
                    remove_all_rc = self._ret_code(store.remove_all(True))
                except TypeError:
                    remove_all_rc = self._ret_code(store.remove_all())
            except Exception:  # noqa: BLE001
                remove_all_rc = -1
        self._barrier("after_remove_all")
        time.sleep(max(0.5, self.args.offload_settle_sec))

        final_present = 0
        for key in keys:
            try:
                if store.is_exist(key) == 1:
                    final_present += 1
            except Exception:  # noqa: BLE001
                final_present += 1
        final_files = self._count_files(self.args.ssd_offload_path)
        # RemoveAll removes master metadata; SSD bucket files stay until disk
        # watermark eviction.  Only live keys in the store are residue here.
        clean_ok = final_present == 0
        self._record(
            stats, 0.0,
            RequestResult(request_ok=clean_ok,
                          kv_successes=int(clean_ok),
                          kv_failures=int(not clean_ok),
                          error_counts=Counter() if clean_ok
                          else Counter({"RESIDUE": max(1, final_present)})),
            max(1, total))

        stats.end_time = time.perf_counter()
        log_phase_stats(stats)
        self.scenario_data["offload"] = {
            "objects": total,
            "offload_ready": offloaded == len(keys),
            "offloaded_keys": offloaded,
            "peak_files": peak_files,
            "read_missing": missing,
            "read_mismatch": mismatch,
            "upsert_ok": upsert_ok,
            "upsert_rc": upsert_rc,
            "upsert_attempts": upsert_attempts,
            "removed_one_ok": removed_one_ok,
            "resurrected": resurrected,
            "remove_all_rc": remove_all_rc,
            "final_present": final_present,
            "final_files": final_files,
            "retained_files": final_files,
        }
        return [write_stats, stats]

    def _eviction_with_offload_tiering(self):
        """Fill beyond memory capacity with SSD offload enabled.

        In put_end mode (offload_on_evict=false) every completed put queues
        offload immediately; memory eviction then releases the memory replica
        and leaves the object as LOCAL_DISK-only.  In eviction mode
        (offload_on_evict=true) eviction itself queues the offload before the
        memory replica can be released.  Both modes must keep every object
        readable byte-for-byte, leave no PROCESSING/stale replica, and preserve
        master key/file accounting.
        """
        self._make_sessions()
        store = self._runtime.store
        start = self.args.object_id_start
        total = max(1, int(self.args.nr_objects))
        ids = list(range(start, start + total))
        keys = [make_key(self.args.key_prefix, self.args.key_size, oid)
                for oid in ids]
        key_to_oid = dict(zip(keys, ids))
        value_size = int(self.args.value_size)
        mode = "eviction" if os.environ.get(
            "MCS_OFFLOAD_ON_EVICT", "").strip().lower() in (
            "1", "true", "yes", "on") else "put_end"

        transient = {"requests": 0, "errors": Counter(), "max_attempt": 0}
        transient_lock = threading.Lock()
        eviction_ratio = max(0.0, min(1.0, float(
            getattr(self.args, "eviction_min_disk_only_ratio", 0.05))))
        write_deadline = time.time() + max(
            1.0, float(getattr(self.args, "eviction_write_timeout_sec", 120.0)))
        id_lock = threading.Lock()
        next_id = [start]

        def take_batch():
            with id_lock:
                cur = next_id[0]
                if cur >= start + total:
                    return []
                end = min(start + total, cur + self.args.batch_size)
                next_id[0] = end
                return list(range(cur, end))

        def worker(session, _lane_id):
            def run(stats):
                while True:
                    batch = take_batch()
                    if not batch:
                        break
                    attempt = 0
                    while True:
                        attempt += 1
                        began = time.perf_counter()
                        result = session.put_ids(batch)
                        latency = time.perf_counter() - began
                        # Record every attempt (including transient capacity
                        # failures) so the driver's error_budget sees the real
                        # codes/ratio, not just the final successful retry.
                        self._record(stats, latency, result, len(batch))
                        if result.request_ok:
                            break
                        with transient_lock:
                            transient["requests"] += 1
                            transient["max_attempt"] = max(
                                transient["max_attempt"], attempt)
                            for code, count in result.error_counts.items():
                                transient["errors"][str(code)] += int(count)
                        if time.time() >= write_deadline:
                            raise RuntimeError(
                                "eviction_with_offload_tiering: put batch "
                                "still failing after %.0fs (first_id=%s, "
                                "errors=%s)"
                                % (getattr(self.args,
                                           "eviction_write_timeout_sec", 120),
                                   batch[0], dict(transient["errors"])))
                        time.sleep(min(0.5, 0.05 * min(attempt, 10)))
            return run

        write_stats = self._run_threads("tiering_write", worker)
        self._barrier("written")

        wait_began = time.time()
        wait_deadline = wait_began + max(1, int(self.args.offload_wait_sec))
        last_state = None
        stable_count = 0
        ready = False
        while True:
            audit = self._audit_replica_status("tiering_wait", keys)
            present = int(audit.get("present") or 0)
            mem = int(audit.get("memory_keys") or 0)
            disk = int(audit.get("local_disk_keys") or 0)
            disk_only = int(audit.get("local_disk_only_keys") or 0)
            proc = int(audit.get("processing_replicas") or 0)
            other = int(audit.get("other_replicas") or 0)
            qerr = int(audit.get("query_errors") or 0)
            if mode == "put_end":
                cond = (disk == total and disk_only > 0 and proc == 0
                        and other == 0 and qerr == 0)
            else:
                need_disk_only = max(
                    1, int(math.ceil(total * eviction_ratio)))
                cond = (disk > 0 and disk_only >= need_disk_only
                        and mem < total and proc == 0 and other == 0
                        and qerr == 0)
            state = (present, mem, disk, disk_only, proc, other, qerr)
            if cond and state == last_state:
                stable_count += 1
            elif cond:
                stable_count = 1
            else:
                stable_count = 0
            last_state = state if cond else None
            if cond and stable_count >= 3:
                ready = True
                break
            if time.time() >= wait_deadline:
                break
            time.sleep(1.0)
        wait_seconds = round(time.time() - wait_began, 2)

        settle = max(0.0, float(getattr(self.args, "offload_settle_sec", 0.0)))
        if settle > 0:
            time.sleep(settle)

        final_audit = self._audit_replica_status(
            "tiering_final", keys, collect_local_disk_only=True)
        disk_only_keys = final_audit.pop("local_disk_only_key_list", [])
        peak_files = self._count_files(self.args.ssd_offload_path)

        verify = self._verify_key_range(ids, keys)
        if disk_only_keys:
            sub_keys = list(disk_only_keys)
            sub_ids = [key_to_oid[key] for key in sub_keys]
            disk_only_read = self._verify_key_range(sub_ids, sub_keys)
        else:
            disk_only_read = {
                "objects": 0, "verified_ok": 0, "missing": 0,
                "mismatch": 0, "short_batch": 0, "error_codes": {},
            }

        post_audit = self._audit_replica_status("tiering_post_read", keys)
        final_files = self._count_files(self.args.ssd_offload_path)
        offloaded_keys = max(int(final_audit.get("local_disk_keys") or 0),
                             int(post_audit.get("local_disk_keys") or 0))

        def _counts(audit_obj):
            return {
                "present": int(audit_obj.get("present") or 0),
                "memory_keys": int(audit_obj.get("memory_keys") or 0),
                "local_disk_keys": int(audit_obj.get("local_disk_keys") or 0),
                "local_disk_only_keys": int(
                    audit_obj.get("local_disk_only_keys") or 0),
                "local_disk_replicas": int(
                    audit_obj.get("local_disk_replicas") or 0),
                "complete_replicas": int(
                    audit_obj.get("complete_replicas") or 0),
                "complete_counts": dict(
                    audit_obj.get("complete_counts") or {}),
                "processing_counts": dict(
                    audit_obj.get("processing_counts") or {}),
                "local_disk_counts": dict(
                    audit_obj.get("local_disk_counts") or {}),
                "processing_replicas": int(
                    audit_obj.get("processing_replicas") or 0),
                "other_replicas": int(audit_obj.get("other_replicas") or 0),
                "query_errors": int(audit_obj.get("query_errors") or 0),
            }

        block = {
            "mode": mode,
            "objects": total,
            "value_size": value_size,
            "write_transient_requests": transient["requests"],
            "write_max_attempt": transient["max_attempt"],
            "write_transient_errors": dict(transient["errors"]),
            "wait_ready": ready,
            "wait_seconds": wait_seconds,
            "peak_files": peak_files,
            "final_files": final_files,
            "offloaded_keys": offloaded_keys,
            "expected_file_bytes": (int(final_audit.get("local_disk_replicas")
                                        or offloaded_keys) * value_size),
            "eviction_min_disk_only_ratio": eviction_ratio,
            "write_error_counts": dict(write_stats.error_counts),
            "write_attempts": write_stats.kvs,
            "final": _counts(final_audit),
            "post_read": _counts(post_audit),
            "read_objects": verify["objects"],
            "read_verified": verify["verified_ok"],
            "read_missing": verify["missing"],
            "read_mismatch": verify["mismatch"],
            "read_short_batch": verify["short_batch"],
            "read_error_codes": verify["error_codes"],
            "disk_only_objects": disk_only_read["objects"],
            "disk_only_verified": disk_only_read["verified_ok"],
            "disk_only_missing": disk_only_read["missing"],
            "disk_only_mismatch": disk_only_read["mismatch"],
            "disk_only_short_batch": disk_only_read["short_batch"],
            "disk_only_error_codes": disk_only_read["error_codes"],
        }
        # Every client may have LOCAL_DISK replicas of another client's keys
        # (local_first overflows onto peer segments).  Keep all clients (and
        # their offload RPC servers) alive until every client finished its
        # read-back / post-read audit; otherwise an early exit turns a peer's
        # valid disk read into RPC_FAIL.
        self._barrier("verified")
        self.scenario_data["eviction_tiering"] = block
        return [write_stats]

    def _byte_watermark_eviction(self):
        """Writers overfill a small cluster segment while a dedicated reader
        continuously probes the shared key range.

        Writers use non-strict fixed writes: when the byte watermark is hit,
        -200 NO_AVAILABLE_HANDLE (or another capacity-pressure code) is an
        expected transient result and is judged by the role-aware error_budget
        check.  The reader probes every id with is_exist + get_into (zcopy
        registered buffer), verifies payload bytes when present, and treats
        MISS/-704 as allowed evictions.  It exits when the driver creates the
        writer-done stop file (or at --reader-timeout-sec).
        """
        self._make_sessions()
        start = self.args.object_id_start
        total = max(1, int(self.args.nr_objects))
        role = self.args.shared_role
        phases: List[PhaseStats] = []
        self._barrier("start")
        started = time.perf_counter()

        if role == "writer":
            write_stats = self._run_fixed_write(
                "byte_watermark_write", self._write_budget(),
                strict=False, write_scope="prepared")
            phases.append(write_stats)
            summary = summarize_stats(write_stats)
            self.scenario_data["byte_watermark"] = {
                "role": "writer",
                "objects_expected": total,
                "write_expected": self._write_budget(),
                "write_successful": write_stats.successful_kvs,
                "write_failed": write_stats.failed_kvs,
                "write_attempts": write_stats.kvs,
                "write_error_counts": dict(write_stats.error_counts),
                "latency_p99_ms": summary["lat_p99_ms"],
                "active_sec": round(time.perf_counter() - started, 3),
            }
            return phases

        # Dedicated reader: probe the whole shared range concurrently with the
        # writers.  Sync at 'start' so the read pressure overlaps the write
        # pressure instead of starting after the writers finish.
        stop_file = os.environ.get("MCS_STOP_FILE", "").strip()
        deadline = time.time() + max(0.1, float(self.args.reader_timeout_sec))
        reader_start = time.perf_counter()

        def worker(session: StoreSession, lane_id: int):
            def run(stats: PhaseStats) -> None:
                zview = session._zcopy
                if zview is None:
                    raise RuntimeError("byte_watermark reader requires zcopy buffers")
                ptr = zview.pool.slot_ptr(zview.slot_offset)
                size = int(self.args.value_size)
                ids = list(range(start + lane_id, start + total, self.lane_count))
                if not ids:
                    return
                cursor = 0
                while True:
                    if stop_file and os.path.exists(stop_file):
                        break
                    if time.time() >= deadline:
                        break
                    oid = ids[cursor % len(ids)]
                    cursor += 1
                    key = make_key(self.args.key_prefix, self.args.key_size, oid)
                    ctypes.memset(ptr, 0, size)
                    began = time.perf_counter()
                    exists_rc = -9999
                    get_rc = -9999
                    try:
                        exists_rc = int(session.store.is_exist(key))
                    except Exception:  # noqa: BLE001
                        exists_rc = -9999
                    try:
                        get_rc = self._ret_code(session.store.get_into(
                            key, ptr, size))
                    except Exception:  # noqa: BLE001
                        get_rc = -9999
                    latency = time.perf_counter() - began
                    errors = Counter()
                    ok = False
                    miss = False
                    verify_fail = False
                    if get_rc == size:
                        payload = ctypes.string_at(ptr, size)
                        if self.payload_factory.verify_payload(oid, payload):
                            ok = True
                        else:
                            verify_fail = True
                            errors["VERIFY_FAIL"] += 1
                    elif get_rc < 0:
                        errors[str(get_rc)] += 1
                        if exists_rc == 0 or get_rc == -704:
                            miss = True
                    else:
                        errors[str(get_rc)] += 1
                    if exists_rc < 0:
                        errors[str(exists_rc)] += 1
                    result = RequestResult(
                        request_ok=ok,
                        kv_successes=int(ok),
                        kv_failures=int(not ok),
                        bytes_processed=size if ok else 0,
                        misses=int(miss and not verify_fail),
                        verify_failures=int(verify_fail),
                        error_counts=errors,
                    )
                    self._record(stats, latency, result, 1)
            return run

        read_stats = self._run_threads("byte_watermark_read", worker)
        phases.append(read_stats)
        summary = summarize_stats(read_stats)
        errors = dict(read_stats.error_counts)
        self.scenario_data["byte_watermark"] = {
            "role": "reader",
            "objects_expected": total,
            "probes": read_stats.requests,
            "success": read_stats.successful_kvs,
            "misses": read_stats.misses,
            "errors": errors,
            "verify_failures": read_stats.verify_failures,
            "latency_p99_ms": summary["lat_p99_ms"],
            "latency_mean_ms": summary["lat_mean_ms"],
            "active_sec": round(time.perf_counter() - reader_start, 3),
            "stop_file": stop_file,
        }
        return phases

    def _lease_ttl(self) -> PhaseStats:
        """Exercise the full read-lease contract with three roles.

        Roles (driver sets MCS_LEASE_ROLE, or derived from the client id for
        standalone runs):
          probe_reader  client-1 (node1, no holder): small-key get then immediate
                        remove must fail with -706 (OBJECT_HAS_LEASE); after
                        TTL + margin the same remove must succeed. It also does
                        the large-object get_into read whose lease expires.
          writer        client-2 (node2): writes the small key, writes the big
                        key with one memory replica, waits past the read lease
                        TTL, then upserts a different payload into the same
                        buffer (UpsertStart Case B in-place).
          reader_batch  client-3 (node3): large-object batch_get_into read whose
                        lease expires while the writer overwrites the replica.

        Clients run with MOONCAKE_STORE_CHECKSUM=1. After transfer the product
        checks the object checksum before the lease deadline; once the lease has
        expired the read must return LEASE_EXPIRED (-707), not
        CHECKSUM_MISMATCH (-801). The big key has one replica so the in-place
        overwrite deterministically targets the buffer being read.
        """
        self._make_sessions()
        store = self._runtime.store
        config = self._runtime.replica_config
        module = self._runtime.module
        single_cfg = module.ReplicateConfig()
        single_cfg.replica_num = 1
        if hasattr(single_cfg, "nof_replica_num"):
            single_cfg.nof_replica_num = 0
        if hasattr(single_cfg, "dfs_replica_num"):
            single_cfg.dfs_replica_num = 0

        role = os.environ.get("MCS_LEASE_ROLE", "").strip()
        if not role:
            cid = os.environ.get("MCS_SYNC_CLIENT_ID", "")
            match = re.search(r"(\d+)$", cid)
            idx = int(match.group(1)) if match else 1
            role = {1: "probe_reader", 2: "writer", 3: "reader_batch"}.get(
                idx, "observer")

        ttl_ms = max(1, int(self.args.lease_ttl_ms))
        gap_ms = max(0, int(self.args.lease_overwrite_gap_ms))
        big_size = max(1, int(self.args.value_size))
        basic_size = min(big_size, 4096)
        basic_key = self.args.key_prefix + ".lease-basic"
        big_key = self.args.key_prefix + ".lease-expire"
        basic_payload = (b"lease-basic-" * ((basic_size + 11) // 12))[:basic_size]

        stats = PhaseStats(name="lease_ttl")
        stats.start_time = time.perf_counter()
        result = {
            "role": role,
            "ttl_ms": ttl_ms,
            "big_value_size": big_size,
            "big_replicas": 1,
        }

        sessions = self._make_sessions()
        if not sessions or sessions[0]._zcopy is None:
            raise RuntimeError("lease_ttl requires the zcopy buffer pool")
        zview = sessions[0]._zcopy
        ptr = zview.pool.slot_ptr(zview.slot_offset)

        def record(ok: bool, begin: float, code, bytes_processed: int = 0):
            errors = Counter() if ok else Counter({str(code): 1})
            self._record(
                stats, max(0.0, time.perf_counter() - begin),
                RequestResult(
                    request_ok=ok,
                    kv_successes=int(ok),
                    kv_failures=int(not ok),
                    bytes_processed=bytes_processed if ok else 0,
                    error_counts=errors,
                ),
                1,
            )

        def exists(key: str) -> int:
            try:
                return int(store.is_exist(key))
            except Exception:  # noqa: BLE001
                return -9999

        try:
            if role == "writer":
                begin = time.perf_counter()
                try:
                    basic_rc = self._ret_code(
                        store.put(basic_key, basic_payload, config=config))
                except Exception:  # noqa: BLE001
                    basic_rc = -9999
                result["basic_put_rc"] = basic_rc
                record(basic_rc == 0, begin, basic_rc,
                       basic_size if basic_rc == 0 else 0)
                self._barrier("basic_written")
                self._barrier("basic_done")

                ctypes.memset(ptr, ord("A"), big_size)
                begin = time.perf_counter()
                try:
                    put_rc = self._ret_code(
                        store.put_from(big_key, ptr, big_size,
                                       config=single_cfg))
                except Exception:  # noqa: BLE001
                    put_rc = -9999
                result["big_put_rc"] = put_rc
                record(put_rc == 0, begin, put_rc,
                       big_size if put_rc == 0 else 0)
                # Prepare the replacement payload before the release barrier;
                # after the barrier we wait TTL + gap and upsert immediately.
                if put_rc == 0:
                    ctypes.memset(ptr, ord("B"), big_size)
                self._barrier("expire_written")

                delay_ms = ttl_ms + gap_ms
                time.sleep(delay_ms / 1000.0)
                begin = time.perf_counter()
                try:
                    upsert_rc = self._ret_code(
                        store.upsert_from(big_key, ptr, big_size,
                                          config=single_cfg))
                except Exception:  # noqa: BLE001
                    upsert_rc = -9999
                result["upsert_rc"] = upsert_rc
                result["upsert_ok"] = upsert_rc == 0
                result["upsert_delay_ms"] = delay_ms
                result["upsert_elapsed_ms"] = round(
                    (time.perf_counter() - begin) * 1000.0, 1)
                record(upsert_rc == 0, begin, upsert_rc,
                       big_size if upsert_rc == 0 else 0)

            elif role == "probe_reader":
                self._barrier("basic_written")

                ctypes.memset(ptr, 0, basic_size)
                begin = time.perf_counter()
                try:
                    basic_get_rc = self._ret_code(
                        store.get_into(basic_key, ptr, basic_size))
                except Exception:  # noqa: BLE001
                    basic_get_rc = -9999
                got = (ctypes.string_at(ptr, basic_size)
                       if basic_get_rc == basic_size else b"")
                basic_get_ok = (basic_get_rc == basic_size
                                and got == basic_payload)
                result["basic_get_rc"] = basic_get_rc
                result["basic_get_ok"] = basic_get_ok
                record(basic_get_ok, begin, basic_get_rc,
                       basic_size if basic_get_ok else 0)

                begin = time.perf_counter()
                try:
                    rm_inside = self._ret_code(store.remove(basic_key))
                except Exception:  # noqa: BLE001
                    rm_inside = -9999
                inside_exist = exists(basic_key)
                result["basic_remove_rc_inside"] = rm_inside
                result["basic_inside_exist"] = inside_exist
                record(rm_inside == -706 and inside_exist == 1, begin, rm_inside)

                time.sleep(ttl_ms / 1000.0 + 0.35)
                begin = time.perf_counter()
                try:
                    rm_after = self._ret_code(store.remove(basic_key))
                except Exception:  # noqa: BLE001
                    rm_after = -9999
                after_exist = exists(basic_key)
                result["basic_remove_rc_after"] = rm_after
                result["basic_after_exist"] = after_exist
                record(rm_after == 0 and after_exist == 0, begin, rm_after)

                self._barrier("basic_done")
                self._barrier("expire_written")

                ctypes.memset(ptr, 0, 64)
                begin = time.perf_counter()
                try:
                    expire_rc = self._ret_code(
                        store.get_into(big_key, ptr, big_size))
                except Exception:  # noqa: BLE001
                    expire_rc = -9999
                result["expire_get_rc"] = expire_rc
                result["expire_get_elapsed_ms"] = round(
                    (time.perf_counter() - begin) * 1000.0, 1)
                # Newer wheels may use the dedicated batch lease code
                # (-70701 BATCH_GET_LEASE_EXPIRED) on some paths; both mean
                # lease expiry, while -801 CHECKSUM_MISMATCH is the bug.
                record(expire_rc in (-707, -70701), begin, expire_rc)

            elif role == "reader_batch":
                self._barrier("basic_written")
                self._barrier("basic_done")
                self._barrier("expire_written")

                ctypes.memset(ptr, 0, 64)
                begin = time.perf_counter()
                try:
                    expire_batch_rc = self._ret_code(
                        store.batch_get_into([big_key], [ptr], [big_size]))
                except Exception:  # noqa: BLE001
                    expire_batch_rc = -9999
                result["expire_batch_rc"] = expire_batch_rc
                result["expire_batch_elapsed_ms"] = round(
                    (time.perf_counter() - begin) * 1000.0, 1)
                record(expire_batch_rc in (-707, -70701), begin,
                       expire_batch_rc)

            else:
                for point in ("basic_written", "basic_done", "expire_written"):
                    self._barrier(point)
                result["observer"] = True
        finally:
            stats.end_time = time.perf_counter()
            self.scenario_data["lease"] = result
            log_phase_stats(stats)
        return stats

    def _lease_network_partition(self) -> PhaseStats:
        """RT013: a client holding a read lease is partitioned from the master
        past the lease TTL; other clients must still see -706 inside TTL and
        remove successfully after TTL, and the partitioned client must not
        resurrect/read back the deleted key after the network recovers.

        Roles (driver sets MCS_LEASE_ROLE, or derived from the client id for
        standalone runs):
          writer         client-2: put the fixed key, verify it is readable,
                         wait out its own read lease, then reach key_written.
          probe_remover  client-1: after lease_acquired is released (client-3
                         owns the lease and its node is partitioned), non-forced
                         remove must return -706 and the key stays present and
                         readable; after TTL+margin the remove returns 0 and the
                         key is gone.
          lease_holder   client-3: reads the key (acquires lease) before
                         lease_acquired; sleeps partition_sec+margin for the tc
                         qdisc to be restored; after lease_removed reads the key
                         and must observe -704/MISS, never the old payload.
        """
        self._make_sessions()
        store = self._runtime.store
        config = self._runtime.replica_config
        role = os.environ.get("MCS_LEASE_ROLE", "").strip()
        if not role:
            cid = os.environ.get("MCS_SYNC_CLIENT_ID", "")
            match = re.search(r"(\d+)$", cid)
            idx = int(match.group(1)) if match else 1
            role = {1: "probe_remover", 2: "writer", 3: "lease_holder"}.get(
                idx, "observer")

        ttl_ms = max(1, int(self.args.lease_ttl_ms))
        ttl_margin_sec = ttl_ms / 1000.0 + 0.35
        partition_sec = max(0.0, float(self.args.lease_partition_sec))
        recovery_margin = max(0.0, float(self.args.lease_recovery_margin_sec))
        size = int(self.args.value_size)
        payload = self.payload_factory.build(0)
        key = self.args.key_prefix + ".lease-partition"

        stats = PhaseStats(name="lease_network_partition")
        stats.start_time = time.perf_counter()
        result = {
            "role": role,
            "ttl_ms": ttl_ms,
            "partition_sec": partition_sec,
            "value_size": size,
        }
        sessions = self._make_sessions()
        if not sessions or sessions[0]._zcopy is None:
            raise RuntimeError(
                "lease_network_partition requires the zcopy buffer pool")
        zview = sessions[0]._zcopy
        ptr = zview.pool.slot_ptr(zview.slot_offset)

        def record(ok: bool, latency: float, code, bytes_processed: int = 0):
            errors = Counter() if ok else Counter({str(code): 1})
            self._record(
                stats, max(0.0, latency),
                RequestResult(
                    request_ok=bool(ok),
                    kv_successes=int(bool(ok)),
                    kv_failures=int(not ok),
                    bytes_processed=bytes_processed if ok else 0,
                    error_counts=errors,
                ),
                1,
            )

        def exists() -> int:
            try:
                return int(store.is_exist(key))
            except Exception:  # noqa: BLE001
                return -9999

        def read_key():
            ctypes.memset(ptr, 0, size)
            begin = time.perf_counter()
            try:
                rc = self._ret_code(store.get_into(key, ptr, size))
            except Exception:  # noqa: BLE001
                rc = -9999
            latency = time.perf_counter() - begin
            data = ctypes.string_at(ptr, size) if rc == size else None
            return rc, latency, data

        try:
            if role == "writer":
                begin = time.perf_counter()
                try:
                    put_rc = self._ret_code(
                        store.put(key, payload, config=config))
                except Exception:  # noqa: BLE001
                    put_rc = -9999
                result["put_rc"] = put_rc
                record(put_rc == 0, time.perf_counter() - begin, put_rc,
                       size if put_rc == 0 else 0)
                begin = time.perf_counter()
                try:
                    got = store.get(key)
                except Exception:  # noqa: BLE001
                    got = None
                read_ok = (put_rc == 0 and isinstance(got, (bytes, bytearray))
                           and bytes(got) == payload)
                result["read_ok"] = bool(read_ok)
                result["read_rc"] = 0 if read_ok else -9999
                record(read_ok, time.perf_counter() - begin,
                       0 if read_ok else -9999, size if read_ok else 0)
                # The verification read above granted this writer a lease;
                # wait it out so the later -706 can only come from client-3.
                time.sleep(ttl_margin_sec)
                result["writer_lease_wait_ms"] = int(round(ttl_margin_sec * 1000))
                self._barrier("key_written")
                self._barrier("lease_acquired")
                self._barrier("lease_removed")
                result["post_exists"] = exists()

            elif role == "probe_remover":
                self._barrier("key_written")
                self._barrier("lease_acquired")
                begin = time.perf_counter()
                try:
                    rm_inside = self._ret_code(store.remove(key))
                except Exception:  # noqa: BLE001
                    rm_inside = -9999
                inside_exist = exists()
                result["remove_inside_rc"] = rm_inside
                result["inside_exist"] = inside_exist
                record(rm_inside == -706 and inside_exist == 1,
                       time.perf_counter() - begin, rm_inside)
                rc, latency, data = read_key()
                inside_read_ok = (rc == size and data == payload)
                result["inside_get_rc"] = rc
                result["inside_read_ok"] = bool(inside_read_ok)
                record(inside_read_ok, latency, rc, size if inside_read_ok else 0)
                # The read above gave this probe its own lease as well; wait
                # TTL + margin so the remove after TTL is not blocked by us.
                time.sleep(ttl_margin_sec)
                begin = time.perf_counter()
                try:
                    rm_after = self._ret_code(store.remove(key))
                except Exception:  # noqa: BLE001
                    rm_after = -9999
                after_exist = exists()
                result["remove_after_rc"] = rm_after
                result["after_exist"] = after_exist
                record(rm_after == 0 and after_exist == 0,
                       time.perf_counter() - begin, rm_after)
                rc2, latency2, _data2 = read_key()
                after_absent = (rc2 != size and after_exist == 0)
                result["after_get_rc"] = rc2
                result["after_get_code"] = str(rc2)
                result["after_get_absent"] = bool(after_absent)
                record(after_absent, latency2, rc2)
                self._barrier("lease_removed")

            elif role == "lease_holder":
                self._barrier("key_written")
                rc, latency, data = read_key()
                lease_get_ok = (rc == size and data == payload)
                result["lease_get_rc"] = rc
                result["lease_get_ok"] = bool(lease_get_ok)
                record(lease_get_ok, latency, rc, size if lease_get_ok else 0)
                # The read lease is granted before this ready marker is written;
                # the driver installs the tc partition on this node before
                # releasing lease_acquired (barrier_wait = inject).
                self._barrier("lease_acquired")
                wait_sec = partition_sec + recovery_margin
                result["partition_wait_sec"] = wait_sec
                time.sleep(wait_sec)
                self._barrier("lease_removed")
                codes = []
                stale = 0
                final_rc = None
                final_code = None
                final_absent = False
                deadline = time.time() + 10.0
                attempts = 0
                while True:
                    attempts += 1
                    rc, latency, _data = read_key()
                    code = str(rc)
                    codes.append(code)
                    if rc == size:
                        # Any successful read after removal is a resurrected or
                        # stale value, regardless of payload bytes.
                        stale += 1
                        final_rc = rc
                        final_code = "STALE_OR_RESURRECTED"
                        final_absent = False
                        record(False, latency, final_code)
                        break
                    final_rc = rc
                    final_code = code
                    if rc == -704 and exists() == 0:
                        final_absent = True
                        record(True, latency, rc)
                        break
                    # Transient RPC errors while client-3 reconnects after the
                    # qdisc is removed: retry briefly, but never accept success.
                    if time.time() >= deadline or attempts >= 20:
                        final_absent = False
                        record(False, latency, rc)
                        break
                    time.sleep(0.5)
                result["post_recovery_codes"] = codes
                result["post_recovery_attempts"] = attempts
                result["post_recovery_final_rc"] = final_rc
                result["post_recovery_final_code"] = final_code
                result["post_recovery_absent"] = bool(final_absent)
                result["stale_reads"] = stale
                result["post_recovery_exists"] = exists()

            else:
                for point in ("key_written", "lease_acquired", "lease_removed"):
                    self._barrier(point)
                result["observer"] = True
        finally:
            stats.end_time = time.perf_counter()
            self.scenario_data["lease_partition"] = result
            log_phase_stats(stats)
        return stats

    def _run_steady_phase(self, phase_name: str) -> PhaseStats:
        """Time-based write/read of a bounded per-lane key pool.

        Unlike mixed_rw this does not depend on prepared objects that vanish
        when the master restarts: each lane keeps rewriting/reading its own
        small pool, so after a restart writes make keys readable again.
        """
        deadline = time.time() + self.args.runtime
        start = self.args.object_id_start
        total = max(1, self.args.nr_objects)
        seed_base = self.args.rand_seed

        def worker(session, lane_id):
            rng = random.Random(seed_base + 2000 + lane_id)
            pool = list(range(start + lane_id, start + total,
                              max(1, self.lane_count)))
            if not pool:
                pool = [start + lane_id]
            cursor = 0
            written = []
            seen = set()

            def run(stats: PhaseStats) -> None:
                nonlocal cursor
                while time.time() < deadline:
                    do_read = (written and
                               rng.randrange(100) < self.args.rwmixread)
                    if do_read:
                        count = max(1, self.args.batch_size)
                        ids = [rng.choice(written) for _ in range(count)]
                        begin = time.perf_counter()
                        result = session.get_ids(ids, verify=True)
                        self._record(stats, time.perf_counter() - begin,
                                     result, len(ids))
                        continue
                    ids = []
                    for _ in range(max(1, self.args.batch_size)):
                        ids.append(pool[cursor % len(pool)])
                        cursor += 1
                    begin = time.perf_counter()
                    result = session.put_ids(ids)
                    self._record(stats, time.perf_counter() - begin,
                                 result, len(ids))
                    for oid in result.successful_object_ids:
                        if oid not in seen:
                            seen.add(oid)
                            written.append(oid)

            return run

        return self._run_threads(phase_name, worker)

    def _maybe_prepare_dataset(self) -> Optional[PhaseStats]:
        if self.args.prepare_mode == "none":
            return None
        if self.args.prepare_mode == "write" or self.args.scenario == "mixed_rw":
            stats = self._run_fixed_write(
                "prepare_write",
                self._prepare_budget(),
                strict=True,
                write_scope="prepared",
            )
            self._phase_gap("main_run")
            return stats
        return None

    def _perform_graceful_close(self) -> None:
        """Close the store explicitly after all lanes stopped (RT015).

        worker lanes have already been joined by _run_threads, so this is a
        safe point: sessions/pool close, then store.close() unmounts the
        client-owned segment gracefully (no SIGKILL, no TTL wait).
        """
        if self._graceful_closed:
            return
        LOG.info("graceful_close: workload stopped; calling store.close()")
        began = time.time()
        self.close()
        self._graceful_closed = True
        self.scenario_data["graceful_close"] = {
            "signaled": True,
            "closed": True,
            "elapsed_sec": round(time.time() - began, 3),
        }
        LOG.info("graceful_close: store closed in %.3fs",
                 time.time() - began)

    def _maybe_mixed_post_audit(self) -> Optional[dict]:
        """Optional replica-status audit after mixed_rw (RT010)."""
        if not self.args.post_audit or not self._post_audit_allowed():
            return None
        if self._runtime is None:
            return None
        settle = max(0.0, float(
            getattr(self.args, "post_audit_settle_sec", 0.0) or 0.0))
        if settle > 0:
            LOG.info("mixed_rw post_audit: waiting %.1fs for peers to settle",
                     settle)
            time.sleep(settle)
        start_arg = getattr(self.args, "post_audit_start", -1)
        start = (self.args.object_id_start if start_arg is None or start_arg < 0
                 else int(start_arg))
        objects = int(getattr(self.args, "post_audit_objects", 0) or 0)
        if objects <= 0:
            objects = int(self.args.nr_objects)
        keys = [make_key(self.args.key_prefix, self.args.key_size, oid)
                for oid in range(start, start + objects)]
        audit = self._audit_replica_status("mixed_rw_audit", keys)
        self.scenario_data["replica_audit"] = audit
        return audit

    def _key_for(self, oid: int) -> str:
        return make_key(self.args.key_prefix, self.args.key_size, int(oid))

    def _cross_node_steady_rw(self):
        self._make_sessions()
        start = int(self.args.object_id_start)
        span = max(1, int(self.args.nr_objects))
        total = max(span, int(self.args.shared_total_objects or (start + span)))
        warm = self._run_fixed_write(
            "cross_warmup", span, strict=True, write_scope="prepared")
        self._barrier("warmed")
        deadline = time.time() + max(0, int(self.args.runtime))
        remote_ratio = max(0.0, min(1.0, float(self.args.remote_read_ratio)))
        batch = max(1, int(self.args.batch_size))

        def worker(session, lane_id):
            rng = random.Random(int(self.args.rand_seed) * 100003 + lane_id)

            def run(stats):
                cursor = 0
                while time.time() < deadline and not GRACEFUL_CLOSE.is_set():
                    if rng.randrange(100) < int(self.args.rwmixread):
                        ids = []
                        for _ in range(batch):
                            if (total > span
                                    and rng.randrange(1000)
                                    < int(remote_ratio * 1000)):
                                x = rng.randrange(total - span)
                                oid = x if x < start else x + span
                            else:
                                oid = start + rng.randrange(span)
                            ids.append(oid)
                        t0 = time.perf_counter()
                        res = session.get_ids(ids, verify=True)
                        self._record(stats, time.perf_counter() - t0,
                                     res, len(ids))
                    else:
                        ids = [start + ((cursor + i) % span)
                               for i in range(batch)]
                        cursor = (cursor + batch) % span
                        t0 = time.perf_counter()
                        res = session.put_ids(ids)
                        self._record(stats, time.perf_counter() - t0,
                                     res, len(ids))
            return run

        steady = self._run_threads("cross_node_steady_rw", worker)
        return [warm, steady]

    def _lease_contention(self):
        sessions = self._make_sessions()
        store = self._runtime.store
        config = self._runtime.replica_config
        hotspot = max(1, int(self.args.hotspot_objects))
        priv_span = max(1, int(self.args.nr_objects))
        priv_start = int(self.args.object_id_start)
        total = max(1, int(self.args.shared_total_objects
                          or (priv_start + priv_span)))
        nclients = max(1, (total - hotspot) // priv_span) if total > hotspot else 1
        idx = max(0, (priv_start - hotspot) // priv_span)
        prefill_ids = [oid for oid in range(hotspot)
                       if oid % nclients == idx]
        prefill_ids.extend(range(priv_start, priv_start + priv_span))
        pre = PhaseStats(name="lease_prefill")
        pre.start_time = time.perf_counter()
        session0 = sessions[0]
        batch = max(1, int(self.args.batch_size))
        for off in range(0, len(prefill_ids), batch):
            ids = prefill_ids[off:off + batch]
            t0 = time.perf_counter()
            res = session0.put_ids(ids)
            self._record(pre, time.perf_counter() - t0, res, len(ids))
            if res.kv_failures:
                raise RuntimeError(
                    "lease prefill failed ids=%s errors=%s"
                    % (ids[:4], res.error_counts))
        pre.end_time = time.perf_counter()
        self._barrier("prefilled")
        lock = threading.Lock()
        counters = {
            "private_reject_706": 0, "private_win_after_ttl": 0,
            "private_early_remove": 0, "private_verify_failures": 0,
            "shared_miss": 0, "shared_706": 0, "shared_win": 0,
            "shared_verify_failures": 0, "forbidden": {},
        }
        deadline = time.time() + max(0, int(self.args.runtime))
        lease_ttl = max(0.001, float(self.args.lease_ttl_ms) / 1000.0)

        def worker(session, lane_id):
            rng = random.Random(int(self.args.rand_seed) * 100019 + lane_id)
            pkey_id = priv_start + (lane_id % priv_span)
            pkey = self._key_for(pkey_id)

            def bump(key, n=1):
                with lock:
                    counters[key] = counters.get(key, 0) + n

            def bad_code(code, where):
                with lock:
                    f = counters["forbidden"]
                    f["%s:%s" % (where, code)] = f.get(
                        "%s:%s" % (where, code), 0) + 1

            def rec(stats, t0, ok, kv=1, err=None):
                errs = Counter()
                if not ok:
                    errs[str(err if err is not None else "OP_FAIL")] += 1
                res = RequestResult(
                    request_ok=ok, kv_successes=kv if ok else 0,
                    kv_failures=0 if ok else kv, error_counts=errs)
                self._record(stats, time.perf_counter() - t0, res, kv)

            def run(stats):
                while time.time() < deadline and not GRACEFUL_CLOSE.is_set():
                    payload = self.payload_factory.build(pkey_id)
                    t0 = time.perf_counter()
                    gres = session.get_ids([pkey_id], verify=True)
                    self._record(stats, time.perf_counter() - t0, gres, 1)
                    if not (gres.request_ok and gres.kv_successes == 1):
                        bump("private_verify_failures")
                    t0 = time.perf_counter()
                    rc = store.remove(pkey)
                    dt = time.perf_counter() - t0
                    if rc == -706:
                        bump("private_reject_706")
                        rec(stats, t0, True)
                    elif rc == 0:
                        bump("private_early_remove")
                        rec(stats, t0, False, 1, "LEASE_EARLY_REMOVE")
                    else:
                        bad_code(rc, "private_remove_in_lease")
                        rec(stats, t0, False, 1, rc)
                    time.sleep(lease_ttl + 0.05)
                    if GRACEFUL_CLOSE.is_set():
                        break
                    t0 = time.perf_counter()
                    rc = store.remove(pkey)
                    if rc == 0:
                        bump("private_win_after_ttl")
                        rec(stats, t0, True)
                    elif rc == -706:
                        rec(stats, t0, False, 1, "LEASE_STILL_REJECTED")
                    else:
                        bad_code(rc, "private_remove_after_ttl")
                        rec(stats, t0, False, 1, rc)
                    t0 = time.perf_counter()
                    rc = store.put(pkey, payload, config=config)
                    if rc == 0 and store.is_exist(pkey) == 1:
                        rec(stats, t0, True)
                    else:
                        bad_code(rc, "private_reinsert")
                        rec(stats, t0, False, 1, rc)
                    hid = rng.randrange(hotspot)
                    hkey = self._key_for(hid)
                    hpayload = self.payload_factory.build(hid)
                    if lane_id % 2 == 0:
                        # Lease-holder lanes only get the key and keep its
                        # read lease live for TTL; they do not remove it.
                        got = store.get(hkey)
                        if got is None or got == b"":
                            bump("shared_miss")
                        elif got != hpayload:
                            bump("shared_verify_failures")
                        # Stagger holders from the synchronized 2.05s private
                        # loop cadence so independent remover lanes overlap
                        # live leases instead of firing just after TTL expiry.
                        time.sleep(min(0.5, lease_ttl * 0.25))
                    else:
                        # Independent remover lanes race with any client's
                        # live read lease on the shared hotspot pool:
                        # -706 when another lane/client holds the lease,
                        # 0 when the key is free (then restore it), and
                        # -704/-703 when another remover deleted it or its
                        # reinsert replica is transiently not ready.
                        t0 = time.perf_counter()
                        rc = store.remove(hkey)
                        if rc == -706:
                            bump("shared_706")
                        elif rc == 0:
                            bump("shared_win")
                            store.put(hkey, hpayload, config=config)
                        elif rc in (-704, -703):
                            bump("shared_miss")
                        else:
                            bad_code(rc, "shared_remove")
            return run

        st = self._run_threads("lease_contention", worker)
        self.scenario_data["lease_contention"] = dict(counters)
        return [pre, st]

    def _tiered_cross_node_read(self):
        sessions = self._make_sessions()
        store = self._runtime.store
        start = int(self.args.object_id_start)
        span = max(1, int(self.args.nr_objects))
        total = max(span, int(self.args.shared_total_objects or (start + span)))
        batch = max(1, int(self.args.batch_size))
        ids_all = list(range(start, start + span))
        write_deadline = time.time() + max(
            1.0, float(getattr(self.args, "eviction_write_timeout_sec", 600.0)))
        idx_lock = threading.Lock()
        next_idx = [0]

        def writer_worker(session, lane_id):
            def run(stats):
                while True:
                    with idx_lock:
                        i = next_idx[0]
                        if i >= len(ids_all):
                            return
                        part = ids_all[i:i + batch]
                        next_idx[0] = i + len(part)
                    attempt = 0
                    while True:
                        attempt += 1
                        t0 = time.perf_counter()
                        res = session.put_ids(part)
                        self._record(stats, time.perf_counter() - t0,
                                     res, len(part))
                        if res.request_ok:
                            break
                        if time.time() >= write_deadline:
                            raise RuntimeError(
                                "tiered_cross_node_read write failed after "
                                "%ds ids=%s errors=%s"
                                % (getattr(self.args,
                                           "eviction_write_timeout_sec", 600),
                                   part[:4], res.error_counts))
                        time.sleep(min(0.5, 0.05 * min(attempt, 10)))
            return run

        write_stats = self._run_threads("tiered_write", writer_worker)
        wait_sec = max(1, int(getattr(self.args, "offload_wait_sec", 600)))
        wait_until = time.time() + wait_sec
        sample_n = min(span, 512)
        step = max(1, span // sample_n)
        sample_ids = [start + min(span - 1, i * step)
                      for i in range(sample_n)]
        sample_keys = [self._key_for(oid) for oid in sample_ids]
        wait_ready = False
        last_audit = {}
        while True:
            last_audit = self._audit_replica_status(
                "tiered_wait", sample_keys)
            objects = int(last_audit.get("objects") or 0)
            disk_only = int(last_audit.get("local_disk_only_keys") or 0)
            mem = int(last_audit.get("memory_keys") or 0)
            proc = int(last_audit.get("processing_replicas") or 0)
            qerr = int(last_audit.get("query_errors") or 0)
            if (objects > 0 and disk_only >= max(1, int(objects * 0.1))
                    and mem < objects and proc == 0 and qerr == 0):
                wait_ready = True
                break
            if time.time() >= wait_until:
                break
            time.sleep(2.0)
        settle = max(0.0, float(getattr(self.args, "offload_settle_sec", 0.0)))
        if settle > 0:
            time.sleep(min(settle, 30.0))
        remote_deadline = time.time() + max(0, int(self.args.runtime))
        remote_ratio = float(self.args.remote_read_ratio)
        counters = {"remote_candidate": 0, "remote_verified": 0,
                    "remote_missing": 0, "remote_mismatch": 0}
        lock = threading.Lock()

        def reader_worker(session, lane_id):
            rng = random.Random(int(self.args.rand_seed) * 100061 + lane_id)

            def run(stats):
                while (time.time() < remote_deadline
                       and not GRACEFUL_CLOSE.is_set()):
                    if total > span and rng.randrange(1000) < int(remote_ratio * 1000):
                        x = rng.randrange(total - span)
                        oid = x if x < start else x + span
                    else:
                        oid = start + rng.randrange(span)
                    key = self._key_for(oid)
                    try:
                        descs = store.get_replica_desc(key) or []
                        if not isinstance(descs, (list, tuple)):
                            descs = [descs]
                        has_mem = any(
                            getattr(d, "is_memory_replica", lambda: False)()
                            for d in descs)
                        has_disk = any(
                            getattr(d, "is_local_disk_replica", lambda: False)()
                            for d in descs)
                    except Exception:  # noqa: BLE001
                        continue
                    if has_mem or not has_disk:
                        continue
                    with lock:
                        counters["remote_candidate"] += 1
                    t0 = time.perf_counter()
                    res = session.get_ids([oid], verify=True)
                    self._record(stats, time.perf_counter() - t0, res, 1)
                    with lock:
                        if res.kv_successes == 1:
                            counters["remote_verified"] += 1
                        elif res.verify_failures:
                            counters["remote_mismatch"] += 1
                        else:
                            counters["remote_missing"] += 1
                    time.sleep(0.005)
            return run

        read_stats = self._run_threads("tiered_remote_read", reader_worker)
        # Hold every client at a done barrier before any process closes its
        # local-disk offload RPC server.  Without it, clients whose remote-read
        # deadline expires a few seconds early start tearing down FileStorage
        # while peers are still reading LOCAL_DISK objects on them, producing
        # end-of-run RPC_FAIL -> bench MISS noise on healthy nodes.
        self._barrier("done")
        self.scenario_data["tiered_cross_node"] = {
            "objects": span,
            "sample_objects": int(last_audit.get("objects") or 0),
            "sample_local_disk_only": int(last_audit.get("local_disk_only_keys") or 0),
            "sample_memory_keys": int(last_audit.get("memory_keys") or 0),
            "wait_ready": wait_ready,
            "remote_candidate": counters["remote_candidate"],
            "remote_verified": counters["remote_verified"],
            "remote_missing": counters["remote_missing"],
            "remote_mismatch": counters["remote_mismatch"],
        }
        return [write_stats, read_stats]

    def _scale_wave_audit(self):
        self._make_sessions()
        start = int(self.args.object_id_start)
        span = max(1, int(self.args.nr_objects))
        total = max(span, int(self.args.shared_total_objects or (start + span)))
        batch = max(1, int(self.args.batch_size))
        warm = None
        if not self.args.join_running:
            warm = self._run_fixed_write(
                "scale_warmup", span, strict=True, write_scope="prepared")
            self._barrier("warmed")
        deadline = time.time() + max(0, int(self.args.runtime))

        def worker(session, lane_id):
            rng = random.Random(int(self.args.rand_seed) * 100057 + lane_id)

            def run(stats):
                while time.time() < deadline and not GRACEFUL_CLOSE.is_set():
                    if rng.randrange(100) < int(self.args.rwmixread):
                        ids = [rng.randrange(total) for _ in range(batch)]
                        t0 = time.perf_counter()
                        res = session.get_ids(ids, verify=True)
                        self._record(stats, time.perf_counter() - t0,
                                     res, len(ids))
                    else:
                        ids = [rng.randrange(total) for _ in range(batch)]
                        t0 = time.perf_counter()
                        res = session.put_ids(ids)
                        self._record(stats, time.perf_counter() - t0,
                                     res, len(ids))
            return run

        st = self._run_threads("scale_wave_audit", worker)
        graceful = GRACEFUL_CLOSE.is_set()
        if graceful:
            self._perform_graceful_close()
        self.scenario_data["scale_wave"] = {
            "joined_running": bool(self.args.join_running),
            "graceful_closed": bool(graceful),
            "duration_sec": int(self.args.runtime),
        }
        return [p for p in (warm, st) if p is not None]

    def run(self) -> List[PhaseStats]:
        LOG.info(
            "scenario=%s io_api=%s numjobs=%d iodepth=%d lanes=%d batch_size=%d value_size=%d nr_objects=%d prepare_objects=%d write_objects=%d memory_replica_num=%d nof_replica_num=%d dfs_replica_num=%d verify=%s",
            self.args.scenario,
            self.args.io_api,
            self.args.numjobs,
            self.args.iodepth,
            self.lane_count,
            self.args.batch_size,
            self.args.value_size,
            self.args.nr_objects,
            self._prepare_budget(),
            self.args.write_objects,
            self.args.memory_replica_num,
            self.args.nof_replica_num,
            self.args.dfs_replica_num,
            self.args.verify,
        )

        sync_points = SYNC_POINTS_BY_SCENARIO.get(self.args.scenario, ())
        if "start" in sync_points and self._sync_enabled():
            # Finish store setup before entering the start barrier so the
            # barrier releases all clients into their workload together.
            self._make_sessions()
            self._barrier("start")

        phases: List[PhaseStats] = []
        if self.args.scenario == "verify_write":
            phases.append(
                self._run_fixed_write(
                    "write_verify",
                    self._write_budget(),
                    strict=True,
                    write_scope="prepared",
                )
            )
            self._phase_gap("verify_read")
            phases.append(
                self._run_read_phase(
                    "verify_read", verify=True, sequential=True, loop=False
                )
            )
            return phases

        if self.args.scenario == "fill":
            phases.append(
                self._run_fixed_write("fill_write", self._write_budget(), strict=False)
            )
            return phases

        if self.args.scenario == "write_perf":
            total_objects = self._write_budget()
            if self.args.runtime > 0:
                phases.append(self._run_time_based_write("write_perf", total_objects))
            else:
                phases.append(
                    self._run_fixed_write("write_perf", total_objects, strict=False)
                )
            if self.args.post_audit:
                start = self.args.object_id_start
                keys = [make_key(self.args.key_prefix, self.args.key_size, oid)
                        for oid in range(start, start + total_objects)]
                self.scenario_data["replica_audit"] = self._audit_replica_status(
                    "write_perf_audit", keys)
                pv_keys = int(getattr(self.args, "post_verify_keys", 0) or 0)
                if pv_keys > 0:
                    pv_stats, pv_block = self._post_verify_sample(
                        start, int(total_objects), pv_keys)
                    phases.append(pv_stats)
                    self.scenario_data["post_verify"] = pv_block
            return phases

        if self.args.scenario == "mixed_metadata":
            phases.append(self._mixed_metadata())
            return phases

        if self.args.scenario == "remove_perf":
            phases.append(
                self._run_fixed_write(
                    "prepare_write",
                    self._prepare_budget(),
                    strict=True,
                    write_scope="prepared",
                )
            )
            self._barrier("remove_start")
            phases.append(self._remove_prepared())
            return phases

        if self.args.scenario == "shared_verify":
            if self.args.shared_role == "writer":
                phases.append(
                    self._run_fixed_write(
                        "shared_write",
                        self._write_budget(),
                        strict=True,
                        write_scope="prepared",
                    )
                )
            else:
                phases.append(
                    self._run_read_range(
                        "shared_read",
                        self.args.object_id_start,
                        self.args.nr_objects,
                    )
                )
            return phases

        if self.args.scenario == "allocation_strategy":
            phases.append(
                self._run_fixed_write(
                    "allocation_write", self._write_budget(),
                    strict=True, write_scope="prepared"))
            phases.append(self._inspect_allocation())
            return phases

        if self.args.scenario == "namespace_isolation":
            phases.append(self._namespace_isolation())
            return phases

        if self.args.scenario == "offload_conservation":
            phases.extend(self._offload_conservation())
            return phases

        if self.args.scenario == "offload_scale_in":
            phases.extend(self._offload_scale_in())
            return phases

        if self.args.scenario == "eviction_with_offload_tiering":
            phases.extend(self._eviction_with_offload_tiering())
            return phases

        if self.args.scenario == "lease_ttl":
            phases.append(self._lease_ttl())
            return phases

        if self.args.scenario == "lease_network_partition":
            phases.append(self._lease_network_partition())
            return phases

        if self.args.scenario == "replica_verify":
            phases.extend(self._replica_verify())
            return phases

        if self.args.scenario == "write_verify_after_fault":
            phases.extend(self._write_verify_after_fault())
            return phases

        if self.args.scenario == "put_crash_after_rdma":
            phases.extend(self._put_crash_after_rdma())
            return phases

        if self.args.scenario == "byte_watermark_eviction":
            phases.extend(self._byte_watermark_eviction())
            return phases

        if self.args.scenario == "cross_node_steady_rw":
            phases.extend(self._cross_node_steady_rw())
            return phases

        if self.args.scenario == "lease_contention":
            phases.extend(self._lease_contention())
            return phases

        if self.args.scenario == "tiered_cross_node_read":
            phases.extend(self._tiered_cross_node_read())
            return phases

        if self.args.scenario == "scale_wave_audit":
            phases.extend(self._scale_wave_audit())
            return phases

        if self.args.scenario == "steady_rw":
            phases.append(self._run_steady_phase("steady_rw"))
            # Hold every client at a done barrier before any of them closes
            # its store/segments.  Without it, clients that hit the deadline
            # slightly first tear down segments while peers still have RDMA
            # operations in flight, producing end-of-run -800/-707 noise on
            # healthy nodes (and occasionally a 30s CQ stall).  The done gate
            # keeps all segments alive until every lane has stopped issuing
            # operations, then releases all clients to close together.
            self._barrier("done")
            return phases

        prepared = self._maybe_prepare_dataset()
        if prepared is not None:
            phases.append(prepared)
        phases.append(self._run_mixed_phase("mixed_rw", self._write_budget()))
        if GRACEFUL_CLOSE.is_set():
            self._perform_graceful_close()
        self._maybe_mixed_post_audit()
        return phases


def log_overall_summary(phases: List[PhaseStats]) -> None:
    overall = merge_stats("overall", phases)
    LOG.info("=== overall summary ===")
    log_phase_stats(overall)


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    setup_logging(args.log_level)
    _install_signal_handlers()
    runner: Optional[BenchmarkRunner] = None
    try:
        runner = BenchmarkRunner(args)
        phases = runner.run()
        log_overall_summary(phases)
        runner.write_outputs(phases)
        if any(phase.verify_failures > 0 for phase in phases):
            return 20
        if (args.verify or args.scenario == "verify_write") and any(
            phase.misses > 0 for phase in phases if "read" in phase.name
        ):
            return 21
        # The shared_verify reader wrote nothing: any miss means the object written
        # by another client was not visible, which is exactly the failure this
        # scenario exists to catch.
        if (args.scenario in ("shared_verify", "replica_verify")
                and any(phase.misses > 0 for phase in phases)
                and (args.scenario != "shared_verify"
                     or args.shared_role == "reader")):
            return 21
        if args.scenario in {
            "mixed_metadata",
            "remove_perf",
            "allocation_strategy",
            "namespace_isolation",
            "offload_conservation",
            "lease_ttl",
            "lease_network_partition",
            "replica_verify",
            "lease_contention",
        } and any(phase.failed_kvs > 0 for phase in phases):
            return 22
        return 0
    except KeyboardInterrupt:
        LOG.warning("benchmark interrupted")
        return 130
    except Exception as exc:  # pragma: no cover - CLI entry path
        LOG.exception("benchmark failed: %s", exc)
        return 1
    finally:
        if runner is not None:
            runner.close()


if __name__ == "__main__":
    raise SystemExit(main())
