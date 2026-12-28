"""Interpret a single server's BatchPutStart queue snapshot."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class WriteQueue:
    queue_model: str
    lane_count: int
    queue_depth: int
    in_flight: int | None
    lane_in_flight: tuple[int, ...] | None
    lane_utilization: float | None


def _counter(value, name):
    if type(value) is not int or not 0 <= value < 2**64:
        raise ValueError(f"invalid {name}")
    return value


def _vector(queues, name):
    values = queues.get(name)
    if not isinstance(values, list) or not values:
        raise ValueError(f"missing or empty {name}")
    return tuple(_counter(v, name) for v in values)


def parse_write_queue(queues) -> WriteQueue | None:
    """Return None for absent metrics. Reject malformed or mixed samples."""
    if not isinstance(queues, dict):
        raise ValueError("missing server queues")
    legacy = "write_lane_queue_depths" in queues
    depth_key = "write_start_queue_depth"
    total_key = "write_start_in_flight"
    shared = depth_key in queues
    if shared != (total_key in queues):
        raise ValueError("incomplete shared write queue counters")
    if legacy and shared:
        raise ValueError("mixed write queue models")
    if not legacy and not shared:
        if "write_lane_in_flight" in queues:
            raise ValueError("missing write queue depth")
        return None

    # Both versions may report worker activity. A legacy depth-only sample
    # still establishes the Lane count, but cannot prove any worker idle.
    if legacy:
        depths = _vector(queues, "write_lane_queue_depths")
        depth = sum(depths)
        if "write_lane_in_flight" not in queues:
            return WriteQueue("per_lane", len(depths), depth, None, None, None)

    lanes = _vector(queues, "write_lane_in_flight")
    if max(lanes) > 1:
        raise ValueError("invalid write_lane_in_flight worker flag")
    busy = sum(lanes)
    if shared:
        # Atomics are sampled separately. The total may differ from busy.
        depth = _counter(queues[depth_key], depth_key)
        total = _counter(queues[total_key], total_key)
        if total > len(lanes):
            raise ValueError("write_start_in_flight exceeds Lane count")
    else:
        if len(depths) != len(lanes):
            raise ValueError("conflicting write queue Lane counts")
        total = busy
    return WriteQueue(
        "shared" if shared else "per_lane",
        len(lanes),
        depth,
        total,
        lanes,
        busy / len(lanes),
    )
