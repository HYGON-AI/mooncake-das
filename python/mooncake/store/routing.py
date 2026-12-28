"""Build optional MoonIndex routing hints before dispatching a Store batch.

Use the same selected positions to prepare keys, buffers and hints. For
example, after setup with ClientOptions.enable_moonindex(...)

    opts = {}
    if getattr(store, "moonindex_enabled", lambda: False)():
        opts["route_hints"] = build_route_hints(chain, positions)
    keys = [chain[i] for i in positions]
    flags = store.batch_is_exist(keys, **opts)

Choose whether to use the keyword before sending a write. Do not retry
a write on TypeError or after a timeout.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence

_WINDOW_KEYS = 128


def build_route_hints(
    chain: Sequence[str | bytes | None],
    positions: Iterable[int] | None = None,
) -> list[tuple[str | bytes, int, int]]:
    """Return sparse (key, start_idx, end_idx) ranges in batch order.

    Input positions are zero-based in the original chain after the root.
    Output indices are zero-based in the selected batch, end exclusive.
    Keep the original chain indices even when its heads are outside the
    batch. A None head omits that range, so each key routes independently.
    """
    size = len(chain)
    result = []

    def emit(window: int, start: int, end: int) -> None:
        head = chain[window]
        if head is None:
            return
        if not isinstance(head, (str, bytes)):
            raise TypeError("expected a str, bytes or None head")
        if not head:
            raise ValueError("use None for an unavailable head")
        result.append((head, start, end))

    if positions is None:
        for i in range(0, size, _WINDOW_KEYS):
            emit(i, i, min(i + _WINDOW_KEYS, size))
        return result

    previous = None
    start = end = 0
    for pos in positions:
        if isinstance(pos, bool) or not isinstance(pos, int):
            raise TypeError("expected an integer chain position")
        if not 0 <= pos < size:
            raise ValueError("chain position out of bounds")
        window = pos - pos % _WINDOW_KEYS
        if window != previous:
            if previous is not None:
                emit(previous, start, end)
            previous = window
            start = end
        end += 1
    if previous is not None:
        emit(previous, start, end)
    return result
