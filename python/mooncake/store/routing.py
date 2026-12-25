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
) -> list[tuple[int, str | bytes | None]]:
    """Project a prefix chain onto the caller's batch in its original order.

    Position zero is the first object after the root. Pass zero-based chain
    positions in exactly the same order as the batch keys. The chain must
    retain the original indices, including positions outside this batch.
    Only window heads are read. Use None for an unavailable head so that
    each object in that run routes by its own key.
    """
    size = len(chain)
    if positions is None:
        positions = range(size)
    result = []
    head = previous = None
    count = 0
    for pos in positions:
        if isinstance(pos, bool) or not isinstance(pos, int):
            raise TypeError("expected an integer chain position")
        if not 0 <= pos < size:
            raise ValueError("chain position out of bounds")
        start = pos - pos % _WINDOW_KEYS
        if start != previous:
            if count:
                result.append((count, head))
            head = chain[start]
            if head is not None:
                if not isinstance(head, (str, bytes)):
                    raise TypeError("expected a str, bytes or None head")
                if not head:
                    raise ValueError("use None for an unavailable head")
            previous = start
            count = 0
        count += 1
    if count:
        result.append((count, head))
    return result
