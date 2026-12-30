#!/usr/bin/env python3
"""Mount a Mooncake global segment and stay alive (the "segment provider" role for the bench).

Usage:
  python3 holder.py --master 10.0.0.1:5001 --local-hostname 10.0.0.2:17800 --size 16GiB
On SIGTERM it calls close() explicitly, which really sends UnmountSegment (instead of being SIGKILLed).
"""

from __future__ import annotations

import argparse
import signal
import sys
import threading
import time

from mooncake.store import MooncakeDistributedStore


def parse_size(text: str) -> int:
    units = {
        "B": 1, "K": 1000, "KB": 1000, "KI": 1024, "KIB": 1024,
        "M": 1000 ** 2, "MB": 1000 ** 2, "MI": 1024 ** 2, "MIB": 1024 ** 2,
        "G": 1000 ** 3, "GB": 1000 ** 3, "GI": 1024 ** 3, "GIB": 1024 ** 3,
    }
    raw = text.strip()
    upper = raw.upper()
    for suffix, scale in sorted(units.items(), key=lambda item: -len(item[0])):
        if upper.endswith(suffix):
            number = raw[: -len(suffix)].strip()
            if number:
                return int(float(number) * scale)
    return int(raw, 0)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--master", required=True, help="master rpc ip:port")
    ap.add_argument("--metadata-server", default="P2PHANDSHAKE")
    ap.add_argument("--local-hostname", required=True, help="external address of this segment, ip:port")
    ap.add_argument("--protocol", default="tcp")
    ap.add_argument("--devices", default="")
    ap.add_argument("--size", required=True, help="segment size, e.g. 16GiB")
    ap.add_argument("--enable-ssd-offload", action="store_true",
                    help="let this holder segment offload to local SSD")
    ap.add_argument("--ssd-offload-path", default="",
                    help="absolute local directory for holder SSD offload")
    args = ap.parse_args()

    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())

    size = parse_size(args.size)
    store = MooncakeDistributedStore()
    if args.enable_ssd_offload and not args.ssd_offload_path:
        print("[holder] --enable-ssd-offload requires --ssd-offload-path",
              flush=True)
        return 2
    rc = store.setup(
        args.local_hostname,
        args.metadata_server,
        size,
        0,                      # a holder needs no local buffer
        args.protocol,
        args.devices,
        args.master,
        enable_ssd_offload=bool(args.enable_ssd_offload),
        ssd_offload_path=args.ssd_offload_path if args.enable_ssd_offload else "",
    )
    print(f"[holder] setup rc={rc} local={args.local_hostname} size={size}", flush=True)
    if rc != 0:
        return rc

    while not stop.wait(1.0):
        pass
    print("[holder] closing...", flush=True)
    try:
        store.close()
    except Exception as exc:  # noqa: BLE001
        print(f"[holder] close failed: {exc!r}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
