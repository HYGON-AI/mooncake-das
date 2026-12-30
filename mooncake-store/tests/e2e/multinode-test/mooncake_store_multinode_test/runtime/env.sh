#!/bin/bash
# Mooncake runtime environment (idempotent, safe to source repeatedly)
#
# Background:
#   * wheels built in-tree from 0.3.14 onward: import works out of the box, no workaround needed.
#   * the wheel in the 0.3.10-era image: transfer_engine depends on a glog renamed by auditwheel,
#     DT_NEEDED cannot find the data symbol FLAGS_stop_logging_if_full_disk, so LD_PRELOAD is required;
#     mooncake_master also lacks the libyaml-cpp.so.0.7 name and needs a symlink.
# So probe first, and do nothing if it already works.

MC_DIST=${MC_DIST:-/usr/local/lib/python3.10/dist-packages}
MC_SHCA_LIBS="$MC_DIST/mooncake_transfer_engine_shca.libs"

if python3 -c "import mooncake.store" >/dev/null 2>&1; then
  :   # new package, nothing to do
else
  if [[ -f "$MC_SHCA_LIBS/libyaml-cpp-0ff4f621.so.0.7.0" ]]; then
    ln -sfn "$MC_SHCA_LIBS/libyaml-cpp-0ff4f621.so.0.7.0" "$MC_SHCA_LIBS/libyaml-cpp.so.0.7"
  fi
  case ":$LD_LIBRARY_PATH:" in
    *":$MC_SHCA_LIBS:"*) : ;;
    *) export LD_LIBRARY_PATH="$MC_SHCA_LIBS:$MC_DIST/mooncake${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" ;;
  esac
  if [[ -f "$MC_SHCA_LIBS/libglog-c040a6f3.so.0.4.0" ]]; then
    export LD_PRELOAD="$MC_SHCA_LIBS/libglog-c040a6f3.so.0.4.0${LD_PRELOAD:+:$LD_PRELOAD}"
  fi
fi

export MOONCAKE_PROTOCOL=${MOONCAKE_PROTOCOL:-tcp}
export MOONCAKE_DEVICE=${MOONCAKE_DEVICE:-}
export MOONCAKE_TE_META_DATA_SERVER=${MOONCAKE_TE_META_DATA_SERVER:-P2PHANDSHAKE}
export MC_ENDPOINT_IDLE_TIMEOUT=${MC_ENDPOINT_IDLE_TIMEOUT:-15}
return 0 2>/dev/null || exit 0
