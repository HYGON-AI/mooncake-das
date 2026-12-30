#!/usr/bin/env bash
# Exercise the release gate without HIP hardware or private providers.
set -euo pipefail

root=$(cd "$(dirname "$0")/../../.." && pwd)
gate="$root/plugins/verify_release.sh"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export REQUIRE_ABI_SMOKE=1

expect_failure() {
    local providers=$1 reason=$2
    if EXPECT_PROVIDERS="$providers" bash "$gate" "$tmp" >"$tmp/log" 2>&1; then
        cat "$tmp/log"
        echo "Gate accepted invalid package ($providers)" >&2
        exit 1
    fi
    grep -F "$reason" "$tmp/log" || { cat "$tmp/log"; exit 1; }
}

cp "$1" "$tmp/libmooncake_dfe.so.1"
expect_failure all '缺少 libmooncake_ahe.so.1'

# Abort if the gate tries to run GPU operations during the ABI handshake.
cc -shared -fPIC -I "$root/mooncake-common/include" -x c - \
    -o "$tmp/libmooncake_ahe.so.1" <<'EOF'
#include <stdlib.h>
#include <string.h>
#include "ext/mooncake_private_ext_abi.h"

static void* create(void* u, int d, uint32_t n) { abort(); }
static int submit(void* u, void* h, const mooncake_ahe_copy_range* r,
                  size_t n, uint32_t k) { abort(); }
static int sync_handle(void* u, void* h) { abort(); }
static void destroy(void* u, void* h) { abort(); }

int mooncake_ahe_extension_get(mooncake_ahe_ext* ext) {
    if (ext->abi_version != MOONCAKE_AHE_ABI_VERSION ||
        ext->struct_size != sizeof(*ext)) {
        return MOONCAKE_EXT_STATUS_INVALID_ARGUMENT;
    }
    const char* skip = getenv("FAKE_AHE_MISSING");
    if (!skip || strcmp(skip, "create")) ext->create = create;
    if (!skip || strcmp(skip, "submit")) ext->submit = submit;
    if (!skip || strcmp(skip, "sync")) ext->sync = sync_handle;
    if (!skip || strcmp(skip, "destroy")) ext->destroy = destroy;
    return MOONCAKE_EXT_STATUS_OK;
}
EOF

unset FAKE_AHE_MISSING
expect_failure all '缺少 mc_copy_kernel.co'
printf 'fixture\n' >"$tmp/mc_copy_kernel.co"
EXPECT_PROVIDERS=all bash "$gate" "$tmp"
rm "$tmp/libmooncake_dfe.so.1"
expect_failure all '缺少 libmooncake_dfe.so.1'
EXPECT_PROVIDERS=ahe bash "$gate" "$tmp"
for callback in create submit sync destroy; do
    FAKE_AHE_MISSING="$callback" expect_failure ahe \
        'AHE required callbacks are incomplete'
done
