#pragma once

#include <sys/types.h>

#include <array>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "storage/distributed/object_storage_adapter.h"
#include "storage/distributed/cmx/cmx_config.h"
#include "types.h"

namespace mooncake {

inline bool IsCmxKeyStringSafe(std::string_view key,
                               size_t max_key_size = kCmxDefaultMaxKeySize) {
    return !key.empty() && key.size() <= max_key_size &&
           key.find('\0') == std::string_view::npos;
}

// Reversibly encodes an arbitrary Mooncake logical key into a printable,
// NUL-free provider key with optional cluster prefix.
inline ObjectKey EncodeCmxKey(std::string_view logical_key,
                              std::string_view prefix = {}) {
    std::string encoded;
    encoded.reserve(prefix.size() + 4 + logical_key.size() * 2);
    encoded.append(prefix);
    encoded.append("mc1:");
    constexpr char kHexDigits[] = "0123456789abcdef";
    for (unsigned char byte : logical_key) {
        encoded.push_back(kHexDigits[byte >> 4]);
        encoded.push_back(kHexDigits[byte & 0x0f]);
    }
    return encoded;
}

inline tl::expected<std::string, ErrorCode> DecodeCmxKey(
    std::string_view provider_key, std::string_view prefix = {}) {
    if (!provider_key.starts_with(prefix)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::string_view rest = provider_key.substr(prefix.size());
    constexpr std::string_view kMarker = "mc1:";
    if (!rest.starts_with(kMarker)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    rest.remove_prefix(kMarker.size());
    if (rest.empty() || (rest.size() % 2) != 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto decode_nibble = [](char c) -> int {
        if (c >= '0' && c <= '9') return c - '0';
        if (c >= 'a' && c <= 'f') return c - 'a' + 10;
        if (c >= 'A' && c <= 'F') return c - 'A' + 10;
        return -1;
    };
    std::string logical_key;
    logical_key.reserve(rest.size() / 2);
    for (size_t i = 0; i < rest.size(); i += 2) {
        int hi = decode_nibble(rest[i]);
        int lo = decode_nibble(rest[i + 1]);
        if (hi < 0 || lo < 0) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        logical_key.push_back(static_cast<char>((hi << 4) | lo));
    }
    return logical_key;
}

// Derives a deterministic 128-bit key digest matching Burst-GIN's
// `akey_override[16]` layout.
inline std::array<uint8_t, 16> DeriveCmxAkey16(std::string_view provider_key) {
    uint64_t h1 = 14695981039346656037ULL;
    uint64_t h2 = 0x9e3779b97f4a7c15ULL;
    for (unsigned char ch : provider_key) {
        h1 ^= ch;
        h1 *= 1099511628211ULL;
        h2 ^= static_cast<uint64_t>(ch) + 0x9e3779b97f4a7c15ULL;
        h2 *= 0xff51afd7ed558ccdULL;
        h2 ^= (h2 >> 33);
    }
    h1 ^= h1 >> 33;
    h1 *= 0xff51afd7ed558ccdULL;
    h1 ^= h1 >> 33;
    h2 ^= h2 >> 33;
    h2 *= 0xc4ceb9fe1a85ec53ULL;
    h2 ^= h2 >> 33;

    std::array<uint8_t, 16> out{};
    for (int i = 0; i < 8; ++i) {
        out[i] = static_cast<uint8_t>((h1 >> (i * 8)) & 0xffU);
        out[8 + i] = static_cast<uint8_t>((h2 >> (i * 8)) & 0xffU);
    }
    return out;
}

struct CmxIoRequest {
    ObjectKey provider_key;
    std::vector<Slice> slices;
    uint64_t size = 0;
};

struct CmxCapacityStat {
    uint64_t total_bytes = 0;
    uint64_t used_bytes = 0;
};

using CmxIoResults = std::vector<tl::expected<void, ErrorCode>>;

/**
 * @brief Pure virtual abstraction over CMX-SDK / Burst-GIN transport so the
 *        Mooncake adapter and unit tests build independently of vendor headers.
 */
class CmxDriver {
   public:
    virtual ~CmxDriver() = default;

    virtual tl::expected<void, ErrorCode> Init() = 0;
    virtual void Shutdown() {}
    virtual tl::expected<void, ErrorCode> CheckHealth() {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }

    virtual uint64_t MaxValueSize() const = 0;
    virtual uint32_t MaxKeySize() const { return kCmxDefaultMaxKeySize; }
    virtual const std::string& KeyPrefix() const {
        static const std::string kEmpty;
        return kEmpty;
    }
    virtual bool SupportsSinglePutAttempt() const { return true; }
    virtual bool SupportsOverwrite() const { return true; }

    virtual tl::expected<CmxCapacityStat, ErrorCode> GetCapacity() {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }

    virtual CmxIoResults BatchPut(std::span<const CmxIoRequest> requests) = 0;
    virtual CmxIoResults BatchGet(std::span<const CmxIoRequest> requests) = 0;
    virtual CmxIoResults BatchDelete(
        std::span<const ObjectKey> provider_keys) = 0;

    virtual tl::expected<bool, ErrorCode> Exists(
        const ObjectKey& provider_key) = 0;
    virtual tl::expected<std::vector<KeyInfo>, ErrorCode> ListKeys() {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }

    // Reserved for range reads / upstream RFC #4296 migration.
    virtual tl::expected<size_t, ErrorCode> GetRange(
        const ObjectKey& provider_key, void* buf, size_t len, off_t offset) {
        (void)provider_key;
        (void)buf;
        (void)len;
        (void)offset;
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }
};

}  // namespace mooncake
