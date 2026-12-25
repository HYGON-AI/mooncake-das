#include "moonindex/types.h"

#include <random>

namespace mooncake::moonindex {
namespace {

constexpr std::string_view kHex = "0123456789abcdef";

bool IsUuidV4(const ServerEpoch& epoch) {
    return (epoch[6] >> 4) == 4 && (epoch[8] & 0xc0) == 0x80;
}

constexpr bool StartsGroup(size_t byte) {
    return byte == 4 || byte == 6 || byte == 8 || byte == 10;
}

}  // namespace

// The canonical UUID is a big-endian pair, unlike Store client ID text.
RpcUuid StoreEpoch(const ServerEpoch& bytes) {
    RpcUuid epoch{};
    for (size_t i = 0; i < 8; ++i) {
        epoch.first = (epoch.first << 8) | bytes[i];
        epoch.second = (epoch.second << 8) | bytes[i + 8];
    }
    return epoch;
}

ServerEpoch ServerEpochBytes(const RpcUuid& epoch) {
    ServerEpoch bytes{};
    for (size_t i = 0; i < 8; ++i) {
        bytes[7 - i] = static_cast<uint8_t>(epoch.first >> (8 * i));
        bytes[15 - i] = static_cast<uint8_t>(epoch.second >> (8 * i));
    }
    return bytes;
}

std::optional<ServerEpoch> ParseServerEpoch(std::string_view text) {
    if (text.size() != 36) {
        return std::nullopt;
    }

    ServerEpoch epoch{};
    size_t pos = 0;
    for (size_t i = 0; i < epoch.size(); ++i) {
        if (StartsGroup(i) && text[pos++] != '-') {
            return std::nullopt;
        }
        const auto high = kHex.find(text[pos++]);
        const auto low = kHex.find(text[pos++]);
        if (high == kHex.npos || low == kHex.npos) {
            return std::nullopt;
        }
        epoch[i] = static_cast<uint8_t>((high << 4) | low);
    }
    if (!IsUuidV4(epoch)) {
        return std::nullopt;
    }
    return epoch;
}

std::optional<std::string> FormatServerEpoch(const ServerEpoch& epoch) {
    if (!IsUuidV4(epoch)) {
        return std::nullopt;
    }

    std::string text;
    text.reserve(36);
    for (size_t i = 0; i < epoch.size(); ++i) {
        if (StartsGroup(i)) {
            text.push_back('-');
        }
        text.push_back(kHex[epoch[i] >> 4]);
        text.push_back(kHex[epoch[i] & 0xf]);
    }
    return text;
}

ServerEpoch GenerateServerEpoch() {
    std::random_device rd;
    ServerEpoch epoch{};
    for (size_t i = 0; i < epoch.size(); i += 4) {
        const uint32_t word = rd();
        epoch[i] = static_cast<uint8_t>((word >> 24) & 0xff);
        epoch[i + 1] = static_cast<uint8_t>((word >> 16) & 0xff);
        epoch[i + 2] = static_cast<uint8_t>((word >> 8) & 0xff);
        epoch[i + 3] = static_cast<uint8_t>(word & 0xff);
    }
    epoch[6] = static_cast<uint8_t>((epoch[6] & 0x0f) | 0x40);
    epoch[8] = static_cast<uint8_t>((epoch[8] & 0x3f) | 0x80);
    return epoch;
}

}  // namespace mooncake::moonindex
