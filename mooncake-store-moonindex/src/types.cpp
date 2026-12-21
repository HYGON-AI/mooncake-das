#include "moonindex/types.h"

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

}  // namespace mooncake::moonindex
