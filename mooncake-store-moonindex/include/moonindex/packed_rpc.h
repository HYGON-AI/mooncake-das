#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "moonindex/rpc_types.h"

namespace mooncake::moonindex::packed {

// Soft packing threshold on total key bytes per RPC batch. Valid requests
// exceeding this threshold fall back to the legacy owning request layout.
constexpr size_t kDefaultMaxPackedBatchKeyBytes = 16ULL * 1024 * 1024;

// Overflow- and limit-checked byte accumulation for batch key lengths.
inline bool CheckedAddKeyBytes(size_t current, size_t len, size_t max_key_bytes,
                               size_t* out) noexcept {
    if (len > std::numeric_limits<size_t>::max() - current ||
        current + len > max_key_bytes) {
        return false;
    }
    *out = current + len;
    return true;
}

// Tag carrying a pre-validated total key byte count for Owned construction.
struct PrevalidatedBytes {
    size_t total = 0;
};

// Receive-only layouts mirror the existing contract. The client still owns
// its strings. These transient views never travel through the worker queue.
struct Read {
    std::string client_id;
    std::vector<std::string_view> keys;
    uint32_t rpc_timeout_ms = 0;
};

struct StartItem {
    std::string_view key;
    uint64_t object_size = 0;
};

struct Start {
    std::string client_id;
    std::vector<StartItem> items;
    uint32_t rpc_timeout_ms = 0;
};

struct EndItem {
    std::string_view key;
    uint32_t bucket_id = 0;
    uint64_t offset = 0;
    std::optional<uint64_t> object_checksum;
};

struct RevokeItem {
    std::string_view key;
    uint32_t bucket_id = 0;
    uint64_t offset = 0;
};

template <class Item>
struct TerminalWire {
    std::string client_id;
    ServerEpoch server_epoch{};
    std::vector<Item> items;
};

struct Terminal {
    std::vector<BasicBatchPutEndItem<std::string_view>> items;
    std::string client_id;
};

// Own a stable allocation per batch, independent of transport lifetime.
// Moving the request never moves the key bytes and clears the source views.
// Copying is intentionally disabled.
template <class Layout>
class Owned final : public Layout {
   public:
    explicit Owned(Layout input,
                   size_t max_key_bytes = kDefaultMaxPackedBatchKeyBytes)
        : Layout(std::move(input)) {
        size_t total = 0;
        Visit([&](std::string_view key) {
            if (!CheckedAddKeyBytes(total, key.size(), max_key_bytes, &total)) {
                throw std::length_error("RPC key byte count exceeds limit");
            }
        });
        PackBytes(total);
    }

    // Internal fast path when the caller already validated lengths and summed
    // total key bytes in a single pass.
    Owned(Layout input, PrevalidatedBytes validated)
        : Layout(std::move(input)) {
        PackBytes(validated.total);
    }

    Owned(Owned&& other) noexcept
        : Layout(std::move(static_cast<Layout&>(other))),
          bytes_(std::move(other.bytes_)) {
        other.ClearViews();
    }

    Owned& operator=(Owned&& other) noexcept {
        if (this != &other) {
            static_cast<Layout&>(*this) =
                std::move(static_cast<Layout&>(other));
            bytes_ = std::move(other.bytes_);
            other.ClearViews();
        }
        return *this;
    }

    Owned(const Owned&) = delete;
    Owned& operator=(const Owned&) = delete;

    const char* Data() const noexcept { return bytes_.get(); }

   private:
    void PackBytes(size_t total) {
        if (total != 0) {
            bytes_.reset(new char[total]);
        }
        char* p = bytes_.get();
        Visit([&](std::string_view& key) {
            if (key.empty()) {
                key = {};
                return;
            }
            std::memcpy(p, key.data(), key.size());
            key = std::string_view(p, key.size());
            p += key.size();
        });
    }

    template <class Fn>
    void Visit(Fn fn) {
        if constexpr (requires { this->keys; }) {
            for (auto& key : this->keys) fn(key);
        } else {
            for (auto& item : this->items) fn(item.key);
        }
    }

    void ClearViews() noexcept {
        if constexpr (requires { this->keys; }) {
            this->keys.clear();
        } else {
            this->items.clear();
        }
    }

    std::unique_ptr<char[]> bytes_;
};

template <class Item>
Terminal Convert(TerminalWire<Item> input) {
    Terminal out;
    out.client_id = std::move(input.client_id);
    out.items.reserve(input.items.size());
    for (auto& i : input.items) {
        if constexpr (std::is_same_v<Item, EndItem>) {
            out.items.push_back({i.key, input.server_epoch, i.bucket_id,
                                 i.offset, PutAction::END, i.object_checksum});
        } else {
            static_assert(std::is_same_v<Item, RevokeItem>);
            out.items.push_back({i.key, input.server_epoch, i.bucket_id,
                                 i.offset, PutAction::REVOKE, std::nullopt});
        }
    }
    return out;
}

}  // namespace mooncake::moonindex::packed
