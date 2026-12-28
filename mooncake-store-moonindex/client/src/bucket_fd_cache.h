#pragma once

#include <cassert>
#include <chrono>
#include <cstdint>
#include <iterator>
#include <list>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>

namespace mooncake {
class Environ;
}

namespace mooncake::moonindex {

struct BucketFdConfig {
    uint32_t read_capacity;
    uint32_t write_capacity;
    std::chrono::milliseconds idle_timeout;
    std::chrono::milliseconds sweep_interval;

    static BucketFdConfig FromEnvironment(const Environ& env);
};

// One instance per direction. The caller opens a missing file outside
// the lock and calls Get again to reconcile concurrent opens.
template <class Handle, class Clock = std::chrono::steady_clock>
class BucketFdCache {
    struct Pending {
        std::string key;
        bool invalidated = false;
    };

   public:
    // Track only concurrent cold opens. Failed opens leave via the
    // destructor, including exceptions and direct-to-buffered fallback.
    class OpenAttempt {
        friend class BucketFdCache;
        BucketFdCache* cache_ = nullptr;
        typename std::list<Pending>::iterator entry_;

       public:
        OpenAttempt() = default;
        OpenAttempt(const OpenAttempt&) = delete;
        OpenAttempt& operator=(const OpenAttempt&) = delete;
        ~OpenAttempt() {
            if (!cache_) return;
            std::lock_guard lock(cache_->mutex_);
            cache_->pending_.erase(entry_);
        }
    };

    BucketFdCache(uint32_t capacity, std::chrono::milliseconds idle)
        : capacity_(capacity), idle_(idle) {
        assert(capacity_ > 0 && idle_.count() > 0);
    }

    std::shared_ptr<Handle> Get(const std::string& key,
                                std::shared_ptr<Handle> opened = {},
                                OpenAttempt* attempt = nullptr) {
        // Retired handles and a losing concurrent open must be released
        // after unlocking, even when the adapter blocks in CloseFile.
        Entries retired;
        std::lock_guard lock(mutex_);
        const auto now = Clock::now();
        Expire(now, retired);
        if (attempt && opened) {
            assert(attempt->cache_ == this);
            const auto entry = attempt->entry_;
            const bool stale = entry->invalidated;
            pending_.erase(entry);
            attempt->cache_ = nullptr;
            if (stale) return opened;
        }
        auto it = entries_.find(key);
        if (it != entries_.end()) {
            it->second->used = now;
            lru_.splice(lru_.begin(), lru_, it->second);
            return it->second->handle;
        }
        if (!opened) {
            if (attempt) {
                pending_.push_front({key});
                attempt->entry_ = pending_.begin();
                attempt->cache_ = this;
            }
            return {};
        }
        if (lru_.size() == capacity_) RetireOldest(retired);
        lru_.push_front({key, opened, now});
        try {
            entries_.emplace(lru_.front().key, lru_.begin());
        } catch (...) {
            lru_.pop_front();
            throw;
        }
        return opened;
    }

    void Sweep() {
        Entries retired;
        std::lock_guard lock(mutex_);
        Expire(Clock::now(), retired);
    }

    void Invalidate(std::string_view key,
                    const std::shared_ptr<Handle>& failed) {
        Entries retired;
        std::lock_guard lock(mutex_);
        const auto it = entries_.find(key);
        if (it == entries_.end() || it->second->handle != failed) return;
        retired.splice(retired.end(), lru_, it->second);
        entries_.erase(it);
        for (auto& pending : pending_) {
            if (pending.key == key) pending.invalidated = true;
        }
    }

   private:
    struct Entry {
        std::string key;
        std::shared_ptr<Handle> handle;
        typename Clock::time_point used;
    };
    using Entries = std::list<Entry>;

    void Expire(typename Clock::time_point now, Entries& retired) {
        while (!lru_.empty() && now - lru_.back().used >= idle_) {
            RetireOldest(retired);
        }
    }

    void RetireOldest(Entries& retired) {
        entries_.erase(lru_.back().key);
        retired.splice(retired.end(), lru_, std::prev(lru_.end()));
    }

    const uint32_t capacity_;
    const std::chrono::milliseconds idle_;
    std::mutex mutex_;
    std::list<Pending> pending_;
    Entries lru_;
    // List nodes own the keys. Splicing keeps their addresses stable.
    std::unordered_map<std::string_view, typename Entries::iterator> entries_;
};

}  // namespace mooncake::moonindex
