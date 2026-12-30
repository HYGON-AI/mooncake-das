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
#include <utility>
#include <ylt/metric/gauge.hpp>

#include "moonindex/bucket_fd_config.h"

namespace mooncake::moonindex {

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

    using Gauge = ylt::metric::gauge_t;
    BucketFdCache(uint32_t capacity, std::chrono::milliseconds idle,
                  std::shared_ptr<Gauge> size = {})
        : capacity_(capacity), idle_(idle), size_(std::move(size)) {
        assert(capacity_ > 0 && idle_.count() > 0);
        if (size_) size_->update(0);
    }

    ~BucketFdCache() {
        if (size_) size_->update(0);
    }

    std::shared_ptr<Handle> Get(const std::string& key,
                                std::shared_ptr<Handle> opened = {},
                                OpenAttempt* attempt = nullptr) {
        // Retired handles and a losing concurrent open must be released
        // after unlocking, even when the adapter blocks in CloseFile.
        Entries retired;
        std::lock_guard lock(mutex_);
        const SizeChange change{*this};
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
        const SizeChange change{*this};
        Expire(Clock::now(), retired);
    }

    void Invalidate(std::string_view key,
                    const std::shared_ptr<Handle>& failed) {
        Entries retired;
        std::lock_guard lock(mutex_);
        const auto it = entries_.find(key);
        if (it == entries_.end() || it->second->handle != failed) return;
        const SizeChange change{*this};
        retired.splice(retired.end(), lru_, it->second);
        entries_.erase(it);
        for (auto& pending : pending_) {
            if (pending.key == key) pending.invalidated = true;
        }
    }

   private:
    // Publish the final size under the lock, once per mutation. Replacing
    // an LRU entry at capacity never exposes a transient drop.
    struct SizeChange {
        const BucketFdCache& cache;
        const size_t before = cache.entries_.size();

        ~SizeChange() {
            const auto after = cache.entries_.size();
            if (cache.size_ && after != before) cache.size_->update(after);
        }
    };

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
    // The backend can outlive the client during a detached read.
    const std::shared_ptr<Gauge> size_;
    std::mutex mutex_;
    std::list<Pending> pending_;
    Entries lru_;
    // List nodes own the keys. Splicing keeps their addresses stable.
    std::unordered_map<std::string_view, typename Entries::iterator> entries_;
};

}  // namespace mooncake::moonindex
