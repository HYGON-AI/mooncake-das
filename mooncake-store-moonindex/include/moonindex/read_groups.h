#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <utility>
#include <vector>

#include "moonindex/rpc_dispatcher.h"

namespace mooncake::moonindex {

// Read-only dispatch. The caller owns lifecycle serialization. Construct a
// fresh instance on each dispatcher Start, then publish it after Start.
class ReadGroups {
    using Pool = BoundedWorkerPool;

   public:
    explicit ReadGroups(const ServerConfig& cfg)
        : id_(next_id_.fetch_add(1, std::memory_order_relaxed)) {
        const uint32_t n = cfg.read_pool_groups;
        if (n == 0 || n > cfg.read_pool_threads ||
            n > cfg.read_pool_queue_size) {
            return;
        }
        auto share = [n](uint32_t total, uint32_t i) {
            return total / n + (i < total % n ? 1u : 0u);
        };
        widths_.reserve(n);
        pools_.reserve(n);
        for (uint32_t i = 0; i < n; ++i) {
            const uint32_t width = share(cfg.read_pool_threads, i);
            widths_.push_back(width);
            pools_.push_back(std::make_unique<Pool>(
                width, share(cfg.read_pool_queue_size, i)));
        }
    }

    ~ReadGroups() { Stop(); }

    ReadGroups(const ReadGroups&) = delete;
    ReadGroups& operator=(const ReadGroups&) = delete;

    bool Start() {
        if (started_ || pools_.empty()) return false;
        started_ = true;
        for (auto& pool : pools_) {
            if (!pool->Start()) {
                Stop();
                return false;
            }
        }
        closing_.store(false, std::memory_order_release);
        return true;
    }

    bool TryEnqueue(Pool::Task&& task) {
        if (closing_.load(std::memory_order_acquire)) return false;
        const size_t n = pools_.size();
        if (n == 1) return pools_[0]->TryEnqueue(std::move(task));

        // Only the first submission per I/O thread needs a shared counter.
        struct Home {
            uint64_t id = 0;
            size_t index = 0;
        };
        static thread_local Home home;
        if (home.id != id_) {
            home = {id_, next_.fetch_add(1, std::memory_order_relaxed) % n};
        }
        size_t chosen = home.index;
        uint64_t best = Load(chosen);
        if (best >= widths_[chosen]) {
            for (size_t k = 1; k < n; ++k) {
                const size_t i = (home.index + k) % n;
                const uint64_t load = Load(i);
                if (load * widths_[chosen] < best * widths_[i]) {
                    chosen = i;
                    best = load;
                }
            }
        }
        // Snapshots are hints. Each pool makes the final admission decision
        // under its own lock and leaves a rejected task untouched.
        for (size_t k = 0; k < n; ++k) {
            if (pools_[(chosen + k) % n]->TryEnqueue(std::move(task))) {
                return true;
            }
        }
        return false;
    }

    void Stop(bool cancel_pending = true) {
        if (!started_) return;
        closing_.store(true, std::memory_order_release);
        // Cancel pending tasks in every group before joining any worker.
        for (auto& pool : pools_) pool->Close(cancel_pending);
        for (auto& pool : pools_) pool->Join();
        started_ = false;
    }

    uint64_t QueueDepth() const {
        uint64_t total = 0;
        for (const auto& pool : pools_) total += pool->QueueDepth();
        return total;
    }

    uint64_t InFlight() const {
        uint64_t total = 0;
        for (const auto& pool : pools_) total += pool->InFlight();
        return total;
    }

   private:
    uint64_t Load(size_t i) const {
        return pools_[i]->QueueDepth() + pools_[i]->InFlight();
    }

    inline static std::atomic<uint64_t> next_id_{1};
    const uint64_t id_;
    std::vector<std::unique_ptr<Pool>> pools_;
    std::vector<uint32_t> widths_;
    std::atomic<size_t> next_{0};
    std::atomic<bool> closing_{true};
    bool started_ = false;
};

}  // namespace mooncake::moonindex
