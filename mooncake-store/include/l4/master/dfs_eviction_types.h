#pragma once

#include <cstddef>
#include <cstdint>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <vector>

#include "types.h"

namespace mooncake {
namespace l4 {

// Lease scope bookkeeping for one DFS eviction pass. The eviction runner
// creates a scope on the stack; validated replicas record their deadline so
// that a force-remove or same-key replacement can restore the lease after
// metadata removal.
//
// Promoted from MasterService::DfsEvictionLeaseScope (P3 unit51).
struct DfsEvictionLeaseScope {
    TenantId tenant_id;
    std::unordered_map<std::string, std::chrono::system_clock::time_point>
        deadlines;
};

// Pre-loop context computed by MasterDfsEvictionRunner before delegating to
// MasterService::RunBucketDfsEvictionImpl. Carries the retry outcome so the
// side-effecting RetryFailedEvictions() call runs exactly once.
struct DfsEvictionInitResult {
    size_t retried = 0;
    bool evicted = false;
};

// Parallel worker pool for DFS bucket eviction. Spawns N threads that wait on
// a condition variable; Run() dispatches a sharded lambda and blocks until all
// workers finish. Self-contained: no MasterService dependencies.
//
// Promoted from MasterService::DfsEvictionWorkerPool (P3 unit51).
class DfsEvictionWorkerPool {
   public:
    ~DfsEvictionWorkerPool() { Stop(); }

    void Start(size_t worker_count) {
        if (worker_count <= 1) return;
        std::lock_guard<std::mutex> dispatch_lock(dispatch_mutex_);
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (stop_ || !workers_.empty()) return;
        }
        std::vector<std::thread> created;
        created.reserve(worker_count);
        try {
            for (size_t i = 0; i < worker_count; ++i) {
                created.emplace_back(&DfsEvictionWorkerPool::WorkerLoop,
                                     this, i);
            }
        } catch (...) {
            {
                std::lock_guard<std::mutex> lock(mutex_);
                stop_ = true;
            }
            work_cv_.notify_all();
            for (auto& worker : created) {
                if (worker.joinable()) worker.join();
            }
            {
                std::lock_guard<std::mutex> lock(mutex_);
                stop_ = false;
            }
            // LOG(ERROR) << "Failed to start DFS eviction worker pool "
            //               "(requested="
            //            << worker_count << ", created=" << created.size()
            //            << "); falling back to inline eviction";
            return;
        }
        std::lock_guard<std::mutex> lock(mutex_);
        if (stop_) {
            for (auto& worker : created) {
                if (worker.joinable()) worker.join();
            }
            return;
        }
        workers_ = std::move(created);
        worker_count_.store(workers_.size(), std::memory_order_release);
    }

    void Stop() {
        std::lock_guard<std::mutex> dispatch_lock(dispatch_mutex_);
        std::vector<std::thread> to_join;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stop_ = true;
            worker_count_.store(0, std::memory_order_release);
            to_join.swap(workers_);
        }
        work_cv_.notify_all();
        for (auto& worker : to_join) {
            if (worker.joinable()) worker.join();
        }
    }

    size_t WorkerCount() const noexcept {
        return worker_count_.load(std::memory_order_acquire);
    }

    uint64_t ParallelRunCount() const noexcept {
        return parallel_runs_.load(std::memory_order_acquire);
    }

    template <typename Fn>
    bool Run(size_t expected_workers, Fn&& fn) {
        std::unique_lock<std::mutex> dispatch_lock(dispatch_mutex_,
                                                   std::try_to_lock);
        if (!dispatch_lock.owns_lock()) return false;
        std::unique_lock<std::mutex> lock(mutex_);
        if (stop_ || workers_.empty() ||
            workers_.size() != expected_workers) {
            return false;
        }
        parallel_runs_.fetch_add(1, std::memory_order_relaxed);
        task_fn_ = [](void* ctx, size_t wid) {
            (*static_cast<std::remove_reference_t<Fn>*>(ctx))(wid);
        };
        task_ctx_ = std::addressof(fn);
        remaining_workers_.store(workers_.size(),
                                 std::memory_order_release);
        ++task_epoch_;
        work_cv_.notify_all();
        done_cv_.wait(lock, [this] {
            return remaining_workers_.load(std::memory_order_acquire) == 0;
        });
        task_fn_ = nullptr;
        task_ctx_ = nullptr;
        return true;
    }

   private:
    void WorkerLoop(size_t worker_id) {
        uint64_t seen_epoch = 0;
        while (true) {
            void (*fn)(void*, size_t) = nullptr;
            void* ctx = nullptr;
            {
                std::unique_lock<std::mutex> lock(mutex_);
                work_cv_.wait(lock, [this, seen_epoch] {
                    return stop_ || task_epoch_ != seen_epoch;
                });
                if (stop_) break;
                seen_epoch = task_epoch_;
                fn = task_fn_;
                ctx = task_ctx_;
            }
            if (fn != nullptr) {
                try {
                    fn(ctx, worker_id);
                } catch (const std::exception& e) {
                    (void)e;
                    // LOG(ERROR) << "DFS eviction worker " << worker_id
                    //            << " caught exception: " << e.what();
                } catch (...) {
                    // LOG(ERROR) << "DFS eviction worker " << worker_id
                    //            << " caught unknown exception";
                }
            }
            if (remaining_workers_.fetch_sub(1, std::memory_order_acq_rel) ==
                1) {
                std::lock_guard<std::mutex> lock(mutex_);
                done_cv_.notify_one();
            }
        }
    }

    std::mutex dispatch_mutex_;
    std::mutex mutex_;
    std::condition_variable work_cv_;
    std::condition_variable done_cv_;
    std::vector<std::thread> workers_;
    std::atomic<size_t> worker_count_{0};
    std::atomic<uint64_t> parallel_runs_{0};
    bool stop_{false};
    uint64_t task_epoch_{0};
    std::atomic<size_t> remaining_workers_{0};
    void (*task_fn_)(void*, size_t){nullptr};
    void* task_ctx_{nullptr};
};

}  // namespace l4
}  // namespace mooncake
