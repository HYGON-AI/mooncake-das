#include "moonindex/local_memory_guard.h"

#include <algorithm>
#include <fstream>
#include <system_error>
#include <tuple>
#include <utility>

#include <glog/logging.h>

#ifdef __linux__
#include <unistd.h>
#endif

namespace mooncake::moonindex {

void RefreshLowUtilizationSnapshots(
    LocalBucketTable& table, std::vector<BucketMetaSnapshot>& snapshots,
    uint8_t threshold_pct, std::chrono::steady_clock::time_point now_mono,
    std::chrono::milliseconds submission_protection) {
    for (auto& snap : snapshots) {
        if (snap.state != LocalBucketState::SEALED) {
            continue;
        }
        if (now_mono < snap.sealed_at_mono ||
            now_mono - snap.sealed_at_mono < submission_protection) {
            continue;
        }
        const bool low = IsLowUtilizationBucket(snap.valid_bytes, snap.capacity,
                                                threshold_pct);
        if (snap.low_utilization != low) {
            snap.low_utilization = low;
            table.SetLowUtilization(snap.bucket_id, low);
        }
    }
}

uint64_t ReadProcessRssBytes() {
#ifdef __linux__
    std::ifstream statm("/proc/self/statm");
    uint64_t total_pages = 0;
    uint64_t resident_pages = 0;
    if (!(statm >> total_pages >> resident_pages)) {
        return 0;
    }
    const long page_size = ::sysconf(_SC_PAGESIZE);
    if (page_size <= 0) {
        return 0;
    }
    return resident_pages * static_cast<uint64_t>(page_size);
#else
    return 0;
#endif
}

uint64_t LocalMemoryGuard::ThresholdBytes(uint64_t budget_bytes, uint8_t pct) {
#ifdef __SIZEOF_INT128__
    return static_cast<uint64_t>(
        (static_cast<unsigned __int128>(budget_bytes) * pct) / 100U);
#else
    return (budget_bytes / 100) * pct + ((budget_bytes % 100) * pct) / 100;
#endif
}

LocalMemoryGuard::LocalMemoryGuard(const ServerConfig& config,
                                   BucketSlabPool& slab_pool,
                                   LocalBucketTable& bucket_table,
                                   ObjectIndex& object_index,
                                   LocalReclaimExecutor& reclaim_executor)
    : LocalMemoryGuard(config, slab_pool, bucket_table, object_index,
                       reclaim_executor, Hooks{}) {}

LocalMemoryGuard::LocalMemoryGuard(const ServerConfig& config,
                                   BucketSlabPool& slab_pool,
                                   LocalBucketTable& bucket_table,
                                   ObjectIndex& object_index,
                                   LocalReclaimExecutor& reclaim_executor,
                                   Hooks hooks)
    : config_(config),
      valid_init_(config_.Validate()),
      slab_pool_(slab_pool),
      bucket_table_(bucket_table),
      object_index_(object_index),
      reclaim_executor_(reclaim_executor),
      hooks_(std::move(hooks)) {}

LocalMemoryGuard::~LocalMemoryGuard() { Stop(); }

bool LocalMemoryGuard::LeaseValid() const {
    return !hooks_.lease_valid || hooks_.lease_valid();
}

LocalMemoryGuard::Clock::time_point LocalMemoryGuard::NowMono() const {
    return hooks_.now_mono ? hooks_.now_mono() : Clock::now();
}

uint64_t LocalMemoryGuard::MeasureRssBytes() const {
    return hooks_.read_rss_bytes ? hooks_.read_rss_bytes()
                                 : ReadProcessRssBytes();
}

uint64_t LocalMemoryGuard::MeasureLogicalBytes() const {
    if (hooks_.read_logical_bytes) {
        return hooks_.read_logical_bytes();
    }
    return slab_pool_.TotalSlabBytes() + object_index_.DirectoryBytes() +
           config_.local_mem_base_overhead_bytes;
}

ErrorCode LocalMemoryGuard::Start() {
    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    if (!valid_init_) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (started_) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    stopping_ = false;
    try {
        worker_ = std::thread(&LocalMemoryGuard::MonitorLoop, this);
    } catch (const std::system_error& e) {
        LOG(ERROR) << "Failed to start LocalMemoryGuard thread: " << e.what();
        return ErrorCode::INTERNAL_ERROR;
    }
    started_ = true;
    return ErrorCode::OK;
}

void LocalMemoryGuard::Stop() {
    std::thread to_join;
    {
        std::lock_guard<std::mutex> lock(lifecycle_mutex_);
        if (!started_) {
            return;
        }
        stopping_ = true;
        to_join = std::move(worker_);
        started_ = false;
    }
    wake_cv_.notify_all();
    if (to_join.joinable()) {
        to_join.join();
    }
}

uint32_t LocalMemoryGuard::EvaluateOnce() {
    std::lock_guard<std::mutex> lock(eval_mutex_);
    if (!valid_init_) {
        return 0;
    }

    const uint64_t rss = MeasureRssBytes();
    const uint64_t logical = MeasureLogicalBytes();
    const uint64_t effective = std::max(rss, logical);
    last_rss_bytes_.store(rss, std::memory_order_relaxed);
    last_logical_bytes_.store(logical, std::memory_order_relaxed);
    last_effective_bytes_.store(effective, std::memory_order_relaxed);

    const uint64_t low_bytes = ThresholdBytes(
        config_.memory_budget_bytes, config_.local_mem_low_watermark_pct);
    const uint64_t evict_bytes = ThresholdBytes(
        config_.memory_budget_bytes, config_.local_mem_evict_watermark_pct);
    const uint64_t hard_bytes =
        ThresholdBytes(config_.memory_budget_bytes,
                       config_.local_mem_hard_reject_watermark_pct);

    const bool hard_now = effective >= hard_bytes;
    const bool hard_prev =
        hard_reject_active_.exchange(hard_now, std::memory_order_release);
    if (hard_now && !hard_prev) {
        hard_reject_transitions_total_.fetch_add(1, std::memory_order_relaxed);
        LOG(WARNING) << "MoonIndex hard memory reject activated: effective="
                     << effective << " hard_bytes=" << hard_bytes;
    } else if (!hard_now && hard_prev) {
        LOG(INFO) << "MoonIndex hard memory reject cleared: effective="
                  << effective << " hard_bytes=" << hard_bytes;
    }

    bool evict_now = self_evict_active_.load(std::memory_order_acquire);
    if (!evict_now && effective >= evict_bytes) {
        evict_now = true;
        self_evict_active_.store(true, std::memory_order_release);
        LOG(WARNING) << "MoonIndex local memory self-eviction activated: "
                        "effective="
                     << effective << " evict_bytes=" << evict_bytes;
    } else if (evict_now && effective <= low_bytes) {
        evict_now = false;
        self_evict_active_.store(false, std::memory_order_release);
        LOG(INFO) << "MoonIndex local memory self-eviction stopped: effective="
                  << effective << " low_bytes=" << low_bytes;
    }

    if (!LeaseValid()) {
        return 0;
    }

    const auto now = NowMono();
    const auto protection =
        std::chrono::milliseconds(config_.submission_protection_ms);

    uint32_t retired = 0;
    const auto low_util_interval =
        std::chrono::milliseconds(config_.low_utilization_check_interval_ms);
    const bool low_util_due =
        last_low_util_check_ == Clock::time_point{} ||
        now < last_low_util_check_ ||
        now - last_low_util_check_ >= low_util_interval;
    const bool check_low_util =
        config_.low_utilization_threshold_pct > 0 &&
        (low_util_due || evict_now);
    if (!check_low_util && !evict_now) {
        return 0;
    }

    // Compact candidate record reused across low-utilization eviction and
    // memory self-eviction in a single O(N) min-heap pass.
    struct EvictCandidate {
        uint32_t bucket_id = 0;
        uint64_t last_hit_sec = 0;
        uint64_t sealed_at_s = 0;
        bool low_utilization = false;
    };
    auto worse_evict_priority = [](const EvictCandidate& a,
                                   const EvictCandidate& b) {
        const int a_cls = a.low_utilization ? 0 : 1;
        const int b_cls = b.low_utilization ? 0 : 1;
        return std::tie(a_cls, a.last_hit_sec, a.sealed_at_s, a.bucket_id) >
               std::tie(b_cls, b.last_hit_sec, b.sealed_at_s, b.bucket_id);
    };

    auto snapshots = bucket_table_.SnapshotAll();
    if (check_low_util) {
        last_low_util_check_ = now;
    }
    std::vector<EvictCandidate> candidates;
    if (evict_now) {
        candidates.reserve(snapshots.size());
    }
    for (auto& snap : snapshots) {
        if (snap.state != LocalBucketState::SEALED) {
            continue;
        }
        if (now < snap.sealed_at_mono ||
            now - snap.sealed_at_mono < protection) {
            continue;
        }
        const bool low = IsLowUtilizationBucket(
            snap.valid_bytes, snap.capacity,
            config_.low_utilization_threshold_pct);
        if (snap.low_utilization != low) {
            snap.low_utilization = low;
            bucket_table_.SetLowUtilization(snap.bucket_id, low);
        }
        if (evict_now || (check_low_util && low)) {
            candidates.push_back(EvictCandidate{
                .bucket_id = snap.bucket_id,
                .last_hit_sec = snap.last_hit_sec,
                .sealed_at_s = snap.sealed_at_s,
                .low_utilization = low,
            });
        }
    }
    snapshots.clear();

    // Build a single O(N) min-heap: low-utilization buckets sit ahead of
    // ordinary buckets, ordered coldest-first within each tier. Popping avoids
    // full O(N log N) sorting and prevents self-eviction from re-attempting
    // buckets already retired by proactive low-utilization eviction.
    std::make_heap(candidates.begin(), candidates.end(), worse_evict_priority);
    auto pop_next = [&]() -> EvictCandidate {
        std::pop_heap(candidates.begin(), candidates.end(),
                      worse_evict_priority);
        EvictCandidate cand = candidates.back();
        candidates.pop_back();
        return cand;
    };

    // Proactively retire local low-utilization SEALED buckets past submission
    // protection, independent of memory/global watermarks and GC Leader.
    if (check_low_util) {
        uint32_t low_retired = 0;
        const uint32_t low_limit = config_.low_utilization_evict_batch_size;
        while (!candidates.empty() && candidates.front().low_utilization &&
               low_retired < low_limit && LeaseValid()) {
            const EvictCandidate cand = pop_next();
            RetireRequest req;
            req.allow_active = false;
            req.check_submission_protection = true;
            req.submission_protection = protection;
            req.now_mono = NowMono();
            req.expected_low = true;
            req.low_threshold_pct = config_.low_utilization_threshold_pct;
            const RetireResult rr = reclaim_executor_.RetireAndReclaim(
                cand.bucket_id, req, ReclaimTrigger::kLowUtilization);
            if (rr == RetireResult::kRetired) {
                ++low_retired;
                ++retired;
                low_util_retired_total_.fetch_add(1, std::memory_order_relaxed);
            }
        }
    }

    if (!evict_now || !LeaseValid()) {
        return retired;
    }

    self_evict_rounds_total_.fetch_add(1, std::memory_order_relaxed);
    slab_pool_.TrimCache(0);

    uint32_t self_retired = 0;
    const uint32_t limit = config_.local_mem_self_evict_batch_size;
    while (!candidates.empty() && self_retired < limit && LeaseValid()) {
        const EvictCandidate cand = pop_next();
        RetireRequest req;
        req.allow_active = false;
        req.check_submission_protection = true;
        req.submission_protection = protection;
        req.now_mono = NowMono();
        req.max_last_hit_sec = cand.last_hit_sec;
        req.expected_low = cand.low_utilization;
        req.low_threshold_pct = config_.low_utilization_threshold_pct;
        const RetireResult rr = reclaim_executor_.RetireAndReclaim(
            cand.bucket_id, req, ReclaimTrigger::kLocalSelfEvict);
        if (rr == RetireResult::kRetired) {
            ++self_retired;
            ++retired;
            self_evict_retired_total_.fetch_add(1, std::memory_order_relaxed);
        }
    }
    return retired;
}

void LocalMemoryGuard::MonitorLoop() {
    const auto interval =
        std::chrono::milliseconds(config_.local_mem_check_interval_ms);
    std::unique_lock<std::mutex> lock(lifecycle_mutex_);
    while (!stopping_) {
        lock.unlock();
        EvaluateOnce();
        lock.lock();
        if (stopping_) {
            break;
        }
        wake_cv_.wait_for(lock, interval, [&] { return stopping_; });
    }
}

LocalMemorySnapshot LocalMemoryGuard::Snapshot() const {
    return LocalMemorySnapshot{
        .rss_bytes = last_rss_bytes_.load(std::memory_order_relaxed),
        .logical_bytes = last_logical_bytes_.load(std::memory_order_relaxed),
        .effective_bytes =
            last_effective_bytes_.load(std::memory_order_relaxed),
        .budget_bytes = config_.memory_budget_bytes,
        .self_evict_active =
            self_evict_active_.load(std::memory_order_acquire),
        .hard_reject_active =
            hard_reject_active_.load(std::memory_order_acquire),
        .self_evict_rounds_total =
            self_evict_rounds_total_.load(std::memory_order_relaxed),
        .self_evict_retired_total =
            self_evict_retired_total_.load(std::memory_order_relaxed),
        .low_util_retired_total =
            low_util_retired_total_.load(std::memory_order_relaxed),
        .hard_reject_transitions_total =
            hard_reject_transitions_total_.load(std::memory_order_relaxed),
    };
}

}  // namespace mooncake::moonindex
