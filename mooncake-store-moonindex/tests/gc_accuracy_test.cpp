#include <gtest/gtest.h>
#include <ylt/struct_pack.hpp>

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <compare>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <random>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "moonindex/gc_selection.h"

namespace mooncake::moonindex {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
constexpr uint32_t kOwners = 20;
constexpr uint32_t kBuckets = 15300;
constexpr uint32_t kTotal = kOwners * kBuckets;
constexpr uint32_t kWidth = 16;
constexpr uint64_t kNow = 1800000000;
constexpr std::array<std::string_view, 6> kPatterns{
    "uniform", "skew", "ordered", "burst_30s", "many_ties", "all_tied"};

constexpr ServerEpoch Epoch(uint32_t owner) {
    ServerEpoch epoch{};
    epoch[6] = 0x40;
    epoch[8] = 0x80;
    epoch.back() = static_cast<uint8_t>(owner + 1);
    return epoch;
}

constexpr HeatReportContext kContext{1, Epoch(0), kWidth};

// Use the engine's specified output directly for cross-library replay.
uint64_t Hit(std::string_view pattern, std::mt19937& rng, uint32_t owner,
             uint32_t id, uint32_t shift, uint32_t seed) {
    if (pattern == "skew") {
        // Four cold owners, with the others concentrated in ten minutes.
        return kNow - rng() % (owner < 4 ? 86400 : 600);
    }
    if (pattern == "ordered") return kNow - shift - kBuckets + id;
    if (pattern == "burst_30s") return kNow - rng() % 30;
    if (pattern == "many_ties" && rng() % 10 != 0) return kNow - 3600;
    if (pattern == "all_tied") return kNow - seed % 86400;
    return kNow - rng() % 86400;
}

int64_t ElapsedNs(Clock::time_point start) {
    using namespace std::chrono;
    return duration_cast<nanoseconds>(Clock::now() - start).count();
}

// Measure only struct_pack payload encoding. Use the decoded values in the
// next stage so the benchmark exercises both sides of the actual messages.
template <typename T>
void EncodeAndDecode(T& message, uint64_t& bytes, int64_t& encode_ns) {
    const auto start = Clock::now();
    const auto data = struct_pack::serialize(message);
    encode_ns += ElapsedNs(start);
    bytes += data.size();
    auto decoded = struct_pack::deserialize<T>(data);
    ASSERT_TRUE(decoded.has_value());
    message = std::move(*decoded);
}

// Epoch(i) is strictly increasing, so the exact sort can use the owner
// index without using the production comparator or ranking helpers.
struct Key {
    uint64_t hit;
    uint32_t owner;
    uint32_t rank;
    auto operator<=>(const Key&) const = default;
};

struct Sample {
    std::array<HeatSummary, kOwners> reports;
    std::array<LocalHeatSnapshot, kOwners> snapshots;
    std::vector<Key> exact;
    std::vector<std::pair<Key, uint32_t>> weighted;
    uint64_t input_digest = 0;
    uint64_t sample_bytes = 0;
    uint64_t report_bytes = 0;
    uint64_t snapshot_capacity_bytes = 0;
    int64_t build_ns = 0;
    int64_t report_encode_ns = 0;
};

void Generate(std::string_view pattern, uint32_t seed, Sample& sample) {
    std::mt19937 rng(seed);
    std::vector<BucketMetaSnapshot> buckets(kBuckets);
    sample.exact.reserve(kTotal);
    for (uint32_t i = 0; i < kOwners; ++i) {
        const uint32_t shift = rng() % (86400 - kBuckets);
        for (uint32_t id = 1; id <= kBuckets; ++id) {
            const auto hit = Hit(pattern, rng, i, id, shift, seed);
            buckets[id - 1] = {.bucket_id = id,
                               .state = LocalBucketState::SEALED,
                               .sealed_at_s = kNow - 86400,
                               .sealed_at_mono = Clock::time_point{60s},
                               .last_hit_sec = hit};
            // Rolling checksum of hits in owner and bucket ID order.
            sample.input_digest = sample.input_digest * 1000003ULL + hit;
        }

        HeatSummaryOptions options;
        options.leader_term = kContext.leader_term;
        options.target_epoch = kContext.target_epoch;
        options.server_id = "192.0.2." + std::to_string(101 + i) + ":50051";
        options.server_epoch = Epoch(i);
        options.report_seq = seed;
        options.report_time_s = kNow + i % 5;
        options.frozen_at_mono =
            Clock::time_point{86460s + std::chrono::seconds{i % 5}};
        options.group_size = kWidth;
        auto& report = sample.reports[i];
        auto& snapshot = sample.snapshots[i];
        const auto start = Clock::now();
        const auto status =
            BuildHeatSummary(buckets, options, report, snapshot);
        sample.build_ns += ElapsedNs(start);
        ASSERT_EQ(status, ErrorCode::OK);
        ASSERT_EQ(report.heat_samples.size(), 957u);
        sample.sample_bytes += report.heat_samples.size() * sizeof(uint32_t);
        ASSERT_NO_FATAL_FAILURE(EncodeAndDecode(report, sample.report_bytes,
                                                sample.report_encode_ns));

        const auto& local = snapshot.ordinary;
        ASSERT_EQ(local.size(), kBuckets);
        sample.snapshot_capacity_bytes +=
            local.capacity() * sizeof(FrozenBucket);
        for (uint32_t j = 0; j < kBuckets; ++j) {
            sample.exact.push_back({local[j].last_hit_sec, i, j + 1});
        }
        for (uint32_t j = 0; j < kBuckets; j += kWidth) {
            const auto n = std::min(kWidth, kBuckets - j);
            const auto mid = j + (n - 1) / 2;
            const Key key{local[mid].last_hit_sec, i, mid + 1};
            sample.weighted.emplace_back(key, n);
        }
    }
    ASSERT_EQ(sample.sample_bytes, 76560u);
    std::sort(sample.exact.begin(), sample.exact.end());
    std::sort(sample.weighted.begin(), sample.weighted.end());
    uint32_t cumulative = 0;
    for (auto& item : sample.weighted) {
        cumulative += item.second;
        item.second = cumulative;
    }
    ASSERT_EQ(cumulative, kTotal);
}

struct Target {
    std::string_view label;
    uint32_t count;
};

void Check(const Sample& sample, std::string_view pattern, uint32_t iteration,
           uint32_t seed, Target target) {
    SCOPED_TRACE(target.label);
    std::array<const HeatSummary*, kOwners> inputs{};
    for (uint32_t i = 0; i < kOwners; ++i) inputs[i] = &sample.reports[i];
    EvictionPolicy policy;
    const auto high = kTotal - target.count;
    const auto start = Clock::now();
    const auto status = ComputeEvictionPolicy(inputs, kContext, high, policy);
    const auto policy_ns = ElapsedNs(start);
    ASSERT_EQ(status, ErrorCode::OK);
    ASSERT_EQ(policy.total_count, kTotal);
    ASSERT_EQ(policy.ordinary_target, target.count);
    ASSERT_EQ(policy.shortfall, 0u);
    ASSERT_EQ(policy.mode, OrdinaryMode::CUTOFF);
    ASSERT_TRUE(policy.cutoff);

    const auto& weighted = sample.weighted;
    const auto boundary = std::lower_bound(
        weighted.begin(), weighted.end(), target.count,
        [](const auto& item, uint32_t k) { return item.second < k; });
    ASSERT_NE(boundary, weighted.end());
    const auto& key = boundary->first;
    ASSERT_EQ(policy.cutoff->last_hit_sec, key.hit);
    ASSERT_EQ(policy.cutoff->boundary_epoch, Epoch(key.owner));
    ASSERT_EQ(policy.cutoff->local_rank, key.rank);

    // Both selections are prefixes of the unique exact order. Count each
    // owner's contribution through the inclusive boundary, then verify the
    // returned views start at rank one and contain exactly those buckets.
    std::array<uint32_t, kOwners> expected{};
    for (const auto& bucket : sample.exact) {
        if (bucket > key) break;
        ++expected[bucket.owner];
    }
    std::array<uint32_t, kOwners> counts{};
    uint32_t selected = 0;
    uint64_t policy_bytes = 0;
    int64_t policy_encode_ns = 0;
    int64_t prefix_ns = 0;
    for (uint32_t i = 0; i < kOwners; ++i) {
        SCOPED_TRACE(i);
        ApplyEvictionPolicyRequest request;
        const auto bind_status = MakeEvictionPolicyRequest(
            policy, sample.reports[i], iteration, 15000, request);
        ASSERT_EQ(bind_status, ErrorCode::OK);
        ASSERT_NO_FATAL_FAILURE(
            EncodeAndDecode(request, policy_bytes, policy_encode_ns));
        const auto& snapshot = sample.snapshots[i];
        LocalEvictionPrefix prefix;
        const auto before = Clock::now();
        const auto result = SelectLocalPrefix(snapshot, request, prefix);
        prefix_ns += ElapsedNs(before);
        ASSERT_EQ(result, ErrorCode::OK);
        ASSERT_TRUE(prefix.low_utilization.empty());
        ASSERT_EQ(prefix.ordinary.size(), expected[i]);
        if (!prefix.ordinary.empty()) {
            ASSERT_EQ(prefix.ordinary.data(), snapshot.ordinary.data());
        }
        counts[i] = static_cast<uint32_t>(prefix.ordinary.size());
        selected += counts[i];
    }

    const auto error = int64_t{selected} - target.count;
    const auto& exact_cutoff = sample.exact[target.count - 1];
    EXPECT_EQ(key < exact_cutoff, error < 0);
    EXPECT_EQ(key > exact_cutoff, error > 0);
    const auto merge_items = boundary - weighted.begin() + 1;
    std::cout << "GC_MATRIX," << pattern << ',' << iteration << ',' << seed
              << ',' << sample.input_digest << ',' << target.label << ','
              << kTotal << ',' << high << ',' << target.count << ',';
    std::cout << selected << ',' << error << ',' << sample.sample_bytes << ','
              << sample.report_bytes << ',' << policy_bytes << ','
              << sample.snapshot_capacity_bytes << ',' << merge_items << ','
              << sample.build_ns << ',' << sample.report_encode_ns << ','
              << policy_ns << ',' << policy_encode_ns << ',' << prefix_ns;
    for (auto count : counts) std::cout << ',' << count;
    std::cout << '\n';
    ASSERT_LE(std::abs(error), kOwners * (kWidth / 2));
}

// Set MOONINDEX_GC_ACCURACY_ROUNDS=100 and pass
// --gtest_filter=GcAccuracyTest.SyntheticMatrix for the full matrix.
// Extract CSV with grep '^GC_MATRIX,'. Build and report costs repeat for
// each of the four policy targets sharing the same frozen input.
TEST(GcAccuracyTest, SyntheticMatrix) {
    uint32_t rounds = 1;
    if (const char* env = std::getenv("MOONINDEX_GC_ACCURACY_ROUNDS")) {
        const auto end = env + std::string_view(env).size();
        const auto [pos, ec] = std::from_chars(env, end, rounds);
        ASSERT_TRUE(ec == std::errc{} && pos == end && rounds > 0);
    }
    std::cout << "GC_MATRIX,distribution,iteration,seed,input_digest,case,"
                 "total,high,target,selected,error,sample_bytes,report_bytes,"
                 "policy_bytes,snapshot_capacity_bytes,merge_items,build_ns,"
                 "report_encode_ns,policy_ns,policy_encode_ns,prefix_ns";
    for (uint32_t i = 1; i <= kOwners; ++i) std::cout << ",owner_" << i;
    std::cout << '\n';
    for (uint32_t i = 0; i < kPatterns.size(); ++i) {
        const auto pattern = kPatterns[i];
        SCOPED_TRACE(pattern);
        for (uint32_t j = 0; j < rounds; ++j) {
            const uint32_t seed = 12000001 + i * 100000 + j;
            SCOPED_TRACE(seed);
            Sample sample;
            ASSERT_NO_FATAL_FAILURE(Generate(pattern, seed, sample));
            const uint32_t dynamic = 1 + std::mt19937(seed)() % (kTotal - 1);
            const Target targets[]{{"8", kTotal * 8 / 100},
                                   {"10", kTotal * 10 / 100},
                                   {"12", kTotal * 12 / 100},
                                   {"dynamic", dynamic}};
            for (const auto target : targets) {
                ASSERT_NO_FATAL_FAILURE(
                    Check(sample, pattern, j + 1, seed, target));
            }
        }
    }
}

}  // namespace
}  // namespace mooncake::moonindex
