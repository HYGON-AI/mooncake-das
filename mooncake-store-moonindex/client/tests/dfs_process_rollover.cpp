#include "dfs_process_cases.h"

#include <exception>
#include <iostream>

#include "moonindex/dfs_generation.h"

namespace mooncake::moonindex::test {
namespace {

constexpr size_t kFull = 32;
constexpr DfsLayout kLayout{kFull * kBytes, 4096};
constexpr auto kFirst = "active-first";
constexpr auto kNext = "active-next";

// Each process starts at offset zero in its own bucket.
int CheckAppend(const Case& c, const Keys& keys, size_t slot = 0) {
    const auto calls = c.trace.Snapshot();
    Check(calls.starts.size() == slot + 1 && calls.ends.size() == slot + 1 &&
              calls.revokes.empty() && c.Writes() == slot + keys.size(),
          "wrong rollover write or RPC count");
    const auto& start = calls.starts.back();
    const auto& end = calls.ends.back();
    const auto bucket = start.Location(0).shard_idx;
    const auto epoch = ParseServerEpoch(c.epoch);
    Check(start.keys == keys && start.client_id == c.client.getClientId() &&
              end.client_id == start.client_id && epoch &&
              end.epoch == StoreEpoch(*epoch) && end.tenant == "default" &&
              end.type == ReplicaType::DFS && end.reply &&
              end.items.size() == keys.size() &&
              end.reply->size() == keys.size(),
          "wrong rollover Start or End group");
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto& loc = start.Location(i);
        const auto& item = end.items[i];
        const auto offset = (slot + i) * kBytes;
        Check(loc.file_path == c.epoch && loc.shard_idx == bucket &&
                  loc.offset == offset && loc.object_size == kBytes &&
                  loc.aligned_size == kBytes && item.key == keys[i] &&
                  item.dfs_generation == loc.AllocationGeneration() &&
                  item.dfs_generation ==
                      EncodeDfsGeneration(kLayout, bucket, offset) &&
                  end.reply->at(i),
              "wrong rollover allocation or End for " + keys[i]);
    }
    return bucket;
}

void Fill(Case& c, const Keys& keys) {
    Check(c.Wait("ready") != UuidToString(c.client.getClientId()),
          "expected two independent clients");
    auto failure = std::make_shared<std::exception_ptr>();
    c.Put(keys, 0, [&] {
        const auto calls = c.trace.Snapshot();
        Check(calls.starts.size() == 1 && calls.ends.empty() &&
                  calls.revokes.empty(),
              "expected one pending batch");
        const auto bucket = calls.starts.front().Location(0).shard_idx;
        // IoScope invokes the observer from its destructor. Capture only
        // owned state and report exceptions after the writer fence.
        c.client.GetDedicatedDfsBackend()->SetIoObserver(
            [events = Events{c.dir}, writes = c.writes, bucket,
             failure](const FsIoObservation& io) mutable noexcept {
                if (!io.write || *failure) return;
                try {
                    Check(io.path == FsIoPath::kDirect && io.success &&
                              io.bytes == kBytes,
                          "expected a direct write");
                    if (++*writes == kFull) {
                        events.Signal("full", std::to_string(bucket));
                        events.Wait("switched");
                    }
                } catch (...) {
                    *failure = std::current_exception();
                }
            });
    });
    if (*failure) std::rethrow_exception(*failure);
    const auto bucket = CheckAppend(c, keys);
    c.Signal("published");
    c.Verify(kFirst, kFull);
    c.Verify(kNext, kFull + 1);
    std::cout << "rollover old_bucket=" << bucket
              << " old_end=32 new_verified=2 crc32c_checked=2" << std::endl;
    c.Wait("verified");
}

}  // namespace

void Rollover(Case& c) {
    Keys keys;
    for (size_t i = 0; i < kFull; ++i) {
        keys.push_back("sealed-" + std::to_string(i));
    }
    if (c.writer) return Fill(c, keys);

    c.Signal("ready", UuidToString(c.client.getClientId()));
    const auto old = std::stoi(c.Wait("full"));
    c.Miss(keys.front());
    c.Put({kFirst}, kFull);
    const auto next = CheckAppend(c, {kFirst});
    Check(next != old, "full bucket reused");
    c.Put({kNext}, kFull + 1);
    Check(CheckAppend(c, {kNext}, 1) == next, "append changed buckets");
    for (const auto& key : keys) c.Miss(key);
    std::cout << "rollover old_bucket=" << old << " new_bucket=" << next
              << " offsets=0," << kBytes << " pending=" << kFull << std::endl;
    c.Signal("switched", std::to_string(next));
    c.Wait("published");
    for (size_t i = kFull; i > 0; --i) c.Verify(keys[i - 1], i - 1);
    std::cout << "rollover old_verified=32 crc32c_checked=32" << std::endl;
    c.Signal("verified");
}

}  // namespace mooncake::moonindex::test
