#include "dfs_process_cases.h"

#include <algorithm>
#include <iostream>

namespace mooncake::moonindex::test {
namespace {

using E = mooncake::ErrorCode;
constexpr auto kExists = E::OBJECT_ALREADY_EXISTS;
constexpr auto kDuplicate = E::REPLICA_IS_NOT_READY;
constexpr auto kInvalid = E::INVALID_PARAMS;

E Code(const auto& item) { return item ? E::OK : item.error(); }

void Mixed(Case& c, const Keys& keys, std::vector<std::vector<Slice>> inputs,
           const std::vector<E>& expected) {
    const auto before = c.trace.Snapshot();
    const auto first = c.Writes();
    const size_t count = std::count(expected.begin(), expected.end(), E::OK);
    ReplicateConfig cfg;
    cfg.replica_num = 0;
    cfg.dfs_replica_num = 1;
    const auto put = c.client.BatchPutWithPolicy(keys, inputs, cfg, {}, false);
    c.Drain();
    const auto calls = c.trace.Snapshot();
    Check(calls.starts.size() == before.starts.size() + 1 &&
              calls.ends.size() == before.ends.size() + (count != 0) &&
              calls.revokes.empty() && c.Writes() == first + count,
          "wrong allocation RPC or write count");
    const auto& start = calls.starts.back();
    Check(start.keys == keys && start.client_id == c.client.getClientId() &&
              start.reply && start.reply->size() == expected.size() &&
              put.size() == expected.size(),
          "wrong Start request or result size");
    for (size_t i = 0; i < expected.size(); ++i) {
        const auto status = expected[i];
        Check(Code(start.reply->at(i)) == status &&
                  Code(put[i]) == (status == kExists ? E::OK : status),
              "wrong Start or Put status at input " + std::to_string(i));
    }
    if (!count) return;
    const auto& end = calls.ends.back();
    const auto& seed = calls.starts.front().Location(0);
    Check(end.items.size() == count && end.client_id == start.client_id &&
              end.epoch == seed.MasterEpoch() && end.reply &&
              end.reply->size() == count,
          "wrong End group");
    for (size_t i = 0, j = 0; i < expected.size(); ++i) {
        if (expected[i] != E::OK) continue;
        const auto& loc = start.Location(i);
        const auto& item = end.items[j];
        Check(loc.file_path == c.epoch && loc.shard_idx == seed.shard_idx &&
                  loc.offset == (first + j) * kBytes && item.key == keys[i] &&
                  item.dfs_generation == loc.AllocationGeneration() &&
                  end.reply->at(j),
              "wrong allocation or End for " + keys[i]);
        ++j;
    }
}

}  // namespace

void Allocation(Case& c) {
    if (!c.writer) {
        c.Wait("published");
        c.Verify("old", 0);
        c.Verify("a", 1);
        c.Verify("c", 2);
        c.Verify("prefix", 3);
        c.Miss("zero");
        c.Miss("suffix");
        c.Verify("probe", 4);
        std::cout << "allocation verified=5 misses=2" << std::endl;
        c.Signal("verified");
        return;
    }
    c.Put({"old"}, 0);
    // As in CheckStartSkips, copying a skipped slot would fail staging.
    const Slice skip{nullptr, kBytes};
    auto a = Value(1), last = Value(2);
    const Slice tail{last.data(), kBytes};
    const Keys keys{"a", "a", "old", "c"};
    Mixed(c, keys, {{{a.data(), kBytes}}, {skip}, {skip}, {tail}},
          {E::OK, kDuplicate, kExists, E::OK});
    std::cout << "allocation raw=0,-703,-705,0 staged=0,3" << std::endl;
    Mixed(c, keys, {{skip}, {skip}, {skip}, {skip}},
          {kExists, kDuplicate, kExists, kExists});
    std::cout << "skip raw=-705,-703,-705,-705 writes=0 ends=0 revokes=0"
              << std::endl;

    // The zero-length object reaches the Lane. The suffix is valid by itself.
    auto prefix = Value(3);
    Mixed(c, {"prefix", "zero", "suffix"},
          {{{prefix.data(), kBytes}}, {{a.data(), 0}}, {tail}},
          {E::OK, kInvalid, kInvalid});
    c.Put({"probe"}, 4);
    const auto calls = c.trace.Snapshot();
    const auto& seed = calls.starts.front().Location(0);
    const auto& probe = calls.starts.back().Location(0);
    Check(calls.starts.size() == 5 && calls.ends.size() == 4 &&
              calls.revokes.empty() && c.Writes() == 5 && !seed.offset &&
              probe.shard_idx == seed.shard_idx && probe.offset == 4 * kBytes,
          "skipped or truncated item consumed space");
    std::cout << "truncate raw=0,-600,-600 probe_offset=" << probe.offset
              << std::endl;
    c.Signal("published");
    c.Wait("verified");
}

}  // namespace mooncake::moonindex::test
