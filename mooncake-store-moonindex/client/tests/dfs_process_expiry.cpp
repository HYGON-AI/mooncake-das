#include "dfs_process_cases.h"

#include <chrono>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

namespace mooncake::moonindex::test {
namespace {

using namespace std::chrono_literals;
using Status = mooncake::ErrorCode;
constexpr auto kKey = "lost-start";
constexpr auto kProbe = "cursor-probe";
constexpr auto kLate = "still-pending";

void CheckSlot(const Case& c, const DistributedFSDescriptor& loc, size_t slot,
               int bucket = 0) {
    Check(loc.file_path == c.epoch && loc.shard_idx > 0 &&
              (!bucket || loc.shard_idx == bucket) &&
              loc.offset == slot * kBytes && loc.object_size == kBytes &&
              loc.aligned_size == kBytes && loc.AllocationGeneration(),
          "wrong allocation at slot " + std::to_string(slot));
}

void LoseReply(Case& c, const ReplicateConfig& cfg) {
    const auto id = c.client.getClientId();
    Check(c.Wait("ready") != UuidToString(id), "expected independent IDs");
    auto value = Value(0);
    std::vector<std::vector<Slice>> inputs{{{value.data(), kBytes}}};
    c.trace.DropNextStartReply();
    const auto put =
        c.client.BatchPutWithPolicy({kKey}, inputs, cfg, {}, false);
    c.Drain();
    const auto calls = c.trace.Snapshot();
    Check(calls.starts.size() == 1 && calls.starts.front().dropped,
          "expected one successful Start with its reply dropped");
    const auto& start = calls.starts.front();
    Check(start.client_id == id && start.keys == Keys{kKey}, "wrong Start");
    const auto& old = start.Location(0);
    CheckSlot(c, old, 0);
    Check(put.size() == 1 && !put[0] &&
              put[0].error() == Status::DFS_NETWORK_TIMEOUT,
          "lost Start reply did not reach Store as a timeout");
    Check(!c.Writes() && calls.ends.empty() && calls.revokes.empty(),
          "lost Start reply triggered I/O or completion");
    std::cout << "start_calls=1 allocated=1 dropped=1 store_status="
              << toInt(put[0].error()) << " writes=0 ends=0 revokes=0"
              << " bucket=" << old.shard_idx << " offset=" << old.offset
              << " gen=" << old.AllocationGeneration() << std::endl;
    c.Signal("lost", std::to_string(old.shard_idx));

    // The test alone knows the lost position. Replay it while the new
    // reservation is pending, before its writer is allowed to run.
    c.Wait("replaced");
    const auto gen = old.AllocationGeneration();
    const auto owner = old.MasterEpoch();
    const auto crc = Crc32cValue(value.data(), kBytes);
    const auto end =
        c.index.BatchPutEndV2({{kKey, crc, gen}}, ReplicaType::DFS, owner);
    const auto revoke =
        c.index.BatchPutRevokeV2({{kKey, gen}}, ReplicaType::DFS, owner);
    for (const auto* reply : {&end, &revoke}) {
        Check(reply->size() == 1 && !reply->front() &&
                  reply->front().error() == Status::INVALID_WRITE,
              "old generation accepted after replacement");
    }
    const auto late = c.trace.Snapshot();
    Check(late.starts.size() == 1 && late.ends.size() == 1 &&
              late.revokes.size() == 1 && !c.Writes(),
          "unexpected retry, I/O or completion after timeout");
    c.Miss(kKey);
    std::cout << "stale_end=" << toInt(end[0].error())
              << " stale_revoke=" << toInt(revoke[0].error()) << std::endl;
    c.Signal("publish");
    c.Wait("published");
    c.Verify(kKey, 2);
    c.Verify(kLate, 3);
    std::cout << "expiry bytes=" << 2 * kBytes << " crc32c_checked=2"
              << std::endl;
    c.Signal("verified");
}

void Replace(Case& c, const ReplicateConfig& cfg) {
    c.Signal("ready", UuidToString(c.client.getClientId()));
    const auto bucket = std::stoi(c.Wait("lost"));
    const auto lost = std::chrono::steady_clock::now();
    // Store treats an existing key as an idempotent Put. Check the actual
    // Start results and use the next item to measure the append cursor.
    const auto result =
        c.index.BatchPutStart({kKey, kProbe}, {{kBytes}, {kBytes}}, cfg);
    Check(result.size() == 2 && !result[0] &&
              result[0].error() == Status::OBJECT_ALREADY_EXISTS && result[1],
          "expected -705 followed by one allocation");
    const auto calls = c.trace.Snapshot();
    Check(calls.starts.size() == 1, "unexpected probe Start count");
    const auto& probe = calls.starts.front().Location(1);
    CheckSlot(c, probe, 1, bucket);
    const auto revoke =
        c.index.BatchPutRevokeV2({{kProbe, probe.AllocationGeneration()}},
                                 ReplicaType::DFS, probe.MasterEpoch());
    Check(revoke.size() == 1 && revoke[0], "probe revoke failed");
    c.Miss(kKey);
    std::cout << "before_expiry=" << toInt(result[0].error())
              << " probe_offset=" << probe.offset << std::endl;

    // Expiry permits replacement. It must not invalidate an untouched
    // reservation. Use the same 30 s interval to test both outcomes.
    c.Put({kLate}, 3, [&] {
        const auto reserved = std::chrono::steady_clock::now();
        std::this_thread::sleep_until(reserved + 30s);
    });
    const auto delayed = c.trace.Snapshot();
    Check(delayed.starts.size() == 2 && delayed.ends.size() == 1 &&
              delayed.ends.front().reply &&
              delayed.ends.front().reply->size() == 1 &&
              delayed.ends.front().reply->front() && c.Writes() == 1,
          "untouched pending slot rejected late End");
    CheckSlot(c, delayed.starts.back().Location(0), 2, bucket);
    std::cout << "unreplaced_late_end=1" << std::endl;
    c.Put({kKey}, 2, [&] {
        const auto pending = c.trace.Snapshot();
        Check(pending.starts.size() == 3 && pending.ends.size() == 1 &&
                  pending.revokes.size() == 1 && c.Writes() == 1,
              "expected replacement before I/O");
        const auto& next = pending.starts.back().Location(0);
        CheckSlot(c, next, 3, bucket);
        const auto elapsed = std::chrono::steady_clock::now() - lost;
        std::cout << "elapsed_ms=" << elapsed / 1ms
                  << " replacement_offset=" << next.offset
                  << " gen=" << next.AllocationGeneration() << std::endl;
        c.Signal("replaced");
        c.Wait("publish");
    });
    const auto done = c.trace.Snapshot();
    Check(c.Writes() == 2 && done.starts.size() == 3 &&
              done.revokes.size() == 1 && done.ends.size() == 2,
          "unexpected replacement write or RPC count");
    const auto& end = done.ends.back();
    const auto& loc = done.starts.back().Location(0);
    Check(end.items.size() == 1 && end.items[0].key == kKey &&
              end.items[0].dfs_generation == loc.AllocationGeneration() &&
              end.epoch == loc.MasterEpoch() && end.reply &&
              end.reply->size() == 1 && end.reply->front(),
          "replacement End failed");
    c.Signal("published");
    c.Wait("verified");
}

}  // namespace

void Expiry(Case& c) {
    ReplicateConfig cfg;
    cfg.replica_num = 0;
    cfg.dfs_replica_num = 1;
    if (c.writer) {
        LoseReply(c, cfg);
    } else {
        Replace(c, cfg);
    }
}

}  // namespace mooncake::moonindex::test
