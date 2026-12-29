#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "moonindex/bucket_file.h"
#include "moonindex/types.h"

namespace mooncake::moonindex {

// The owner serializes Start and Stop. Once bound, a monitor never adopts
// another root, even if an outage temporarily hides the original one.
class ServerMount {
   public:
    ServerMount(std::string root, std::string cluster_id,
                std::chrono::milliseconds period = std::chrono::seconds(1),
                std::chrono::milliseconds max_age = std::chrono::seconds(3));
    ~ServerMount();

    bool Start();
    void Stop();
    // Hot path for the pool and RPC admission. Never calls into DFS.
    bool Healthy() const noexcept;
    // Pin the original shared epoch directory after pool initialization.
    // Reconciliation stays disabled if its identity cannot be established.
    bool BindOnlineEpoch(const ServerEpoch& epoch) noexcept;
    // Fresh synchronous mount, root-identity, and bucket-file stat probe.
    // Re-verifies the mount and root identity after observing ENOENT.
    // Online checks require a directory on the verified shared mount.
    BucketFileProbeStatus ProbeBucketFile(
        const BucketKey& key, bool online_reconcile = false) const noexcept;
    // Fresh synchronous mount + root-identity check followed by unlinkat.
    // ENOENT completes cleanup without counting a physical unlink.
    BucketUnlinkResult UnlinkBucketFile(
        const BucketKey& key, const std::function<bool()>& allowed = {},
        bool online_reconcile = false) const noexcept;
    // Fresh synchronous mount + root-identity verification.
    bool VerifyNow() const noexcept;
    // Scans canonical epoch_{uuid} subdirectories under the verified root.
    bool ScanTopLevelEpochs(std::vector<ServerEpoch>& out) const noexcept;
    // Retain a single immutable inventory until all workers have joined.
    struct OfflineEpoch;
    using OfflineScan = std::shared_ptr<const OfflineEpoch>;
    // Scans canonical bucket_{id:06d}.data regular files under epoch_{uuid}.
    bool ScanEpochBucketFiles(const ServerEpoch& epoch,
                              std::vector<uint32_t>& out,
                              bool online_reconcile = false,
                              OfflineScan* scan = nullptr,
                              bool* changed = nullptr) const noexcept;
    // The sweep verifies the root after waiting for a deletion slot.
    BucketUnlinkResult UnlinkOfflineBucket(
        const OfflineScan& scan, const BucketKey& key,
        const std::function<bool()>& allowed) const noexcept;
    // Removes an empty canonical epoch_{uuid} directory after mount recheck.
    EpochRemoval RemoveOfflineEpochDir(
        const ServerEpoch& epoch, const std::function<bool()>& allowed = {},
        const OfflineScan* scan = nullptr) const noexcept;

   private:
    friend class ServerMountTestPeer;
    struct Binding;
    struct OnlineEpoch;
    bool MatchesOfflineEpoch(const OfflineScan& scan,
                             const ServerEpoch& epoch) const;
    bool MatchesOnlineEpoch(const ServerEpoch& epoch, int fd) const;
    using Clock = std::chrono::steady_clock;

    const std::string root_;
    const std::string cluster_id_;
    std::chrono::milliseconds period_;
    std::chrono::milliseconds max_age_;
    std::atomic<Clock::time_point> valid_until_{Clock::time_point::min()};
    mutable std::mutex mutex_;
    std::condition_variable wake_;
    std::shared_ptr<const Binding> original_;
    std::shared_ptr<const OnlineEpoch> online_;
    bool stopping_ = false;
    std::thread worker_;
};

}  // namespace mooncake::moonindex
