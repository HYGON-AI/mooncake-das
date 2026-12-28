#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

#include "moonindex/bucket_file.h"
#include "moonindex/types.h"

namespace mooncake::moonindex {

// The owner serializes Start and Stop. Once bound, a monitor never adopts
// another root, even if an outage temporarily hides the original one.
class ServerMount {
   public:
    ServerMount(std::string root, std::string cluster_id);
    ~ServerMount();

    bool Start();
    void Stop();
    // Hot path for the pool and RPC admission. Never calls into DFS.
    bool Healthy() const noexcept;
    // Fresh synchronous mount, root-identity, and bucket-file stat probe.
    // Re-verifies the mount and root identity after observing ENOENT.
    BucketFileProbeStatus ProbeBucketFile(const BucketKey& key) const noexcept;
    // Fresh synchronous mount + root-identity check followed by unlinkat.
    // Treats ENOENT as idempotent kUnlinked.
    BucketUnlinkResult UnlinkBucketFile(const BucketKey& key) const noexcept;

   private:
    friend class ServerMountTestPeer;
    struct Binding;
    using Clock = std::chrono::steady_clock;

    const std::string root_;
    const std::string cluster_id_;
    std::chrono::milliseconds period_{1000};
    std::chrono::milliseconds max_age_{3000};
    std::atomic<Clock::time_point> valid_until_{Clock::time_point::min()};
    mutable std::mutex mutex_;
    std::condition_variable wake_;
    std::shared_ptr<const Binding> original_;
    bool stopping_ = false;
    std::thread worker_;
};

}  // namespace mooncake::moonindex
