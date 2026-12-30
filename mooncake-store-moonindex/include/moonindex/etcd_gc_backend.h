#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "moonindex/config.h"
#include "moonindex/gc_coordinator.h"
#include "moonindex/types.h"

namespace mooncake::moonindex {

// Linux production etcd + coro_rpc backend for GC Leader election, servers/
// member discovery, linearizable epochs/ reads (reused by W5 reconciler), and
// peer control-plane RPC dispatch.
class EtcdGcBackend {
   public:
    EtcdGcBackend(const ServerConfig& config, std::string cluster_id);
    ~EtcdGcBackend();

    EtcdGcBackend(const EtcdGcBackend&) = delete;
    EtcdGcBackend& operator=(const EtcdGcBackend&) = delete;

    std::optional<GcLeaderInfo> GetLeader() const;
    std::optional<GcLeaderLease> TryAcquireLeader(const std::string& server_id,
                                                  const ServerEpoch& epoch);
    std::optional<GcLeaderLease> RenewLeader(uint64_t term);
    void ReleaseLeader();

    bool ListOnlineMembers(std::vector<GcOnlineMember>& out) const;
    bool ListOnlineEpochs(std::set<ServerEpoch>& out) const;
    // Returns true if the linearizable point check succeeded; exists_out is set
    // to true iff epochs/{uuid} currently exists.
    bool CheckEpochExists(const ServerEpoch& epoch, bool& exists_out) const;

    ReportBucketSummaryResponse SendReportRpc(
        const std::string& target_server_id,
        const ReportBucketSummaryRequest& request);
    ApplyEvictionPolicyResponse SendPolicyRpc(
        const std::string& target_server_id,
        const ApplyEvictionPolicyRequest& request,
        const std::function<bool()>& can_send);

    // Populates the cluster & peer RPC hooks on a GcCoordinator::Hooks struct.
    void BindCoordinatorHooks(GcCoordinator::Hooks& hooks);

   private:
    struct PeerPool;
    std::unique_ptr<PeerPool> peers_;
    const int64_t ttl_s_;
    const ServerConfig config_;
    const std::string leader_key_;
    const std::string servers_prefix_;
    const std::string epochs_prefix_;

    mutable std::mutex mutex_;
    int64_t lease_id_ = 0;
    uint64_t active_term_ = 0;
    std::string active_value_;
};

}  // namespace mooncake::moonindex
