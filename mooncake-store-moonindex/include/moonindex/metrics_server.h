#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string>

#include "moonindex/directory_reconciler.h"
#include "moonindex/gc_coordinator.h"
#include "moonindex/local_memory_guard.h"
#include "moonindex/missing_bucket_verifier.h"
#include "moonindex/rpc_metrics.h"

namespace mooncake::moonindex {

struct ServerMetricsSnapshot {
    ServerEpoch epoch{};
    bool ready = false;
    bool lease_valid = false;
    bool mount_healthy = false;
    bool online_reconcile_enabled = false;
    bool gc_running = false;
    bool reconcile_running = false;
    uint64_t uptime_seconds = 0;
    uint64_t precreated = 0;
    LocalMemorySnapshot memory{};
    LocalReclaimMetrics reclaim{};
    GcCoordinatorMetrics gc{};
    MissingBucketVerifierMetrics missing{};
    DirectoryReconcilerMetrics directories{};
};

struct MetricsDetail {
    RpcMetricsSnapshot rpc;
    const ObjectIndex& index;
    const LocalBucketTable& table;
    const BucketSlabPool& slabs;
};

// Omit detail for the summary endpoint. No keys, bucket IDs or round labels.
std::string RenderMetrics(const ServerMetricsSnapshot& snapshot,
                          const MetricsDetail* detail = nullptr);

class MetricsServer {
   public:
    using Scrape = std::function<std::string(bool summary)>;
    using Healthy = std::function<bool()>;

    MetricsServer();
    ~MetricsServer();
    MetricsServer(const MetricsServer&) = delete;
    MetricsServer& operator=(const MetricsServer&) = delete;

    // The owner serializes Start/Stop. Stop joins handlers before the
    // captured sources can be destroyed. Port zero requests an unused port.
    bool Start(const std::string& host, uint16_t port, Scrape scrape,
               Healthy healthy);
    void Stop();
    uint16_t Port() const;

   private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace mooncake::moonindex
