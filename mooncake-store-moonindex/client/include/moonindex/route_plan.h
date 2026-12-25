#pragma once

#include "batch_route_hints.h"
#include "moonindex/router.h"

namespace mooncake::moonindex {

// Scoring inputs are values. Never read a live weight or exclusion flag
// while planning an in-flight batch.
struct RoutingSnapshot {
    struct Candidate {
        ServerRouter::Handle target;
        std::string server_id;
        uint32_t weight;
        double inverse_weight;
    };

    uint64_t version = 0;
    bool all_weights_equal = true;
    std::vector<Candidate> ready;
    // Local circuit breaks advance version without advancing etcd.
    int64_t etcd_revision = 0;
};

struct TargetGroup {
    ServerRouter::Handle target;
    std::vector<size_t> slots;
};

// Inputs are the keys at the MoonIndex boundary and the matching runs.
// The returned slots always refer to this input, never to the wire batch.
tl::expected<std::vector<TargetGroup>, mooncake::ErrorCode> BuildRoutePlan(
    const RoutingSnapshot& snapshot, const Keys& keys,
    const BatchRouteHints& hints,
    std::string_view routing_namespace = "default");

}  // namespace mooncake::moonindex
