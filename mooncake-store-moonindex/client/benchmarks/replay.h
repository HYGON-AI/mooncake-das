#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include "batch_route_hints.h"

namespace mooncake::moonindex::bench {

struct Request {
    uint64_t id;
    std::string phase;
    size_t client, worker;
    uint64_t at_us;
    std::string op;
    std::vector<std::string> keys;
    BatchRouteHints route_hints;
    std::vector<bool> hits;
};

// Validate the full JSONL stream before returning this client's rows.
std::vector<Request> ReadRequests(const std::string& path, size_t client,
                                  size_t clients, size_t workers);

}  // namespace mooncake::moonindex::bench
