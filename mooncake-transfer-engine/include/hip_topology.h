#pragma once

#include <algorithm>
#include <cstdio>
#include <cstdint>
#include <istream>
#include <map>
#include <sstream>
#include <string>
#include <vector>

namespace mooncake::hip_oam {

struct Gpu {
    size_t index;
    bool same_numa;
};

// KFD location_id encodes bus:device.function. Never correlate KFD node
// order with HIP ordinals (visibility and rank-local reordering).
inline std::string pciAddress(std::istream &properties) {
    unsigned domain = ~0u, location = ~0u;
    std::string line, key;
    while (std::getline(properties, line)) {
        std::istringstream fields(line);
        if (!(fields >> key)) continue;
        if (key == "domain" && !(fields >> domain)) return {};
        if (key == "location_id" && !(fields >> location)) return {};
    }
    if (domain > 0xffff || location > 0xffff) return {};
    char bdf[16];
    std::snprintf(bdf, sizeof(bdf), "%04x:%02x:%02x.%x", domain, location >> 8,
                  (location >> 3) & 31, location & 7);
    return bdf;
}

// Promote only an already tied candidate. Never introduce a filtered HCA,
// overwrite a unique match, or infer a second hop from an inferred choice.
template <class Entry>
bool promote(Entry &entry, const Entry &sibling) {
    auto &near = entry.preferred_hca;
    if (near.size() < 2 || sibling.preferred_hca.size() != 1) return false;
    const auto &nic = sibling.preferred_hca.front();
    if (std::find(near.begin(), near.end(), nic) == near.end()) return false;
    for (const auto &other : near)
        if (other != nic) entry.avail_hca.push_back(other);
    near.assign(1, nic);
    return true;
}

template <class Entry, class Report>
void complete(const std::map<std::string, Gpu> &visible,
              const std::map<uint32_t, std::string> &sockets,
              std::vector<Entry> &topology, Report report) {
    for (const auto &[socket, bdf] : sockets) {
        const auto &gpu = visible.at(bdf);
        // Physical socket IDs (2n, 2n+1) share one OAM.
        auto partner = sockets.find(socket ^ 1u);
        if (gpu.same_numa || partner == sockets.end()) continue;
        const auto &sibling = visible.at(partner->second);
        auto &entry = topology[gpu.index];
        if (sibling.same_numa && promote(entry, topology[sibling.index]))
            report(socket / 2, bdf, partner->second, entry);
    }
}

}  // namespace mooncake::hip_oam
