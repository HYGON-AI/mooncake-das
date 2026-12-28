#include <arpa/inet.h>
#include <xxhash.h>

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <map>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>
#else
#include <json/json.h>
#endif

#include "moonindex/route_plan.h"

namespace mooncake::moonindex::bench {
namespace {

using Plan = std::vector<TargetGroup>;
using NodeIds = std::map<std::string, size_t>;

void Require(bool valid, const char* message) {
    if (!valid) throw std::invalid_argument(message);
}

std::string Key(const Json::Value& value) {
    Require(value.isString(), "expected a string key");
    auto key = value.asString();
    Require(!key.empty() && key.size() <= kMaxObjectKeyLength, "invalid key");
    return key;
}

size_t Index(const Json::Value& value) {
    Require(
        (value.type() == Json::intValue || value.type() == Json::uintValue) &&
            value.isUInt64() && value.asUInt64() <= SIZE_MAX,
        "invalid hint index");
    return value.asUInt64();
}

// Require the canonical server ID used in the hash, including IPv6 brackets.
std::string ServerId(const Json::Value& value) {
    Require(value.isString(), "expected an IP:port");
    auto id = value.asString();
    const auto sep = id.rfind(':');
    Require(sep != id.npos && sep > 0, "missing IP or port");
    auto host = id.substr(0, sep);
    const bool v6 = host.front() == '[' && host.back() == ']';
    if (v6) host = host.substr(1, host.size() - 2);
    const int family = v6 ? AF_INET6 : AF_INET;
    in6_addr ip{};
    char text[INET6_ADDRSTRLEN];
    Require(inet_pton(family, host.c_str(), &ip) == 1 &&
                inet_ntop(family, &ip, text, sizeof(text)) && host == text,
            "expected canonical IP");
    uint16_t port = 0;
    const auto* end = id.data() + id.size();
    auto [ptr, ec] = std::from_chars(id.data() + sep + 1, end, port);
    Require(ec == std::errc{} && ptr == end && port && id[sep + 1] != '0',
            "invalid port");
    return id;
}

void Append(std::string& data, std::string_view field) {
    for (unsigned i = 0; i < 4; ++i) {
        data.push_back(static_cast<char>((field.size() >> (8 * i)) & 255));
    }
    data.append(field);
}

// Independent equal-weight B2 reference. Reuse only the common validation
// and window traversal, with one election per window or uncovered key.
tl::expected<Plan, mooncake::ErrorCode> Hrw(const RoutingSnapshot& view,
                                            const Keys& keys,
                                            const BatchRouteHints& hints) {
    const auto& nodes = view.ready;
    std::vector<std::vector<size_t>> slots(nodes.size());
    std::string data;
    size_t winner = 0;
    auto visit = [&](size_t slot, std::string_view route, bool first) {
        if (first && nodes.size() > 1) {
            data.clear();
            Append(data, "default");
            Append(data, route);
            const auto prefix = data.size();
            using Rank = std::pair<uint64_t, std::string_view>;
            Rank best{};
            for (size_t i = 0; i < nodes.size(); ++i) {
                data.resize(prefix);
                Append(data, nodes[i].server_id);
                const auto hash =
                    XXH3_64bits_withSeed(data.data(), data.size(), 0);
                const Rank rank{hash, nodes[i].server_id};
                if (!i || rank < best) {
                    best = rank;
                    winner = i;
                }
            }
        }
        slots[winner].push_back(slot);
    };
    if (!mooncake::detail::VisitBatchRoutes(keys, hints, visit)) {
        return tl::unexpected(mooncake::ErrorCode::INVALID_PARAMS);
    }
    Plan groups;
    for (size_t i = 0; i < nodes.size(); ++i) {
        if (!slots[i].empty()) {
            groups.push_back({nodes[i].target, std::move(slots[i])});
        }
    }
    return groups;
}

Json::Value Owners(const RoutingSnapshot& view, const Plan& groups,
                   const NodeIds& ids, size_t count) {
    std::vector<size_t> owners(count, SIZE_MAX);
    for (const auto& group : groups) {
        auto node = std::find_if(view.ready.begin(), view.ready.end(),
                                 [&](const auto& candidate) {
                                     return candidate.target == group.target;
                                 });
        Require(group.target && node != view.ready.end(), "unknown target");
        const auto id = ids.at(node->server_id);
        for (auto slot : group.slots) {
            Require(owners.at(slot) == SIZE_MAX, "duplicate slot");
            owners[slot] = id;
        }
    }
    Json::Value result(Json::arrayValue);
    for (auto id : owners) {
        Require(id != SIZE_MAX, "missing slot");
        result.append(Json::UInt64(id));
    }
    return result;
}

Json::Value Replay(const Json::Value& row) {
    Require(row.isObject() && row.size() == 3 && row["keys"].isArray() &&
                !row["keys"].empty() && row["route_hints"].isArray() &&
                row["nodes"].isArray() && !row["nodes"].empty(),
            "expected keys, route_hints and nodes");
    Keys keys;
    for (const auto& key : row["keys"]) keys.push_back(Key(key));
    BatchRouteHints hints;
    for (const auto& hint : row["route_hints"]) {
        Require(hint.isArray() && hint.size() == 3, "invalid hint");
        hints.push_back({Key(hint[0]), Index(hint[1]), Index(hint[2])});
    }
    NodeIds ids;
    for (const auto& node : row["nodes"]) {
        Require(ids.emplace(ServerId(node), ids.size()).second,
                "duplicate server ID");
    }
    // Match discovery order. Preserve the caller's indices for weighting
    // and output. No polling, registration or transport is started.
    std::vector<Member> members;
    for (const auto& [id, index] : ids) {
        auto epoch = ServerEpochBytes({0x4000, 0x8000000000000000ULL + index});
        members.push_back({id, epoch, Member::READY});
    }
    ServerRouter router([](const Member&) { return nullptr; });
    router.Update(members);
    const auto equal = router.Snapshot();
    for (auto& m : members) {
        if (ids.at(m.address) == 0) m.weight = 2;
    }
    router.Update(members);
    const auto weighted = router.Snapshot();

    Json::Value result;
    auto measure = [&](const char* name, const RoutingSnapshot& view,
                       bool reference) {
        using namespace std::chrono;
        const auto start = steady_clock::now();
        auto plan = reference ? Hrw(view, keys, hints)
                              : BuildRoutePlan(view, keys, hints);
        const auto elapsed = steady_clock::now() - start;
        Require(plan.has_value(), "invalid route hints");
        result["ns"][name] = duration_cast<nanoseconds>(elapsed).count();
        result[name] = Owners(view, *plan, ids, keys.size());
    };
    measure("hrw", *equal, true);
    measure("equal", *equal, false);
    measure("weighted", *weighted, false);
    Require(result["hrw"] == result["equal"], "equal-weight HRW mismatch");
    return result;
}

}  // namespace
}  // namespace mooncake::moonindex::bench

int main() {
    using namespace mooncake::moonindex::bench;
    size_t number = 0;
    try {
        Json::CharReaderBuilder builder;
        Json::CharReaderBuilder::strictMode(&builder.settings_);
        std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
        Json::StreamWriterBuilder writer;
        writer["indentation"] = "";
        std::string line;
        while (std::getline(std::cin, line)) {
            ++number;
            Json::Value row;
            Require(reader->parse(line.data(), line.data() + line.size(), &row,
                                  nullptr),
                    "invalid JSON");
            std::cout << Json::writeString(writer, Replay(row)) << std::endl;
            Require(std::cout.good(), "output failed");
        }
        Require(std::cin.eof() && !std::cin.bad(), "input failed");
    } catch (const std::exception& e) {
        std::cerr << "route line " << number << ": " << e.what() << '\n';
        return 1;
    }
}
