#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cmath>
#include <future>
#include <semaphore>
#include <set>
#include <xxhash.h>

#include "route_rank.h"

#include "moonindex/client.h"
#include "moonindex/route_plan.h"
#include "test_location.h"

namespace mooncake::moonindex {
namespace {
using namespace std::chrono_literals;
using E = mooncake::ErrorCode;
using Clock = std::chrono::steady_clock;
constexpr auto kDfs = ReadSourcePolicy::DFS_ONLY;
constexpr char kFirst[] = "550e8400-e29b-41d4-a716-446655440000";
constexpr char kOther[] = "550e8400-e29b-41d4-a716-446655440001";
const Member a{"10.0.0.1:50051", *ParseServerEpoch(kFirst), Member::READY};
const Member b{"10.0.0.2:50051", *ParseServerEpoch(kOther), Member::READY};
const Keys keys{"K3", "K128", "K130", "K257", "K260"};
const BatchRouteHints runs{{2, "K1"}, {1, "K129"}, {2, "K257"}};

class Peer final : public Channel {
   public:
    explicit Peer(const char* file) : file(file) {}
    const char* file;
    int starts = 0, gets = 0, probes = 0;
    int ends = 0, revokes = 0, feedback = 0;
    std::function<void()> on_probe;
    bool published_only = false;
    bool healthy = true;
    std::set<std::string> published;
    std::optional<RpcFailure> fail_start;
    std::atomic<int> exists{0};
    Keys received;
    std::vector<uint64_t> sizes;
    ReplicateConfig config;
    Deadline deadline;
    std::function<BatchReply<bool>(const Keys&)> on_exist;
    bool bad_size = false;
    bool mixed_owner = false;

    bool Probe() override {
        ++probes;
        if (on_probe) on_probe();
        return healthy;
    }

    BatchReply<Replicas> BatchPutStart(Deadline until, const ChannelContext&,
                                       const Keys& group,
                                       const std::vector<uint64_t>& totals,
                                       const ReplicateConfig& cfg,
                                       const std::string&) override {
        ++starts;
        if (fail_start) return tl::unexpected(*fail_start);
        received = group;
        sizes = totals;
        config = cfg;
        deadline = until;
        Batch<Replicas> result;
        for (auto size : totals) {
            result.push_back(test::Location(file, 7, 0, size + bad_size,
                                            ReplicaStatus::PROCESSING));
        }
        return result;
    }

    BatchReply<QueryResponse> BatchGetReplicaList(Deadline,
                                                  const ChannelContext&,
                                                  const Keys& group,
                                                  const std::string&,
                                                  ReadSourcePolicy) override {
        ++gets;
        received = group;
        Batch<QueryResponse> result;
        for (const auto& key : group) {
            if (published_only && !published.contains(key)) {
                result.emplace_back(tl::unexpected(E::OBJECT_NOT_FOUND));
                continue;
            }
            const auto* id = mixed_owner && !result.empty() ? kFirst : file;
            auto hit = test::Location(id, 7, 0, 9, ReplicaStatus::COMPLETE);
            result.emplace_back(QueryResponse{std::move(hit), 25000,
                                              std::stoull(key.substr(1))});
        }
        return result;
    }

    BatchReply<bool> BatchExistKey(Deadline, const ChannelContext&,
                                   const Keys& group, const std::string&,
                                   ReadSourcePolicy) override {
        ++exists;
        if (on_exist) return on_exist(group);
        return Batch<bool>(group.size(), true);
    }

    BatchReply<void> BatchPutEndV2(Deadline, const ChannelContext&,
                                   const std::vector<ObjectMetaV2>& metas,
                                   ReplicaType, const std::string&,
                                   const UUID& owner) override {
        EXPECT_EQ(owner, StoreEpoch(*ParseServerEpoch(file)));
        ++ends;
        for (const auto& meta : metas) published.insert(meta.key);
        return Batch<void>(metas.size());
    }

    BatchReply<void> BatchPutRevokeV2(
        Deadline, const ChannelContext&,
        const std::vector<RevokeObjectMetaV2>& metas, ReplicaType,
        const std::string&, const UUID& owner) override {
        EXPECT_EQ(owner, StoreEpoch(*ParseServerEpoch(file)));
        ++revokes;
        return Batch<void>(metas.size());
    }

    BatchReply<Verify> BatchInvalidateDfsBucketsV2(Deadline,
                                                   const ChannelContext&,
                                                   const Reports& reports,
                                                   const std::string&,
                                                   const UUID& id) override {
        EXPECT_EQ(id, StoreEpoch(*ParseServerEpoch(file)));
        ++feedback;
        return Batch<Verify>(reports.size(), Verify::STILL_EXISTS_ON_DFS);
    }
};

class Routing : public ::testing::Test {
   protected:
    std::shared_ptr<Peer> left = std::make_shared<Peer>(kFirst);
    std::shared_ptr<Peer> right = std::make_shared<Peer>(kOther);
    int connections = 0;
    std::shared_ptr<ServerRouter> router =
        std::make_shared<ServerRouter>([this](const Member& member) {
            ++connections;
            return member.address == a.address ? left : right;
        });
    MoonIndexClient client{router, {1, 2}, 12288, 4096, 3000};
    ReplicateConfig config;
    std::vector<std::vector<uint64_t>> lengths{{2, 1}, {4}, {5}, {6}, {7}};

    void SetUp() override {
        router->Update({a, b});
        config.replica_num = 0;
        config.dfs_replica_num = 1;
    }
};

TEST_F(Routing, WindowGroupsKeepPositionsLengthsAndConfig) {
    config.session_ids = keys;
    config.group_ids = keys;
    config.residency_affinity_ids = keys;
    std::vector<Keys> names;
    for (const auto& key : keys) names.push_back({key});
    config.per_key_preferred_hca_names = names;
    const auto put =
        client.BatchPutStartWithRouting(keys, lengths, config, runs);
    const Keys first{"K3", "K128", "K257", "K260"};
    EXPECT_EQ(left->received, first);
    EXPECT_EQ(right->received, Keys{"K130"});
    EXPECT_EQ(left->sizes, (std::vector<uint64_t>{3, 4, 6, 7}));
    EXPECT_EQ(right->sizes, (std::vector<uint64_t>{5}));
    EXPECT_EQ(left->deadline, right->deadline);
    EXPECT_EQ(left->starts, 1);
    EXPECT_EQ(right->starts, 1);
    for (const auto& peer : {left, right}) {
        ASSERT_TRUE(peer->config.session_ids);
        EXPECT_EQ(*peer->config.session_ids, peer->received);
        ASSERT_TRUE(peer->config.residency_affinity_ids);
        EXPECT_EQ(*peer->config.residency_affinity_ids, peer->received);
        EXPECT_EQ(peer->config.group_ids, peer->received);
        ASSERT_TRUE(peer->config.per_key_preferred_hca_names);
        auto& got = *peer->config.per_key_preferred_hca_names;
        ASSERT_EQ(got.size(), peer->received.size());
        for (size_t i = 0; i < got.size(); ++i) {
            EXPECT_EQ(got[i], Keys{peer->received[i]});
        }
    }
    const auto get =
        client.BatchGetReplicaListWithRouting(keys, "default", kDfs, runs);
    EXPECT_EQ(left->gets, 1);
    EXPECT_EQ(right->gets, 1);
    EXPECT_EQ(left->received, first);
    EXPECT_EQ(right->received, Keys{"K130"});
    ASSERT_EQ(put.size(), keys.size());
    ASSERT_EQ(get.size(), keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        ASSERT_TRUE(put[i]);
        ASSERT_TRUE(get[i]);
        const auto& desc = put[i]->front().get_dfs_descriptor();
        EXPECT_EQ(desc.MasterEpoch(), StoreEpoch(i == 2 ? b.epoch : a.epoch));
        EXPECT_EQ(desc.object_size, i + 3);
        EXPECT_EQ(get[i]->object_checksum, std::stoull(keys[i].substr(1)));
    }
}

TEST_F(Routing, InvalidHintsNeverSendAndOnlyMissingHeadsFallBack) {
    const BatchRouteHints bad{{1, "K1"}};
    EXPECT_EQ(client.BatchPutStartWithRouting(keys, lengths, config, bad)
                  .at(0)
                  .error(),
              E::INVALID_PARAMS);
    EXPECT_EQ(client.BatchGetReplicaListWithRouting(keys, "default", kDfs, bad)
                  .at(0)
                  .error(),
              E::INVALID_PARAMS);
    EXPECT_EQ(client
                  .BatchExistKeyWithRouting({"K3", "K3"}, kDfs,
                                            {{1, "K1"}, {1, "K129"}})
                  .at(0)
                  .error(),
              E::INVALID_PARAMS);
    for (const auto& peer : {left, right}) {
        EXPECT_EQ(peer->starts + peer->gets + peer->exists.load(), 0);
    }
    auto partial = runs;
    partial.front().head_key.reset();
    auto result =
        client.BatchGetReplicaListWithRouting(keys, "default", kDfs, partial);
    EXPECT_EQ(left->received, (Keys{"K128", "K257", "K260"}));
    EXPECT_EQ(right->received, (Keys{"K3", "K130"}));
    EXPECT_TRUE(result.at(0));
}

TEST_F(Routing, InFlightGroupsAreParallelAndKeepDuplicatePositions) {
    std::promise<void> entered, returned;
    auto first = entered.get_future();
    auto second = returned.get_future();
    left->on_exist = [&](const Keys& group) -> BatchReply<bool> {
        EXPECT_EQ(group, (Keys{"K3", "K3", "K257"}));
        entered.set_value();
        EXPECT_EQ(second.wait_for(1s), std::future_status::ready);
        return Batch<bool>{true, tl::unexpected(E::RPC_FAIL), false};
    };
    right->on_exist = [&](const Keys& group) -> BatchReply<bool> {
        EXPECT_EQ(group, Keys{"K130"});
        EXPECT_EQ(first.wait_for(1s), std::future_status::ready);
        returned.set_value();
        return Batch<bool>{true};
    };
    auto result = client.BatchExistKeyWithRouting(
        {"K3", "K130", "K3", "K257"}, kDfs,
        {{1, "K1"}, {1, "K129"}, {1, "K1"}, {1, "K257"}});
    ASSERT_EQ(result.size(), 4u);
    EXPECT_TRUE(result[0].value());
    EXPECT_TRUE(result[1].value());
    EXPECT_EQ(result[2].error(), E::RPC_FAIL);
    EXPECT_FALSE(result[3].value());
    EXPECT_EQ(left->exists, 1);
    EXPECT_EQ(right->exists, 1);
}

TEST_F(Routing, BadSubBatchDoesNotPoisonOtherOwners) {
    right->bad_size = true;
    auto put = client.BatchPutStartWithRouting(keys, lengths, config, runs);
    EXPECT_TRUE(put.at(0));
    EXPECT_EQ(put.at(2).error(), E::RPC_FAIL);
    EXPECT_TRUE(put.at(4));
    right->mixed_owner = true;
    auto get = client.BatchGetReplicaListWithRouting(
        {"K3", "K130", "K131"}, "default", kDfs, {{1, "K1"}, {2, "K129"}});
    EXPECT_TRUE(get.at(0));
    EXPECT_EQ(get.at(1).error(), E::RPC_FAIL);
    EXPECT_EQ(get.at(2).error(), E::RPC_FAIL);

    right->on_exist = [](const Keys&) {
        return BatchReply<bool>{Batch<bool>{}};
    };
    auto result = client.BatchExistKeyWithRouting(keys, kDfs, runs);
    EXPECT_EQ(result.at(2).error(), E::RPC_FAIL);
    EXPECT_TRUE(result.at(4));
    right->on_exist = [](const Keys&) -> BatchReply<bool> {
        return tl::unexpected(RpcFailure::Timeout);
    };
    result = client.BatchExistKeyWithRouting(keys, kDfs, runs);
    EXPECT_EQ(result.at(2).error(), E::DFS_NETWORK_TIMEOUT);
    EXPECT_TRUE(result.at(4));
    EXPECT_EQ(left->exists, 2);
    EXPECT_EQ(right->exists, 2);
    EXPECT_EQ(router->Snapshot()->ready.size(), 1u);
    router->Update({a, b});
    EXPECT_EQ(right->probes, 1);
    EXPECT_EQ(router->Snapshot()->ready.size(), 2u);
}

// Compare addresses, not handle identities or member indices.
Keys Owners(const RoutingSnapshot& snapshot, const Keys& input,
            const BatchRouteHints& hints = {}) {
    auto plan = BuildRoutePlan(snapshot, input, hints).value();
    Keys owners(input.size());
    for (const auto& group : plan) {
        for (const auto& node : snapshot.ready) {
            if (node.target != group.target) continue;
            for (auto i : group.slots) owners.at(i) = node.server_id;
        }
    }
    return owners;
}

Keys Chain(size_t first, size_t count) {
    Keys result;
    for (size_t i = 0; i < count; ++i) {
        result.push_back("K" + std::to_string(first + i));
    }
    return result;
}

TEST_F(Routing, HeadsOutsideBatchAndMissingOnlyInOneWindow) {
    auto snapshot = router->Snapshot();
    const auto input = Chain(3, 129);
    BatchRouteHints hints{{126, "K1"}, {3, "K129"}};
    const auto windows = Owners(*snapshot, input, hints);
    // L3 already served K1 and K2. The remaining batch starts at K3.
    std::vector<size_t> missing;
    for (size_t i = 2; i < 131; ++i) missing.push_back(i);
    const auto filtered =
        ProjectBatchRouteHints({{128, "K1"}, {3, "K129"}}, 131, missing);
    ASSERT_TRUE(filtered);
    EXPECT_EQ(Owners(*snapshot, input, *filtered), windows);
    const auto each = Owners(*snapshot, input);
    hints[0].head_key.reset();
    const auto partial = Owners(*snapshot, input, hints);
    EXPECT_NE(windows.front(), each.front());
    for (size_t i = 0; i < input.size(); ++i) {
        EXPECT_EQ(windows[i], i < 126 ? a.address : b.address);
        EXPECT_EQ(partial[i], i < 126 ? each[i] : b.address);
    }
    // K3 is not a substitute for K1 when the real head is absent.
    EXPECT_NE(partial.front(), partial[125]);
    for (const int start : {1, 2}) {
        auto batch = Chain(start, 4096);
        BatchRouteHints table;
        Keys heads;
        for (size_t i = 0; i < batch.size(); ++i) {
            if (i == 0 || (start + i - 1) % 128 == 0) {
                heads.push_back(i == 0 ? "K1" : batch[i]);
                table.push_back({0, heads.back()});
            }
            ++table.back().count;
        }
        EXPECT_EQ(table.size(), start == 1 ? 32u : 33u);
        auto owners = Owners(*snapshot, batch, table);
        auto expected = Owners(*snapshot, heads);
        for (size_t i = 0; i < batch.size(); ++i) {
            ASSERT_EQ(owners[i], expected[(start + i - 1) / 128]);
        }
    }
}

TEST_F(Routing, RawHashFastPathAndTieBreaks) {
    int logs = 0;
    auto log = [&](double x) {
        ++logs;
        return std::log1p(x);
    };
    // Two hashes can have the same upper 52 bits in the weighted path.
    EXPECT_LT(detail::RouteRank<false>(7, a.address, 1, log),
              detail::RouteRank<false>(7, b.address, 1, log));
    Keys input = Chain(1, 4096);
    auto baseline = Owners(*router->Snapshot(), input);
    for (auto weight : {1u, 2u}) {
        auto x = a;
        auto y = b;
        x.weight = y.weight = weight;
        router->Update({y, x});
        auto view = router->Snapshot();
        ASSERT_TRUE(view->all_weights_equal);
        const auto owners = Owners(*view, input);
        ASSERT_EQ(owners, baseline);
        for (size_t i = 0; i < input.size(); ++i) {
            auto rank = [&](const auto& member) {
                std::string bytes;
                for (std::string_view field :
                     {std::string_view("default"), std::string_view(input[i]),
                      std::string_view(member.address)}) {
                    for (int j = 0; j < 4; ++j) {
                        bytes.push_back(char((field.size() >> (8 * j)) & 255));
                    }
                    bytes.append(field);
                }
                auto h = XXH3_64bits_withSeed(bytes.data(), bytes.size(), 0);
                const auto inv = 1.0 / weight;
                return detail::RouteRank<false>(h, member.address, inv, log);
            };
            ASSERT_EQ(owners[i], rank(x) < rank(y) ? x.address : y.address);
        }
    }
    EXPECT_EQ(logs, 0);
    EXPECT_LT(detail::RouteRank<true>(7, a.address, 1, log),
              detail::RouteRank<true>(7, b.address, 1, log));
    EXPECT_LT(detail::RouteRank<true>(7, b.address, 1, log),
              detail::RouteRank<true>(8, a.address, 1, log));
    EXPECT_EQ(logs, 4);
    std::cout << "Fast path: 8192 windows, 16384 ranks, log calls=0\n";
}

TEST_F(Routing, FixedWindowMigrationVectors) {
    Keys input;
    for (int i = 0; i < 32768; ++i) {
        input.push_back("K" + std::to_string(i * 128 + 1));
    }
    std::vector<Member> nodes;
    for (int i = 1; i <= 21; ++i) {
        Member node = a;
        node.address = "10.0.0." + std::to_string(i) + ":50051";
        node.epoch.back() = i;
        nodes.push_back(node);
    }
    auto owners = [&](size_t n) {
        router->Update({nodes.begin(), nodes.begin() + n});
        return Owners(*router->Snapshot(), input);
    };
    auto base = owners(20);
    auto expanded = owners(21);
    auto reduced = owners(19);
    auto ten = owners(10);
    nodes[0].weight = 2;
    auto raised = owners(10);
    nodes[0].weight = 1;
    ASSERT_EQ(owners(10), ten);
    int added = 0, removed = 0, migrated = 0;
    for (size_t i = 0; i < input.size(); ++i) {
        if (base[i] != expanded[i]) {
            ASSERT_EQ(expanded[i], nodes[20].address);
            ++added;
        }
        if (base[i] != reduced[i]) {
            ASSERT_EQ(base[i], nodes[19].address);
            ++removed;
        }
        if (raised[i] != ten[i]) {
            ASSERT_EQ(raised[i], nodes[0].address);
            ++migrated;
        }
    }
    const auto before = std::count(ten.begin(), ten.end(), a.address);
    const auto after = std::count(raised.begin(), raised.end(), a.address);
    EXPECT_EQ(added, 1578);
    EXPECT_EQ(removed, 1573);
    EXPECT_EQ(migrated, 2707);
    EXPECT_EQ(before, 3397);
    EXPECT_EQ(after, 6104);
    std::cout << "Windows=" << input.size() << " 20->21=" << added
              << " 20->19=" << removed << " A1=" << before << " A2=" << after
              << " migrated=" << migrated << " restored=all\n";
}

TEST_F(Routing, LegacyCallsUseTheSameOwnerForEveryOrder) {
    const auto put = client.BatchPutStart(keys, lengths, config);
    ASSERT_EQ(put.size(), 5u);
    EXPECT_EQ(left->received, (Keys{"K128", "K130", "K257", "K260"}));
    EXPECT_EQ(right->received, Keys{"K3"});
    router->Update({b, a});
    MoonIndexClient other(router, {4, 5}, 12288, 4096, 3000);
    Keys reversed(keys.rbegin(), keys.rend());
    auto get = other.BatchGetReplicaList(reversed, "default");
    ASSERT_EQ(get.size(), keys.size());
    left->on_exist = [](const Keys& k) {
        return BatchReply<bool>(Batch<bool>(k.size(), false));
    };
    for (size_t i = 0; i < keys.size(); ++i) {
        ASSERT_TRUE(put[i]);
        auto owner = put[i]->front().get_dfs_descriptor().MasterEpoch();
        auto& hit = get[keys.size() - i - 1];
        ASSERT_TRUE(hit);
        EXPECT_EQ(hit->replicas.front().get_dfs_descriptor().MasterEpoch(),
                  owner);
        auto exists = other.BatchExistKey({keys[i]});
        EXPECT_EQ(exists.at(0).value(), owner == StoreEpoch(b.epoch));
    }
    EXPECT_EQ(connections, 2);
}

TEST_F(Routing, RefreshWeightsAndEpochKeepOldSnapshotsImmutable) {
    Keys input;
    for (int i = 1; i <= 4096; ++i) input.push_back("K" + std::to_string(i));
    auto original = router->Snapshot();
    auto old = Owners(*original, input);
    Member first = a, second = b;
    first.weight = second.weight = 2;
    router->Update({second, first});
    EXPECT_TRUE(router->Snapshot()->all_weights_equal);
    EXPECT_EQ(Owners(*router->Snapshot(), input), old);
    second.weight = 1;
    router->Update({first, second});
    auto changed = router->Snapshot();
    EXPECT_FALSE(changed->all_weights_equal);
    EXPECT_GT(changed->version, original->version);
    EXPECT_EQ(connections, 2);
    auto now = Owners(*changed, input);
    size_t moved = 0;
    for (size_t i = 0; i < input.size(); ++i) {
        if (now[i] == old[i]) continue;
        ++moved;
        EXPECT_EQ(now[i], a.address);
    }
    // Frozen B2 vectors, from an independent xxHash 0.8.3 reference.
    EXPECT_EQ(moved, 684u);
    EXPECT_EQ(Owners(*original, input), old);
    EXPECT_EQ(original->ready.front().weight, 1u);
    auto draining = first;
    draining.state = Member::DRAINING;
    router->Update({draining, second});
    EXPECT_TRUE(router->Snapshot()->all_weights_equal);
    EXPECT_EQ(router->Snapshot()->ready.size(), 1u);
    first.epoch.back() = 3;
    router->Update({first, second});
    EXPECT_EQ(Owners(*router->Snapshot(), input), now);
    EXPECT_EQ(connections, 3);
    router->Update({a, b});
    EXPECT_EQ(Owners(*router->Snapshot(), input), old);
}

TEST_F(Routing, AddingAndRemovingNodesOnlyMovesTheirOwnKeys) {
    Keys input;
    std::vector<Member> members;
    for (int i = 1; i <= 4096; ++i) input.push_back("K" + std::to_string(i));
    for (int i = 1; i <= 21; ++i) {
        auto m = a;
        m.address = "10.0.0." + std::to_string(i) + ":50051";
        m.epoch.back() = i;
        members.push_back(m);
    }
    auto last = members.back();
    members.pop_back();
    router->Update(members);
    auto base = Owners(*router->Snapshot(), input);
    members.push_back(last);
    router->Update(members);
    auto expanded = Owners(*router->Snapshot(), input);
    size_t moved = 0;
    for (size_t i = 0; i < input.size(); ++i) {
        if (expanded[i] == base[i]) continue;
        EXPECT_EQ(expanded[i], last.address);
        ++moved;
    }
    EXPECT_EQ(moved, 181u);
    members.pop_back();
    const auto removed = members.back().address;
    members.pop_back();
    router->Update(members);
    auto reduced = Owners(*router->Snapshot(), input);
    moved = 0;
    for (size_t i = 0; i < input.size(); ++i) {
        EXPECT_NE(reduced[i], removed);
        if (base[i] != reduced[i]) {
            ++moved;
            EXPECT_EQ(base[i], removed);
        }
    }
    EXPECT_EQ(moved, 212u);
}

TEST_F(Routing, DiscoveryRejectsBadWeightsAndRetainsLastSnapshot) {
    std::string weight;
    ServiceDiscovery discovery(
        "test",
        [&](const auto&, const auto&) {
            std::string row = R"([{"key":"/moonindex/test/servers/)"
                              R"(10.0.0.1:50051","value":")"
                              R"({\"state\":\"READY\",\"server_epoch\":\")";
            row += kFirst;
            row += R"(\")";
            if (!weight.empty()) row += R"(,\"weight\":)" + weight;
            return row + R"(}"}])";
        },
        [&](const auto& members) { router->Update(members); });
    ASSERT_TRUE(discovery.Refresh());
    ASSERT_EQ(router->Snapshot()->ready.size(), 1u);
    EXPECT_EQ(router->Snapshot()->ready.front().weight, 1u);
    weight = "9";
    ASSERT_TRUE(discovery.Refresh());
    auto latest = router->Snapshot();
    EXPECT_EQ(latest->ready.front().weight, 9u);
    for (auto bad : {"0", "-1", "1.5", "1.0", "true", "null", "4294967296"}) {
        weight = bad;
        EXPECT_FALSE(discovery.Refresh()) << bad;
        EXPECT_EQ(router->Snapshot(), latest);
    }
}

TEST_F(Routing, WeightChangesAffectOnlyNewBatchesAndKeepLiveChannels) {
    // At 1:1, K3 belongs to B and K4 to A. At 2:1, both belong to A.
    left->on_exist = [](const Keys& group) {
        return BatchReply<bool>(Batch<bool>(group.size(), false));
    };
    right->on_exist = [&](const Keys& group) -> BatchReply<bool> {
        EXPECT_EQ(group, Keys{"K3"});
        Member raised = a;
        raised.weight = 2;
        router->Update({raised, b});
        return Batch<bool>{true};
    };
    const Keys pair{"K3", "K4"};
    auto original = client.BatchExistKey(pair);
    EXPECT_TRUE(original.at(0).value());
    EXPECT_FALSE(original.at(1).value());
    auto fresh = client.BatchExistKey(pair);
    EXPECT_FALSE(fresh.at(0).value());
    EXPECT_FALSE(fresh.at(1).value());
    EXPECT_EQ(right->exists, 1);
    EXPECT_EQ(connections, 2);

    left->on_exist = [](const Keys&) -> BatchReply<bool> {
        return tl::unexpected(RpcFailure::Disconnected);
    };
    EXPECT_EQ(client.BatchExistKey(pair).at(0).error(), E::RPC_FAIL);
    EXPECT_TRUE(router->Snapshot()->all_weights_equal);
    Member raised = a;
    raised.weight = 2;
    router->Update({raised, b});
    EXPECT_FALSE(router->Snapshot()->all_weights_equal);
    EXPECT_EQ(left->probes, 1);
    EXPECT_EQ(connections, 2);
}

TEST_F(Routing, LocalExceptionAndBusinessErrorsDoNotExcludePeers) {
    right->on_exist = [](const Keys&) -> BatchReply<bool> {
        throw std::runtime_error("local conversion failure");
    };
    auto reply = client.BatchExistKeyWithRouting(keys, kDfs, runs);
    EXPECT_EQ(reply.at(2).error(), E::RPC_FAIL);
    EXPECT_TRUE(reply.at(0).value());
    right->on_exist = [](const Keys&) -> BatchReply<bool> {
        return Batch<bool>{tl::unexpected(E::NO_AVAILABLE_HANDLE)};
    };
    reply = client.BatchExistKeyWithRouting(keys, kDfs, runs);
    EXPECT_EQ(reply.at(2).error(), E::NO_AVAILABLE_HANDLE);
    EXPECT_TRUE(reply.at(4).value());
    EXPECT_EQ(router->Snapshot()->ready.size(), 2u);
    EXPECT_EQ(left->exists, 2);
    EXPECT_EQ(right->exists, 2);
}

TEST_F(Routing, ThreeTargetsTwoClientsFlattenAndPublishOnce) {
    constexpr char third_id[] = "550e8400-e29b-41d4-a716-446655440004";
    Member c{"10.0.0.4:50051", *ParseServerEpoch(third_id), Member::READY};
    auto third = std::make_shared<Peer>(third_id);
    int channels = 0;
    auto factory = [&](const Member& member) {
        ++channels;
        if (member.epoch == a.epoch) return left;
        return member.epoch == b.epoch ? right : third;
    };
    auto tx = std::make_shared<ServerRouter>(factory);
    auto rx = std::make_shared<ServerRouter>(factory);
    tx->Update({a, b, c});
    rx->Update({c, b, a});
    MoonIndexClient writer(tx, {1, 2}, 12288, 4096, 3000);
    MoonIndexClient reader(rx, {3, 4}, 12288, 4096, 3000);
    const auto input = Chain(1, 384);
    BatchRouteHints hints{{128, "K1"}, {128, "K129"}, {128, "K257"}};
    ASSERT_EQ(Owners(*tx->Snapshot(), input, hints),
              Owners(*rx->Snapshot(), input, hints));
    std::vector<std::vector<uint64_t>> sizes(input.size(), {9});
    auto put = writer.BatchPutStartWithRouting(input, sizes, config, hints);
    std::vector<DistributedFSDescriptor> locations;
    for (size_t i = 0; i < input.size(); ++i) {
        ASSERT_TRUE(put.at(i));
        auto& d = put[i]->front().get_dfs_descriptor();
        EXPECT_EQ(d.MasterEpoch(),
                  StoreEpoch(i / 128 == 1 ? b.epoch : a.epoch));
        locations.push_back(d);
    }
    auto outer = Chain(1, 128);
    outer.insert(outer.end(), input.begin() + 256, input.end());
    EXPECT_EQ(left->received, outer);
    EXPECT_EQ(right->received, Chain(129, 128));
    MoonIndexClient::PutCompletion finish(writer, input, locations);
    for (size_t i = 0; i < input.size(); ++i) {
        const auto& d = locations[i];
        finish.BatchPutEndV2({{input[i], {}, d.AllocationGeneration()}},
                             ReplicaType::DFS, d.MasterEpoch());
    }
    ASSERT_EQ(finish.Flush(), E::OK);
    left->published_only = right->published_only = true;
    auto read =
        reader.BatchGetReplicaListWithRouting(input, "default", kDfs, hints);
    auto hit = reader.BatchExistKeyWithRouting(input, kDfs, hints);
    for (size_t i = 0; i < input.size(); ++i) {
        ASSERT_TRUE(read[i]);
        EXPECT_EQ(read[i]->object_checksum, i + 1);
        EXPECT_TRUE(hit[i].value());
    }
    for (auto& peer : {left, right}) {
        EXPECT_EQ(peer->starts, 1);
        EXPECT_EQ(peer->ends, 1);
        EXPECT_EQ(peer->gets, 1);
        EXPECT_EQ(peer->exists, 1);
    }
    EXPECT_EQ(third->starts + third->ends + third->gets + third->exists, 0);
    EXPECT_EQ(channels, 6);
    std::cout << "A/B/A 384 keys -> 256/128/0; Start End Get Exist=2/2/2/2\n";
}

TEST_F(Routing, WeightChangeKeepsTerminalActionsOnAllocatingProcess) {
    const auto owner = StoreEpoch(a.epoch);
    // K12 moves from A to B after B's weight doubles.
    auto put = client.BatchPutStartWithRouting({"K12", "K13"}, {{9}, {9}},
                                               config, {{2, "K12"}});
    ASSERT_TRUE(put[0]);
    ASSERT_TRUE(put[1]);
    ASSERT_EQ(put[1]->front().get_dfs_descriptor().MasterEpoch(), owner);
    const auto& d = put[0]->front().get_dfs_descriptor();
    ASSERT_EQ(d.MasterEpoch(), owner);
    auto next = b;
    next.weight = 2;
    router->Update({a, next});
    auto fresh = client.BatchGetReplicaList({"K12"}, "default");
    ASSERT_TRUE(fresh[0]);
    EXPECT_EQ(fresh[0]->replicas.front().get_dfs_descriptor().MasterEpoch(),
              StoreEpoch(b.epoch));
    auto end = client.BatchPutEndV2({{"K12", {}, d.AllocationGeneration()}},
                                    ReplicaType::DFS, owner);
    ASSERT_TRUE(end[0]);
    EXPECT_EQ(left->ends, 1);
    EXPECT_EQ(right->ends, 0);
    auto gen = put[1]->front().get_dfs_descriptor().AllocationGeneration();
    auto revoked =
        client.BatchPutRevokeV2({{"K13", gen}}, ReplicaType::DFS, owner);
    ASSERT_TRUE(revoked[0]);
    EXPECT_EQ(left->revokes, 1);
    EXPECT_EQ(right->revokes, 0);
    EXPECT_EQ(connections, 2);
    EXPECT_TRUE(client.BatchInvalidateDfsBucketsV2({{7}}, owner)[0]);
    EXPECT_EQ(left->feedback, 1);
    EXPECT_EQ(right->feedback, 0);
}

TEST_F(Routing, SameAddressNewEpochRejectsRetiredActions) {
    auto owner = StoreEpoch(a.epoch);
    auto put = client.BatchPutStart({"K1"}, {{9}}, config);
    ASSERT_TRUE(put[0]);
    ASSERT_EQ(left->starts, 1);
    auto old = left;
    old->published_only = true;
    ASSERT_TRUE(
        client.BatchPutEndV2({{"K1", {}, 1}}, ReplicaType::DFS, owner)[0]);
    ASSERT_TRUE(client.BatchGetReplicaList({"K1"}, "default")[0]);
    auto original = router->Snapshot();
    auto old_target = router->FindOwner(owner);
    router->Update({b, a});
    ASSERT_TRUE(client.BatchGetReplicaList({"K1"}, "default")[0]);
    EXPECT_EQ(router->FindOwner(owner), old_target);
    EXPECT_EQ(connections, 2);

    constexpr char id[] = "550e8400-e29b-41d4-a716-446655440005";
    auto replacement = a;
    replacement.epoch = *ParseServerEpoch(id);
    left = std::make_shared<Peer>(id);
    left->published_only = true;
    router->Update({replacement, b});
    EXPECT_EQ(connections, 3);
    EXPECT_EQ(Owners(*router->Snapshot(), keys), Owners(*original, keys));
    EXPECT_NE(router->FindOwner(StoreEpoch(replacement.epoch)), old_target);
    EXPECT_EQ(client.BatchGetReplicaList({"K1"}, "default")[0].error(),
              E::OBJECT_NOT_FOUND);
    auto end = client.BatchPutEndV2({{"K1", {}, 1}}, ReplicaType::DFS, owner);
    auto rev = client.BatchPutRevokeV2({{"K1", 1}}, ReplicaType::DFS, owner);
    auto report = client.BatchInvalidateDfsBucketsV2({{7}}, owner);
    EXPECT_EQ(end[0].error(), E::DFS_SERVICE_UNAVAILABLE);
    EXPECT_EQ(rev[0].error(), E::DFS_SERVICE_UNAVAILABLE);
    EXPECT_EQ(report[0].error(), E::DFS_SERVICE_UNAVAILABLE);
    EXPECT_EQ(left->ends + left->revokes + left->feedback, 0);
    EXPECT_EQ(old->ends, 1);
    EXPECT_EQ(old->revokes + old->feedback, 0);
}

TEST_F(Routing, FailedStartDoesNotRollBackOrRetryHealthyWindows) {
    right->fail_start = RpcFailure::Timeout;
    auto put = client.BatchPutStartWithRouting(keys, lengths, config, runs);
    ASSERT_EQ(put.size(), keys.size());
    EXPECT_EQ(put[2].error(), E::DFS_NETWORK_TIMEOUT);
    EXPECT_EQ(left->starts, 1);
    EXPECT_EQ(right->starts, 1);
    ASSERT_EQ(router->Snapshot()->ready.size(), 1u);
    EXPECT_EQ(left->received, (Keys{"K3", "K128", "K257", "K260"}));
    std::vector<ObjectMetaV2> end;
    for (size_t i : {0, 1, 3, 4}) {
        ASSERT_TRUE(put[i]);
        end.push_back({keys[i], {}, 1});
    }
    auto reply =
        client.BatchPutEndV2(end, ReplicaType::DFS, StoreEpoch(a.epoch));
    ASSERT_EQ(reply.size(), 4u);
    EXPECT_EQ(left->ends, 1);
    EXPECT_EQ(right->ends + right->revokes, 0);
    left->published_only = true;
    auto read =
        client.BatchGetReplicaListWithRouting(keys, "default", kDfs, runs);
    ASSERT_EQ(read.size(), keys.size());
    EXPECT_EQ(read[2].error(), E::OBJECT_NOT_FOUND);
    for (size_t i : {0, 1, 3, 4}) EXPECT_TRUE(read[i]);
    EXPECT_EQ(right->gets, 0);
}

TEST_F(Routing, ProbeRecoveryFencesLateFailureAndIsProcessLocal) {
    auto other = std::make_shared<ServerRouter>([&](const Member& member) {
        return member.address == a.address ? left : right;
    });
    other->Update({b, a});
    auto before = other->Snapshot();
    auto original = router->FindOwner(StoreEpoch(b.epoch));
    std::promise<void> blocked, release;
    auto gate = release.get_future().share();
    std::atomic<int> calls{0};
    right->on_exist = [&](const auto&) -> BatchReply<bool> {
        if (++calls == 1) {
            blocked.set_value();
            gate.wait_for(4s);
        }
        return tl::unexpected(RpcFailure::Timeout);
    };
    auto late = std::async(std::launch::async,
                           [&] { return client.BatchExistKey({"K3"}); });
    ASSERT_EQ(blocked.get_future().wait_for(2s), std::future_status::ready);
    EXPECT_EQ(client.BatchExistKey({"K3"})[0].error(), E::DFS_NETWORK_TIMEOUT);
    EXPECT_EQ(router->Snapshot()->ready.size(), 1u);
    EXPECT_EQ(other->Snapshot(), before);
    EXPECT_EQ(before->ready.size(), 2u);
    right->healthy = false;
    router->Update({a, b});
    EXPECT_EQ(router->Snapshot()->ready.size(), 1u);
    right->healthy = true;
    router->Update({a, b});
    auto recovered = router->Snapshot();
    EXPECT_EQ(recovered->ready.size(), 2u);
    EXPECT_NE(router->FindOwner(StoreEpoch(b.epoch)), original);
    release.set_value();
    EXPECT_EQ(late.get()[0].error(), E::DFS_NETWORK_TIMEOUT);
    EXPECT_EQ(router->Snapshot(), recovered);
    EXPECT_EQ(right->probes, 2);
    EXPECT_EQ(calls, 2);
    EXPECT_EQ(left->exists, 0);
    right->on_exist = {};
    EXPECT_TRUE(client.BatchExistKey({"K3"})[0].value());
}

std::string UpdateRow(const Member& node, const std::string& state) {
    auto key = "/moonindex/test/servers/" + node.address;
    auto row = R"({"key":")" + key + R"(","value":)";
    if (state.empty()) return row + "null}";
    const auto epoch = FormatServerEpoch(node.epoch).value();
    return row + R"("{\"server_epoch\":\")" + epoch + R"(\",\"state\":\")" +
           state + R"(\"}"})";
}

TEST_F(Routing, DrainAndRemoveWhileProbeAndOldCallAreInFlight) {
    using Delta = ServiceDiscovery::Batch;
    std::promise<ServiceDiscovery::Notify> listening;
    std::promise<void> blocked, in_probe, release;
    auto gate = release.get_future().share();
    const auto initial =
        "[" + UpdateRow(a, "READY") + "," + UpdateRow(b, "READY") + "]";
    ServiceDiscovery::Source source{
        [initial](const auto&, const auto&) { return Delta{11, initial}; },
        [&](const auto&, int64_t start, ServiceDiscovery::Notify notify) {
            EXPECT_EQ(start, 12);
            listening.set_value(std::move(notify));
            return [] {};
        },
        25ms};
    right->on_probe = [&] {
        in_probe.set_value();
        gate.wait_for(4s);
    };
    std::atomic<int> calls{0};
    right->on_exist = [&](const auto&) -> BatchReply<bool> {
        if (++calls == 1) {
            blocked.set_value();
            gate.wait_for(4s);
            return tl::unexpected(RpcFailure::Timeout);
        }
        return tl::unexpected(RpcFailure::Disconnected);
    };
    router->StartWatching("test", source);
    auto watch = listening.get_future();
    ASSERT_EQ(watch.wait_for(2s), std::future_status::ready);
    auto send = watch.get();
    const auto owner = StoreEpoch(a.epoch);
    auto late = std::async(std::launch::async,
                           [&] { return client.BatchExistKey({"K3"}); });
    ASSERT_EQ(blocked.get_future().wait_for(2s), std::future_status::ready);
    EXPECT_EQ(client.BatchExistKey({"K3"})[0].error(), E::RPC_FAIL);
    ASSERT_EQ(in_probe.get_future().wait_for(2s), std::future_status::ready);
    EXPECT_EQ(router->Snapshot()->etcd_revision, 11);
    auto apply = [&](int rev, std::string row) {
        send(Delta{rev, "[" + row + "]"});
        const auto limit = Clock::now() + 1s;
        while (Clock::now() < limit) {
            if (router->Snapshot()->etcd_revision == rev) return true;
            std::this_thread::sleep_for(1ms);
        }
        return false;
    };
    // A draining process can still finish old writes, but cannot take
    // new requests. A deleted process cannot receive either.
    ASSERT_TRUE(apply(12, UpdateRow(a, "DRAINING")));
    EXPECT_TRUE(router->Snapshot()->ready.empty());
    EXPECT_TRUE(router->FindOwner(owner));
    EXPECT_FALSE(router->FindOwner(owner, true));
    EXPECT_TRUE(
        client.BatchPutEndV2({{"K1", {}, 1}}, ReplicaType::DFS, owner)[0]);
    ASSERT_TRUE(apply(13, UpdateRow(a, "")));
    EXPECT_FALSE(router->FindOwner(owner));
    EXPECT_EQ(client.BatchExistKey({"K1"})[0].error(),
              E::DFS_SERVICE_UNAVAILABLE);
    auto reboot = b;
    reboot.epoch.back() = 9;
    ASSERT_TRUE(apply(14, UpdateRow(reboot, "READY")));
    const auto new_target = router->FindOwner(StoreEpoch(reboot.epoch));
    ASSERT_TRUE(new_target);
    release.set_value();
    EXPECT_EQ(late.get()[0].error(), E::DFS_NETWORK_TIMEOUT);
    EXPECT_EQ(router->Snapshot()->etcd_revision, 14);
    EXPECT_EQ(router->FindOwner(StoreEpoch(reboot.epoch)), new_target);
    EXPECT_FALSE(router->FindOwner(StoreEpoch(b.epoch)));
    EXPECT_EQ(router->Snapshot()->ready.size(), 1u);
    EXPECT_EQ(connections, 3);
    EXPECT_TRUE(router->Shutdown(2s));
}

TEST_F(Routing, ShutdownDrainsBothOwnersAndRejectsLateDispatch) {
    std::counting_semaphore<2> entered{0};
    std::promise<void> release;
    auto gate = release.get_future().share();
    auto block = [&](const Keys& ids) -> BatchReply<bool> {
        entered.release();
        gate.wait_for(4s);
        return Batch<bool>(ids.size(), true);
    };
    left->on_exist = right->on_exist = block;
    auto in_flight = std::async(std::launch::async, [&] {
        return client.BatchExistKeyWithRouting(keys, kDfs, runs);
    });
    ASSERT_TRUE(entered.try_acquire_for(2s));
    ASSERT_TRUE(entered.try_acquire_for(2s));
    auto retained = router->Snapshot();
    EXPECT_FALSE(router->Shutdown(1ms));
    auto refused = client.BatchExistKey(keys);
    for (const auto& status : refused) {
        EXPECT_EQ(status.error(), E::DFS_SERVICE_UNAVAILABLE);
    }
    EXPECT_EQ(in_flight.wait_for(0ms), std::future_status::timeout);
    release.set_value();
    for (const auto& status : in_flight.get()) EXPECT_TRUE(status.value());
    EXPECT_TRUE(router->Shutdown(2s));
    EXPECT_EQ(left->exists, 1);
    EXPECT_EQ(right->exists, 1);
    std::weak_ptr<Channel> retired = left;
    left.reset();
    EXPECT_FALSE(retired.expired());
    retained.reset();
    EXPECT_TRUE(retired.expired());
}

TEST_F(Routing, BoundedAdmissionHonorsDeadlineAndShutdown) {
    std::counting_semaphore<20> entered{0};
    std::promise<void> release;
    auto gate = release.get_future().share();
    std::atomic<int> started{0}, rejected{0};
    auto call = std::async(std::launch::async, [&] {
        router->RunGroups(
            21, Clock::now() + 5s, [&](size_t, Reply<void> result) {
                if (!result) {
                    EXPECT_EQ(result.error(), RpcFailure::NoServer);
                    ++rejected;
                    return;
                }
                ++started;
                entered.release();
                gate.wait_for(5s);
            });
    });
    for (int i = 0; i < 20; ++i) {
        ASSERT_TRUE(entered.try_acquire_for(2s));
    }
    EXPECT_EQ(started, 20);
    int expired = 0;
    router->RunGroups(2, Clock::now() + 20ms, [&](size_t, Reply<void> item) {
        ASSERT_FALSE(item);
        EXPECT_EQ(item.error(), RpcFailure::Deadline);
        ++expired;
    });
    EXPECT_EQ(expired, 2);
    EXPECT_FALSE(router->Shutdown(0ms));
    release.set_value();
    call.get();
    EXPECT_EQ(rejected, 1);
    EXPECT_TRUE(router->Shutdown(2s));
    EXPECT_FALSE(router->Snapshot());
}

}  // namespace
}  // namespace mooncake::moonindex
