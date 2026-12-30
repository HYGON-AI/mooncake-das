#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cmath>
#include <future>
#include <semaphore>
#include <set>
#include <xxhash.h>

#include "client_metric.h"
#include "route_rank.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "thread_pool.h"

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
const BatchRouteHints runs{{"K1", 0, 2}, {"K129", 2, 3}, {"K257", 3, 5}};

class Peer : public Channel {
   public:
    explicit Peer(const char* file) : file(file) {}
    const char* file;
    int starts = 0, gets = 0;
    int ends = 0, revokes = 0, feedback = 0;
    bool published_only = false;
    std::set<std::string> published;
    std::optional<RpcFailure> fail_start;
    std::optional<RpcFailure> fail_get;
    std::optional<RpcFailure> fail_report;
    std::function<void()> on_report;
    std::atomic<int> exists{0};
    Keys received;
    std::vector<uint64_t> sizes;
    ReplicateConfig config;
    Deadline deadline;
    std::function<BatchReply<bool>(const Keys&)> on_exist;
    bool bad_size = false;
    bool mixed_owner = false;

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
        if (fail_get) return tl::unexpected(*fail_get);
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
        if (on_report) on_report();
        if (fail_report) return tl::unexpected(*fail_report);
        return Batch<Verify>(reports.size(), Verify::STILL_EXISTS_ON_DFS);
    }
};

class Routing : public ::testing::Test {
   protected:
    std::shared_ptr<Peer> left = std::make_shared<Peer>(kFirst);
    std::shared_ptr<Peer> right = std::make_shared<Peer>(kOther);
    int connections = 0;
    std::atomic<int> now_ms{0};
    std::shared_ptr<ServerRouter> router = std::make_shared<ServerRouter>(
        [this](const Member& member) {
            ++connections;
            return member.address == a.address ? left : right;
        },
        [this] {
            return Deadline{} + std::chrono::milliseconds(now_ms.load());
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

TEST_F(Routing, PhysicalKeysShareLogicalHeadsAfterFiltering) {
    const Keys input{"K3_k", "K3_v", "K4_k", "K4_v", "K5_k", "K5_v"};
    auto hints = MakeBatchRouteHints(
        input, input.size(), [](size_t i) -> std::optional<std::string_view> {
            return i < 4 ? "K1" : "K5";
        });
    ASSERT_TRUE(hints);
    Keys picks;
    auto pick = [&](std::string_view key) {
        picks.emplace_back(key);
        return 0u;
    };
    ASSERT_TRUE(
        detail::VisitTargets(input, *hints, 2, pick, [](auto, auto) {}));
    EXPECT_EQ(picks, (Keys{"K1", "K5"}));

    MoonIndexClient api(router, {1, 2}, 12288, 4096, 3000, "physical");
    const auto replies =
        api.BatchGetReplicaListWithRouting(input, "default", kDfs, *hints);
    EXPECT_EQ(left->received, (Keys{"K3_k", "K3_v", "K4_k", "K4_v"}));
    EXPECT_EQ(right->received, (Keys{"K5_k", "K5_v"}));
    EXPECT_EQ(left->gets, 1);
    EXPECT_EQ(right->gets, 1);
    ASSERT_EQ(replies.size(), input.size());
    for (size_t i = 0; i < replies.size(); ++i) {
        ASSERT_TRUE(replies[i]);
        EXPECT_EQ(replies[i]->object_checksum, 3 + i / 2);
    }

    auto subset = ProjectBatchRouteHints(*hints, input.size(), {1, 3, 4});
    ASSERT_TRUE(subset);
    const auto put = api.BatchPutStartWithRouting(
        {input[1], input[3], input[4]}, {{2}, {4}, {5}}, config, *subset);
    ASSERT_EQ(put.size(), 3u);
    for (const auto& result : put) ASSERT_TRUE(result);
    EXPECT_EQ(left->received, (Keys{"K3_v", "K4_v"}));
    EXPECT_EQ(right->received, Keys{"K5_k"});
    EXPECT_EQ(left->sizes, (std::vector<uint64_t>{2, 4}));
    EXPECT_EQ(right->sizes, std::vector<uint64_t>{5});
}

TEST(RouteTargets, ReusesOnlyAdjacentEffectiveRoutesAndSkipsSingletonScores) {
    const Keys input{"x", "y", "A", "A", "B", "z", "A"};
    const BatchRouteHints hints{{"A", 0, 1}, {"A", 1, 2}, {"B", 5, 6}};
    Keys picks;
    auto pick = [&](std::string_view key) {
        picks.emplace_back(key);
        return key == "A" ? 0u : 1u;
    };
    std::vector<size_t> targets;
    auto visit = [&](size_t i, size_t node) {
        EXPECT_EQ(i, targets.size());
        targets.push_back(node);
    };
    ASSERT_TRUE(detail::VisitTargets(input, hints, 2, pick, visit));
    EXPECT_EQ(picks, (Keys{"A", "B", "A"}));
    EXPECT_EQ(targets, (std::vector<size_t>{0, 0, 0, 0, 1, 1, 0}));
    picks.clear();
    targets.clear();
    ASSERT_TRUE(detail::VisitTargets(input, hints, 1, pick, visit));
    EXPECT_TRUE(picks.empty());
    EXPECT_EQ(targets, std::vector<size_t>(input.size(), 0));
    targets.clear();
    ASSERT_TRUE(detail::VisitTargets({"A", "A", "B"}, {}, 2, pick, visit));
    EXPECT_EQ(picks, (Keys{"A", "B"}));
}

TEST_F(Routing, InvalidHintsNeverSendAndOnlyMissingHeadsFallBack) {
    const BatchRouteHints bad{{"K1", 0, 6}};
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
                                            {{"K1", 0, 1}, {"K129", 1, 2}})
                  .at(0)
                  .error(),
              E::INVALID_PARAMS);
    auto conflict = client.BatchExistKeyWithRouting({"K3", "K4", "K3"}, kDfs,
                                                    {{"K1", 0, 1}});
    ASSERT_EQ(conflict.size(), 3u);
    for (const auto& item : conflict) {
        ASSERT_FALSE(item);
        EXPECT_EQ(item.error(), E::INVALID_PARAMS);
    }
    for (const auto& peer : {left, right}) {
        EXPECT_EQ(peer->starts + peer->gets + peer->exists.load(), 0);
    }
    auto partial = runs;
    partial.erase(partial.begin());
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
        {{"K1", 0, 1}, {"K129", 1, 2}, {"K1", 2, 3}, {"K257", 3, 4}});
    ASSERT_EQ(result.size(), 4u);
    EXPECT_TRUE(result[0].value());
    EXPECT_TRUE(result[1].value());
    EXPECT_EQ(result[2].error(), E::RPC_FAIL);
    EXPECT_FALSE(result[3].value());
    EXPECT_EQ(left->exists, 1);
    EXPECT_EQ(right->exists, 1);
}

TEST_F(Routing, ConcurrentReadsOfSameKeysKeepTheirBatchIds) {
    left->on_exist = right->on_exist = [](const Keys& subset) {
        auto id = RpcBatchScope::Current();
        EXPECT_TRUE(id);
        return BatchReply<bool>(Batch<bool>(subset.size(), id == 0));
    };
    auto read = [&](uint64_t id) {
        RpcBatchScope scope(id);
        auto result = client.BatchExistKeyWithRouting(keys, kDfs, runs);
        EXPECT_EQ(result, Batch<bool>(keys.size(), id == 0));
    };
    auto first = std::async(std::launch::async, read, 0);
    read(1);
    first.get();
    EXPECT_FALSE(RpcBatchScope::Current());
    EXPECT_EQ(left->exists, 2);
    EXPECT_EQ(right->exists, 2);
}

TEST_F(Routing, BadSubBatchDoesNotPoisonOtherOwners) {
    right->bad_size = true;
    auto put = client.BatchPutStartWithRouting(keys, lengths, config, runs);
    EXPECT_TRUE(put.at(0));
    EXPECT_EQ(put.at(2).error(), E::RPC_FAIL);
    EXPECT_TRUE(put.at(4));
    right->mixed_owner = true;
    auto get = client.BatchGetReplicaListWithRouting(
        {"K3", "K130", "K131"}, "default", kDfs,
        {{"K1", 0, 1}, {"K129", 1, 3}});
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
    EXPECT_EQ(router->Snapshot()->ready.size(), 2u);
    router->Update({a, b});
    EXPECT_EQ(right->exists, 2);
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
    BatchRouteHints hints{{"K1", 0, 126}, {"K129", 126, 129}};
    const auto windows = Owners(*snapshot, input, hints);
    // L3 already served K1 and K2. The remaining batch starts at K3.
    std::vector<size_t> missing;
    for (size_t i = 2; i < 131; ++i) missing.push_back(i);
    const auto filtered = ProjectBatchRouteHints(
        {{"K1", 0, 128}, {"K129", 128, 131}}, 131, missing);
    ASSERT_TRUE(filtered);
    EXPECT_EQ(Owners(*snapshot, input, *filtered), windows);
    const auto each = Owners(*snapshot, input);
    hints.erase(hints.begin());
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
                table.push_back({heads.back(), i, i});
            }
            ++table.back().end_idx;
        }
        EXPECT_EQ(table.size(), start == 1 ? 32u : 33u);
        auto owners = Owners(*snapshot, batch, table);
        auto expected = Owners(*snapshot, heads);
        for (size_t i = 0; i < batch.size(); ++i) {
            ASSERT_EQ(owners[i], expected[(start + i - 1) / 128]);
        }
    }
}

TEST_F(Routing, BatchCutInsideWindowKeepsOriginalHead) {
    const auto input = Chain(3, 4099);
    Keys heads;
    for (size_t i = 1; i <= 4101; i += 128) {
        heads.push_back("K" + std::to_string(i));
    }
    auto at = [&](size_t i) -> std::optional<std::string_view> {
        return heads.at((i + 2) / 128);
    };
    const auto full = MakeBatchRouteHints(input, input.size(), at);
    ASSERT_TRUE(full);
    const auto snapshot = router->Snapshot();
    const auto owners = Owners(*snapshot, input, *full);
    const Keys tail(input.begin() + 4096, input.end());
    const auto cut = MakeBatchRouteHints(
        tail, tail.size(), [&](size_t i) { return at(i + 4096); });
    ASSERT_TRUE(cut);
    ASSERT_EQ(cut->size(), 1u);
    EXPECT_EQ(cut->front().key, "K4097");
    EXPECT_EQ(Owners(*snapshot, tail, *cut),
              Keys(owners.begin() + 4096, owners.end()));
    EXPECT_EQ(owners[4095], owners[4096]);
}

TEST_F(Routing, SparseRangesPickOnceAndScatterAcrossGaps) {
    const auto snapshot = router->Snapshot();
    const auto input = Chain(1, 12);
    const BatchRouteHints gaps{{"K129", 1, 3}, {"K1", 5, 8}, {"K129", 8, 10}};
    auto expected = Owners(*snapshot, input);
    for (const auto& range : gaps) {
        const auto owner = Owners(*snapshot, {range.key}).front();
        std::fill(expected.begin() + range.start_idx,
                  expected.begin() + range.end_idx, owner);
    }
    EXPECT_EQ(Owners(*snapshot, input, gaps), expected);
    auto plan = BuildRoutePlan(*snapshot, input, gaps);
    ASSERT_TRUE(plan);
    std::vector<unsigned> counts(input.size());
    for (const auto& group : *plan) {
        EXPECT_TRUE(std::is_sorted(group.slots.begin(), group.slots.end()));
        for (auto i : group.slots) ++counts.at(i);
    }
    EXPECT_EQ(counts, std::vector<unsigned>(input.size(), 1));

    // Late errors discard the staged groups before any RPC.
    for (const BatchRouteHints& bad : std::vector<BatchRouteHints>{
             {{"K1", 0, 5}, {"K129", 4, 6}}, {{"K1", 5, 8}, {"K129", 1, 3}}}) {
        auto flags = client.BatchExistKeyWithRouting(input, kDfs, bad);
        for (const auto& flag : flags) {
            ASSERT_FALSE(flag);
            EXPECT_EQ(flag.error(), E::INVALID_PARAMS);
        }
    }
    EXPECT_EQ(left->exists + right->exists, 0);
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
    EXPECT_FALSE(router->Snapshot()->all_weights_equal);
    Member raised = a;
    raised.weight = 2;
    router->Update({raised, b});
    EXPECT_FALSE(router->Snapshot()->all_weights_equal);
    EXPECT_EQ(client.BatchExistKey(pair).at(0).error(), E::RPC_FAIL);
    EXPECT_EQ(left->exists, 3);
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
    BatchRouteHints hints{
        {"K1", 0, 128}, {"K129", 128, 256}, {"K257", 256, 384}};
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
                                               config, {{"K12", 0, 2}});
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
    ASSERT_EQ(router->Snapshot()->ready.size(), 2u);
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
    EXPECT_EQ(read[2].error(), E::DFS_NETWORK_TIMEOUT);
    for (size_t i : {0, 1, 3, 4}) EXPECT_TRUE(read[i]);
    EXPECT_EQ(right->gets, 0);
}

TEST_F(Routing, FailureKeepsPlacementAndAllowsOnlyOriginalCompletions) {
    auto before = router->Snapshot();
    auto owner = StoreEpoch(b.epoch);
    const Keys pair{"K3", "K5"};
    auto put = client.BatchPutStartWithRouting(pair, {{9}, {9}}, config,
                                               {{"K3", 0, 2}});
    ASSERT_TRUE(put[0] && put[1]);
    ASSERT_EQ(right->starts, 1);
    auto gen = put[0]->front().get_dfs_descriptor().AllocationGeneration();
    auto other = put[1]->front().get_dfs_descriptor().AllocationGeneration();
    right->on_exist = [](const auto&) -> BatchReply<bool> {
        return tl::unexpected(RpcFailure::Disconnected);
    };
    EXPECT_EQ(client.BatchExistKey({"K3"})[0].error(), E::RPC_FAIL);
    ASSERT_EQ(router->Snapshot(), before);
    EXPECT_EQ(client.BatchPutStart({"K3"}, {{9}}, config)[0].error(),
              E::RPC_FAIL);
    auto get =
        client.BatchGetReplicaListWithRouting(keys, "default", kDfs, runs);
    EXPECT_EQ(get[2].error(), E::RPC_FAIL);
    for (size_t i : {0, 1, 3, 4}) EXPECT_TRUE(get[i]);
    EXPECT_EQ(right->gets, 0);
    EXPECT_EQ(right->starts, 1);
    EXPECT_EQ(left->received, (Keys{"K3", "K128", "K257", "K260"}));

    EXPECT_TRUE(
        client.BatchPutEndV2({{"K3", {}, gen}}, ReplicaType::DFS, owner)[0]);
    EXPECT_TRUE(
        client.BatchPutRevokeV2({{"K5", other}}, ReplicaType::DFS, owner)[0]);
    EXPECT_EQ(right->ends, 1);
    EXPECT_EQ(right->revokes, 1);
    EXPECT_EQ(left->ends + left->revokes, 0);
    EXPECT_FALSE(client.BatchInvalidateDfsBucketsV2({{7}}, owner)[0]);
    now_ms += 1000;
    EXPECT_FALSE(client.BatchInvalidateDfsBucketsV2({{7}}, owner)[0]);
    EXPECT_EQ(right->feedback, 0);
    EXPECT_EQ(right->exists, 1);
    EXPECT_TRUE(client.BatchGetReplicaList({"K3"}, "default")[0]);
    EXPECT_TRUE(client.BatchInvalidateDfsBucketsV2({{7}}, owner)[0]);
    EXPECT_EQ(right->gets, 1);
    EXPECT_EQ(right->feedback, 1);
    EXPECT_EQ(router->Snapshot(), before);
}

TEST_F(Routing, GetTimeoutPreservesBothHealthyWindowsUntilMemberRemoval) {
    const auto input = Chain(1, 384);
    const BatchRouteHints windows{
        {"K1", 0, 128}, {"K129", 128, 256}, {"K257", 256, 384}};
    auto get = [&] {
        return client.BatchGetReplicaListWithRouting(input, "default", kDfs,
                                                     windows);
    };
    right->fail_get = RpcFailure::Timeout;
    for (int attempt = 0; attempt < 2; ++attempt) {
        const auto result = get();
        ASSERT_EQ(result.size(), input.size());
        for (size_t i = 0; i < input.size(); ++i) {
            if (i >= 128 && i < 256) {
                ASSERT_FALSE(result[i]);
                EXPECT_EQ(result[i].error(), E::DFS_NETWORK_TIMEOUT);
            } else {
                ASSERT_TRUE(result[i]);
                EXPECT_EQ(result[i]
                              ->replicas.front()
                              .get_dfs_descriptor()
                              .MasterEpoch(),
                          StoreEpoch(a.epoch));
            }
        }
        EXPECT_EQ(left->received.size(), 256u);
        EXPECT_EQ(right->gets, 1);
    }
    EXPECT_EQ(left->gets, 2);
    router->Update({a});
    auto fresh = get();
    EXPECT_EQ(left->received, input);
    EXPECT_EQ(right->gets, 1);
    for (const auto& item : fresh) EXPECT_TRUE(item);
}

TEST_F(Routing, ChannelCreationFailureCannotRedirectKeys) {
    bool available = false;
    auto local = std::make_shared<ServerRouter>([&](const Member& member) {
        if (member.address == a.address) return left;
        return available ? right : std::shared_ptr<Peer>{};
    });
    local->Update({a, b});
    MoonIndexClient other{local, {3, 4}, 12288, 4096, 3000};
    auto reply = other.BatchExistKey({"K3", "K4"});
    EXPECT_EQ(reply[0].error(), E::DFS_SERVICE_UNAVAILABLE);
    EXPECT_TRUE(reply[1]);
    EXPECT_EQ(local->Snapshot()->ready.size(), 2u);
    available = true;
    local->Update({a, b});
    EXPECT_TRUE(other.BatchExistKey({"K3"})[0]);
    EXPECT_EQ(right->exists, 1);
}

TEST_F(Routing, CustomRetryIntervalDelaysOnlyNewRequests) {
    auto local = std::make_shared<ServerRouter>(
        [this](const Member&) { return left; },
        [this] {
            return Deadline{} + std::chrono::milliseconds(now_ms.load());
        },
        43ms);
    local->Update({a});
    MoonIndexClient other{local, {3, 4}, 12288, 4096, 3000};
    left->on_exist = [&](const Keys& group) -> BatchReply<bool> {
        if (left->exists == 1) return tl::unexpected(RpcFailure::Timeout);
        return Batch<bool>(group.size(), true);
    };
    auto call = [&] { return other.BatchExistKey({"K4"})[0]; };
    EXPECT_EQ(call().error(), E::DFS_NETWORK_TIMEOUT);
    now_ms = 42;
    EXPECT_EQ(call().error(), E::DFS_NETWORK_TIMEOUT);
    EXPECT_EQ(left->exists, 1);
    now_ms = 43;
    EXPECT_TRUE(call());
    EXPECT_TRUE(call());
    EXPECT_EQ(left->exists, 3);
}

TEST_F(Routing, OneNewRequestPerSecondAcrossClientsUntilRecovery) {
    MoonIndexClient second{router, {3, 4}, 12288, 4096, 3000};
    std::promise<void> blocked, release;
    auto gate = release.get_future().share();
    right->on_exist = [&](const Keys& group) -> BatchReply<bool> {
        if (right->exists == 1) return tl::unexpected(RpcFailure::Timeout);
        if (right->exists == 2) {
            blocked.set_value();
            gate.wait_for(4s);
            return tl::unexpected(RpcFailure::Disconnected);
        }
        // Business errors still show that transport has recovered.
        auto busy = tl::unexpected(E::NO_AVAILABLE_HANDLE);
        return Batch<bool>(group.size(), busy);
    };
    auto call = [&] { return client.BatchExistKey({"K3"})[0]; };
    EXPECT_EQ(call().error(), E::DFS_NETWORK_TIMEOUT);
    now_ms = 999;
    router->Update({a, b});
    EXPECT_EQ(call().error(), E::DFS_NETWORK_TIMEOUT);
    EXPECT_EQ(right->exists, 1);
    now_ms = 1000;
    auto trial = std::async(std::launch::async, call);
    ASSERT_EQ(blocked.get_future().wait_for(2s), std::future_status::ready);
    now_ms = 3000;
    for (int i = 0; i < 50; ++i) {
        auto result = second.BatchExistKey({"K3", "K4"});
        EXPECT_EQ(result[0].error(), E::DFS_NETWORK_TIMEOUT);
        EXPECT_TRUE(result[1]);
    }
    EXPECT_EQ(left->exists, 50);
    EXPECT_EQ(right->exists, 2);
    release.set_value();
    EXPECT_EQ(trial.get().error(), E::RPC_FAIL);
    now_ms = 3999;
    EXPECT_EQ(call().error(), E::RPC_FAIL);
    EXPECT_EQ(right->exists, 2);
    now_ms = 4000;
    EXPECT_EQ(call().error(), E::NO_AVAILABLE_HANDLE);
    EXPECT_EQ(call().error(), E::NO_AVAILABLE_HANDLE);
    EXPECT_EQ(right->exists, 4);
}

TEST_F(Routing, LateFailureCannotBlockRecoveredProcess) {
    auto snapshot = router->Snapshot();
    std::promise<void> blocked, release;
    auto gate = release.get_future().share();
    right->on_exist = [&](const auto&) -> BatchReply<bool> {
        if (right->exists == 1) {
            blocked.set_value();
            gate.wait_for(4s);
            return tl::unexpected(RpcFailure::Timeout);
        }
        if (right->exists == 2) {
            return tl::unexpected(RpcFailure::Disconnected);
        }
        return Batch<bool>{true};
    };
    auto call = [&] { return client.BatchExistKey({"K3"})[0]; };
    auto late = std::async(std::launch::async, call);
    ASSERT_EQ(blocked.get_future().wait_for(2s), std::future_status::ready);
    EXPECT_EQ(call().error(), E::RPC_FAIL);
    now_ms = 1000;
    EXPECT_TRUE(call());
    release.set_value();
    EXPECT_EQ(late.get().error(), E::DFS_NETWORK_TIMEOUT);
    EXPECT_TRUE(call());
    EXPECT_EQ(right->exists, 4);
    EXPECT_EQ(left->exists, 0);
    EXPECT_EQ(router->Snapshot(), snapshot);
}

TEST_F(Routing, OnlyMembershipChangesMoveKeysAndNewEpochStartsClean) {
    auto owner = StoreEpoch(b.epoch);
    right->on_exist = [](const auto&) -> BatchReply<bool> {
        return tl::unexpected(RpcFailure::Timeout);
    };
    const auto input = Chain(1, 384);
    const auto placement = Owners(*router->Snapshot(), input);
    EXPECT_EQ(client.BatchExistKey({"K3"})[0].error(), E::DFS_NETWORK_TIMEOUT);
    EXPECT_EQ(Owners(*router->Snapshot(), input), placement);
    auto draining = b;
    draining.state = Member::DRAINING;
    router->Update({a, draining});
    EXPECT_TRUE(client.BatchExistKey({"K3"})[0]);
    EXPECT_EQ(left->exists, 1);
    EXPECT_TRUE(router->FindOwner(owner));
    EXPECT_FALSE(router->FindOwner(owner, true));
    router->Update({a, b});
    EXPECT_EQ(client.BatchExistKey({"K3"})[0].error(), E::DFS_NETWORK_TIMEOUT);
    EXPECT_EQ(right->exists, 1);
    auto replacement = b;
    replacement.epoch.back() = 9;
    right->on_exist = {};
    router->Update({a, replacement});
    EXPECT_FALSE(router->FindOwner(owner));
    EXPECT_TRUE(client.BatchExistKey({"K3"})[0]);
    EXPECT_EQ(right->exists, 2);
    EXPECT_EQ(connections, 3);
    router->Update({a});
    EXPECT_FALSE(router->FindOwner(StoreEpoch(replacement.epoch)));
    EXPECT_TRUE(client.BatchExistKey({"K3"})[0]);
    EXPECT_EQ(left->exists, 2);
}

TEST_F(Routing, BlockedGroupsBypassFullWorkerQueue) {
    auto down = [](const Keys&) -> BatchReply<bool> {
        return tl::unexpected(RpcFailure::Disconnected);
    };
    left->on_exist = right->on_exist = down;
    auto initial = client.BatchExistKey({"K3", "K4"});
    EXPECT_EQ(initial[0].error(), E::RPC_FAIL);
    EXPECT_EQ(initial[1].error(), E::RPC_FAIL);
    std::counting_semaphore<20> entered{0};
    std::promise<void> release;
    auto gate = release.get_future().share();
    auto full = std::async(std::launch::async, [&] {
        router->RunGroups(20, Clock::now() + 5s, [&](size_t, Reply<void>) {
            entered.release();
            gate.wait_for(4s);
        });
    });
    for (int i = 0; i < 20; ++i) ASSERT_TRUE(entered.try_acquire_for(2s));
    auto metrics = std::make_shared<ClientMetric>();
    MoonIndexClient measured(router, {1, 3}, 12288, 4096, 3000, "default",
                             metrics);
    auto call = [&] { return measured.BatchExistKey({"K3", "K4", "K4"}); };
    auto result = std::async(std::launch::async, call);
    EXPECT_EQ(result.wait_for(1s), std::future_status::ready);
    release.set_value();
    full.get();
    auto reply = result.get();
    const std::string method = "MoonIndex.BatchExistKey";
    EXPECT_EQ(metrics->dfs_metric.moonindex_throttled.value(
                  {method, "network_disconnected"}),
              2);
    EXPECT_EQ(metrics->master_client_metric.rpc_count.value({method}), 0);
    EXPECT_EQ(reply[0].error(), E::RPC_FAIL);
    EXPECT_EQ(reply[1].error(), E::RPC_FAIL);
    EXPECT_EQ(left->exists, 1);
    EXPECT_EQ(right->exists, 1);
}

class AsyncPeer final : public Peer, public AsyncChannel {
   public:
    explicit AsyncPeer(const char* epoch = kFirst) : Peer(epoch) {}
    AsyncChannel* Async() noexcept override { return this; }

    std::function<void(AsyncDone<void>)> on_end;
    std::function<void(AsyncDone<Verify>)> on_missing;
    Reports buckets;
    int pings = 0;
    void SubmitEnd(AsyncRequest<ObjectMetaV2> req,
                   AsyncDone<void> done) override {
        EXPECT_EQ(req.epoch, StoreEpoch(a.epoch));
        ++ends;
        if (on_end) return on_end(std::move(done));
        done(Batch<void>(req.items->size()));
    }
    void SubmitRevoke(AsyncRequest<RevokeObjectMetaV2> req,
                      AsyncDone<void> done) override {
        ++revokes;
        done(Batch<void>(req.items->size()));
    }
    void SubmitMissing(AsyncRequest<Reports::value_type> req,
                       AsyncDone<Verify> done) override {
        EXPECT_EQ(req.epoch, StoreEpoch(*ParseServerEpoch(file)));
        ++feedback;
        buckets = *req.items;
        if (on_missing) return on_missing(std::move(done));
        done(Batch<Verify>(req.items->size(), Verify::STILL_EXISTS_ON_DFS));
    }
    void SubmitPing(Deadline, ChannelContext, UUID epoch,
                    std::function<void(bool)> done) override {
        ++pings;
        done(epoch == StoreEpoch(a.epoch));
    }
};

class AsyncRouting : public Routing {
   protected:
    std::shared_ptr<AsyncPeer> peer = std::make_shared<AsyncPeer>();
    UUID owner = StoreEpoch(a.epoch);
    ChannelContext context{{1, 2}, {12288, 4096}};

    void SetUp() override {
        left = peer;
        router->Update({a});
    }

    template <class T>
    AsyncRequest<T> Request(T item) {
        auto vec = std::make_shared<std::vector<T>>();
        vec->push_back(std::move(item));
        return {Clock::now() + 2s, context, owner, vec};
    }
};

TEST_F(AsyncRouting, AdmitsTerminalsWithoutUsingDataProbe) {
    peer->fail_get = RpcFailure::Timeout;
    ASSERT_FALSE(client.BatchGetReplicaList({"K1"}, "default").front());
    now_ms += router->RetryInterval().count();
    int replies = 0;
    auto complete = [&](auto result) {
        ++replies;
        ASSERT_TRUE(result);
        EXPECT_TRUE(result->front());
    };
    router->SubmitEnd(Request(ObjectMetaV2{"e", {}, 1}), complete);
    router->SubmitRevoke(Request(RevokeObjectMetaV2{"r", 1}), complete);
    router->SubmitPing(Clock::now() + 2s, context, owner, [&](bool ok) {
        EXPECT_TRUE(ok);
        ++replies;
    });
    router->SubmitMissing(Request(Reports::value_type{7}), [&](auto r) {
        ASSERT_FALSE(r);
        EXPECT_EQ(r.error(), RpcFailure::Timeout);
        ++replies;
    });
    EXPECT_EQ(replies, 4);
    EXPECT_EQ(peer->feedback, 0);
    peer->fail_get.reset();
    EXPECT_TRUE(client.BatchGetReplicaList({"K1"}, "default").front());
    router->SubmitMissing(Request(Reports::value_type{7}), complete);
    EXPECT_EQ(replies, 5);
    EXPECT_EQ(peer->feedback, 1);
    EXPECT_EQ(peer->gets, 2);
    EXPECT_EQ(peer->pings, 1);
}

TEST_F(AsyncRouting, EnforcesOwnershipAndReportsUnsentTerminals) {
    auto member = a;
    member.state = Member::DRAINING;
    router->Update({member, b});
    auto target = router->FindOwner(owner);
    ASSERT_TRUE(ServerRouter::SupportsAsync(target));
    EXPECT_EQ(ServerRouter::Identity(target).state, Member::DRAINING);
    EXPECT_FALSE(ServerRouter::SupportsAsync(router->SelectTarget()));
    int replies = 0;
    router->SubmitEnd(Request(ObjectMetaV2{"e", {}, 1}), [&](auto result) {
        EXPECT_TRUE(result);
        ++replies;
    });
    router->SubmitMissing(Request(Reports::value_type{9}), [&](auto result) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), RpcFailure::NoServer);
        ++replies;
    });
    router->SubmitPing(Clock::now() + 2s, context, owner, [&](bool ok) {
        EXPECT_FALSE(ok);
        ++replies;
    });
    EXPECT_EQ(peer->pings + peer->feedback, 0);
    EXPECT_EQ(peer->ends, 1);
    Keys unsent;
    router->SetUnsentTerminalObserver(
        [&](const auto& key, RpcFailure) { unsent.push_back(key); });
    auto req = Request(RevokeObjectMetaV2{"r", 1});
    req.deadline = Deadline{};
    router->SubmitRevoke(req, [&](auto result) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), RpcFailure::Deadline);
        ++replies;
    });
    member.epoch.back() ^= 8;
    member.state = Member::READY;
    router->Update({member, b});
    auto absent = [&](auto result) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), RpcFailure::NoServer);
        ++replies;
    };
    router->SubmitEnd(Request(ObjectMetaV2{"e", {}, 1}), absent);
    req.deadline = Clock::now() + 2s;
    req.epoch = StoreEpoch(b.epoch);
    router->SubmitRevoke(req, absent);
    EXPECT_EQ(replies, 6);
    EXPECT_EQ(unsent, (Keys{"r", "e", "r"}));
    EXPECT_EQ(peer->ends, 1);
    EXPECT_EQ(peer->revokes + right->revokes, 0);
}

TEST_F(AsyncRouting, ObserverFailurePreservesUnsentOutcome) {
    Keys seen;
    router->SetUnsentTerminalObserver([&](const std::string& key, RpcFailure) {
        seen.push_back(key);
        if (key == "x") throw std::runtime_error("observer");
    });
    auto req = Request(ObjectMetaV2{"x", {}, 1});
    using Items = std::vector<ObjectMetaV2>;
    req.items = std::make_shared<Items>(Items{{"x", {}, 1}, {"y", {}, 2}});
    req.deadline = Clock::now();
    int replies = 0;
    router->SubmitEnd(std::move(req), [&](auto result) {
        ++replies;
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), RpcFailure::Deadline);
    });
    EXPECT_EQ(replies, 1);
    EXPECT_EQ(seen, (Keys{"x", "y"}));
    EXPECT_EQ(peer->ends, 0);
}

TEST_F(AsyncRouting, InlineThrowAndBadLengthEachCompleteOnlyOnce) {
    int replies = 0;
    auto invalid = [&](auto result) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), RpcFailure::InvalidResponse);
        ++replies;
    };
    peer->on_end = [](auto done) {
        done(Batch<void>{});
        done(Batch<void>(1));
        throw std::runtime_error("throw after completion");
    };
    router->SubmitEnd(Request(ObjectMetaV2{"e", {}, 1}), invalid);
    peer->on_end = [](auto) { throw std::runtime_error("failed submit"); };
    router->SubmitEnd(Request(ObjectMetaV2{"f", {}, 1}), invalid);
    EXPECT_EQ(replies, 2);
    EXPECT_EQ(peer->ends, 2);
    EXPECT_TRUE(router->Shutdown(0ms));
}

TEST_F(AsyncRouting, RetiredCallPinsOwnerAndDrainsThroughCallback) {
    AsyncDone<void> resume;
    peer->on_end = [&](auto done) { resume = std::move(done); };
    int replies = 0;
    router->SubmitEnd(Request(ObjectMetaV2{"e", {}, 1}), [&](auto result) {
        EXPECT_TRUE(result);
        EXPECT_FALSE(router->Shutdown(0ms));
        ++replies;
    });
    ASSERT_TRUE(resume);
    std::weak_ptr<Channel> retained = peer;
    router->Update({});
    left.reset();
    peer.reset();
    EXPECT_FALSE(retained.expired());
    EXPECT_FALSE(router->Shutdown(0ms));
    resume(Batch<void>(1));
    EXPECT_TRUE(retained.expired());
    EXPECT_TRUE(router->Shutdown(0ms));
    resume(Batch<void>(1));
    EXPECT_EQ(replies, 1);
}

class Feedback : public Routing {
   protected:
    std::shared_ptr<MoonIndexClient> api = std::make_shared<MoonIndexClient>(
        router, UUID{5, 6}, 12288, 4096, 3000);

    void Report(ThreadPool& workers, bool both = false) {
        std::vector<DfsReadRequest> requests(both ? 2 : 1);
        for (size_t i = 0; i < requests.size(); ++i) {
            requests[i].descriptor.file_path = i ? kOther : kFirst;
            requests[i].descriptor.shard_idx = 7;
        }
        MoonIndexClient::Results<void> missing(
            requests.size(), tl::unexpected(E::FILE_NOT_FOUND));
        api->ReportMissing(requests, missing, workers);
    }

    // The test pool has one worker. This marker runs after the complete
    // previous task, including its admission reset.
    void Flush(ThreadPool& workers) {
        auto done = std::make_shared<std::promise<void>>();
        auto future = done->get_future();
        workers.enqueue([done] { done->set_value(); });
        ASSERT_EQ(future.wait_for(3s), std::future_status::ready);
    }
};

class AsyncFeedback : public Feedback {
   protected:
    std::shared_ptr<AsyncPeer> first = std::make_shared<AsyncPeer>();
    std::shared_ptr<AsyncPeer> last = std::make_shared<AsyncPeer>(kOther);
    ThreadPool stopped{1};

    void SetUp() override {
        left = first;
        right = last;
        Routing::SetUp();
        // No DFS worker is available, even for the first submission.
        stopped.stop();
    }

    static auto Ack() { return Batch<Verify>(1, Verify::STILL_EXISTS_ON_DFS); }

    void SwitchClient(uint64_t id) {
        const UUID identity{9, id};
        api = std::make_shared<MoonIndexClient>(router, identity, 12288, 4096,
                                                3000);
    }
};

TEST_F(AsyncFeedback, DeduplicatesPerEpochAndHoldsOneBatchUntilLastAck) {
    AsyncDone<Verify> release, finish;
    std::weak_ptr<void> read_buffer;
    first->on_missing = [&](auto done) { release = std::move(done); };
    last->on_missing = [&](auto done) { finish = std::move(done); };
    {
        std::vector<DfsReadRequest> input(6);
        for (auto& item : input) {
            item.descriptor.file_path = kFirst;
            item.descriptor.shard_idx = 7;
        }
        input[0].descriptor.file_path = kOther;
        input[0].buffer_owner = std::make_shared<int>(0);
        read_buffer = input[0].buffer_owner;
        for (int i = 3; i < 6; ++i) input[i].descriptor.shard_idx = i;
        Batch<void> results(input.size(), tl::unexpected(E::FILE_NOT_FOUND));
        results[3] = tl::unexpected(E::DFS_NETWORK_TIMEOUT);
        results[4] = tl::unexpected(E::FILE_READ_FAIL);
        results[5] = {};
        api->ReportMissing(input, results, stopped);
    }
    EXPECT_TRUE(read_buffer.expired());
    ASSERT_TRUE(release);
    ASSERT_EQ(first->buckets.size(), 1u);
    EXPECT_EQ(first->buckets.front().bucket_id, 7);
    EXPECT_EQ(last->feedback, 0);
    Report(stopped, true);
    EXPECT_EQ(first->feedback, 1);
    release(tl::unexpected(RpcFailure::Timeout));
    ASSERT_TRUE(finish);
    ASSERT_EQ(last->buckets.size(), 1u);
    EXPECT_EQ(last->buckets.front().bucket_id, 7);
    Report(stopped);
    EXPECT_EQ(first->feedback, 1);
    finish(Ack());
    EXPECT_TRUE(api->BatchExistKey({"K4"})[0]);
    first->on_missing = [](auto) { throw std::runtime_error("submit"); };
    Report(stopped);
    first->on_missing = {};
    Report(stopped);
    EXPECT_EQ(first->feedback, 3);
    EXPECT_EQ(last->feedback, 1);
}

TEST_F(AsyncFeedback, CloseSkipsNextOwnerAndDoesNotStopSharedRouter) {
    AsyncDone<Verify> release;
    first->on_missing = [&](auto done) { release = std::move(done); };
    Report(stopped, true);
    ASSERT_TRUE(release);
    api->StopMissingReports();
    release(Ack());
    Report(stopped, true);
    EXPECT_EQ(first->feedback, 1);
    EXPECT_EQ(last->feedback, 0);
    first->on_missing = {};
    SwitchClient(8);
    Report(stopped, true);
    EXPECT_EQ(first->feedback, 2);
    EXPECT_EQ(last->feedback, 1);
}

TEST_F(AsyncFeedback, RechecksEachOwnerAfterPriorReply) {
    auto skipped = [&](auto change) {
        AsyncDone<Verify> release;
        first->on_missing = [&](auto done) { release = std::move(done); };
        Report(stopped, true);
        ASSERT_TRUE(release);
        change();
        release(Ack());
        EXPECT_EQ(last->feedback, 0);
        router->Update({a, b});
    };
    skipped([&] {
        auto draining = b;
        draining.state = Member::DRAINING;
        router->Update({a, draining});
    });
    skipped([&] {
        auto replacement = b;
        replacement.epoch.back() = 9;
        router->Update({a, replacement});
    });
    skipped([&] {
        last->on_exist = [](const Keys&) -> BatchReply<bool> {
            return tl::unexpected(RpcFailure::Timeout);
        };
        EXPECT_EQ(api->BatchExistKey({"K3"})[0].error(),
                  E::DFS_NETWORK_TIMEOUT);
        now_ms += router->RetryInterval().count();
    });
    last->on_exist = {};
    EXPECT_TRUE(api->BatchExistKey({"K3"})[0]);
    EXPECT_EQ(last->exists, 2);
    first->on_missing = {};
    Report(stopped, true);
    EXPECT_EQ(first->feedback, 4);
    EXPECT_EQ(last->feedback, 1);
}

TEST_F(AsyncFeedback, BudgetCountsDistinctReportsNotReadKeys) {
    // The limit is for a best-effort report, never for Get or its results.
    constexpr size_t limit = 4096;
    std::vector<DfsReadRequest> input(limit + 2);
    for (size_t i = 0; i < input.size(); ++i) {
        input[i].descriptor.file_path = kFirst;
        input[i].descriptor.shard_idx = i ? i : 1;
    }
    Batch<void> missing(input.size(), tl::unexpected(E::FILE_NOT_FOUND));
    api->ReportMissing(input, missing, stopped);
    ASSERT_EQ(first->buckets.size(), limit);
    for (size_t i = 0; i < limit; ++i) {
        ASSERT_EQ(first->buckets[i].bucket_id, i + 1);
    }
    EXPECT_EQ(missing.size(), limit + 2);
    EXPECT_EQ(missing.back().error(), E::FILE_NOT_FOUND);
    api->ReportMissing({input.back()}, {missing.back()}, stopped);
    EXPECT_EQ(first->feedback, 2);
    ASSERT_EQ(first->buckets.size(), 1u);
    EXPECT_EQ(first->buckets.front().bucket_id, limit + 1);
}

TEST_F(AsyncFeedback, SaturatedAddressReleasesAdmissionForNextReport) {
    std::vector<AsyncDone<Verify>> held;
    first->on_missing = [&](auto done) { held.push_back(std::move(done)); };
    std::vector<std::shared_ptr<MoonIndexClient>> clients;
    for (unsigned i = 1; i <= 5; ++i) {
        SwitchClient(i);
        clients.push_back(api);
        // The fifth batch should skip the saturated first address only.
        Report(stopped, i == 5);
    }
    EXPECT_EQ(held.size(), 4u);
    EXPECT_EQ(last->feedback, 1);
    first->on_missing = {};
    for (auto& finish : held) finish(Ack());
    Report(stopped);
    EXPECT_EQ(first->feedback, 5);
}

TEST_F(Feedback, SingleTaskWhileQueuedAndInFlightThenAcceptsNext) {
    std::promise<void> entered, resume;
    auto gate = resume.get_future().share();
    left->on_report = [&] {
        entered.set_value();
        gate.wait_for(5s);
    };
    ThreadPool workers(1);
    Report(workers);
    ASSERT_EQ(entered.get_future().wait_for(2s), std::future_status::ready);
    std::vector<std::future<void>> callers;
    for (int i = 0; i < 8; ++i) {
        callers.push_back(
            std::async(std::launch::async, [&] { Report(workers, true); }));
    }
    for (auto& pending : callers) {
        EXPECT_EQ(pending.wait_for(1s), std::future_status::ready);
    }
    resume.set_value();
    for (auto& pending : callers) pending.get();
    Flush(workers);
    EXPECT_EQ(left->feedback, 1);
    EXPECT_EQ(right->feedback, 0);
    left->on_report = {};
    Report(workers, true);
    workers.stop();
    EXPECT_EQ(left->feedback, 2);
    EXPECT_EQ(right->feedback, 1);
}

TEST_F(Feedback, ReopensAfterQueueExceptionRpcFailureAndTimeout) {
    ThreadPool stopped(1);
    stopped.stop();
    Report(stopped);
    ThreadPool workers(1);
    left->on_report = [] { throw std::runtime_error("local failure"); };
    Report(workers, true);
    Flush(workers);
    EXPECT_EQ(left->feedback, 1);
    EXPECT_EQ(right->feedback, 1);
    left->on_report = {};
    left->fail_report = RpcFailure::Timeout;
    Report(workers);
    Flush(workers);
    EXPECT_EQ(left->feedback, 2);
    EXPECT_TRUE(api->BatchExistKey({"K4"})[0]);
    left->fail_report.reset();
    Report(workers);
    workers.stop();
    EXPECT_EQ(left->feedback, 3);
}

TEST_F(Feedback, CloseSkipsQueuedReportsWithoutStoppingOtherClients) {
    std::promise<void> release;
    auto gate = release.get_future().share();
    ThreadPool workers(1);
    workers.enqueue([gate] { gate.wait_for(4s); });
    Report(workers);
    Report(workers, true);
    api->StopMissingReports();
    release.set_value();
    Flush(workers);
    Report(workers, true);
    workers.stop();
    EXPECT_EQ(left->feedback + right->feedback, 0);
    EXPECT_TRUE(client.BatchExistKey({"K4"})[0]);
    const auto owner = StoreEpoch(a.epoch);
    EXPECT_TRUE(client.BatchInvalidateDfsBucketsV2({{7}}, owner)[0]);
    EXPECT_EQ(left->feedback, 1);
    EXPECT_TRUE(
        api->BatchPutEndV2({{"K4", {}, 1}}, ReplicaType::DFS, owner)[0]);
    auto revoked = api->BatchPutRevokeV2({{"K1", 1}}, ReplicaType::DFS, owner);
    EXPECT_TRUE(revoked[0]);
    EXPECT_EQ(left->ends, 1);
    EXPECT_EQ(left->revokes, 1);
}

TEST_F(Feedback, CloseDuringFirstOwnerSkipsRemainingOwners) {
    std::promise<void> entered, release;
    auto gate = release.get_future().share();
    left->on_report = right->on_report = [&] {
        entered.set_value();
        gate.wait_for(4s);
    };
    ThreadPool workers(1);
    Report(workers, true);
    ASSERT_EQ(entered.get_future().wait_for(2s), std::future_status::ready);
    api->StopMissingReports();
    release.set_value();
    Flush(workers);
    Report(workers, true);
    workers.stop();
    EXPECT_EQ(left->feedback + right->feedback, 1);
}

TEST_F(Feedback, RechecksOwnerAndNetworkAfterQueueWait) {
    ThreadPool workers(1);
    auto stale = [&](const std::function<void()>& change) {
        std::promise<void> release;
        auto gate = release.get_future().share();
        workers.enqueue([gate] { gate.wait_for(4s); });
        Report(workers, true);
        change();
        release.set_value();
        Flush(workers);
        EXPECT_EQ(left->feedback, 0);
        router->Update({a, b});
    };
    stale([&] { router->Update({b}); });
    stale([&] {
        auto draining = a;
        draining.state = Member::DRAINING;
        router->Update({draining, b});
    });
    stale([&] {
        auto replacement = a;
        replacement.epoch.back() = 9;
        router->Update({replacement, b});
    });
    stale([&] {
        left->on_exist = [](const Keys&) -> BatchReply<bool> {
            return tl::unexpected(RpcFailure::Timeout);
        };
        EXPECT_EQ(client.BatchExistKey({"K4"})[0].error(),
                  E::DFS_NETWORK_TIMEOUT);
    });
    workers.stop();
    EXPECT_EQ(right->feedback, 4);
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
