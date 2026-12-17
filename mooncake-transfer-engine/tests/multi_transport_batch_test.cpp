// Copyright 2026 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <gtest/gtest.h>
#include <optional>
#include <cstdlib>

#include "common.h"
#include "config.h"
#include "multi_transport.h"
#include "transfer_metadata.h"

namespace mooncake {
class MultiTransportBatchTestPeer {
   public:
    static void install(MultiTransport &multi, const std::string &name,
                        std::shared_ptr<Transport> transport) {
        multi.transport_map_[name] = std::move(transport);
    }
};
namespace {
class RecordingTransport : public Transport {
   public:
    std::vector<uint64_t> addresses;
    Status submitTransfer(BatchID,
                          const std::vector<TransferRequest> &) override {
        return Status::OK();
    }
    Status submitTransferTask(
        const std::vector<TransferTask *> &tasks) override {
        for (auto *task : tasks) {
            addresses.push_back(task->request->target_offset);
            task->is_finished = true;
        }
        return Status::OK();
    }
    Status getTransferStatus(BatchID, size_t, TransferStatus &) override {
        return Status::OK();
    }

   private:
    int registerLocalMemory(void *, size_t, const std::string &, bool,
                            bool) override {
        return 0;
    }
    int unregisterLocalMemory(void *, bool) override { return 0; }
    int registerLocalMemoryBatch(const std::vector<BufferEntry> &,
                                 const std::string &) override {
        return 0;
    }
    int unregisterLocalMemoryBatch(const std::vector<void *> &) override {
        return 0;
    }
    const char *getName() const override { return "recording"; }
};
struct ScopedMetacache {
    bool old;
    explicit ScopedMetacache(bool enabled) : old(globalConfig().metacache) {
        globalConfig().metacache = enabled;
    }
    ~ScopedMetacache() { globalConfig().metacache = old; }
};
class BatchRouting : public ::testing::Test {
   protected:
    explicit BatchRouting(const TransferEngineOptions &options = {})
        : multi(md, local, options) {}

    std::string local = "local:1";
    std::shared_ptr<TransferMetadata> md =
        std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    MultiTransport multi;
    std::shared_ptr<RecordingTransport> rdma =
        std::make_shared<RecordingTransport>();
    std::shared_ptr<RecordingTransport> tcp =
        std::make_shared<RecordingTransport>();
    void SetUp() override {
        MultiTransportBatchTestPeer::install(multi, "rdma", rdma);
        MultiTransportBatchTestPeer::install(multi, "tcp", tcp);
    }
    std::shared_ptr<TransferMetadata::SegmentDesc> add(uint64_t id,
                                                       std::string proto) {
        auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
        desc->name = "remote:" + std::to_string(id);
        desc->protocol = proto;
        auto held = desc;
        md->addLocalSegment(id, desc->name, std::move(held));
        return desc;
    }
    Status submit(
        std::initializer_list<std::pair<uint64_t, uint64_t>> targets) {
        std::vector<Transport::TransferRequest> entries;
        for (auto [id, addr] : targets) {
            Transport::TransferRequest entry{};
            entry.target_id = id;
            entry.target_offset = addr;
            entry.length = 16;
            entries.push_back(entry);
        }
        auto batch = multi.allocateBatchID(entries.size());
        auto status = multi.submitTransfer(batch, entries);
        EXPECT_TRUE(multi.freeBatchID(batch).ok());
        return status;
    }
};
TEST_F(BatchRouting, RepeatedAndAlternatingTargetsReachCorrectTransport) {
    add(1, "rdma");
    add(2, "tcp");
    ASSERT_TRUE(
        submit({{1, 100}, {1, 200}, {2, 300}, {1, 400}, {2, 500}}).ok());
    EXPECT_EQ(rdma->addresses, (std::vector<uint64_t>{100, 200, 400}));
    EXPECT_EQ(tcp->addresses, (std::vector<uint64_t>{300, 500}));
}
TEST_F(BatchRouting, NextBatchObservesMetadataReplacement) {
    add(1, "rdma");
    ASSERT_TRUE(submit({{1, 100}, {1, 200}}).ok());
    add(1, "tcp");
    ASSERT_TRUE(submit({{1, 300}, {1, 400}}).ok());
    EXPECT_EQ(rdma->addresses.size(), 2u);
    EXPECT_EQ(tcp->addresses.size(), 2u);
}
TEST_F(BatchRouting, UnsupportedTargetDoesNotPartiallySubmit) {
    add(1, "rdma");
    add(2, "not-installed");
    ASSERT_FALSE(submit({{1, 100}, {2, 200}}).ok());
    EXPECT_TRUE(rdma->addresses.empty());
}
TEST_F(BatchRouting, TwoSidedFallbackIsRetained) {
    auto other = std::make_shared<RecordingTransport>();
    MultiTransport second(md, local);
    MultiTransportBatchTestPeer::install(second, "rdma_twosided", other);
    add(1, "rdma");
    auto batch = second.allocateBatchID(2);
    Transport::TransferRequest request{};
    request.target_id = 1;
    request.length = 16;
    ASSERT_TRUE(second.submitTransfer(batch, {request, request}).ok());
    EXPECT_EQ(other->addresses.size(), 2u);
    EXPECT_TRUE(second.freeBatchID(batch).ok());
}
TEST_F(BatchRouting, DisabledMetacacheStillRoutesLocalSegment) {
    ScopedMetacache disable(false);
    // LOCAL_SEGMENT_ID is excluded from getSegmentDescByID's metacache-off
    // refresh (segment_id != LOCAL_SEGMENT_ID). This only checks that
    // MC_DISABLE_METACACHE=1 still routes a local segment; it does not
    // verify per-request remote refresh.
    add(LOCAL_SEGMENT_ID, "rdma");
    ASSERT_TRUE(
        submit({{LOCAL_SEGMENT_ID, 100}, {LOCAL_SEGMENT_ID, 200}}).ok());
    EXPECT_EQ(rdma->addresses, (std::vector<uint64_t>{100, 200}));
}
#ifdef ENABLE_MULTI_PROTOCOL
TEST(HipConfigTest, ParsesDisableHip) {
    constexpr auto name = "MC_DISABLE_HIP";
    std::optional<std::string> previous;
    if (const char *value = std::getenv(name)) previous = value;
    const std::pair<const char *, bool> cases[] = {
        {nullptr, false}, {"1", true},    {"0", false},
        {"false", false}, {"true", true}, {"invalid", false}};
    for (const auto &[value, expected] : cases) {
        EXPECT_EQ(value ? setenv(name, value, 1) : unsetenv(name), 0);
        EXPECT_EQ(TransferEngineOptions::FromEnvironment().disable_hip,
                  expected)
            << (value ? value : "unset");
    }
    if (previous)
        setenv(name, previous->c_str(), 1);
    else
        unsetenv(name);
}

class HipRouting : public BatchRouting {
   protected:
    using BatchRouting::BatchRouting;
    std::shared_ptr<RecordingTransport> hip =
        std::make_shared<RecordingTransport>();

    void SetUp() override {
        BatchRouting::SetUp();
        MultiTransportBatchTestPeer::install(multi, "hip", hip);
        auto desc = add(1, "hip,rdma");
        desc->name = "local:2";
        TransferMetadata::BufferDesc buffer{};
        buffer.addr = 100;
        buffer.length = 200;
        buffer.protocol = "hip";
        desc->buffers.push_back(buffer);
        buffer.length = 100;
        buffer.protocol = "rdma";
        desc->buffers.push_back(buffer);
    }

    Status submitExplicit(uint64_t id) {
        Transport::TransferRequest request{};
        request.target_id = id;
        request.target_offset = 100;
        request.length = 16;
        auto batch = multi.allocateBatchID(1);
        std::string preferred = "hip";
        auto status = multi.mp_submitTransfer(batch, {request}, preferred);
        EXPECT_TRUE(multi.freeBatchID(batch).ok());
        return status;
    }
};

class HipDisable : public HipRouting {
   protected:
    HipDisable() : HipRouting(TransferEngineOptions{.disable_hip = true}) {}
};

TEST_F(HipDisable, DisabledProtocolCannotBeTheLastResort) {
    ASSERT_TRUE(submit({{1, 100}}).ok());
    EXPECT_EQ(rdma->addresses, (std::vector<uint64_t>{100}));
    EXPECT_TRUE(submit({{1, 200}}).IsNotSupportedTransport());
    EXPECT_TRUE(submit({{1, 500}}).IsInvalidArgument());
    EXPECT_TRUE(hip->addresses.empty());
}

TEST_F(HipRouting, FalsePreservesDevicePreference) {
    ASSERT_TRUE(submit({{1, 100}}).ok());
    EXPECT_EQ(hip->addresses, (std::vector<uint64_t>{100}));
    EXPECT_TRUE(rdma->addresses.empty());
}

TEST_F(HipRouting, RemotePeerFallsBackToRdma) {
    auto desc = md->getSegmentDescByID(1);
    ASSERT_NE(desc, nullptr);
    desc->name = "remote:2";
    ASSERT_TRUE(submit({{1, 100}}).ok());
    ASSERT_TRUE(submitExplicit(1).ok());
    EXPECT_EQ(rdma->addresses, (std::vector<uint64_t>{100, 100}));
    EXPECT_TRUE(hip->addresses.empty());
}

TEST_F(HipDisable, SingleProtocolSegmentIsUnaffected) {
    add(2, "hip")->name = "local:3";
    ASSERT_TRUE(submit({{2, 100}}).ok());
    ASSERT_TRUE(submitExplicit(2).ok());
    EXPECT_EQ(hip->addresses, (std::vector<uint64_t>{100, 100}));
}

TEST_F(HipDisable, ExplicitPreferenceCannotBypassDisable) {
    EXPECT_TRUE(submitExplicit(1).IsNotSupportedTransport());
    EXPECT_TRUE(hip->addresses.empty());
}

TEST_F(BatchRouting, MixedProtocolSameTargetStillRoutesByAddress) {
    auto desc = add(1, "rdma,tcp");
    TransferMetadata::BufferDesc a;
    a.addr = 100;
    a.length = 100;
    a.protocol = "rdma";
    TransferMetadata::BufferDesc b;
    b.addr = 300;
    b.length = 100;
    b.protocol = "tcp";
    desc->buffers = {a, b};
    ASSERT_TRUE(submit({{1, 100}, {1, 300}, {1, 116}, {1, 316}}).ok());
    EXPECT_EQ(rdma->addresses, (std::vector<uint64_t>{100, 116}));
    EXPECT_EQ(tcp->addresses, (std::vector<uint64_t>{300, 316}));
}
#endif

#ifdef ENABLE_MULTI_PROTOCOL
TEST_F(BatchRouting, ExplicitHipPriorityOverridesEnvironmentPerInstance) {
    const char *previous = std::getenv("MC_DISABLE_HIP");
    const std::optional<std::string> saved =
        previous ? std::make_optional<std::string>(previous) : std::nullopt;
    setenv("MC_DISABLE_HIP", "1", 1);
    auto desc = add(8, "hip,rdma");
    desc->name = local;
    for (const auto &protocol : {"hip", "rdma"}) {
        TransferMetadata::BufferDesc buffer;
        buffer.addr = 1000;
        buffer.length = 64;
        buffer.protocol = protocol;
        desc->buffers.push_back(buffer);
    }
    for (bool disable : {false, true}) {
        TransferEngineOptions options;
        options.disable_hip = disable;
        MultiTransport candidate(md, local, options);
        auto hip = std::make_shared<RecordingTransport>();
        auto rdma = std::make_shared<RecordingTransport>();
        MultiTransportBatchTestPeer::install(candidate, "hip", hip);
        MultiTransportBatchTestPeer::install(candidate, "rdma", rdma);
        auto batch = candidate.allocateBatchID(1);
        Transport::TransferRequest request{};
        request.target_id = 8;
        request.target_offset = 1000;
        request.length = 16;
        EXPECT_TRUE(candidate.submitTransfer(batch, {request}).ok());
        EXPECT_EQ(hip->addresses.size(), disable ? 0u : 1u);
        EXPECT_EQ(rdma->addresses.size(), disable ? 1u : 0u);
        EXPECT_TRUE(candidate.freeBatchID(batch).ok());
    }
    EXPECT_TRUE(TransferEngineOptions::FromEnvironment().disable_hip);
    if (saved)
        setenv("MC_DISABLE_HIP", saved->c_str(), 1);
    else
        unsetenv("MC_DISABLE_HIP");
}
#endif

}  // namespace
}  // namespace mooncake
