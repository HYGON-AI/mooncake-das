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

// Hardware-free coverage for endpoint keepalives (MC_ENDPOINT_IDLE_TIMEOUT):
// the per posting-thread schedule, the endpoint's keepalive slice, and the
// configuration.

#include <gtest/gtest.h>

#include <atomic>
#include <cstdlib>
#include <memory>
#include <string>
#include <vector>

#include "config.h"
#include "rdma_test_peers.h"
#include "transport/rdma_transport/endpoint_store.h"
#include "transport/rdma_transport/worker_pool.h"
#include "transport/rdma_transport/endpoint_keepalive.h"
#include "transport/rdma_transport/rdma_context.h"
#include "transport/rdma_transport/rdma_endpoint.h"
#include "transport/rdma_transport/rdma_transport.h"

#if defined(__has_feature)
#define MC_HAS_FEATURE(x) __has_feature(x)
#else
#define MC_HAS_FEATURE(x) 0
#endif
#if defined(__SANITIZE_ADDRESS__) || MC_HAS_FEATURE(address_sanitizer)
#include <sanitizer/lsan_interface.h>
#define MC_LSAN_IGNORE_OBJECT(p) __lsan_ignore_object(p)
#else
#define MC_LSAN_IGNORE_OBJECT(p) ((void)(p))
#endif

using namespace mooncake;

namespace mooncake {
class RdmaEndPointTestPeer {
   public:
    static void attach(RdmaEndPoint &ep, ibv_qp *qp, std::atomic<int> *cq) {
        ep.qp_list_ = {qp, qp};
        ep.wr_depth_list_ = new std::atomic<int>[2]{};
        ep.cq_outstanding_ = cq;
        ep.max_wr_depth_ = 16;
        ep.posted_fifo_.resize(2);
        ep.status_.store(RdmaEndPoint::CONNECTED);
        ep.last_used_ns_.store(0);
    }
    static void depth(RdmaEndPoint &ep, size_t qp, int value) {
        ep.wr_depth_list_[qp].store(value);
    }
    static int depth(RdmaEndPoint &ep, size_t qp) {
        return ep.wr_depth_list_[qp].load();
    }
    static void lastUsed(RdmaEndPoint &ep, uint64_t ts) {
        ep.last_used_ns_.store(ts);
    }
    static void dataPosted(RdmaEndPoint &ep) { ++ep.business_post_generation_; }
    static size_t fifoSize(RdmaEndPoint &ep) {
        return ep.posted_fifo_[0].size();
    }
    static void appendData(RdmaEndPoint &ep, Transport::Slice *slice) {
        slice->rdma.endpoint = &ep;
        slice->rdma.qp_index = 0;
        slice->rdma.qp_depth = &ep.wr_depth_list_[0];
        ep.posted_fifo_[0].push_back(slice);
        ep.wr_depth_list_[0].fetch_add(1);
        ep.cq_outstanding_->fetch_add(1);
        ++ep.business_post_generation_;
    }
    static void detach(RdmaEndPoint &ep) {
        ep.qp_list_.clear();
        delete[] ep.wr_depth_list_;
        ep.wr_depth_list_ = nullptr;
    }
};
class WorkerPoolTestPeer {
   public:
    static void stop(WorkerPool &pool) {
        pool.workers_running_.store(false);
        pool.cond_var_.notify_all();
        for (auto &t : pool.worker_thread_) t.join();
    }
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
    static uint64_t congestionGeneration(WorkerPool &pool, RdmaEndPoint *ep,
                                         const std::string &path) {
        Transport::Slice slice{};
        slice.length = 64;
        auto &cc = pool.adaptive_congestion_control_;
        cc.prepare(&slice, path);
        cc.bindEndpoint(&slice, ep);
        std::vector<Transport::Slice *> queue{&slice};
        EXPECT_EQ(cc.gate(queue), 1u);
        const auto generation =
            slice.rdma_congestion_control_endpoint_generation;
        cc.releaseUnposted(&slice);
        return generation;
    }
#endif
    static int poll(WorkerPool &pool) { return pool.performPollCq(0); }
    static bool enabled(WorkerPool &pool) {
        return pool.keepalive_enabled_.load();
    }
    static uint64_t probeProgress(WorkerPool &pool) {
        return pool.keepalive_completed_count_.load();
    }
    static uint64_t probeOutstanding(WorkerPool &pool) {
        return pool.keepalive_outstanding_count_.load();
    }
    static uint64_t processed(WorkerPool &pool) {
        return pool.processed_slice_count_.load();
    }
    static void service(WorkerPool &pool, uint64_t now) {
        pool.serviceKeepalives(0, now);
    }
};
}  // namespace mooncake

namespace {

constexpr uint64_t kSecond = 1000000000ull;

// ---------------------------------------------------------------------------
// KeepaliveSchedule

struct FakeEndpoint {
    uint64_t last_used = 0;
    bool is_retired = false;
    int keepalives = 0;
    uint64_t lastUsedNs() const { return last_used; }
    bool retired() const { return is_retired; }
};

size_t service(KeepaliveSchedule<FakeEndpoint> &schedule, uint64_t now,
               uint64_t idle = 120 * kSecond) {
    return schedule.service(now, idle,
                            [](FakeEndpoint &ep) { ep.keepalives++; });
}

TEST(KeepaliveSchedule, IdleEndpointGetsOneKeepalivePerIdlePeriod) {
    KeepaliveSchedule<FakeEndpoint> schedule;
    auto ep = std::make_shared<FakeEndpoint>();
    ep->last_used = 0;
    schedule.add(ep, 120 * kSecond);

    EXPECT_EQ(service(schedule, 119 * kSecond), 0u) << "not due yet";
    EXPECT_EQ(service(schedule, 120 * kSecond), 1u);
    EXPECT_EQ(ep->keepalives, 1);
    EXPECT_EQ(schedule.nextDueNs(), 240 * kSecond);
    EXPECT_EQ(service(schedule, 200 * kSecond), 0u);
    EXPECT_EQ(service(schedule, 241 * kSecond), 1u);
    EXPECT_EQ(ep->keepalives, 2);
    EXPECT_EQ(schedule.size(), 1u);
}

TEST(KeepaliveSchedule, UsedEndpointIsRequeuedWithoutKeepalive) {
    KeepaliveSchedule<FakeEndpoint> schedule;
    auto ep = std::make_shared<FakeEndpoint>();
    schedule.add(ep, 120 * kSecond);
    ep->last_used = 100 * kSecond;  // a transfer since it was queued

    EXPECT_EQ(service(schedule, 120 * kSecond), 0u);
    EXPECT_EQ(ep->keepalives, 0);
    EXPECT_EQ(schedule.nextDueNs(), 220 * kSecond);
    EXPECT_EQ(service(schedule, 220 * kSecond), 1u);
    EXPECT_EQ(ep->keepalives, 1);
}

// A busy endpoint is re-queued every time without a keepalive; it never
// accumulates entries.
TEST(KeepaliveSchedule, BusyEndpointNeverGetsKeepalives) {
    KeepaliveSchedule<FakeEndpoint> schedule;
    auto ep = std::make_shared<FakeEndpoint>();
    schedule.add(ep, 120 * kSecond);
    for (uint64_t t = 120; t < 2000; t += 60) {
        ep->last_used = t * kSecond;
        service(schedule, t * kSecond);
    }
    EXPECT_EQ(ep->keepalives, 0);
    EXPECT_EQ(schedule.size(), 1u);
}

TEST(KeepaliveSchedule, GoneOrRetiredEndpointsAreDropped) {
    KeepaliveSchedule<FakeEndpoint> schedule;
    auto retired = std::make_shared<FakeEndpoint>();
    retired->is_retired = true;
    schedule.add(retired, 1);
    {
        auto gone = std::make_shared<FakeEndpoint>();
        schedule.add(gone, 1);
    }
    EXPECT_EQ(service(schedule, 120 * kSecond), 0u);
    EXPECT_EQ(retired->keepalives, 0);
    EXPECT_TRUE(schedule.empty());
}

TEST(KeepaliveSchedule, AllDueEndpointsAreServedInOneCall) {
    KeepaliveSchedule<FakeEndpoint> schedule;
    std::vector<std::shared_ptr<FakeEndpoint>> eps;
    for (int i = 0; i < 10; ++i) {
        eps.push_back(std::make_shared<FakeEndpoint>());
        schedule.add(eps.back(), (110 + i) * kSecond);
    }
    EXPECT_EQ(service(schedule, 120 * kSecond), 10u);
    for (auto &ep : eps) EXPECT_EQ(ep->keepalives, 1);
    EXPECT_EQ(schedule.size(), 10u);
}

TEST(KeepaliveSchedule, ZeroIdleTimeoutPostsNothingUntilDue) {
    KeepaliveSchedule<FakeEndpoint> schedule;
    auto ep = std::make_shared<FakeEndpoint>();
    schedule.add(ep, 0);
    EXPECT_EQ(service(schedule, 120 * kSecond, 0), 0u);
    EXPECT_EQ(schedule.size(), 1u);
    EXPECT_EQ(schedule.nextDueNs(), 0u);
}

// ---------------------------------------------------------------------------
// The endpoint's keepalive slice

class KeepaliveEndpointTest : public ::testing::Test {
   protected:
    void SetUp() override {
        // Leaked on purpose, as in endpoint_store_test: ~RdmaTransport
        // dereferences metadata_, which is null until install().
        transport_ = new RdmaTransport();
        MC_LSAN_IGNORE_OBJECT(transport_);
        ctx_ = std::make_unique<RdmaContext>(*transport_, "unused");
        ep_ = std::make_shared<RdmaEndPoint>(*ctx_);
        ctx_->set_active(true);
    }

    RdmaTransport *transport_ = nullptr;
    std::unique_ptr<RdmaContext> ctx_;
    std::shared_ptr<RdmaEndPoint> ep_;
};

// The completion path recognizes a keepalive by pointer and reads only
// rdma.endpoint from it; it never finalizes it, so it has no task.
TEST_F(KeepaliveEndpointTest, KeepaliveSliceBelongsToItsEndpoint) {
    Transport::Slice other{};
    EXPECT_FALSE(ep_->isKeepaliveSlice(&other));
    EXPECT_FALSE(ep_->isKeepaliveSlice(nullptr));
}

// Posting needs a CONNECTED endpoint; anything else is skipped until the next
// timeout, without touching the (unconstructed) QP state.
TEST_F(KeepaliveEndpointTest, UnconnectedEndpointSkipsKeepalive) {
    ep_->postKeepalive();
    SUCCEED();
}

TEST_F(KeepaliveEndpointTest, LastUsedStartsAtConstruction) {
    const uint64_t now = static_cast<uint64_t>(getCurrentTimeInNano());
    EXPECT_LE(ep_->lastUsedNs(), now);
    EXPECT_GT(ep_->lastUsedNs(), now - 60 * kSecond);
    RdmaEndPointTestPeer::lastUsed(*ep_, 42);
    EXPECT_EQ(ep_->lastUsedNs(), 42u);
}

TEST_F(KeepaliveEndpointTest, RegistrationIsClaimedOnce) {
    EXPECT_TRUE(ep_->claimKeepaliveRegistration());
    EXPECT_FALSE(ep_->claimKeepaliveRegistration());
}

// Exercise the actual WR submission through a fake verbs provider. No RDMA
// hardware is involved; production SHCA support needs a separate device test.
class KeepalivePostTest : public KeepaliveEndpointTest {
   protected:
    void SetUp() override {
        KeepaliveEndpointTest::SetUp();
        saved_timeout_ = globalConfig().endpoint_idle_timeout_s;
        globalConfig().endpoint_idle_timeout_s = 1;
        verbs_.ops.post_send = [](ibv_qp *qp, ibv_send_wr *wr,
                                  ibv_send_wr **bad) {
            auto *self = static_cast<KeepalivePostTest *>(qp->qp_context);
            self->posts_++;
            self->last_wr_ = *wr;
            if (self->post_error_) *bad = wr;
            return self->post_error_;
        };
        qp_.context = &verbs_;
        qp_.qp_context = this;
        RdmaEndPointTestPeer::attach(*ep_, &qp_, &cq_depth_);
    }
    void TearDown() override {
        RdmaEndPointTestPeer::detach(*ep_);
        globalConfig().endpoint_idle_timeout_s = saved_timeout_;
    }
    ibv_context verbs_{};
    ibv_qp qp_{};
    ibv_send_wr last_wr_{};
    std::atomic<int> cq_depth_{0};
    int posts_ = 0;
    int post_error_ = 0;
    uint64_t saved_timeout_ = 0;
};

TEST_F(KeepalivePostTest, ZeroLengthSignaledWriteHasAtMostOneInflightProbe) {
    EXPECT_EQ(ep_->postKeepalive(), 0);
    EXPECT_EQ(posts_, 1);
    EXPECT_EQ(last_wr_.opcode, IBV_WR_RDMA_WRITE);
    EXPECT_EQ(last_wr_.num_sge, 0);
    EXPECT_EQ(last_wr_.send_flags, IBV_SEND_SIGNALED);
    EXPECT_EQ(last_wr_.wr.rdma.remote_addr, 0u);
    EXPECT_EQ(last_wr_.wr.rdma.rkey, 0u);
    auto *slice = reinterpret_cast<Transport::Slice *>(last_wr_.wr_id);
    EXPECT_TRUE(ep_->isKeepaliveSlice(slice));
    EXPECT_EQ(slice->rdma.endpoint, ep_.get());
    EXPECT_EQ(cq_depth_.load(), 1);
    EXPECT_EQ(ep_->postKeepalive(), 0);
    EXPECT_EQ(posts_, 1);
}

TEST_F(KeepalivePostTest, PendingBusinessOnAnyQpPreventsProbe) {
    RdmaEndPointTestPeer::depth(*ep_, 1, 1);
    EXPECT_EQ(ep_->postKeepalive(), 0);
    EXPECT_EQ(posts_, 0);
    EXPECT_TRUE(ep_->active());
}

TEST_F(KeepalivePostTest, ProbeRetirementPausesOnlyIfDataWasPostedAfterProbe) {
    ASSERT_EQ(ep_->postKeepalive(), 0);
    bool pause = true;
    EXPECT_TRUE(ep_->retireAfterKeepaliveFailure(pause));
    EXPECT_FALSE(pause);
    EXPECT_TRUE(ep_->retired());
}

TEST_F(KeepalivePostTest, RechecksRecentBusinessUseBeforePosting) {
    RdmaEndPointTestPeer::lastUsed(*ep_, getCurrentTimeInNano());
    EXPECT_EQ(ep_->postKeepalive(), 0);
    EXPECT_EQ(posts_, 0);
}

TEST_F(KeepalivePostTest, FailedPostRollsBackCounters) {
    post_error_ = EINVAL;
    EXPECT_EQ(ep_->postKeepalive(), EINVAL);
    EXPECT_EQ(posts_, 1);
    EXPECT_EQ(cq_depth_.load(), 0);
    EXPECT_EQ(RdmaEndPointTestPeer::depth(*ep_, 0), 0);
    EXPECT_FALSE(ep_->retired());
}

class KeepaliveCompletionTest : public KeepalivePostTest,
                                public ::testing::WithParamInterface<int> {
   protected:
    void SetUp() override {
        KeepalivePostTest::SetUp();
        saved_signal_ = globalConfig().rdma_signal_interval;
        saved_pause_ = globalConfig().conn_pause_ttl_ms;
        globalConfig().rdma_signal_interval = GetParam();
        globalConfig().conn_pause_ttl_ms = 10000;
        RdmaContextTestPeer::setTransferWorkerCount(*ctx_, 1);
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
        if (const char *mode =
                std::getenv("MC_ADAPTIVE_CONGESTION_CONTROL_MODE"))
            saved_cc_mode_ = mode;
        ASSERT_EQ(setenv("MC_ADAPTIVE_CONGESTION_CONTROL_MODE", "observe", 1),
                  0);
#endif
        pool_ = std::make_shared<WorkerPool>(*ctx_);
        WorkerPoolTestPeer::stop(*pool_);
        RdmaContextTestPeer::bindWorkerPool(*ctx_, pool_);
        cq_.context = &verbs_;
        cq_.cq_context = this;
        verbs_.ops.poll_cq = [](ibv_cq *cq, int count, ibv_wc *wc) {
            auto *self = static_cast<KeepaliveCompletionTest *>(cq->cq_context);
            int n = 0;
            while (n < count && !self->completions_.empty()) {
                wc[n++] = self->completions_.front();
                self->completions_.erase(self->completions_.begin());
            }
            return n;
        };
        RdmaContextTestPeer::bindCompletionQueue(*ctx_, &cq_);
        RdmaEndPointTestPeer::detach(*ep_);
        ep_ = std::make_shared<RdmaEndPoint>(*ctx_);
        ep_->setPeerNicPath(path_);
        RdmaEndPointTestPeer::attach(*ep_, &qp_, ctx_->cqOutstandingCount(0));
        ASSERT_EQ(ep_->peerNicPath(), path_);
        store_ = std::make_shared<SIEVEEndpointStore>(8);
        RdmaContextTestPeer::bindEndpointStore(*ctx_, store_);
        store_->testOnlyInsertEndpoint(path_, ep_);
    }
    void TearDown() override {
        RdmaEndPointTestPeer::detach(*ep_);
        // Do not call fake verbs from normal production teardown.
        ctx_->cqOutstandingCount(0)->store(0);
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
        if (saved_cc_mode_)
            setenv("MC_ADAPTIVE_CONGESTION_CONTROL_MODE",
                   saved_cc_mode_->c_str(), 1);
        else
            unsetenv("MC_ADAPTIVE_CONGESTION_CONTROL_MODE");
#endif
        globalConfig().rdma_signal_interval = saved_signal_;
        globalConfig().conn_pause_ttl_ms = saved_pause_;
        globalConfig().endpoint_idle_timeout_s = saved_timeout_;
    }
    void complete(ibv_wc_status status) {
        ibv_wc wc{};
        wc.wr_id = last_wr_.wr_id;
        wc.status = status;
        completions_.push_back(wc);
        ASSERT_EQ(WorkerPoolTestPeer::poll(*pool_), 1);
    }
    std::shared_ptr<WorkerPool> pool_;
    std::shared_ptr<SIEVEEndpointStore> store_;
    ibv_cq cq_{};
    std::vector<ibv_wc> completions_;
    std::string path_ = "127.0.0.1:17000@shca_0";
    std::optional<std::string> saved_cc_mode_;
    int saved_signal_ = 1;
    int saved_pause_ = 0;
};

TEST_P(KeepaliveCompletionTest,
       SuccessDrainsExactlyOnceWithoutBusinessAccounting) {
    ASSERT_EQ(ep_->postKeepalive(), 0);
    ASSERT_EQ(posts_, 1);
    complete(IBV_WC_SUCCESS);
    EXPECT_EQ(ctx_->cqOutstandingCount(0)->load(), 0);
    EXPECT_EQ(RdmaEndPointTestPeer::depth(*ep_, 0), 0);
    EXPECT_EQ(RdmaEndPointTestPeer::fifoSize(*ep_), 0u);
    EXPECT_EQ(WorkerPoolTestPeer::processed(*pool_), 0u);
    EXPECT_EQ(WorkerPoolTestPeer::probeProgress(*pool_), 1u);
    EXPECT_EQ(WorkerPoolTestPeer::probeOutstanding(*pool_), 0u);
    EXPECT_TRUE(WorkerPoolTestPeer::enabled(*pool_));
    EXPECT_EQ(store_->getSize(), 1u);
    EXPECT_EQ(ep_->postKeepalive(), 0);
    EXPECT_EQ(posts_, 2);
    complete(IBV_WC_SUCCESS);
}

TEST_P(KeepaliveCompletionTest, RetryExceededRetiresIdlePeerWithoutPause) {
    ASSERT_EQ(ep_->postKeepalive(), 0);
    complete(IBV_WC_RETRY_EXC_ERR);
    EXPECT_EQ(store_->getSize(), 0u);
    EXPECT_TRUE(ep_->retired());
    EXPECT_FALSE(ctx_->isConnectPaused(path_));
    EXPECT_EQ(ctx_->cqOutstandingCount(0)->load(), 0);
    EXPECT_EQ(WorkerPoolTestPeer::processed(*pool_), 0u);
}

#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
TEST_P(KeepaliveCompletionTest, RetryFailureRetiresCongestionGeneration) {
    const auto before =
        WorkerPoolTestPeer::congestionGeneration(*pool_, ep_.get(), path_);
    ASSERT_GT(before, 0u);
    ASSERT_EQ(ep_->postKeepalive(), 0);
    complete(IBV_WC_RETRY_EXC_ERR);
    // Rebinding the same address models allocator pointer reuse. Retirement
    // must have advanced the route generation before that address is reused.
    const auto after =
        WorkerPoolTestPeer::congestionGeneration(*pool_, ep_.get(), path_);
    EXPECT_GT(after, before);
}
#endif

TEST_P(KeepaliveCompletionTest, LaterBusinessKeepsReconnectBackoff) {
    ASSERT_EQ(ep_->postKeepalive(), 0);
    RdmaEndPointTestPeer::dataPosted(*ep_);
    RdmaEndPointTestPeer::depth(*ep_, 1, 1);
    ctx_->cqOutstandingCount(0)->fetch_add(1);
    complete(IBV_WC_RETRY_EXC_ERR);
    EXPECT_TRUE(ep_->retired());
    EXPECT_TRUE(ctx_->isConnectPaused(path_));
    EXPECT_EQ(RdmaEndPointTestPeer::depth(*ep_, 1), 1);
    EXPECT_EQ(ctx_->cqOutstandingCount(0)->load(), 1);
}

TEST_P(KeepaliveCompletionTest,
       ProviderErrorsDisableProbesWithoutPeerRetirement) {
    for (auto status : {IBV_WC_REM_ACCESS_ERR, IBV_WC_LOC_PROT_ERR}) {
        ASSERT_EQ(ep_->postKeepalive(), 0);
        complete(status);
        EXPECT_FALSE(WorkerPoolTestPeer::enabled(*pool_));
        EXPECT_EQ(store_->getSize(), 1u);
        EXPECT_FALSE(ep_->retired());
        EXPECT_FALSE(ctx_->isConnectPaused(path_));
        EXPECT_EQ(ctx_->cqOutstandingCount(0)->load(), 0);
    }
}

TEST_P(KeepaliveCompletionTest, FlushIsNotPeerDeath) {
    ASSERT_EQ(ep_->postKeepalive(), 0);
    complete(IBV_WC_WR_FLUSH_ERR);
    EXPECT_TRUE(WorkerPoolTestPeer::enabled(*pool_));
    EXPECT_EQ(store_->getSize(), 1u);
    EXPECT_EQ(ctx_->cqOutstandingCount(0)->load(), 0);
}

TEST_P(KeepaliveCompletionTest, LateProbeDoesNotRetireOrPauseReplacement) {
    ASSERT_EQ(ep_->postKeepalive(), 0);
    ASSERT_EQ(ctx_->deleteEndpointByPtr(ep_.get(), false), 0);
    auto replacement = std::make_shared<RdmaEndPoint>(*ctx_);
    store_->testOnlyInsertEndpoint(path_, replacement);
    complete(IBV_WC_RETRY_EXC_ERR);
    EXPECT_EQ(ctx_->findEndpoint(path_), replacement);
    EXPECT_FALSE(ctx_->isConnectPaused(path_));
    EXPECT_FALSE(replacement->retired());
}

TEST_P(KeepaliveCompletionTest, FailedPostRollsBackFifoAndDisablesContext) {
    post_error_ = EINVAL;
    pool_->registerEndpointForKeepalive(ep_, path_);
    const uint64_t now = getCurrentTimeInNano();
    WorkerPoolTestPeer::service(*pool_, now);
    WorkerPoolTestPeer::service(*pool_, now + 2 * kSecond);
    EXPECT_EQ(posts_, 1);
    EXPECT_EQ(WorkerPoolTestPeer::probeOutstanding(*pool_), 0u);
    EXPECT_FALSE(WorkerPoolTestPeer::enabled(*pool_));
    EXPECT_EQ(RdmaEndPointTestPeer::fifoSize(*ep_), 0u);
    EXPECT_EQ(ctx_->cqOutstandingCount(0)->load(), 0);
    WorkerPoolTestPeer::service(*pool_, now + 4 * kSecond);
    EXPECT_EQ(posts_, 1);
}

TEST_P(KeepaliveCompletionTest, RealDataPostAfterProbeArmsBackoff) {
    ASSERT_EQ(ep_->postKeepalive(), 0);
    const auto probe_id = last_wr_.wr_id;
    Transport::Slice data{};
    char payload = 'x';
    data.source_addr = &payload;
    data.length = 1;
    data.opcode = Transport::TransferRequest::WRITE;
    data.rdma.endpoint = ep_.get();
    data.peer_nic_path = path_;
    std::vector<Transport::Slice *> queued{&data}, failed;
    ASSERT_EQ(ep_->submitPostSend(queued, failed), 0);
    ASSERT_TRUE(queued.empty());
    ASSERT_TRUE(failed.empty());
    ASSERT_EQ(posts_, 2);
    last_wr_.wr_id = probe_id;
    complete(IBV_WC_RETRY_EXC_ERR);
    EXPECT_TRUE(ctx_->isConnectPaused(path_));
    EXPECT_TRUE(ep_->retired());
    EXPECT_EQ(ctx_->cqOutstandingCount(0)->load(), 1);
}

TEST_P(KeepaliveCompletionTest, ServiceTracksInflightProbeUntilCompletion) {
    pool_->registerEndpointForKeepalive(ep_, path_);
    const uint64_t now = getCurrentTimeInNano();
    WorkerPoolTestPeer::service(*pool_, now);
    EXPECT_EQ(posts_, 0);
    EXPECT_EQ(WorkerPoolTestPeer::probeOutstanding(*pool_), 0u);
    WorkerPoolTestPeer::service(*pool_, now + 2 * kSecond);
    EXPECT_EQ(posts_, 1);
    EXPECT_EQ(WorkerPoolTestPeer::probeOutstanding(*pool_), 1u);
    EXPECT_EQ(ctx_->cqOutstandingCount(0)->load(), 1);
    complete(IBV_WC_SUCCESS);
    EXPECT_EQ(WorkerPoolTestPeer::probeOutstanding(*pool_), 0u);
    EXPECT_EQ(WorkerPoolTestPeer::probeProgress(*pool_), 1u);
    EXPECT_EQ(ctx_->cqOutstandingCount(0)->load(), 0);
}

TEST_P(KeepaliveCompletionTest, DisabledSettingPostsNothing) {
    globalConfig().endpoint_idle_timeout_s = 0;
    pool_->registerEndpointForKeepalive(ep_, path_);
    WorkerPoolTestPeer::service(*pool_, getCurrentTimeInNano());
    EXPECT_EQ(ep_->postKeepalive(), 0);
    EXPECT_EQ(posts_, 0);
    EXPECT_EQ(ctx_->cqOutstandingCount(0)->load(), 0);
    EXPECT_EQ(store_->getSize(), 1u);
}

TEST_P(KeepaliveCompletionTest, RetiredEndpointRejectsPassiveHandshake) {
    ep_->beginDestroy();
    RdmaEndPoint::HandShakeDesc peer, local;
    EXPECT_EQ(ep_->setupConnectionsByPassive(peer, local), ERR_ENDPOINT);
    EXPECT_TRUE(ep_->retired());
}

TEST_P(KeepaliveCompletionTest, DataBehindProbeKeepsItsFifoEntry) {
    if (GetParam() == 1) GTEST_SKIP() << "selective signaling only";
    ASSERT_EQ(ep_->postKeepalive(), 0);
    Transport::Slice data{};
    RdmaEndPointTestPeer::appendData(*ep_, &data);
    complete(IBV_WC_SUCCESS);
    EXPECT_EQ(RdmaEndPointTestPeer::fifoSize(*ep_), 1u);
    EXPECT_EQ(ctx_->cqOutstandingCount(0)->load(), 1);
    EXPECT_EQ(RdmaEndPointTestPeer::depth(*ep_, 0), 1);
    std::vector<Transport::Slice *> drained;
    EXPECT_EQ(ep_->collectPostedCompletions(&data, drained), 1u);
    ASSERT_EQ(drained.size(), 1u);
    EXPECT_EQ(drained[0], &data);
}

INSTANTIATE_TEST_SUITE_P(Signaling, KeepaliveCompletionTest,
                         ::testing::Values(1, 8));

TEST(KeepaliveSchedule, DeadlineSaturationDoesNotLoop) {
    KeepaliveSchedule<FakeEndpoint> schedule;
    auto ep = std::make_shared<FakeEndpoint>();
    const auto max = std::numeric_limits<uint64_t>::max();
    schedule.add(ep, max - 1);
    EXPECT_EQ(service(schedule, max - 1), 1u);
    EXPECT_EQ(schedule.nextDueNs(), max);
    EXPECT_EQ(service(schedule, max), 1u);
}

// ---------------------------------------------------------------------------
// MC_ENDPOINT_IDLE_TIMEOUT

class IdleTimeoutEnvTest : public ::testing::Test {
   protected:
    void TearDown() override { ::unsetenv("MC_ENDPOINT_IDLE_TIMEOUT"); }
};

TEST_F(IdleTimeoutEnvTest, DefaultIsDisabled) {
    ::unsetenv("MC_ENDPOINT_IDLE_TIMEOUT");
    GlobalConfig config;
    loadGlobalConfig(config);
    EXPECT_EQ(config.endpoint_idle_timeout_s, 0u);
}

TEST_F(IdleTimeoutEnvTest, ValidValueIsParsed) {
    ASSERT_EQ(::setenv("MC_ENDPOINT_IDLE_TIMEOUT", "120", 1), 0);
    GlobalConfig config;
    loadGlobalConfig(config);
    EXPECT_EQ(config.endpoint_idle_timeout_s, 120u);
}

TEST_F(IdleTimeoutEnvTest, InvalidValueKeepsDefault) {
    ASSERT_EQ(::setenv("MC_ENDPOINT_IDLE_TIMEOUT", "2m", 1), 0);
    GlobalConfig config;
    loadGlobalConfig(config);
    EXPECT_EQ(config.endpoint_idle_timeout_s, 0u);
}

TEST_F(IdleTimeoutEnvTest, NegativeAndOverflowValuesKeepDefault) {
    for (const char *value : {"-1", "18446744073709551616", "9223372037",
                              "86401", "+1", " 1", "", "1 "}) {
        ASSERT_EQ(::setenv("MC_ENDPOINT_IDLE_TIMEOUT", value, 1), 0);
        GlobalConfig config;
        loadGlobalConfig(config);
        EXPECT_EQ(config.endpoint_idle_timeout_s, 0u) << value;
    }
}

}  // namespace
