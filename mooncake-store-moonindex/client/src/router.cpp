#include "moonindex/router.h"

#include <algorithm>
#include <atomic>
#include <latch>
#include <stdexcept>
#include <glog/logging.h>

#include "moonindex/route_plan.h"
#include "random.h"
#include "thread_pool.h"

namespace mooncake::moonindex {
namespace {

thread_local const ServerRouter* completing = nullptr;

// Keep the selected process and the drain ticket through completion even
// if the handle is retired. A channel can complete inline or keep a copy
// of the callback after returning a result.
template <class Result>
struct PendingCall {
    std::optional<RpcDrainGuard::ScopedCall> ticket;
    ServerRouter::Handle target;
    std::function<void(Result)> done;
    std::atomic<bool> finished{false};
    const ServerRouter* router;

    PendingCall(RpcDrainGuard& drain, const ServerRouter* owner)
        : ticket(std::in_place, drain), router(owner) {}

    void Finish(Result reply) noexcept {
        if (finished.exchange(true)) return;
        auto callback = std::move(done);
        const auto* previous = std::exchange(completing, router);
        try {
            callback(std::move(reply));
        } catch (...) {
            LOG(WARNING) << "MoonIndex completion callback threw";
        }
        completing = previous;
        // Release the ticket before the callback's captures, which can
        // include the last reference to the router.
        ticket.reset();
        target.reset();
    }
};

}  // namespace

ServerRouter::ServerRouter(Factory factory, Clock now)
    : ServerRouter(std::move(factory), std::move(now),
                   std::chrono::seconds(1)) {}

ServerRouter::ServerRouter(Factory factory, Clock now,
                           std::chrono::milliseconds retry_interval)
    : factory_(std::move(factory)),
      now_(std::move(now)),
      retry_interval_(retry_interval) {
    if (retry_interval_.count() <= 0) {
        throw std::invalid_argument("Invalid network retry interval");
    }
    if (!now_) throw std::invalid_argument("Missing network clock");
    if (!factory_) throw std::invalid_argument("Missing channel factory");
}

ServerRouter::~ServerRouter() { (void)Shutdown(); }

bool ServerRouter::Shutdown(std::chrono::milliseconds timeout) {
    // Close admission, but never block an I/O callback on its own ticket.
    if (completing == this) timeout = std::chrono::milliseconds::zero();
    const auto end = std::chrono::steady_clock::now() + timeout;
    std::shared_ptr<ServiceDiscovery> discovery;
    {
        std::lock_guard lock(mutex_);
        stopping_ = true;
        discovery = discovery_;
    }
    if (discovery) discovery->RequestStop();
    available_.notify_all();
    // Includes retired handles and a Range already in progress.
    if (!drain_.drain_for(timeout) ||
        (discovery && !discovery->WaitStopped(end))) {
        LOG(WARNING) << "MoonIndex router drain timed out after "
                     << timeout.count() << " ms";
        return false;
    }
    std::call_once(cleanup_, [this] {
        std::vector<Handle> retired;
        {
            std::lock_guard lock(mutex_);
            discovery_.reset();
            retired.swap(targets_);
            snapshot_.reset();
            origins_.clear();
        }
        // Channel and worker destruction must not hold the routing lock.
        workers_.reset();
        factory_ = {};
    });
    return true;
}

void ServerRouter::Start(std::string cluster, ServiceDiscovery::Range range) {
    Start(std::move(cluster), ServiceDiscovery::Polling(std::move(range)));
}

void ServerRouter::Start(std::string name, ServiceDiscovery::Source source) {
    RpcDrainGuard::ScopedCall setup(drain_);
    if (!setup.ok()) throw std::logic_error("Router stopped");
    {
        std::lock_guard lock(mutex_);
        if (discovery_) throw std::logic_error("Discovery already started");
    }
    auto discovery = std::make_shared<ServiceDiscovery>(
        std::move(name), std::move(source),
        [this](const auto& members, int64_t revision) {
            UpdateMembers(members, revision);
        });
    discovery->Start();
    std::lock_guard lock(mutex_);
    if (stopping_) return;
    if (discovery_) throw std::logic_error("Discovery already started");
    discovery_ = std::move(discovery);
}

void ServerRouter::Update(const std::vector<Member>& members) {
    UpdateMembers(members, 0);
}

bool ServerRouter::UpdateMembers(const std::vector<Member>& members,
                                 int64_t revision) {
    RpcDrainGuard::ScopedCall call(drain_);
    if (!call.ok()) return false;
    std::lock_guard update(update_mutex_);
    std::vector<Handle> previous;
    {
        std::lock_guard lock(mutex_);
        if (stopping_) return false;
        previous = targets_;
    }
    std::vector<Handle> next;
    std::vector<std::pair<Handle, Handle>> replacements;
    for (const auto& member : members) {
        if (!member.weight) return false;
        if (member.state == Member::STARTING) continue;
        auto it = std::find_if(
            previous.begin(), previous.end(), [&](const Handle& old) {
                return old->member.address == member.address &&
                       old->member.epoch == member.epoch;
            });
        if (it == previous.end()) {
            // A local channel failure must not change WRH placement.
            next.push_back(
                std::make_shared<Target>(Target{member, factory_(member)}));
            continue;
        }
        const auto& existing = *it;
        // Published identities stay immutable even across reweights.
        if (member.state != existing->member.state ||
            member.weight != existing->member.weight || !existing->channel) {
            auto channel = existing->channel;
            if (!channel) channel = factory_(member);
            next.push_back(std::make_shared<Target>(
                Target{member, std::move(channel), existing->network}));
            replacements.emplace_back(existing, next.back());
        } else {
            next.push_back(existing);
        }
    }
    std::lock_guard lock(mutex_);
    if (stopping_) return false;
    for (const auto& [old, replacement] : replacements) {
        replacement->observed = old->observed;
    }
    etcd_revision_ = revision;
    targets_.swap(next);
    PublishLocked();
    return true;
}

std::optional<RpcFailure> ServerRouter::Blocked(const Handle& target) {
    auto& network = *target->network;
    std::lock_guard lock(network.mutex);
    if (network.failure && now_() < network.retry_at) return network.failure;
    return std::nullopt;
}

Reply<uint64_t> ServerRouter::NetworkState::Begin(const Clock& now,
                                                  bool report) {
    std::lock_guard lock(mutex);
    if (failure) {
        if (report || now() < retry_at) return tl::unexpected(*failure);
        // Exactly one new data request can test recovery, even if it
        // takes longer than the retry interval to complete.
        retry_at = Deadline::max();
    }
    return generation;
}

void ServerRouter::NetworkState::Finish(const Clock& now,
                                        std::chrono::milliseconds interval,
                                        uint64_t ticket,
                                        std::optional<RpcFailure> error) {
    std::lock_guard lock(mutex);
    // A reply from before the first failure cannot close or reopen the
    // gate while a newer request is testing this process.
    if (ticket != generation) return;
    if (error == RpcFailure::Disconnected || error == RpcFailure::Timeout) {
        failure = error;
    } else if (!failure) {
        return;
    } else if (!error) {
        // A well-formed business error also proves connectivity.
        failure.reset();
    }
    ++generation;
    if (failure) retry_at = now() + interval;
}

void ServerRouter::PublishLocked() {
    auto next = std::make_shared<RoutingSnapshot>();
    next->etcd_revision = etcd_revision_;
    next->version = snapshot_ ? snapshot_->version + 1 : 1;
    next->ready.reserve(targets_.size());
    for (const auto& target : targets_) {
        const auto& member = target->member;
        if (member.state != Member::READY) continue;
        const auto weight = member.weight;
        next->ready.push_back({target, member.address, weight, 1.0 / weight});
        next->all_weights_equal &= weight == next->ready.front().weight;
    }
    snapshot_ = std::move(next);
}

std::shared_ptr<const RoutingSnapshot> ServerRouter::Snapshot() {
    std::lock_guard lock(mutex_);
    return stopping_ ? nullptr : snapshot_;
}

ServerRouter::Handle ServerRouter::SelectTarget() {
    // Legacy keyless callers only. Data requests use BuildRoutePlan.
    const auto snapshot = Snapshot();
    if (!snapshot || snapshot->ready.empty()) return {};
    return snapshot->ready[randomIndex(snapshot->ready.size())].target;
}

void ServerRouter::RunGroups(
    size_t count, Deadline deadline,
    const std::function<void(size_t, Reply<void>)>& run) {
    // SendRpcOnce blocks its caller. Use a dedicated pool, never the RPC
    // I/O threads or the Store workers waiting for DFS completion.
    constexpr size_t limit = 20;
    RpcDrainGuard::ScopedCall batch(drain_);
    std::latch done(count);
    auto invoke = [&](size_t i, Reply<void> admission) {
        try {
            run(i, admission);
        } catch (...) {
            // The caller initializes every group to InvalidResponse.
            LOG(WARNING) << "MoonIndex group " << i << " failed locally";
        }
    };
    for (size_t i = 0; i < count; ++i) {
        std::unique_lock lock(mutex_);
        available_.wait_until(lock, deadline,
                              [&] { return stopping_ || busy_ < limit; });
        if (!batch.ok() || stopping_ ||
            std::chrono::steady_clock::now() >= deadline) {
            const auto failure =
                stopping_ ? RpcFailure::NoServer : RpcFailure::Deadline;
            lock.unlock();
            const auto unsent = count - i;
            for (; i < count; ++i) invoke(i, tl::unexpected(failure));
            done.count_down(unsent);
            break;
        }
        try {
            if (!workers_) workers_ = std::make_unique<ThreadPool>(limit);
            workers_->enqueue([&, i] {
                invoke(i, {});
                {
                    std::lock_guard release(mutex_);
                    --busy_;
                }
                available_.notify_one();
                done.count_down();
            });
            ++busy_;
        } catch (const std::exception&) {
            lock.unlock();
            invoke(i, tl::unexpected(RpcFailure::NoServer));
            done.count_down();
        }
    }
    // No worker may reference the input batch after this method returns.
    done.wait();
}

bool ServerRouter::BindOwner(const Handle& source, const UUID& epoch) {
    RpcDrainGuard::ScopedCall call(drain_);
    if (!call.ok() || !source || epoch == UUID{}) return false;
    const auto& addr = source->member.address;
    const auto bytes = ServerEpochBytes(epoch);
    Handle observed;
    if (bytes != source->member.epoch) {
        std::lock_guard lock(mutex_);
        observed = source->observed;
        if (observed && observed->member.epoch != bytes) return false;
    }
    if (bytes != source->member.epoch && !observed) {
        // Construct outside the lock. Recheck the snapshot before publishing.
        Member actual{addr, bytes, Member::READY};
        auto channel = factory_(actual);
        if (!channel) return false;
        observed = std::make_shared<Target>(
            Target{std::move(actual), std::move(channel), source->network});
    }
    std::lock_guard lock(mutex_);
    Handle current;
    for (const auto& t : targets_) {
        if (t->member.address == addr) current = t;
        if (t->member.epoch == bytes && t->member.address != addr) {
            return false;
        }
    }
    if (!current) return false;
    if (current->observed) {
        return current->observed->member.epoch == bytes;
    }
    if (current->member.epoch != bytes &&
        current->member.epoch != source->member.epoch) {
        return false;
    }
    auto [it, added] = origins_.try_emplace(epoch, addr);
    if (!added && it->second != addr) return false;
    if (current->member.epoch != bytes) current->observed = observed;
    return true;
}

ServerRouter::Handle ServerRouter::FindOwner(const UUID& epoch, bool report) {
    if (epoch == UUID{}) return {};
    const auto bytes = ServerEpochBytes(epoch);
    std::lock_guard lock(mutex_);
    if (stopping_) return {};
    Handle owner;
    for (const auto& t : targets_) {
        const auto& route = t->observed ? t->observed : t;
        if (route->member.epoch != bytes) continue;
        if (owner || (report && t->member.state != Member::READY)) {
            return {};
        }
        owner = route;
    }
    if (!owner) return {};
    auto it = origins_.try_emplace(epoch, owner->member.address).first;
    return it->second == owner->member.address ? owner : nullptr;
}

bool ServerRouter::SupportsAsync(const Handle& target) {
    return target && target->channel && target->channel->Async();
}

const Member& ServerRouter::Identity(const Handle& target) {
    return target->member;
}

UUID ServerRouter::OwnerEpoch(const Handle& target) {
    std::lock_guard lock(mutex_);
    if (!target || stopping_) return {};
    for (const auto& live : targets_) {
        if (live->member.address != target->member.address) continue;
        if (live->member.state != Member::READY) return {};
        const auto& prior = target->observed ? target->observed : target;
        if (live->member.epoch != target->member.epoch &&
            live->member.epoch != prior->member.epoch) {
            return {};
        }
        const auto& actual = live->observed ? live->observed : live;
        return StoreEpoch(actual->member.epoch);
    }
    return {};
}

void ServerRouter::SetUnsentTerminalObserver(UnsentObserver observer) {
    std::lock_guard lock(mutex_);
    unsent_terminal_ = std::move(observer);
}

std::optional<RpcFailure> ServerRouter::CheckTarget(
    const RpcDrainGuard::ScopedCall& call, const Handle& target,
    Deadline deadline) {
    if (!call.ok() || !target || !target->channel) return RpcFailure::NoServer;
    if (std::chrono::steady_clock::now() >= deadline) {
        return RpcFailure::Deadline;
    }
    return {};
}

template <auto Method, auto Submit, class T, class R>
void ServerRouter::SubmitBatch(AsyncRequest<T> request, AsyncDone<R> done) {
    constexpr bool report = std::is_same_v<R, Verify>;
    using Result = BatchReply<R>;
    std::shared_ptr<PendingCall<Result>> call;
    const auto count = request.items ? request.items->size() : 0;
    try {
        call = std::make_shared<PendingCall<Result>>(drain_, this);
        call->done = std::move(done);
        auto target = FindOwner(request.epoch, report);
        auto failure = CheckTarget(*call->ticket, target, request.deadline);
        auto reason = RpcOutcome::NotSent;
        if (!failure && (!SupportsAsync(target) || !count)) {
            failure = RpcFailure::NoServer;
        }
        if constexpr (report) {
            if (!failure) {
                auto grant = target->network->Begin(now_, true);
                if (!grant) {
                    failure = grant.error();
                    reason = RpcOutcome::Throttled;
                    request.client.NetworkThrottled(
                        ClientMethod<Channel, Method>(), *failure);
                }
            }
        }
        if (failure) {
            {
                RpcBatchScope scope(request.batch_id);
                Unsent<Method>(target, count, reason);
            }
            if constexpr (!report) {
                UnsentObserver observer;
                {
                    std::lock_guard lock(mutex_);
                    observer = unsent_terminal_;
                }
                if (observer && request.items) {
                    RpcBatchScope scope(request.batch_id);
                    for (const auto& item : *request.items) {
                        try {
                            observer(item.key, *failure);
                        } catch (...) {
                            // A broken observer cannot make a rejected
                            // request ambiguous or skip the next item.
                        }
                    }
                }
            }
            call->Finish(tl::unexpected(*failure));
            return;
        }
        call->target = target;
        auto complete = [call, count](Result reply) {
            if (reply && reply->size() != count) {
                reply = tl::unexpected(RpcFailure::InvalidResponse);
            }
            call->Finish(std::move(reply));
        };
        std::invoke(Submit, *target->channel->Async(), std::move(request),
                    std::move(complete));
    } catch (...) {
        if (call) {
            call->Finish(tl::unexpected(RpcFailure::InvalidResponse));
        } else {
            done(tl::unexpected(RpcFailure::NoServer));
        }
    }
}

void ServerRouter::SubmitEnd(AsyncRequest<ObjectMetaV2> request,
                             AsyncDone<void> done) {
    SubmitBatch<&Channel::BatchPutEndV2, &AsyncChannel::SubmitEnd>(
        std::move(request), std::move(done));
}

void ServerRouter::SubmitRevoke(AsyncRequest<RevokeObjectMetaV2> request,
                                AsyncDone<void> done) {
    SubmitBatch<&Channel::BatchPutRevokeV2, &AsyncChannel::SubmitRevoke>(
        std::move(request), std::move(done));
}

void ServerRouter::SubmitMissing(AsyncRequest<Reports::value_type> request,
                                 AsyncDone<Verify> done) {
    SubmitBatch<&Channel::BatchInvalidateDfsBucketsV2,
                &AsyncChannel::SubmitMissing>(std::move(request),
                                              std::move(done));
}

void ServerRouter::SubmitPing(Deadline deadline, ChannelContext client,
                              UUID epoch, std::function<void(bool)> done) {
    std::shared_ptr<PendingCall<bool>> call;
    try {
        call = std::make_shared<PendingCall<bool>>(drain_, this);
        call->done = std::move(done);
        // Recovery probes have their own write gate. Never take the
        // shared data probe slot or change the data failure state here.
        auto target = FindOwner(epoch, true);
        if (CheckTarget(*call->ticket, target, deadline) ||
            !SupportsAsync(target)) {
            call->Finish(false);
            return;
        }
        call->target = target;
        target->channel->Async()->SubmitPing(
            deadline, client, epoch, [call](bool ok) { call->Finish(ok); });
    } catch (...) {
        if (call) {
            call->Finish(false);
        } else {
            done(false);
        }
    }
}

}  // namespace mooncake::moonindex
