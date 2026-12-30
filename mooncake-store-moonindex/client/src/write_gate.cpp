#include "moonindex/write_gate.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <set>

#include "moonindex/route_plan.h"

namespace mooncake::moonindex {
namespace {

using E = mooncake::ErrorCode;
using Ms = std::chrono::milliseconds;

struct Usage {
    size_t groups = 0;
    size_t bytes = 0;

    bool Fits(size_t cost, size_t count_limit, size_t byte_limit) const {
        return groups < count_limit && cost <= byte_limit - bytes;
    }
    void Add(size_t cost) {
        ++groups;
        bytes += cost;
    }
    void Drop(size_t cost) {
        --groups;
        bytes -= cost;
    }
};

// Charge once per destination sub-batch. Allow space for the retained
// positions, per-key outcomes, encoded requests and their wire copies.
size_t Cost(const Keys& keys, size_t limit) {
    size_t bytes = 1024;
    for (const auto& key : keys) {
        if (bytes > limit || limit - bytes < 512 ||
            key.size() > (limit - bytes - 512) / 4) {
            return 0;
        }
        bytes += 512 + 4 * key.size();
    }
    return bytes;
}

// Short address-sharded critical sections. Neither application callbacks
// nor RPC submission run under a resource lock.
class ProcessBudget {
   public:
    explicit ProcessBudget(WriteLimits limits) : limits_(limits) {}

    bool Acquire(const std::string& address, size_t cost) {
        auto& shard = Get(address);
        std::lock_guard lock(shard.mutex);
        auto& used = shard.nodes[address];
        if (used.Fits(cost, limits_.owner_groups, limits_.owner_bytes)) {
            if (groups_.fetch_add(1) < limits_.client_groups) {
                if (bytes_.fetch_add(cost) <= limits_.client_bytes - cost) {
                    used.Add(cost);
                    return true;
                }
                bytes_.fetch_sub(cost);
            }
            groups_.fetch_sub(1);
        }
        if (!used.groups) shard.nodes.erase(address);
        return false;
    }

    void Release(const std::string& address, size_t cost) {
        auto& shard = Get(address);
        std::lock_guard lock(shard.mutex);
        auto it = shard.nodes.find(address);
        it->second.Drop(cost);
        if (!it->second.groups) shard.nodes.erase(it);
        bytes_.fetch_sub(cost);
        groups_.fetch_sub(1);
    }

   private:
    struct Shard {
        std::mutex mutex;
        std::map<std::string, Usage> nodes;
    };
    Shard& Get(const std::string& address) {
        return shards_[std::hash<std::string>{}(address) % shards_.size()];
    }
    WriteLimits limits_;
    std::array<Shard, 32> shards_;
    std::atomic<size_t> groups_{0}, bytes_{0};
};

ProcessBudget writes({512, 128u << 20, 4096, 512u << 20});
ProcessBudget probes({4, 4, 64, 64});

enum class Phase { Open, Cooldown, Pinging, TrialReady, Trial };

struct Health {
    explicit Health(UUID id) : epoch(id) {}
    UUID epoch;
    Phase phase = Phase::Open;
    uint64_t generation = 0;
    Deadline retry_at{};
    std::multiset<Deadline> pending;

    void Pause(Deadline now, Ms retry) {
        ++generation;
        phase = Phase::Cooldown;
        retry_at = now + retry;
    }

    bool Expired(Deadline now, Ms threshold) const {
        return !pending.empty() && now - *pending.begin() >= threshold;
    }

    bool Overdue(Deadline now, Ms threshold, Ms retry) {
        if (!Expired(now, threshold)) return false;
        if (phase != Phase::Cooldown) Pause(now, retry);
        return true;
    }
};

struct Owner {
    Usage usage;
    std::shared_ptr<Health> health;
};

// Keep probe resources distinct from terminal reservations.
struct Probe {
    Probe(const RpcDrainGuard& drain, const std::string& addr)
        : call(drain), address(addr) {}
    ~Probe() {
        if (held) probes.Release(address, 1);
    }
    RpcDrainGuard::ScopedCall call;
    std::string address;
    bool held = false;
};

}  // namespace

struct WriteGate::State : std::enable_shared_from_this<State> {
    State(std::shared_ptr<ServerRouter> r, ChannelContext c, Ms timeout,
          WriteLimits limits, ServerRouter::Clock clock)
        : router(std::move(r)),
          client(c),
          timeout(timeout),
          slow(std::min(timeout, Ms(1000))),
          retry(router->RetryInterval()),
          limits(limits),
          now(std::move(clock)) {}

    std::shared_ptr<ServerRouter> router;
    ChannelContext client;
    Ms timeout, slow, retry;
    WriteLimits limits;
    ServerRouter::Clock now;
    RpcDrainGuard drain;
    std::atomic<bool> stopped{false};
    std::mutex mutex;
    Usage total;
    std::map<std::string, Owner> owners;
    std::weak_ptr<const RoutingSnapshot> snapshot;

    // Drop inactive retired addresses when membership changes. Active
    // leases still own their old generation and release the same cost.
    void Prune(const std::shared_ptr<const RoutingSnapshot>& current) {
        if (!current || snapshot.lock() == current) return;
        snapshot = current;
        std::erase_if(owners, [&](const auto& item) {
            if (item.second.usage.groups) return false;
            const auto& nodes = current->ready;
            auto matches = [&](const auto& n) {
                return n.server_id == item.first;
            };
            return std::none_of(nodes.begin(), nodes.end(), matches);
        });
    }

    void Ping(const std::string& address, std::shared_ptr<Health> node) {
        auto complete = [weak = weak_from_this(), node](bool ok) {
            if (auto state = weak.lock()) {
                const auto stamp = state->now();
                std::lock_guard lock(state->mutex);
                if (node->phase != Phase::Pinging) return;
                if (ok) {
                    node->phase = Phase::TrialReady;
                } else {
                    node->Pause(stamp, state->retry);
                }
            }
        };
        try {
            auto slot = std::make_shared<Probe>(drain, address);
            if (slot->call.ok() && probes.Acquire(address, 1)) {
                slot->held = true;
                auto deadline = std::chrono::steady_clock::now() + timeout;
                auto done = [complete, slot](bool ok) { complete(ok); };
                router->SubmitPing(deadline, client, node->epoch,
                                   std::move(done));
                return;
            }
        } catch (...) {
            // A failed probe must not leave the target permanently busy.
        }
        complete(false);
    }
};

WriteGate::WriteGate(std::shared_ptr<ServerRouter> router,
                     ChannelContext client, uint32_t timeout_ms,
                     WriteLimits limits, ServerRouter::Clock clock)
    : state_(std::make_shared<State>(std::move(router), client, Ms(timeout_ms),
                                     limits, std::move(clock))) {}

void WriteGate::Stop() {
    state_->stopped = true;
    (void)state_->drain.drain_for(Ms(0));
}

void WriteGate::Drain() {
    Stop();
    (void)state_->drain.drain_for(state_->timeout);
}

struct WritePermit::Lease {
    std::shared_ptr<WriteGate::State> state;
    std::string address;
    size_t cost = 0;
    std::shared_ptr<Health> node;
    uint64_t generation = 0;
    Deadline start;
    bool starting = false;
    bool confirmed = false;

    bool Current() const {
        return generation == node->generation &&
               state->owners.at(address).health == node;
    }

    // All timing records are protected by the owning client's mutex.
    void End(Deadline sent, Deadline now, std::optional<RpcFailure> error) {
        auto it = node->pending.find(sent);
        if (it != node->pending.end()) node->pending.erase(it);
        if (!Current()) return;
        const bool offline =
            error == RpcFailure::Timeout || error == RpcFailure::Disconnected;
        if (offline || now - sent >= state->slow ||
            (node->phase == Phase::Trial && error)) {
            node->Pause(now, state->retry);
        }
    }

    ~Lease() { Release(); }

    void Release() {
        if (!cost) return;
        {
            std::lock_guard lock(state->mutex);
            auto& owner = state->owners.at(address);
            if (starting) {
                node->pending.erase(node->pending.find(start));
            }
            if (Current() && node->phase == Phase::Trial) {
                node->phase = confirmed ? Phase::Open : Phase::TrialReady;
            }
            owner.usage.Drop(cost);
            state->total.Drop(cost);
        }
        writes.Release(address, std::exchange(cost, 0));
    }
};

WritePermit::WritePermit(std::unique_ptr<Lease> lease)
    : lease_(std::move(lease)) {}
WritePermit::~WritePermit() = default;

std::shared_ptr<WriteFlight> WritePermit::Begin() {
    return std::shared_ptr<WriteFlight>(new WriteFlight(shared_from_this()));
}

WriteFlight::WriteFlight(std::shared_ptr<WritePermit> permit)
    : permit_(std::move(permit)) {
    auto& lease = *permit_->lease_;
    start_ = lease.state->now();
    std::lock_guard lock(lease.state->mutex);
    // A revoke for an invalidated allocation must still be sent, but
    // cannot stall or invalidate a later recovery generation.
    if (!lease.Current()) {
        start_ = Deadline::max();
        return;
    }
    lease.node->pending.insert(start_);
}

WriteFlight::~WriteFlight() { Finish(RpcFailure::NoServer); }

void WriteFlight::Finish(std::optional<RpcFailure> error) {
    auto permit = std::atomic_exchange(&permit_, {});
    if (!permit || start_ == Deadline::max()) return;
    auto& lease = *permit->lease_;
    const auto now = lease.state->now();
    std::lock_guard lock(lease.state->mutex);
    lease.End(start_, now, error);
    if (!error) lease.confirmed = true;
}

bool WriteBatch::Blocked(const ServerRouter::Handle& target) const {
    if (!ServerRouter::SupportsAsync(target)) return false;
    auto& state = *gate_->state_;
    const auto epoch = state.router->OwnerEpoch(target);
    if (epoch == UUID{}) return true;
    const auto& address = ServerRouter::Identity(target).address;
    const auto now = state.now();
    std::unique_lock lock(state.mutex);
    auto it = state.owners.find(address);
    if (it == state.owners.end()) return false;
    const auto& health = it->second.health;
    if (!health || health->epoch != epoch) return false;
    const auto& node = *health;
    const bool slow = node.Expired(now, state.slow);
    const bool cooling = node.phase == Phase::Cooldown && now < node.retry_at;
    const bool probing =
        node.phase == Phase::Trial || node.phase == Phase::Pinging;
    if (!slow && !cooling && !probing) return false;
    lock.unlock();
    state.client.Throttled(ClientRpcMethod::BatchPutStart,
                           slow ? "write_slow" : "write_recovery");
    return true;
}

tl::expected<std::shared_ptr<WritePermit>, E> WriteBatch::Reserve(
    const ServerRouter::Handle& target, const Keys& keys) {
    if (!ServerRouter::SupportsAsync(target)) {
        return std::shared_ptr<WritePermit>{};
    }
    auto& state = *gate_->state_;
    const auto& address = ServerRouter::Identity(target).address;
    const auto& limits = state.limits;
    const auto cost = Cost(keys, limits.owner_bytes);
    auto permit = std::shared_ptr<WritePermit>(
        new WritePermit(std::make_unique<WritePermit::Lease>()));
    auto& lease = *permit->lease_;
    lease.state = gate_->state_;
    lease.address = address;
    const auto now = state.now();
    std::unique_lock lock(state.mutex);
    // A concurrent Start can bind the successor while we size this batch.
    // Never let an earlier membership read replace that process's state.
    const auto epoch = state.router->OwnerEpoch(target);
    if (epoch == UUID{}) return tl::unexpected(E::DFS_SERVICE_UNAVAILABLE);
    state.Prune(state.router->Snapshot());
    auto& owner = state.owners[address];
    if (!owner.health || owner.health->epoch != epoch) {
        owner.health = std::make_shared<Health>(epoch);
    }
    auto& node = *owner.health;
    if (state.stopped) return tl::unexpected(E::DFS_SERVICE_UNAVAILABLE);
    auto reject = [&](const char* reason, E error) {
        lock.unlock();
        state.client.Throttled(ClientRpcMethod::BatchPutStart, reason);
        return tl::unexpected(error);
    };
    if (node.Overdue(now, state.slow, state.retry)) {
        return reject("write_slow", E::DFS_SERVICE_UNAVAILABLE);
    }
    if (node.phase == Phase::Cooldown && now >= node.retry_at) {
        node.phase = Phase::Pinging;
        auto ping = owner.health;
        lock.unlock();
        state.Ping(address, ping);
        state.client.Throttled(ClientRpcMethod::BatchPutStart,
                               "write_recovery");
        return tl::unexpected(E::DFS_SERVICE_UNAVAILABLE);
    }
    if (node.phase != Phase::Open && node.phase != Phase::TrialReady) {
        return reject("write_recovery", E::DFS_SERVICE_UNAVAILABLE);
    }
    if (!cost ||
        !owner.usage.Fits(cost, limits.owner_groups, limits.owner_bytes)) {
        return reject("owner_budget", E::NO_AVAILABLE_HANDLE);
    }
    if (!state.total.Fits(cost, limits.client_groups, limits.client_bytes)) {
        return reject("client_budget", E::NO_AVAILABLE_HANDLE);
    }
    if (!writes.Acquire(address, cost)) {
        return reject("process_budget", E::NO_AVAILABLE_HANDLE);
    }
    lease.node = owner.health;
    lease.generation = node.generation;
    lease.cost = cost;
    owner.usage.Add(cost);
    state.total.Add(cost);
    if (node.phase == Phase::TrialReady) node.phase = Phase::Trial;
    lease.start = now;
    node.pending.insert(now);
    lease.starting = true;
    return permit;
}

void WriteBatch::Started(const std::shared_ptr<WritePermit>& hold, UUID owner,
                         std::optional<RpcFailure> error) {
    if (!hold) return;
    auto& lease = *hold->lease_;
    auto& state = *lease.state;
    const auto now = state.now();
    {
        std::lock_guard lock(state.mutex);
        if (!lease.starting) return;
        lease.starting = false;
        lease.End(lease.start, now, error);
        // BindLocations can see a new process before the next etcd poll.
        if (owner != UUID{} && owner != lease.node->epoch) {
            auto& live = state.owners.at(lease.address).health;
            if (live == lease.node) live = std::make_shared<Health>(owner);
            if (live->epoch == owner && live->generation == 0) {
                lease.node = live;
                lease.generation = live->generation;
                if (now - lease.start >= state.slow) {
                    live->Pause(now, state.retry);
                }
            }
        }
    }
    if (owner == UUID{}) {
        lease.Release();
        return;
    }
    std::lock_guard lock(mutex_);
    permits_.emplace(owner, hold);
}

std::shared_ptr<WritePermit> WriteBatch::Find(const UUID& owner) const {
    std::lock_guard lock(mutex_);
    auto it = permits_.find(owner);
    return it == permits_.end() ? nullptr : it->second;
}

bool WriteBatch::Allowed(const UUID& owner) const {
    auto permit = Find(owner);
    if (!permit) return true;
    const auto& lease = *permit->lease_;
    auto& state = *lease.state;
    // A draining process can still publish. A retired owner cannot.
    if (!state.router->FindOwner(owner)) return false;
    const auto now = state.now();
    std::lock_guard lock(state.mutex);
    return lease.Current() &&
           !lease.node->Overdue(now, state.slow, state.retry);
}

}  // namespace mooncake::moonindex
