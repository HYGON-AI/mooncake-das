#include "publication.h"

#include <stdexcept>
#include <utility>

#include "../tools/dfs_client.h"

namespace mooncake::moonindex::bench {
namespace {

using E = mooncake::ErrorCode;

class PublishChannel final : public tools::ForwardingChannel {
   public:
    PublishChannel(std::shared_ptr<Channel> rpc, Publication tracker)
        : ForwardingChannel(std::move(rpc)), tracker_(std::move(tracker)) {}

    BatchReply<Replicas> BatchPutStart(Deadline deadline,
                                       const ChannelContext& client,
                                       const Keys& keys,
                                       const std::vector<uint64_t>& totals,
                                       const ReplicateConfig& cfg,
                                       const std::string& tenant) override {
        auto result = ForwardingChannel::BatchPutStart(deadline, client, keys,
                                                       totals, cfg, tenant);
        // Store treats an existing key as success without submitting I/O.
        // Our write workload uses fresh keys and requires a real publication.
        if (result && result->size() == keys.size()) {
            for (size_t i = 0; i < keys.size(); ++i) {
                if (result->at(i)) {
                    tracker_.Allocated(keys[i]);
                } else {
                    tracker_.Complete(keys[i], result->at(i).error());
                }
            }
        }
        return result;
    }

    void SubmitEnd(AsyncRequest<ObjectMetaV2> request,
                   AsyncDone<void> done) override {
        auto hook = Observe(request, E::OK, std::move(done));
        ForwardingChannel::SubmitEnd(std::move(request), std::move(hook));
    }

    void SubmitRevoke(AsyncRequest<RevokeObjectMetaV2> request,
                      AsyncDone<void> done) override {
        auto hook = Observe(request, E::FILE_WRITE_FAIL, std::move(done));
        ForwardingChannel::SubmitRevoke(std::move(request), std::move(hook));
    }

    BatchReply<void> BatchPutEndV2(Deadline deadline,
                                   const ChannelContext& client,
                                   const std::vector<ObjectMetaV2>& items,
                                   ReplicaType type, const std::string& tenant,
                                   const UUID& epoch) override {
        auto terminal = tracker_.Capture(items);
        const auto caller = RpcBatchScope::Current();
        RpcBatchScope scope(caller ? caller : terminal.id);
        auto reply =
            rpc_->BatchPutEndV2(deadline, client, items, type, tenant, epoch);
        terminal.Finish(reply, E::OK);
        return reply;
    }

    BatchReply<void> BatchPutRevokeV2(
        Deadline deadline, const ChannelContext& client,
        const std::vector<RevokeObjectMetaV2>& items, ReplicaType type,
        const std::string& tenant, const UUID& epoch) override {
        auto terminal = tracker_.Capture(items);
        const auto caller = RpcBatchScope::Current();
        RpcBatchScope scope(caller ? caller : terminal.id);
        auto reply = rpc_->BatchPutRevokeV2(deadline, client, items, type,
                                            tenant, epoch);
        terminal.Finish(reply, E::FILE_WRITE_FAIL);
        return reply;
    }

   private:
    template <class Meta>
    AsyncDone<void> Observe(AsyncRequest<Meta>& request, E success,
                            AsyncDone<void> done) {
        if (!request.items) return done;
        auto terminal = tracker_.Capture(*request.items);
        // Even submission can be delayed past the original waiter's expiry.
        if (request.batch_id && terminal.id &&
            request.batch_id != terminal.id) {
            return done;
        }
        if (!request.batch_id) request.batch_id = terminal.id;
        return [terminal = std::move(terminal), success,
                done = std::move(done)](BatchReply<void> reply) {
            terminal.Finish(reply, success);
            done(std::move(reply));
        };
    }

    Publication tracker_;
};

}  // namespace

std::shared_ptr<Channel> Publication::Wrap(std::shared_ptr<Channel> ch) const {
    return std::make_shared<PublishChannel>(std::move(ch), *this);
}

void Publication::ObserveUnsent(ServerRouter& router) const {
    router.SetUnsentTerminalObserver(
        [tracker = *this](const std::string& key, RpcFailure error) mutable {
            auto slot = tracker.Lookup(key);
            if (!slot) return;
            auto owner = slot->batch.lock();
            if (!owner) return;
            const auto id = RpcBatchScope::Current();
            if (id && owner->batch_id_ && id != owner->batch_id_) return;
            const auto code = error == RpcFailure::Deadline
                                  ? E::DFS_NETWORK_TIMEOUT
                                  : E::RPC_FAIL;
            CompleteSlot(*slot, code);
        });
}

// A successful revoke never counts as a published write.
void Publication::Terminal::Finish(const BatchReply<void>& reply,
                                   E success) const {
    for (size_t i = 0; i < slots.size(); ++i) {
        auto code = E::RPC_FAIL;
        if (reply && reply->size() == slots.size()) {
            const auto& item = reply->at(i);
            code = item ? success : item.error();
        } else if (!reply && (reply.error() == RpcFailure::Timeout ||
                              reply.error() == RpcFailure::Deadline)) {
            code = E::DFS_NETWORK_TIMEOUT;
        }
        CompleteSlot(slots[i], code);
    }
}

std::shared_ptr<Publication::Pending> Publication::Watch(const Keys& keys) {
    auto pending = std::make_shared<Pending>();
    pending->batch_id_ = RpcBatchScope::Current();
    pending->codes_.resize(keys.size());
    pending->allocated_.resize(keys.size());
    pending->outstanding_ = keys.size();
    pending->table_ = table_;
    pending->keys_.reserve(keys.size());
    std::lock_guard lock(table_->mutex);
    for (const auto& key : keys) {
        const Slot slot{pending, pending->keys_.size()};
        if (!table_->slots.emplace(key, slot).second) {
            throw std::invalid_argument("overlapping benchmark write");
        }
        pending->keys_.push_back(key);
    }
    return pending;
}

Publication::Pending::~Pending() {
    if (!table_) return;
    std::lock_guard lock(table_->mutex);
    for (const auto& key : keys_) table_->slots.erase(key);
}

std::optional<Publication::Slot> Publication::Lookup(const std::string& key) {
    std::lock_guard lock(table_->mutex);
    auto it = table_->slots.find(key);
    if (it == table_->slots.end()) return std::nullopt;
    return it->second;
}

void Publication::Allocated(const std::string& key) {
    auto slot = Lookup(key);
    if (!slot) return;
    if (auto batch = slot->batch.lock()) {
        std::lock_guard lock(batch->mutex_);
        batch->allocated_[slot->index] = true;
    }
}

void Publication::Complete(const std::string& key, mooncake::ErrorCode code) {
    auto slot = Lookup(key);
    if (slot) CompleteSlot(*slot, code);
}

void Publication::CompleteSlot(const Slot& slot, E code) {
    if (auto batch = slot.batch.lock()) {
        std::lock_guard lock(batch->mutex_);
        auto& current = batch->codes_[slot.index];
        if (current) return;
        current = code;
        if (--batch->outstanding_ == 0) batch->changed_.notify_one();
    }
}

Publication::Outcomes Publication::Pending::Wait(
    const Outcomes& puts, std::chrono::milliseconds timeout) {
    if (puts.size() != codes_.size()) {
        throw std::runtime_error("short Store Put result");
    }
    std::unique_lock lock(mutex_);
    for (size_t i = 0; i < puts.size(); ++i) {
        // An allocated but unstaged key has an asynchronous Revoke.
        if (!puts[i] && !allocated_[i]) {
            if (!codes_[i]) --outstanding_;
            codes_[i] = puts[i].error();
        }
    }
    if (!changed_.wait_for(lock, timeout, [&] { return !outstanding_; })) {
        throw std::runtime_error("unfinished asynchronous publication");
    }
    Outcomes result(puts.size());
    for (size_t i = 0; i < result.size(); ++i) {
        const auto code = puts[i] ? *codes_[i] : puts[i].error();
        if (code != E::OK) result[i] = tl::unexpected(code);
    }
    return result;
}

ClientOptions OpenClient(const Options& cfg, std::shared_ptr<RpcObserver> sink,
                         Publication& tracker) {
    DistributedStorageConfig storage;
    storage.fsdir = cfg.root;
    storage.fs_adapter_type = "posix";
    storage.allocator_type = DfsAllocatorType::BUCKET;
    storage.bucket_capacity = cfg.capacity;
    storage.alignment = 4096;
    storage.direct_write_enabled = true;
    storage.direct_read_enabled = true;
    storage.eviction_enabled = false;
    auto fs = std::make_unique<PosixFsAdapter>();
    auto options = tools::DfsClientOptions(
        storage, cfg.cluster, cfg.endpoints, std::move(fs), cfg.timeout_ms,
        [tracker, make = MakeRpcChannelFactory(std::move(sink))](
            const Member& member) -> std::shared_ptr<Channel> {
            auto rpc = make(member);
            if (!rpc) return nullptr;
            return tracker.Wrap(std::move(rpc));
        });
    tracker.ObserveUnsent(*options.moonindex->router);
    return options;
}
}  // namespace mooncake::moonindex::bench
