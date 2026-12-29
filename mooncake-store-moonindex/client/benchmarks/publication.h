#pragma once

#include <chrono>
#include <condition_variable>
#include <mutex>
#include <optional>
#include <unordered_map>

#include "driver.h"

namespace mooncake::moonindex::bench {

// Benchmark writes use fresh keys. The asynchronous worker can finish
// before Put returns, so install the waiter before it starts.
class Publication {
    struct Table;

   public:
    using Outcomes = Batch<void>;
    class Pending {
       public:
        ~Pending();
        Outcomes Wait(const Outcomes& puts, std::chrono::milliseconds timeout);

       private:
        friend class Publication;
        std::shared_ptr<Table> table_;
        RpcBatchScope::Id batch_id_;
        Keys keys_;
        size_t outstanding_ = 0;
        std::vector<bool> allocated_;
        std::mutex mutex_;
        std::condition_variable changed_;
        std::vector<std::optional<mooncake::ErrorCode>> codes_;
    };
    std::shared_ptr<Pending> Watch(const Keys& keys);
    void Allocated(const std::string& key);
    void Complete(const std::string& key, mooncake::ErrorCode code);

    std::shared_ptr<Channel> Wrap(std::shared_ptr<Channel> rpc) const;
    void ObserveUnsent(ServerRouter& router) const;

    // Pin the original slots, not the current mapping at reply time.
    // Once a waiter expires the same key can belong to a different batch.
    struct Slot {
        std::weak_ptr<Pending> batch;
        size_t index{};
    };
    struct Terminal {
        RpcBatchScope::Id id;
        std::vector<Slot> slots;
        void Finish(const BatchReply<void>&, mooncake::ErrorCode) const;
    };

    template <class Meta>
    Terminal Capture(const std::vector<Meta>& items) {
        Terminal result;
        result.slots.reserve(items.size());
        {
            std::lock_guard lock(table_->mutex);
            for (const auto& item : items) {
                auto it = table_->slots.find(item.key);
                result.slots.push_back(it == table_->slots.end() ? Slot{}
                                                                 : it->second);
            }
        }
        // Only one unambiguous owner may supply the batch ID. Never drop
        // the last Pending reference while holding the table mutex.
        if (result.slots.empty()) return result;
        const auto& owner = result.slots.front().batch;
        for (const auto& slot : result.slots) {
            if (owner.owner_before(slot.batch) ||
                slot.batch.owner_before(owner)) {
                return result;
            }
        }
        if (auto batch = owner.lock()) result.id = batch->batch_id_;
        return result;
    }

    template <class Meta>
    RpcBatchScope::Id TerminalId(const std::vector<Meta>& items) {
        if (auto id = RpcBatchScope::Current()) return id;
        return Capture(items).id;
    }

   private:
    static void CompleteSlot(const Slot&, mooncake::ErrorCode code);
    struct Table {
        std::mutex mutex;
        std::unordered_map<std::string, Slot> slots;
    };
    std::optional<Slot> Lookup(const std::string& key);
    std::shared_ptr<Table> table_ = std::make_shared<Table>();
};

ClientOptions OpenClient(const Options&, std::shared_ptr<RpcObserver>,
                         Publication&);

}  // namespace mooncake::moonindex::bench
