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

    // Explicit revokes run inline. Store completions run on a different
    // thread and must all belong to the same live publication.
    template <class Meta>
    RpcBatchScope::Id TerminalId(const std::vector<Meta>& items) {
        if (auto id = RpcBatchScope::Current()) return id;
        // Release the table lock before dropping the last Pending reference.
        std::shared_ptr<Pending> owner;
        std::lock_guard lock(table_->mutex);
        for (const auto& item : items) {
            auto it = table_->slots.find(item.key);
            if (it == table_->slots.end()) return std::nullopt;
            const auto& ref = it->second.batch;
            if (!owner) {
                owner = ref.lock();
                if (!owner) return std::nullopt;
            } else if (owner.owner_before(ref) || ref.owner_before(owner)) {
                return std::nullopt;
            }
        }
        return owner ? owner->batch_id_ : std::nullopt;
    }

   private:
    struct Slot {
        std::weak_ptr<Pending> batch;
        size_t index;
    };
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
