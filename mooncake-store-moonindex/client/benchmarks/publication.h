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
