#pragma once

#include <chrono>
#include <condition_variable>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "moonindex/types.h"

namespace mooncake::moonindex {

struct Member {
    std::string address;
    ServerEpoch epoch;
    enum State { STARTING, READY, DRAINING } state;
};

// Range returns EtcdHelper's complete JSON array, or nullopt on failure.
class ServiceDiscovery {
   public:
    using Range = std::function<std::optional<std::string>(
        const std::string& begin, const std::string& end)>;
    using Publish = std::function<void(const std::vector<Member>&)>;

    ServiceDiscovery(std::string cluster, Range range, Publish publish);
    ~ServiceDiscovery();

    // Initial refresh is synchronous. Failed reads retain the last snapshot.
    void Start();
    void RequestStop();
    bool Refresh();

   private:
    const std::string prefix_;
    Range range_;
    Publish publish_;
    std::mutex refresh_mutex_;
    std::mutex mutex_;
    std::condition_variable wake_;
    bool stop_ = false;
    std::thread worker_;
};

ServiceDiscovery::Range EtcdRange(std::string endpoints);

}  // namespace mooncake::moonindex
