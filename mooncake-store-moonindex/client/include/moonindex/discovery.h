#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdint>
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
    std::uint32_t weight = 1;
};

// Range returns EtcdHelper's complete JSON array, or nullopt on failure.
class ServiceDiscovery {
   public:
    using Range = std::function<std::optional<std::string>(
        const std::string& begin, const std::string& end)>;
    using Publish = std::function<void(const std::vector<Member>&)>;

    // Each successful read replaces the entire membership snapshot.
    struct Batch {
        int64_t revision;
        std::string rows;
    };
    struct Source {
        std::function<std::optional<Batch>(const std::string&,
                                           const std::string&)>
            read;
        std::chrono::milliseconds period{30000};
    };
    using Commit = std::function<void(const std::vector<Member>&, int64_t)>;

    static Source Polling(Range range);
    ServiceDiscovery(std::string cluster, Range range, Publish publish);
    ServiceDiscovery(std::string cluster, Source source, Commit commit);
    ~ServiceDiscovery();

    // Initial refresh is synchronous. Failed reads retain the last snapshot.
    void Start();
    void RequestStop();
    bool WaitStopped(std::chrono::steady_clock::time_point deadline);
    bool Refresh();

   private:
    void Poll();

    const std::string prefix_;
    Source source_;
    Commit commit_;
    std::mutex refresh_mutex_;
    int64_t revision_ = 0;
    std::mutex mutex_;
    std::condition_variable wake_;
    bool stopping_ = false;
    bool running_ = false;
    std::thread poller_;
};

ServiceDiscovery::Source EtcdMembership(std::string endpoints);
ServiceDiscovery::Range EtcdRange(std::string endpoints);

}  // namespace mooncake::moonindex
