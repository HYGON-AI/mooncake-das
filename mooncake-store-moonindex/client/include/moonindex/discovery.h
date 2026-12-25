#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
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

    // One atomic prefix update per etcd revision. A null value in a
    // delta deletes the key. A missing batch signals a broken Watch.
    struct Batch {
        int64_t revision;
        std::string rows;
    };
    using Notify = std::function<void(std::optional<Batch>)>;
    using Cancel = std::function<void()>;
    using Watch = std::function<Cancel(const std::string&, int64_t, Notify)>;
    struct Source {
        std::function<std::optional<Batch>(const std::string&,
                                           const std::string&)>
            read;
        Watch watch;
        std::chrono::milliseconds period{30000};
    };
    using Commit = std::function<void(const std::vector<Member>&, int64_t)>;

    static Source Polling(Range range);
    ServiceDiscovery(std::string cluster, Range range, Publish publish);
    ServiceDiscovery(std::string cluster, Source source, Commit commit,
                     std::function<void()> reconciled = {});
    ~ServiceDiscovery();

    // Initial refresh is synchronous. Failed reads retain the last snapshot.
    void Start();
    void RequestStop();
    bool WaitStopped(std::chrono::steady_clock::time_point deadline);
    bool Refresh();

   private:
    struct Inbox;
    void Poll();
    void WatchLoop();
    Cancel Subscribe();
    bool Apply(const Batch& batch, bool full);

    const std::string prefix_;
    Source source_;
    Commit commit_;
    std::function<void()> reconciled_;
    std::mutex refresh_mutex_;
    std::mutex state_mutex_;
    std::map<std::string, Member> members_;
    std::atomic<int64_t> revision_{0};
    std::shared_ptr<Inbox> inbox_;
    std::thread poller_;
    std::thread watcher_;
};

ServiceDiscovery::Source EtcdMembership(std::string endpoints);
ServiceDiscovery::Range EtcdRange(std::string endpoints);

}  // namespace mooncake::moonindex
