#include "moonindex/discovery.h"

#include <arpa/inet.h>
#include <algorithm>
#include <charconv>
#include <deque>
#include <limits>
#include <memory>
#include <set>
#include <stdexcept>

#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>
#else
#include <json/json.h>
#endif

#include "random.h"

namespace mooncake::moonindex {
namespace {

std::optional<std::string> Address(std::string_view endpoint) {
    const auto sep = endpoint.rfind(':');
    if (sep == endpoint.npos || !sep || sep + 1 >= endpoint.size()) {
        return std::nullopt;
    }
    auto host = endpoint.substr(0, sep);
    auto port = endpoint.substr(sep + 1);
    unsigned number = 0;
    auto [ptr, ec] = std::from_chars(port.begin(), port.end(), number);
    if (ec != std::errc{} || ptr != port.end() || !number || number > 65535 ||
        host.find('\0') != host.npos) {
        return std::nullopt;
    }
    const bool v6 = host.front() == '[' && host.back() == ']';
    if (v6) host = host.substr(1, host.size() - 2);
    int family = v6 ? AF_INET6 : AF_INET;
    in6_addr bytes{};
    char text[INET6_ADDRSTRLEN];
    if (inet_pton(family, std::string(host).c_str(), &bytes) != 1 ||
        !inet_ntop(family, &bytes, text, sizeof(text))) {
        return std::nullopt;
    }
    return (v6 ? "[" + std::string(text) + "]" : std::string(text)) + ":" +
           std::to_string(number);
}

bool Parse(const std::string& json, Json::Value& result) {
    Json::CharReaderBuilder builder;
    builder["failIfExtra"] = true;
    builder["rejectDupKeys"] = true;
    std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
    return reader->parse(json.data(), json.data() + json.size(), &result,
                         nullptr);
}

std::optional<Member> Decode(const std::string& address,
                             const std::string& raw) {
    Json::Value value;
    if (!Parse(raw, value) || !value.isObject() ||
        !value["server_epoch"].isString() || !value["state"].isString()) {
        return std::nullopt;
    }
    auto epoch = ParseServerEpoch(value["server_epoch"].asString());
    if (!epoch) return std::nullopt;
    const auto state = value["state"].asString();
    Member member{address, *epoch, Member::STARTING};
    if (value.isMember("weight")) {
        const auto& weight = value["weight"];
        if ((weight.type() != Json::intValue &&
             weight.type() != Json::uintValue) ||
            !weight.isUInt() || !weight.asUInt()) {
            return std::nullopt;
        }
        member.weight = weight.asUInt();
    }
    if (state == "READY") {
        member.state = Member::READY;
    } else if (state == "DRAINING") {
        member.state = Member::DRAINING;
    } else if (state != "STARTING") {
        return std::nullopt;
    }
    return member;
}

}  // namespace

// Callbacks only copy data into this bounded mailbox. Never run a probe
// or wait for cancellation inside the Go watch goroutine.
struct ServiceDiscovery::Inbox {
    std::mutex mutex;
    std::condition_variable wake;
    std::deque<Batch> pending;
    uint64_t generation = 0;
    bool broken = false;
    bool stopping = false;
    size_t active = 0;
};

ServiceDiscovery::Source ServiceDiscovery::Polling(Range range) {
    if (!range) throw std::invalid_argument("Missing discovery range");
    return {[range = std::move(range)](
                const auto& begin, const auto& end) -> std::optional<Batch> {
                auto rows = range(begin, end);
                if (!rows) return std::nullopt;
                return Batch{0, std::move(*rows)};
            },
            {}};
}

ServiceDiscovery::ServiceDiscovery(std::string cluster, Range range,
                                   Publish publish)
    : ServiceDiscovery(
          std::move(cluster), Polling(std::move(range)),
          [publish](const auto& members, int64_t) { publish(members); }) {
    if (!publish) throw std::invalid_argument("Missing discovery callback");
}

ServiceDiscovery::ServiceDiscovery(std::string cluster, Source source,
                                   Commit commit,
                                   std::function<void()> reconciled)
    : prefix_("/moonindex/" + cluster + "/servers/"),
      source_(std::move(source)),
      commit_(std::move(commit)),
      reconciled_(std::move(reconciled)),
      inbox_(std::make_shared<Inbox>()) {
    if (!source_.read || !commit_ || source_.period.count() <= 0 ||
        cluster.empty() || cluster.find('/') != cluster.npos) {
        throw std::invalid_argument("Invalid MoonIndex discovery options");
    }
}

bool ServiceDiscovery::Refresh() {
    std::unique_lock lock(refresh_mutex_, std::try_to_lock);
    if (!lock) return false;
    auto end = prefix_;
    ++end.back();
    auto batch = source_.read(prefix_, end);
    if (!batch || !Apply(*batch, true)) return false;
    // Probes may block. Do not hold the state lock needed by Watch.
    if (reconciled_) reconciled_();
    return true;
}

bool ServiceDiscovery::Apply(const Batch& batch, bool full) {
    std::lock_guard lock(state_mutex_);
    if (source_.watch) {
        if (batch.revision <= 0) return false;
        if (batch.revision < revision_ ||
            (!full && batch.revision == revision_)) {
            return true;
        }
    }

    Json::Value rows;
    if (!Parse(batch.rows, rows) || !rows.isArray()) return false;
    // Keep raw etcd keys for deletes, but validate uniqueness after
    // canonicalization and after all changes in this revision are applied.
    std::map<std::string, Member> next;
    if (!full) next = members_;
    for (const auto& row : rows) {
        if (!row.isObject() || !row["key"].isString() ||
            !row.isMember("value")) {
            return false;
        }
        auto key = row["key"].asString();
        if (!key.starts_with(prefix_)) return false;
        if (!full && row["value"].isNull()) {
            next.erase(key);
            continue;
        }
        auto address = Address(key.substr(prefix_.size()));
        if (!address || !row["value"].isString()) return false;
        auto member = Decode(*address, row["value"].asString());
        if (!member || (full && next.contains(key))) return false;
        next.insert_or_assign(std::move(key), std::move(*member));
    }
    std::vector<Member> members;
    std::set<ServerEpoch> epochs;
    std::set<std::string> addresses;
    for (const auto& [key, member] : next) {
        if (!epochs.insert(member.epoch).second ||
            !addresses.insert(member.address).second) {
            return false;
        }
        members.push_back(member);
    }
    std::sort(members.begin(), members.end(),
              [](auto& a, auto& b) { return a.address < b.address; });
    commit_(members, batch.revision);
    members_.swap(next);
    revision_ = batch.revision;
    return true;
}

ServiceDiscovery::Cancel ServiceDiscovery::Subscribe() {
    const auto revision = revision_.load();
    if (revision <= 0 || revision == std::numeric_limits<int64_t>::max()) {
        return {};
    }
    std::weak_ptr<Inbox> weak = inbox_;
    uint64_t generation;
    {
        std::lock_guard lock(inbox_->mutex);
        generation = ++inbox_->generation;
        inbox_->pending.clear();
        inbox_->broken = false;
    }
    auto notify = [weak, generation](std::optional<Batch> batch) {
        auto q = weak.lock();
        if (!q) return;
        std::lock_guard lock(q->mutex);
        if (q->generation != generation || q->stopping || q->broken) return;
        if (!batch || q->pending.size() >= 256) {
            q->broken = true;
        } else {
            q->pending.push_back(std::move(*batch));
        }
        q->wake.notify_all();
    };
    return source_.watch(prefix_, revision + 1, std::move(notify));
}

// Range can block on the metadata service. Keep it independent from the
// watch consumer, and discard stale replies under the publication lock.
void ServiceDiscovery::Poll() {
    using namespace std::chrono;
    auto& q = *inbox_;
    const auto period = source_.period;
    const auto jitter = milliseconds(randomIndex(period.count()) + 1);
    auto next = steady_clock::now() + jitter;
    std::unique_lock lock(q.mutex);
    while (!q.wake.wait_until(lock, next, [&] { return q.stopping; })) {
        lock.unlock();
        try {
            Refresh();
        } catch (const std::exception&) {
            // Failed reads retain the last successful snapshot.
        }
        do {
            next += period;
        } while (next <= steady_clock::now());
        lock.lock();
    }
    --q.active;
    q.wake.notify_all();
}

void ServiceDiscovery::WatchLoop() {
    using namespace std::chrono;
    auto& q = *inbox_;
    auto delay = milliseconds(50);
    bool reload = false;
    std::unique_lock lock(q.mutex);
    while (!q.stopping) {
        lock.unlock();
        Cancel cancel;
        try {
            if (!reload || Refresh()) cancel = Subscribe();
        } catch (const std::exception&) {
            // Failed registration follows the same backoff as a broken stream.
        }
        lock.lock();
        while (cancel && !q.stopping && !q.broken) {
            q.wake.wait(lock, [&] {
                return q.stopping || q.broken || !q.pending.empty();
            });
            if (q.stopping || q.broken) break;
            auto batch = std::move(q.pending.front());
            q.pending.pop_front();
            lock.unlock();
            bool valid = false;
            try {
                valid = Apply(batch, false);
            } catch (const std::exception&) {
                // A dropped delta requires a full resync.
            }
            lock.lock();
            if (!valid) break;
            delay = milliseconds(50);
        }
        // Fence the old stream before releasing the callback context.
        ++q.generation;
        q.pending.clear();
        if (cancel) {
            lock.unlock();
            cancel();
            lock.lock();
        }
        if (q.stopping) break;
        // A broken stream can also mean compaction. Always re-read before
        // resubscribing. Repeated failures back off even on quiet clusters.
        reload = true;
        const auto jitter = milliseconds(randomIndex(delay.count()));
        q.wake.wait_for(lock, delay + jitter, [&] { return q.stopping; });
        delay = std::min(delay * 2, milliseconds(2000));
    }
    --q.active;
    q.wake.notify_all();
}

void ServiceDiscovery::Start() {
    if (poller_.joinable()) return;
    Refresh();
    std::lock_guard lock(inbox_->mutex);
    if (inbox_->stopping) return;
    poller_ = std::thread([this] { Poll(); });
    ++inbox_->active;
    if (source_.watch) {
        watcher_ = std::thread([this] { WatchLoop(); });
        ++inbox_->active;
    }
}

void ServiceDiscovery::RequestStop() {
    std::lock_guard lock(inbox_->mutex);
    inbox_->stopping = true;
    inbox_->wake.notify_all();
}

bool ServiceDiscovery::WaitStopped(std::chrono::steady_clock::time_point end) {
    std::unique_lock lock(inbox_->mutex);
    return inbox_->wake.wait_until(lock, end,
                                   [&] { return inbox_->active == 0; });
}

ServiceDiscovery::~ServiceDiscovery() {
    RequestStop();
    if (poller_.joinable()) poller_.join();
    if (watcher_.joinable()) watcher_.join();
}

}  // namespace mooncake::moonindex
