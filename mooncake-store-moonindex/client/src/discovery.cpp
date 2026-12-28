#include "moonindex/discovery.h"

#include <arpa/inet.h>
#include <algorithm>
#include <charconv>
#include <memory>
#include <set>
#include <stdexcept>

#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>
#else
#include <json/json.h>
#endif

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

ServiceDiscovery::Source ServiceDiscovery::Polling(Range range) {
    if (!range) throw std::invalid_argument("Missing discovery range");
    return {[range = std::move(range)](
                const auto& begin, const auto& end) -> std::optional<Batch> {
        auto rows = range(begin, end);
        if (!rows) return std::nullopt;
        return Batch{0, std::move(*rows)};
    }};
}

ServiceDiscovery::ServiceDiscovery(std::string cluster, Range range,
                                   Publish publish)
    : ServiceDiscovery(
          std::move(cluster), Polling(std::move(range)),
          [publish](const auto& members, int64_t) { publish(members); }) {
    if (!publish) throw std::invalid_argument("Missing discovery callback");
}

ServiceDiscovery::ServiceDiscovery(std::string cluster, Source source,
                                   Commit commit)
    : prefix_("/moonindex/" + cluster + "/servers/"),
      source_(std::move(source)),
      commit_(std::move(commit)) {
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
    if (!batch || batch->revision < revision_) return false;
    Json::Value rows;
    if (!Parse(batch->rows, rows) || !rows.isArray()) return false;
    std::vector<Member> members;
    std::set<ServerEpoch> epochs;
    members.reserve(rows.size());
    for (const auto& row : rows) {
        if (!row.isObject() || !row["key"].isString() ||
            !row["value"].isString()) {
            return false;
        }
        auto key = row["key"].asString();
        if (!key.starts_with(prefix_)) return false;
        auto address = Address(key.substr(prefix_.size()));
        if (!address) return false;
        auto member = Decode(*address, row["value"].asString());
        if (!member || !epochs.insert(member->epoch).second) return false;
        members.push_back(std::move(*member));
    }
    std::sort(members.begin(), members.end(),
              [](auto& a, auto& b) { return a.address < b.address; });
    auto same = [](const Member& a, const Member& b) {
        return a.address == b.address;
    };
    if (std::adjacent_find(members.begin(), members.end(), same) !=
        members.end()) {
        return false;
    }
    commit_(members, batch->revision);
    revision_ = batch->revision;
    return true;
}

void ServiceDiscovery::Poll() {
    using namespace std::chrono;
    auto next = steady_clock::now() + source_.period;
    std::unique_lock lock(mutex_);
    while (!wake_.wait_until(lock, next, [this] { return stopping_; })) {
        lock.unlock();
        try {
            Refresh();
        } catch (const std::exception&) {
            // Keep the last complete snapshot until the next regular tick.
        }
        do {
            next += source_.period;
        } while (next <= steady_clock::now());
        lock.lock();
    }
    running_ = false;
    wake_.notify_all();
}

void ServiceDiscovery::Start() {
    if (poller_.joinable()) return;
    Refresh();
    std::lock_guard lock(mutex_);
    if (stopping_) return;
    poller_ = std::thread([this] { Poll(); });
    running_ = true;
}

void ServiceDiscovery::RequestStop() {
    std::lock_guard lock(mutex_);
    stopping_ = true;
    wake_.notify_all();
}

bool ServiceDiscovery::WaitStopped(std::chrono::steady_clock::time_point end) {
    std::unique_lock lock(mutex_);
    return wake_.wait_until(lock, end, [this] { return !running_; });
}

ServiceDiscovery::~ServiceDiscovery() {
    RequestStop();
    if (poller_.joinable()) poller_.join();
}

}  // namespace mooncake::moonindex
