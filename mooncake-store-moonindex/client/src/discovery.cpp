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

}  // namespace

ServiceDiscovery::ServiceDiscovery(std::string cluster, Range range,
                                   Publish publish)
    : prefix_("/moonindex/" + cluster + "/servers/"),
      range_(std::move(range)),
      publish_(std::move(publish)) {
    if (cluster.empty() || cluster.find('/') != cluster.npos || !range_ ||
        !publish_) {
        throw std::invalid_argument("Invalid MoonIndex discovery options");
    }
}

bool ServiceDiscovery::Refresh() {
    std::unique_lock lock(refresh_mutex_, std::try_to_lock);
    if (!lock) return false;
    auto end = prefix_;
    ++end.back();
    auto raw = range_(prefix_, end);
    Json::Value rows;
    if (!raw || !Parse(*raw, rows) || !rows.isArray()) return false;

    std::vector<Member> members;
    std::set<ServerEpoch> epochs;
    std::set<std::string> addresses;
    for (const auto& row : rows) {
        if (!row.isObject() || !row["key"].isString() ||
            !row["value"].isString())
            return false;
        const auto key = row["key"].asString();
        if (!key.starts_with(prefix_)) return false;
        auto address = Address(key.substr(prefix_.size()));
        Json::Value value;
        if (!address || !addresses.insert(*address).second ||
            !Parse(row["value"].asString(), value) || !value.isObject() ||
            !value["server_epoch"].isString() || !value["state"].isString())
            return false;
        auto epoch = ParseServerEpoch(value["server_epoch"].asString());
        if (!epoch || !epochs.insert(*epoch).second) return false;
        auto state = value["state"].asString();
        Member member{*address, *epoch, Member::STARTING};
        if (state == "READY") {
            member.state = Member::READY;
        } else if (state == "DRAINING") {
            member.state = Member::DRAINING;
        } else if (state != "STARTING") {
            return false;
        }
        members.push_back(std::move(member));
    }
    std::sort(members.begin(), members.end(),
              [](auto& a, auto& b) { return a.address < b.address; });
    publish_(members);
    return true;
}

void ServiceDiscovery::Start() {
    using namespace std::chrono;
    std::lock_guard lock(mutex_);
    if (worker_.joinable()) return;
    Refresh();
    worker_ = std::thread([this] {
        auto next = steady_clock::now() + milliseconds(randomIndex(30000));
        std::unique_lock guard(mutex_);
        while (!wake_.wait_until(guard, next, [this] { return stop_; })) {
            guard.unlock();
            try {
                Refresh();
            } catch (const std::exception&) {
                // A failed Range or channel setup must not clear membership.
            }
            do {
                next += seconds(30);
            } while (next <= steady_clock::now());
            guard.lock();
        }
    });
}

void ServiceDiscovery::RequestStop() {
    {
        std::lock_guard lock(mutex_);
        stop_ = true;
    }
    wake_.notify_one();
}

ServiceDiscovery::~ServiceDiscovery() {
    RequestStop();
    if (worker_.joinable()) worker_.join();
}

}  // namespace mooncake::moonindex
