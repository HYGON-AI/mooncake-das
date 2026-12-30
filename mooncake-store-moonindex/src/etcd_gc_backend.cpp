#include "moonindex/etcd_gc_backend.h"

#include <chrono>
#include <cstdlib>
#include <list>
#include <memory>
#include <sstream>
#include <stdexcept>
#include <utility>

#include <glog/logging.h>
#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>
#else
#include <json/json.h>
#endif
#include <libetcd_wrapper.h>
#include <ylt/coro_rpc/coro_rpc_client.hpp>

#include "moonindex/rpc_contract.h"

namespace mooncake::moonindex {
namespace {

constexpr int kGrantRevokeTimeoutMs = 2000;

std::string PrefixRangeEnd(std::string prefix) {
    for (size_t i = prefix.size(); i > 0; --i) {
        const auto byte = static_cast<unsigned char>(prefix[i - 1]);
        if (byte < 0xFF) {
            prefix[i - 1] = static_cast<char>(byte + 1);
            prefix.resize(i);
            return prefix;
        }
    }
    return std::string(1, '\0');
}

bool ParseJson(const std::string& raw, Json::Value& out) {
    Json::CharReaderBuilder builder;
    std::string errs;
    std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
    return reader->parse(raw.data(), raw.data() + raw.size(), &out, &errs);
}

bool SplitHostPort(const std::string& server_id, std::string& host,
                   std::string& port) {
    if (server_id.empty()) {
        return false;
    }
    if (server_id.front() == '[') {
        const size_t close = server_id.find(']');
        if (close == std::string::npos || close + 2 >= server_id.size() ||
            server_id[close + 1] != ':') {
            return false;
        }
        host = server_id.substr(1, close - 1);
        port = server_id.substr(close + 2);
        return !host.empty() && !port.empty();
    }
    const size_t colon = server_id.rfind(':');
    if (colon == std::string::npos || colon == 0 ||
        colon + 1 >= server_id.size()) {
        return false;
    }
    host = server_id.substr(0, colon);
    port = server_id.substr(colon + 1);
    return true;
}

}  // namespace

// Keep GC independent of the hardware-sized global RPC executor. A connection
// is checked out exclusively, with no lock held across connect or call.
struct EtcdGcBackend::PeerPool {
    using Client = std::unique_ptr<coro_rpc::coro_rpc_client>;
    struct Entry {
        std::string address;
        ServerEpoch epoch;
        Client client;
    };

    static constexpr size_t kMaxIdle = 128;
    std::shared_ptr<coro_io::io_context_pool> io =
        coro_io::create_io_context_pool(2);
    std::mutex mutex;
    std::list<Entry> idle;

    ~PeerPool() {
        // Client destruction schedules socket close on the owning executor.
        idle.clear();
        io->stop();
    }

    Client Take(const std::string& address, const ServerEpoch& epoch) {
        std::lock_guard lock(mutex);
        for (auto it = idle.begin(); it != idle.end(); ++it) {
            if (it->address != address) continue;
            auto entry = std::move(*it);
            idle.erase(it);
            if (entry.epoch == epoch && !entry.client->has_closed()) {
                return std::move(entry.client);
            }
            break;
        }
        return {};
    }

    void Put(const std::string& address, const ServerEpoch& epoch,
             Client client) {
        std::lock_guard lock(mutex);
        // A concurrent call may already have returned a newer connection.
        for (const auto& entry : idle) {
            if (entry.address == address) return;
        }
        idle.push_front({address, epoch, std::move(client)});
        if (idle.size() > kMaxIdle) idle.pop_back();
    }

    template <auto Method, typename Req, typename Resp>
    Resp Invoke(const std::string& target, const Req& request,
                std::chrono::milliseconds timeout,
                const std::function<bool()>& can_send = {});
};

template <auto Method, typename Req, typename Resp>
Resp EtcdGcBackend::PeerPool::Invoke(const std::string& target,
                                     const Req& request,
                                     std::chrono::milliseconds timeout,
                                     const std::function<bool()>& can_send) {
    std::string host;
    std::string port;
    if (!SplitHostPort(target, host, port)) {
        Resp resp{};
        resp.status = ErrorCode::INVALID_PARAMS;
        return resp;
    }
    try {
        using Clock = std::chrono::steady_clock;
        const auto deadline = Clock::now() + timeout;
        auto client = Take(target, request.target_epoch);
        const auto remaining = [&] {
            return std::chrono::duration_cast<std::chrono::milliseconds>(
                deadline - Clock::now());
        };
        if (!client) {
            auto* executor = io->get_executor();
            client = std::make_unique<coro_rpc::coro_rpc_client>(executor);
            const auto budget = remaining();
            if (budget.count() <= 0) return {ErrorCode::DFS_NETWORK_TIMEOUT};
            const auto ec = async_simple::coro::syncAwait(
                client->connect(host, port, budget));
            if (ec == coro_rpc::errc::timed_out || Clock::now() >= deadline) {
                return {ErrorCode::DFS_NETWORK_TIMEOUT};
            }
            if (ec != coro_rpc::errc::ok) {
                return {ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS};
            }
        }
        if (can_send && !can_send()) {
            return {ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS};
        }
        const auto budget = remaining();
        if (budget.count() <= 0) return {ErrorCode::DFS_NETWORK_TIMEOUT};
        auto reply = async_simple::coro::syncAwait(
            client->template call_for<Method>(budget, request));
        if (Clock::now() >= deadline) return {ErrorCode::DFS_NETWORK_TIMEOUT};
        if (!reply.has_value()) {
            Resp resp{};
            resp.status = reply.error().code == coro_rpc::errc::timed_out
                              ? ErrorCode::DFS_NETWORK_TIMEOUT
                              : ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
            return resp;
        }
        // Discard broken clients without replaying an ambiguous request.
        Put(target, request.target_epoch, std::move(client));
        return std::move(reply.value());
    } catch (const std::exception& e) {
        LOG(WARNING) << "MoonIndex GC peer RPC failed, target=" << target
                     << " error=" << e.what();
        Resp resp{};
        resp.status = ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        return resp;
    }
}

EtcdGcBackend::EtcdGcBackend(const ServerConfig& config, std::string cluster_id)
    : ttl_s_((config.server_lease_ttl_ms + 999LL) / 1000),
      config_(config),
      leader_key_("/moonindex/" + cluster_id + "/gc_leader"),
      servers_prefix_("/moonindex/" + cluster_id + "/servers/"),
      epochs_prefix_("/moonindex/" + cluster_id + "/epochs/") {
    if (cluster_id.empty()) {
        throw std::invalid_argument("Invalid cluster_id for EtcdGcBackend");
    }
    peers_ = std::make_unique<PeerPool>();
}

EtcdGcBackend::~EtcdGcBackend() { ReleaseLeader(); }

std::optional<GcLeaderInfo> EtcdGcBackend::GetLeader() const {
    char* raw_val = nullptr;
    int val_size = 0;
    GoInt64 create_rev = 0;
    char* err = nullptr;
    const int rc = EtcdStoreGetWrapper(
        const_cast<char*>(leader_key_.data()),
        static_cast<int>(leader_key_.size()), &raw_val, &val_size, &create_rev,
        &err);
    std::free(err);
    if (rc != 0 || raw_val == nullptr || val_size <= 0 || create_rev <= 0) {
        std::free(raw_val);
        return std::nullopt;
    }
    const std::string payload(raw_val, static_cast<size_t>(val_size));
    std::free(raw_val);

    Json::Value root;
    if (!ParseJson(payload, root) || !root.isObject() ||
        !root["server_id"].isString() || !root["server_epoch"].isString()) {
        return std::nullopt;
    }
    const auto epoch = ParseServerEpoch(root["server_epoch"].asString());
    if (!epoch) {
        return std::nullopt;
    }
    GcLeaderInfo info{
        .leader_term = static_cast<uint64_t>(create_rev),
        .server_id = root["server_id"].asString(),
        .server_epoch = *epoch,
    };
    return info.IsValid() ? std::optional<GcLeaderInfo>(std::move(info))
                          : std::nullopt;
}

std::optional<GcLeaderLease> EtcdGcBackend::TryAcquireLeader(
    const std::string& server_id, const ServerEpoch& epoch) {
    const auto uuid = FormatServerEpoch(epoch);
    if (!uuid || server_id.empty()) {
        return std::nullopt;
    }
    std::lock_guard<std::mutex> lock(mutex_);
    if (lease_id_ != 0 && active_term_ != 0) {
        return std::nullopt;
    }

    int64_t lease = 0;
    int64_t ttl = ttl_s_;
    if (EtcdStoreLeaseStep(MC_LEASE_GRANT, &lease, &ttl,
                           kGrantRevokeTimeoutMs) != 0 ||
        lease == 0) {
        return std::nullopt;
    }

    Json::Value payload;
    payload["server_id"] = server_id;
    payload["server_epoch"] = *uuid;
    Json::StreamWriterBuilder writer;
    writer["indentation"] = "";
    std::string value = Json::writeString(writer, payload);

    GoInt64 create_rev = 0;
    char* err = nullptr;
    const int rc = EtcdStoreCreateWithLeaseWrapper(
        const_cast<char*>(leader_key_.data()),
        static_cast<int>(leader_key_.size()), value.data(),
        static_cast<int>(value.size()), lease, &create_rev, &err);
    std::free(err);
    if (rc != 0 || create_rev <= 0) {
        int64_t dummy_ttl = 0;
        (void)EtcdStoreLeaseStep(MC_LEASE_REVOKE, &lease, &dummy_ttl,
                                 kGrantRevokeTimeoutMs);
        return std::nullopt;
    }

    lease_id_ = lease;
    active_term_ = static_cast<uint64_t>(create_rev);
    active_value_ = std::move(value);
    return GcLeaderLease{active_term_, std::chrono::seconds(ttl)};
}

std::optional<GcLeaderLease> EtcdGcBackend::RenewLeader(uint64_t term) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (lease_id_ == 0 || active_term_ != term || active_value_.empty()) {
        return std::nullopt;
    }
    int64_t ttl = 0;
    const int timeout = config_.gc_lease_renew_timeout_ms;
    if (EtcdStoreLeaseStep(MC_LEASE_RENEW, &lease_id_, &ttl, timeout) != 0 ||
        EtcdStoreOwnerTxn(MC_OWNER_CHECK, lease_id_, timeout,
                          const_cast<char*>(leader_key_.data()),
                          active_value_.data(), nullptr, nullptr,
                          nullptr) != 0) {
        return std::nullopt;
    }
    return GcLeaderLease{term, std::chrono::seconds(ttl)};
}

void EtcdGcBackend::ReleaseLeader() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (lease_id_ == 0) return;
    // This lease owns only gc_leader. MC_OWNER_DELETE requires two keys.
    int64_t dummy_ttl = 0;
    (void)EtcdStoreLeaseStep(MC_LEASE_REVOKE, &lease_id_, &dummy_ttl,
                             kGrantRevokeTimeoutMs);
    lease_id_ = 0;
    active_term_ = 0;
    active_value_.clear();
}

bool EtcdGcBackend::ListOnlineMembers(std::vector<GcOnlineMember>& out) const {
    out.clear();
    const std::string end = PrefixRangeEnd(servers_prefix_);
    char* json_raw = nullptr;
    int json_size = 0;
    long long rev = 0;
    char* err = nullptr;
    const int rc = EtcdStoreGetRangeAsJsonWrapper(
        const_cast<char*>(servers_prefix_.data()),
        static_cast<int>(servers_prefix_.size()),
        const_cast<char*>(end.data()), static_cast<int>(end.size()), 0,
        &json_raw, &json_size, &rev, &err);
    std::free(err);
    if (rc != 0 || json_raw == nullptr || json_size < 0) {
        std::free(json_raw);
        return false;
    }
    const std::string raw(json_raw, static_cast<size_t>(json_size));
    std::free(json_raw);

    Json::Value arr;
    if (!ParseJson(raw, arr) || !arr.isArray()) {
        return false;
    }
    for (const auto& entry : arr) {
        if (!entry.isObject() || !entry["key"].isString() ||
            !entry["value"].isString()) {
            continue;
        }
        const std::string key = entry["key"].asString();
        if (!key.starts_with(servers_prefix_) ||
            key.size() <= servers_prefix_.size()) {
            continue;
        }
        Json::Value val;
        if (!ParseJson(entry["value"].asString(), val) || !val.isObject() ||
            !val["server_epoch"].isString() || !val["state"].isString()) {
            continue;
        }
        const auto epoch = ParseServerEpoch(val["server_epoch"].asString());
        if (!epoch) {
            continue;
        }
        out.push_back(GcOnlineMember{
            .server_id = key.substr(servers_prefix_.size()),
            .server_epoch = *epoch,
            .ready = (val["state"].asString() == "READY"),
        });
    }
    return true;
}

bool EtcdGcBackend::ListOnlineEpochs(std::set<ServerEpoch>& out) const {
    out.clear();
    const std::string end = PrefixRangeEnd(epochs_prefix_);
    char* json_raw = nullptr;
    int json_size = 0;
    long long rev = 0;
    char* err = nullptr;
    const int rc = EtcdStoreGetRangeAsJsonWrapper(
        const_cast<char*>(epochs_prefix_.data()),
        static_cast<int>(epochs_prefix_.size()),
        const_cast<char*>(end.data()), static_cast<int>(end.size()), 0,
        &json_raw, &json_size, &rev, &err);
    std::free(err);
    if (rc != 0 || json_raw == nullptr || json_size < 0) {
        std::free(json_raw);
        return false;
    }
    const std::string raw(json_raw, static_cast<size_t>(json_size));
    std::free(json_raw);

    Json::Value arr;
    if (!ParseJson(raw, arr) || !arr.isArray()) {
        return false;
    }
    for (const auto& entry : arr) {
        if (!entry.isObject() || !entry["key"].isString()) {
            continue;
        }
        const std::string key = entry["key"].asString();
        if (!key.starts_with(epochs_prefix_)) {
            continue;
        }
        const auto parsed = ParseServerEpoch(key.substr(epochs_prefix_.size()));
        if (parsed) {
            out.insert(*parsed);
        }
    }
    return true;
}

bool EtcdGcBackend::CheckEpochExists(const ServerEpoch& epoch,
                                     bool& exists_out) const {
    exists_out = false;
    const auto uuid = FormatServerEpoch(epoch);
    if (!uuid) {
        return false;
    }
    const std::string key = epochs_prefix_ + *uuid;
    char* val = nullptr;
    int val_size = 0;
    GoInt64 rev = 0;
    char* err = nullptr;
    const int rc = EtcdStoreGetWrapper(const_cast<char*>(key.data()),
                                       static_cast<int>(key.size()), &val,
                                       &val_size, &rev, &err);
    std::free(val);
    std::free(err);
    if (rc == 0) {
        exists_out = true;
        return true;
    }
    if (rc == -2) {
        exists_out = false;
        return true;
    }
    return false;
}

ReportBucketSummaryResponse EtcdGcBackend::SendReportRpc(
    const std::string& target, const ReportBucketSummaryRequest& request) {
    return peers_
        ->Invoke<&MoonIndexRpcContract::ReportBucketSummary,
                 ReportBucketSummaryRequest, ReportBucketSummaryResponse>(
            target, request,
            std::chrono::milliseconds(config_.Current().gc_peer_timeout_ms));
}

ApplyEvictionPolicyResponse EtcdGcBackend::SendPolicyRpc(
    const std::string& target, const ApplyEvictionPolicyRequest& request,
    const std::function<bool()>& can_send) {
    return peers_
        ->Invoke<&MoonIndexRpcContract::ApplyEvictionPolicy,
                 ApplyEvictionPolicyRequest, ApplyEvictionPolicyResponse>(
            target, request,
            std::chrono::milliseconds(config_.Current().gc_peer_timeout_ms),
            can_send);
}

void EtcdGcBackend::BindCoordinatorHooks(GcCoordinator::Hooks& hooks) {
    hooks.get_leader = [this] { return GetLeader(); };
    hooks.try_acquire_leader = [this](const std::string& sid,
                                      const ServerEpoch& ep) {
        return TryAcquireLeader(sid, ep);
    };
    hooks.renew_leader = [this](uint64_t term) { return RenewLeader(term); };
    hooks.release_leader = [this] { ReleaseLeader(); };
    hooks.list_online_members = [this](std::vector<GcOnlineMember>& out) {
        return ListOnlineMembers(out);
    };
    hooks.send_report = [this](const auto& target, const auto& req) {
        return SendReportRpc(target, req);
    };
    hooks.send_policy = [this](const auto& target, const auto& req,
                               const auto& can_send) {
        return SendPolicyRpc(target, req, can_send);
    };
}

}  // namespace mooncake::moonindex
