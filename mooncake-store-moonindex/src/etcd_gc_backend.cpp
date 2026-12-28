#include "moonindex/etcd_gc_backend.h"

#include <chrono>
#include <cstdlib>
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

constexpr int kEtcdRpcTimeoutMs = 2000;
constexpr auto kPeerRpcTimeout = std::chrono::milliseconds(2000);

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

template <auto Method, typename Req, typename Resp>
Resp InvokePeerRpc(const std::string& target_server_id, const Req& request) {
    std::string host;
    std::string port;
    if (!SplitHostPort(target_server_id, host, port)) {
        Resp resp{};
        resp.status = ErrorCode::INVALID_PARAMS;
        return resp;
    }
    try {
        coro_rpc::coro_rpc_client client;
        const auto ec =
            async_simple::coro::syncAwait(client.connect(host, port));
        if (ec != coro_rpc::errc::ok) {
            Resp resp{};
            resp.status = ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
            return resp;
        }
        auto reply = async_simple::coro::syncAwait(
            client.call_for<Method>(kPeerRpcTimeout, request));
        if (!reply.has_value()) {
            Resp resp{};
            resp.status = reply.error().code == coro_rpc::errc::timed_out
                              ? ErrorCode::DFS_NETWORK_TIMEOUT
                              : ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
            return resp;
        }
        return std::move(reply.value());
    } catch (const std::exception& e) {
        LOG(WARNING) << "MoonIndex GC peer RPC failed, target="
                     << target_server_id << " error=" << e.what();
        Resp resp{};
        resp.status = ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        return resp;
    }
}

}  // namespace

EtcdGcBackend::EtcdGcBackend(const ServerConfig& config, std::string cluster_id)
    : ttl_s_((config.server_lease_ttl_ms + 999LL) / 1000),
      leader_key_("/moonindex/" + cluster_id + "/gc_leader"),
      servers_prefix_("/moonindex/" + cluster_id + "/servers/"),
      epochs_prefix_("/moonindex/" + cluster_id + "/epochs/") {
    if (cluster_id.empty()) {
        throw std::invalid_argument("Invalid cluster_id for EtcdGcBackend");
    }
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

std::optional<uint64_t> EtcdGcBackend::TryAcquireLeader(
    const std::string& server_id, const ServerEpoch& epoch) {
    const auto uuid = FormatServerEpoch(epoch);
    if (!uuid || server_id.empty()) {
        return std::nullopt;
    }
    std::lock_guard<std::mutex> lock(mutex_);
    if (lease_id_ != 0 && active_term_ != 0) {
        return active_term_;
    }

    int64_t lease = 0;
    int64_t ttl = ttl_s_;
    if (EtcdStoreLeaseStep(MC_LEASE_GRANT, &lease, &ttl, kEtcdRpcTimeoutMs) !=
            0 ||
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
                                 kEtcdRpcTimeoutMs);
        return std::nullopt;
    }

    lease_id_ = lease;
    active_term_ = static_cast<uint64_t>(create_rev);
    active_value_ = std::move(value);
    return active_term_;
}

bool EtcdGcBackend::RenewLeader(uint64_t term) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (lease_id_ == 0 || active_term_ != term || active_value_.empty()) {
        return false;
    }
    int64_t ttl = 0;
    if (EtcdStoreLeaseStep(MC_LEASE_RENEW, &lease_id_, &ttl,
                           kEtcdRpcTimeoutMs) != 0) {
        lease_id_ = 0;
        active_term_ = 0;
        active_value_.clear();
        return false;
    }
    const int check = EtcdStoreOwnerTxn(
        MC_OWNER_CHECK, lease_id_, kEtcdRpcTimeoutMs,
        const_cast<char*>(leader_key_.data()), active_value_.data(), nullptr,
        nullptr, nullptr);
    if (check != 0) {
        lease_id_ = 0;
        active_term_ = 0;
        active_value_.clear();
        return false;
    }
    return true;
}

void EtcdGcBackend::ReleaseLeader() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (lease_id_ == 0) {
        return;
    }
    if (!active_value_.empty()) {
        (void)EtcdStoreOwnerTxn(
            MC_OWNER_DELETE, lease_id_, kEtcdRpcTimeoutMs,
            const_cast<char*>(leader_key_.data()), active_value_.data(),
            nullptr, nullptr, nullptr);
    }
    int64_t dummy_ttl = 0;
    (void)EtcdStoreLeaseStep(MC_LEASE_REVOKE, &lease_id_, &dummy_ttl,
                             kEtcdRpcTimeoutMs);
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
    const std::string& target_server_id,
    const ReportBucketSummaryRequest& request) {
    return InvokePeerRpc<&MoonIndexRpcContract::ReportBucketSummary,
                         ReportBucketSummaryRequest,
                         ReportBucketSummaryResponse>(target_server_id,
                                                      request);
}

ApplyEvictionPolicyResponse EtcdGcBackend::SendPolicyRpc(
    const std::string& target_server_id,
    const ApplyEvictionPolicyRequest& request) {
    return InvokePeerRpc<&MoonIndexRpcContract::ApplyEvictionPolicy,
                         ApplyEvictionPolicyRequest,
                         ApplyEvictionPolicyResponse>(target_server_id,
                                                      request);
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
    hooks.send_report = &EtcdGcBackend::SendReportRpc;
    hooks.send_policy = &EtcdGcBackend::SendPolicyRpc;
}

}  // namespace mooncake::moonindex
