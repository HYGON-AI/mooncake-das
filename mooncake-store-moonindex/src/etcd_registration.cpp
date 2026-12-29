#include "moonindex/etcd_registration.h"

#include <arpa/inet.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <thread>

#include <libetcd_wrapper.h>

#include "moonindex/rpc_server.h"

namespace mooncake::moonindex {
namespace {

using Clock = ServerLifecycle::Clock;
using Stage = ServerLifecycle::Stage;
using Result = ServerLifecycle::Result;
using Ms = std::chrono::milliseconds;
using Time = Clock::time_point;
using Tick = Clock::duration::rep;

constexpr Tick kInactive = 0;
constexpr Tick kLost = -1;

Result Outcome(int code) {
    if (code == 0) return Result::Confirmed;
    if (code == -2) return Result::Rejected;
    return Result::Unknown;
}

void Connect(const std::string& endpoints) {
    // The existing Go client is process-wide. Do not reset another client
    // or silently reuse a different deployment.
    static const std::string connected = [&] {
        char* error = nullptr;
        const int rc =
            NewStoreEtcdClient(const_cast<char*>(endpoints.c_str()), &error);
        std::free(error);
        if (rc != 0) throw std::runtime_error("Cannot initialize etcd");
        return endpoints;
    }();
    if (connected != endpoints) {
        throw std::invalid_argument("Different etcd endpoints in one process");
    }
}

}  // namespace

std::string CanonicalListenIp(const std::string& ip) {
    in6_addr bytes{};
    char text[INET6_ADDRSTRLEN];
    const bool v6 = ip.find(':') != ip.npos;
    const int family = v6 ? AF_INET6 : AF_INET;
    if (ip.find('\0') != ip.npos ||
        inet_pton(family, ip.c_str(), &bytes) != 1 ||
        IN6_IS_ADDR_UNSPECIFIED(&bytes) ||
        (v6 && IN6_IS_ADDR_V4MAPPED(&bytes)) ||
        !inet_ntop(family, &bytes, text, sizeof(text))) {
        throw std::invalid_argument("Expected a concrete RPC listen IP");
    }
    return text;
}

struct EtcdRegistration::Impl {
    Impl(const ServerConfig& config, const ServerEpoch& epoch,
         const std::string& cluster, const std::string& endpoints)
        : epoch(epoch),
          ttl_s((config.server_lease_ttl_ms + 999LL) / 1000),
          interval(config.keepalive_interval_ms),
          margin(config.lease_safety_margin_ms),
          timeout(config.registration_timeout_ms) {
        const auto uuid = FormatServerEpoch(epoch);
        if (!uuid || !config.Validate() || cluster.empty() ||
            cluster.size() > 128 ||
            cluster.find_first_not_of("abcdefghijklmnopqrstuvwxyz"
                                      "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
                                      "0123456789-_.") != cluster.npos ||
            endpoints.empty() || endpoints.find('\0') != endpoints.npos) {
            throw std::invalid_argument("Invalid etcd registration");
        }
        const auto prefix = "/moonindex/" + cluster + "/";
        epoch_key = prefix + "epochs/" + *uuid;
        server_key = prefix + "servers/";
        const auto record = "{\"server_epoch\":\"" + *uuid + "\",\"state\":\"";
        ready = record + "READY\"}";
        draining = record + "DRAINING\"}";
        Connect(endpoints);
    }

    // Only the registration owner and the renewal worker take this mutex.
    // RPC and watchdog threads can fence an expired deadline independently.
    const ServerEpoch epoch;
    const int64_t ttl_s;
    const Ms interval;
    const Ms margin;
    const Ms timeout;

    int Timeout(Time end) const {
        auto left = std::chrono::duration_cast<Ms>(end - Clock::now());
        return static_cast<int>(std::clamp(left, Ms{0}, timeout).count());
    }
    std::string epoch_key, server_key, address, ready, draining;
    std::atomic<Tick> cutoff{kInactive};
    std::timed_mutex mutex;
    std::condition_variable_any wake;
    std::thread worker;
    int64_t lease = 0;
    Time first_cutoff{};
    Time next_renewal{};
    std::optional<Stage> current;
    std::optional<Stage> uncertain;

    bool Valid() {
        Tick limit = cutoff.load();
        while (limit > kInactive) {
            if (Clock::now().time_since_epoch().count() < limit) return true;
            if (cutoff.compare_exchange_weak(limit, kLost)) return false;
        }
        return false;
    }

    Time Cutoff(Time sent, int64_t ttl) const {
        if (ttl <= 0) return sent;
        return sent + std::chrono::seconds(std::min(ttl, ttl_s)) - margin;
    }

    void Abort() {
        if (Valid()) cutoff.store(kLost);
        if (!worker.joinable()) return;
        {
            std::lock_guard lock(mutex);
            wake.notify_all();
        }
        worker.join();
    }

    Result Transaction(Stage stage, bool verify, Time end) {
        const int ms = Timeout(end);
        if (!ms) return Result::Unknown;
        char* expected = address.data();
        char* key = server_key.data();
        char* other = nullptr;
        char* next = nullptr;
        int action = verify ? MC_OWNER_CHECK : MC_OWNER_PUT_LAST;
        switch (stage) {
            case Stage::ClaimEpoch:
                key = nullptr;
                if (!verify) {
                    expected = nullptr;
                    next = address.data();
                }
                break;
            case Stage::Ready:
                if (verify) {
                    other = ready.data();
                } else {
                    next = ready.data();
                }
                break;
            case Stage::Draining:
                other = verify ? draining.data() : ready.data();
                if (!verify) next = draining.data();
                break;
            case Stage::Unregister:
                // Absence cannot tell us who performed a deletion.
                if (verify) return Result::Unknown;
                other = draining.data();
                action = MC_OWNER_DELETE;
                break;
            case Stage::Revoke: {
                if (verify) return Result::Unknown;
                int64_t ttl = 0;
                const int code =
                    EtcdStoreLeaseStep(MC_LEASE_REVOKE, &lease, &ttl, ms);
                return Outcome(code);
            }
        }
        const int result = EtcdStoreOwnerTxn(
            action, lease, ms, epoch_key.data(), expected, key, other, next);
        return Outcome(result);
    }

    void Renew() {
        std::unique_lock lock(mutex);
        auto finished = [&] {
            return !Valid() || current == Stage::Unregister;
        };
        while (!wake.wait_until(lock, next_renewal, finished)) {
            const auto sent = Clock::now();
            next_renewal = sent + interval;
            if (uncertain) continue;
            const auto old = cutoff.load();
            const Time end{Clock::duration(old)};
            int64_t ttl = 0;
            const auto code =
                EtcdStoreLeaseStep(MC_LEASE_RENEW, &lease, &ttl, Timeout(end));
            auto rc = Outcome(code);
            if (rc == Result::Confirmed && Valid()) {
                rc = Transaction(*current, true, end);
                if (rc == Result::Confirmed && Valid()) {
                    auto expected = old;
                    // A watchdog may have fenced us during either RPC.
                    const auto until = Cutoff(sent, ttl);
                    cutoff.compare_exchange_strong(
                        expected, until.time_since_epoch().count());
                }
            }
            if (rc == Result::Rejected) cutoff.store(kLost);
        }
    }

    bool Expected(Stage stage) const {
        if (uncertain) return false;
        switch (stage) {
            case Stage::ClaimEpoch:
                return !lease;
            case Stage::Ready:
                return current == Stage::ClaimEpoch;
            case Stage::Draining:
                return current == Stage::Ready;
            case Stage::Unregister:
                return current == Stage::Draining;
            case Stage::Revoke:
                return current == Stage::Unregister;
        }
        return false;
    }

    Result Advance(RpcServer& rpc, Stage stage, Time end, bool verify) {
        std::unique_lock lock(mutex, end);
        if (!lock || Clock::now() >= end) return Result::Unknown;
        if (rpc.local_epoch() != epoch || (!verify && !Expected(stage))) {
            return Result::Rejected;
        }
        if (stage == Stage::ClaimEpoch && !verify) {
            const auto port = rpc.port();
            if (!port) return Result::Rejected;
            const auto host = CanonicalListenIp(rpc.listen_address());
            address = host.find(':') == host.npos ? host : "[" + host + "]";
            address += ":" + std::to_string(port);
            server_key += address;
            const auto sent = Clock::now();
            int64_t ttl = ttl_s;
            if (EtcdStoreLeaseStep(MC_LEASE_GRANT, &lease, &ttl,
                                   Timeout(end)) != 0) {
                return Result::Rejected;
            }
            first_cutoff = Cutoff(sent, ttl);
            next_renewal = sent + interval;
        }
        const bool claiming = stage == Stage::ClaimEpoch && !current;
        if (!lease || (!claiming && !Valid())) {
            return Result::Rejected;
        }
        if (verify && stage != (uncertain ? uncertain : current)) {
            return Result::Unknown;
        }
        end = std::min(end, claiming ? first_cutoff
                                     : Time{Clock::duration(cutoff.load())});
        const auto rc = Transaction(stage, verify, end);
        if (rc == Result::Unknown) {
            if (!verify) uncertain = stage;
            return rc;
        }
        if (rc == Result::Rejected || (!claiming && !Valid()) ||
            Clock::now() >= end) {
            cutoff.store(kLost);
            return Result::Rejected;
        }
        uncertain.reset();
        current = stage;
        if (claiming) {
            cutoff.store(first_cutoff.time_since_epoch().count());
            worker = std::thread(&Impl::Renew, this);
        } else if (stage == Stage::Unregister) {
            wake.notify_all();
        } else if (stage == Stage::Revoke) {
            auto expected = cutoff.load();
            if (expected <= kInactive ||
                !cutoff.compare_exchange_strong(expected, kInactive)) {
                return Result::Rejected;
            }
        }
        return Result::Confirmed;
    }
};

EtcdRegistration::EtcdRegistration(const ServerConfig& config,
                                   const ServerEpoch& epoch,
                                   std::string cluster_id,
                                   std::string endpoints)
    : impl_(std::make_unique<Impl>(config, epoch, cluster_id, endpoints)) {}

EtcdRegistration::~EtcdRegistration() { impl_->Abort(); }

bool EtcdRegistration::LeaseValid() const { return impl_->Valid(); }

bool EtcdRegistration::Lost() const {
    return !impl_->Valid() && impl_->cutoff.load() == kLost;
}

ServerLifecycle::Hooks EtcdRegistration::Hooks(RpcServer& rpc) {
    return {[this, &rpc](Stage stage, Time end) {
                return impl_->Advance(rpc, stage, end, false);
            },
            [this, &rpc](Stage stage, Time end) {
                return impl_->Advance(rpc, stage, end, true);
            },
            [this] { impl_->Abort(); }, [this] { return LeaseValid(); }};
}

}  // namespace mooncake::moonindex
