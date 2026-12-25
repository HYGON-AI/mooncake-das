#include "moonindex/router.h"

#include <algorithm>
#include <stdexcept>
#include <glog/logging.h>

#include "random.h"

namespace mooncake::moonindex {

// The canonical UUID is a big-endian pair, unlike Store client ID text.
UUID StoreEpoch(const ServerEpoch& bytes) {
    UUID epoch{};
    for (size_t i = 0; i < 8; ++i) {
        epoch.first = (epoch.first << 8) | bytes[i];
        epoch.second = (epoch.second << 8) | bytes[i + 8];
    }
    return epoch;
}

ServerEpoch ServerEpochBytes(const UUID& epoch) {
    ServerEpoch bytes{};
    for (size_t i = 0; i < 8; ++i) {
        bytes[7 - i] = static_cast<uint8_t>(epoch.first >> (8 * i));
        bytes[15 - i] = static_cast<uint8_t>(epoch.second >> (8 * i));
    }
    return bytes;
}

ServerRouter::ServerRouter(Factory factory) : factory_(std::move(factory)) {
    if (!factory_) throw std::invalid_argument("Missing channel factory");
}

ServerRouter::~ServerRouter() { (void)Shutdown(); }

bool ServerRouter::Shutdown(std::chrono::milliseconds timeout) {
    {
        std::lock_guard lock(mutex_);
        stopping_ = true;
        if (discovery_) discovery_->RequestStop();
    }
    // Includes retired handles, probes, and a Range already in progress.
    if (!drain_.drain_for(timeout)) {
        LOG(WARNING) << "MoonIndex router drain timed out after "
                     << timeout.count() << " ms";
        return false;
    }
    std::call_once(cleanup_, [this] {
        std::unique_ptr<ServiceDiscovery> discovery;
        std::vector<Handle> retired;
        {
            std::lock_guard lock(mutex_);
            discovery = std::move(discovery_);
            retired.swap(targets_);
            ready_.clear();
            origins_.clear();
        }
        // Join and release channel references outside the routing lock.
        discovery.reset();
        factory_ = {};
    });
    return true;
}

void ServerRouter::Start(std::string cluster, ServiceDiscovery::Range range) {
    if (!range) throw std::invalid_argument("Missing discovery range");
    RpcDrainGuard::ScopedCall setup(drain_);
    if (!setup.ok()) throw std::logic_error("Router stopped");
    {
        std::lock_guard lock(mutex_);
        if (discovery_) throw std::logic_error("Discovery already started");
    }
    auto refresh = [this, range = std::move(range)](
                       const auto& begin,
                       const auto& end) -> std::optional<std::string> {
        RpcDrainGuard::ScopedCall call(drain_);
        if (!call.ok()) return std::nullopt;
        return range(begin, end);
    };
    auto discovery = std::make_unique<ServiceDiscovery>(
        std::move(cluster), std::move(refresh),
        [this](const auto& members) { Update(members); });
    discovery->Start();
    std::lock_guard lock(mutex_);
    if (stopping_) return;
    if (discovery_) throw std::logic_error("Discovery already started");
    discovery_ = std::move(discovery);
}

// Only the discovery worker calls Update. Channel construction and probing
// are outside the lock used by business requests.
void ServerRouter::Update(const std::vector<Member>& members) {
    RpcDrainGuard::ScopedCall call(drain_);
    if (!call.ok()) return;
    std::vector<Handle> previous;
    {
        std::lock_guard lock(mutex_);
        if (stopping_) return;
        previous = targets_;
    }
    std::vector<Handle> next;
    std::vector<std::pair<Handle, Handle>> replacements;
    for (const auto& member : members) {
        if (member.state == Member::STARTING) continue;
        auto it = std::find_if(
            previous.begin(), previous.end(), [&](const Handle& old) {
                return old->member.address == member.address &&
                       old->member.epoch == member.epoch;
            });
        if (it == previous.end()) {
            auto channel = factory_(member);
            if (channel) {
                next.push_back(std::make_shared<Target>(
                    Target{member, std::move(channel)}));
            }
            continue;
        }
        const auto& existing = *it;
        bool excluded;
        {
            std::lock_guard lock(mutex_);
            excluded = existing->excluded;
        }
        const bool recovered = excluded && member.state == Member::READY &&
                               existing->channel->Probe();
        if (recovered || member.state != existing->member.state) {
            // A late error from a pre-probe call cannot undo recovery.
            next.push_back(std::make_shared<Target>(
                Target{member, existing->channel, excluded && !recovered}));
            replacements.emplace_back(existing, next.back());
        } else {
            next.push_back(existing);
        }
    }
    std::vector<Handle> ready;
    ready.reserve(next.size());
    std::lock_guard lock(mutex_);
    if (stopping_) return;
    for (const auto& [old, replacement] : replacements) {
        replacement->observed = old->observed;
    }
    for (const auto& target : next) {
        if (!target->excluded && target->member.state == Member::READY) {
            ready.push_back(target);
        }
    }
    targets_.swap(next);
    ready_.swap(ready);
}

ServerRouter::Handle ServerRouter::SelectTarget() {
    std::lock_guard lock(mutex_);
    if (stopping_ || ready_.empty()) return {};
    return ready_[randomIndex(ready_.size())];
}

bool ServerRouter::BindOwner(const Handle& source, const UUID& epoch) {
    RpcDrainGuard::ScopedCall call(drain_);
    if (!call.ok() || !source || epoch == UUID{}) return false;
    const auto& addr = source->member.address;
    const auto bytes = ServerEpochBytes(epoch);
    Handle observed;
    if (bytes != source->member.epoch) {
        std::lock_guard lock(mutex_);
        observed = source->observed;
        if (observed && observed->member.epoch != bytes) return false;
    }
    if (bytes != source->member.epoch && !observed) {
        // Construct outside the lock. Recheck the snapshot before publishing.
        Member actual{addr, bytes, Member::READY};
        auto channel = factory_(actual);
        if (!channel) return false;
        observed = std::make_shared<Target>(
            Target{std::move(actual), std::move(channel)});
    }
    std::lock_guard lock(mutex_);
    Handle current;
    for (const auto& t : targets_) {
        if (t->member.address == addr) current = t;
        if (t->member.epoch == bytes && t->member.address != addr) {
            return false;
        }
    }
    if (!current) return false;
    if (current->observed) {
        return current->observed->member.epoch == bytes;
    }
    if (current->member.epoch != bytes &&
        current->member.epoch != source->member.epoch) {
        return false;
    }
    auto [it, added] = origins_.try_emplace(epoch, addr);
    if (!added && it->second != addr) return false;
    if (current->member.epoch != bytes) current->observed = observed;
    return true;
}

ServerRouter::Handle ServerRouter::FindOwner(const UUID& epoch, bool report) {
    if (epoch == UUID{}) return {};
    const auto bytes = ServerEpochBytes(epoch);
    std::lock_guard lock(mutex_);
    if (stopping_) return {};
    Handle owner;
    for (const auto& t : targets_) {
        const auto& route = t->observed ? t->observed : t;
        if (route->member.epoch != bytes) continue;
        if (owner || (report && (t->member.state != Member::READY ||
                                 t->excluded || route->excluded))) {
            return {};
        }
        owner = route;
    }
    if (!owner) return {};
    auto it = origins_.try_emplace(epoch, owner->member.address).first;
    return it->second == owner->member.address ? owner : nullptr;
}

void ServerRouter::Exclude(const Handle& target) {
    std::lock_guard lock(mutex_);
    target->excluded = true;
    std::erase(ready_, target);
}

}  // namespace mooncake::moonindex
