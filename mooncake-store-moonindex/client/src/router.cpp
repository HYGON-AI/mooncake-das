#include "moonindex/router.h"

#include <algorithm>
#include <stdexcept>

#include "random.h"

namespace mooncake::moonindex {

ServerRouter::ServerRouter(Factory factory) : factory_(std::move(factory)) {
    if (!factory_) throw std::invalid_argument("Missing channel factory");
}

void ServerRouter::Start(std::string cluster, ServiceDiscovery::Range range) {
    if (discovery_) throw std::logic_error("Discovery already started");
    auto discovery = std::make_unique<ServiceDiscovery>(
        std::move(cluster), std::move(range),
        [this](const auto& members) { Update(members); });
    discovery->Start();
    discovery_ = std::move(discovery);
}

// Only the discovery worker calls Update. Channel construction and probing
// are outside the lock used by business requests.
void ServerRouter::Update(const std::vector<Member>& members) {
    std::vector<Handle> previous;
    {
        std::lock_guard lock(mutex_);
        previous = targets_;
    }
    std::vector<Handle> next;
    for (const auto& member : members) {
        if (member.state != Member::READY) continue;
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
        if (excluded && existing->channel->Probe()) {
            // A late error from a pre-probe call cannot undo recovery.
            next.push_back(
                std::make_shared<Target>(Target{member, existing->channel}));
        } else {
            next.push_back(existing);
        }
    }
    std::vector<Handle> ready;
    ready.reserve(next.size());
    std::lock_guard lock(mutex_);
    for (const auto& target : next) {
        if (!target->excluded) ready.push_back(target);
    }
    targets_.swap(next);
    ready_.swap(ready);
}

ServerRouter::Handle ServerRouter::Pick() {
    std::lock_guard lock(mutex_);
    if (ready_.empty()) return {};
    return ready_[randomIndex(ready_.size())];
}

void ServerRouter::Exclude(const Handle& target) {
    std::lock_guard lock(mutex_);
    target->excluded = true;
    std::erase(ready_, target);
}

}  // namespace mooncake::moonindex
