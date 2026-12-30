#pragma once

#include <string>

#ifdef STORE_USE_JEMALLOC
#include <jemalloc/jemalloc.h>
#include <sys/types.h>

#include <cstddef>
#include <cstdint>
#include <sstream>
#endif

namespace mooncake {

// Only executable entry points that link jemalloc may call mallctl.
#ifdef STORE_USE_JEMALLOC
template <typename T>
inline bool ReadJemallocKnob(const char* name, T& value) {
    size_t size = sizeof(value);
    return mallctl(name, &value, &size, nullptr, 0) == 0;
}

// Sample once before starting workers. Advancing the stats epoch can take
// allocator locks, so keep this out of request and periodic logging paths.
inline std::string JemallocStartupStatus() {
    const char* version = nullptr;
    const bool version_ok = ReadJemallocKnob("version", version);
    bool background = false;
    const bool has_background =
        ReadJemallocKnob("background_thread", background);
    uint64_t epoch = 1;
    size_t threads = 0;
    const bool has_threads =
        mallctl("epoch", nullptr, nullptr, &epoch, sizeof(epoch)) == 0 &&
        ReadJemallocKnob("stats.background_thread.num_threads", threads);

    // Decay knobs are signed. -1 disables purging.
    const auto decay = [](const char* name) {
        ssize_t ms = 0;
        return ReadJemallocKnob(name, ms) ? std::to_string(ms) : "unknown";
    };
    std::ostringstream out;
    out << "jemalloc " << (version_ok && version ? version : "unknown")
        << ", background_thread="
        << (has_background ? (background ? "on" : "off") : "unknown")
        << ", background_threads="
        << (has_threads ? std::to_string(threads) : "unknown")
        << ", dirty_decay_ms=" << decay("opt.dirty_decay_ms")
        << ", muzzy_decay_ms=" << decay("opt.muzzy_decay_ms");
    return out.str();
}
#else
inline std::string JemallocStartupStatus() {
    return "jemalloc disabled at build time";
}
#endif

}  // namespace mooncake
