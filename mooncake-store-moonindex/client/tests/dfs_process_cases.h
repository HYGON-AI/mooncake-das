#pragma once

#include <atomic>
#include <filesystem>
#include <functional>
#include <memory>
#include <string>

#include "client_service.h"
#include "crc32c.h"
#include "dfs_process_trace.h"

namespace mooncake::moonindex::test {

constexpr size_t kBytes = 128 * 1024;
void Check(bool ok, const std::string& message);
std::string Value(size_t index);

// Shared only by the two clients of a single test invocation.
struct Events {
    std::filesystem::path dir;
    void Signal(const std::string& name, const std::string& value = "ok");
    std::string Wait(const std::string& name);
};

struct Case : Events {
    bool writer;
    Client& client;
    MoonIndexClient& index;
    RpcTrace& trace;
    std::string epoch;
    std::shared_ptr<std::atomic<size_t>> writes;

    size_t Writes() const { return writes->load(); }
    void Drain();
    void Put(const Keys& keys, size_t first,
             std::function<void()> before_io = {});
    void Verify(const std::string& key, size_t value_index);
    void Miss(const std::string& key);
};

void Allocation(Case& c);
void Expiry(Case& c);
void Rollover(Case& c);

}  // namespace mooncake::moonindex::test
