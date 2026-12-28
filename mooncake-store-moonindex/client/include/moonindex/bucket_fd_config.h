#pragma once

#include <chrono>
#include <cstdint>

namespace mooncake {
class Environ;

namespace moonindex {

struct BucketFdConfig {
    uint32_t read_capacity = 65536;
    uint32_t write_capacity = 1024;
    std::chrono::milliseconds idle_timeout{60000};
    std::chrono::milliseconds sweep_interval{5000};

    static BucketFdConfig FromEnvironment(const Environ& env);
};

}  // namespace moonindex
}  // namespace mooncake
