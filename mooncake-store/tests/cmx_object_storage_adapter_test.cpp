#include "storage/distributed/cmx/cmx_object_storage_adapter.h"
#include "storage/distributed/cmx/cmx_capacity_provider.h"
#include "storage/distributed/cmx/cmx_config.h"
#include "storage/distributed/cmx/cmx_sdk_driver.h"
#include "storage/distributed/distributed_storage_backend.h"

#include <array>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <gtest/gtest.h>
#include <unistd.h>

namespace mooncake {
namespace {

struct CmxFaultConfig {
    bool fail_init = false;
    bool fail_health = false;
    bool fail_put_timeout = false;
    bool force_short_read = false;
    bool fail_delete = false;
    bool supports_overwrite = true;
    uint64_t max_value_size = 64;
    uint32_t max_key_size = kCmxDefaultMaxKeySize;
    std::string key_prefix = "cluster-a/";
    std::optional<CmxCapacityStat> capacity;
};

class FakeCmxDriver final : public CmxDriver {
   public:
    using FaultConfig = CmxFaultConfig;

    explicit FakeCmxDriver(FaultConfig faults = FaultConfig{})
        : faults_(std::move(faults)) {}

    tl::expected<void, ErrorCode> Init() override {
        if (faults_.fail_init) {
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        initialized_ = true;
        return {};
    }

    void Shutdown() override { initialized_ = false; }

    tl::expected<void, ErrorCode> CheckHealth() override {
        ++health_calls_;
        if (faults_.fail_health) {
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        return {};
    }

    uint64_t MaxValueSize() const override { return faults_.max_value_size; }
    uint32_t MaxKeySize() const override { return faults_.max_key_size; }
    const std::string& KeyPrefix() const override { return faults_.key_prefix; }
    bool SupportsOverwrite() const override {
        return faults_.supports_overwrite;
    }

    tl::expected<CmxCapacityStat, ErrorCode> GetCapacity() override {
        if (!faults_.capacity.has_value()) {
            return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
        }
        return *faults_.capacity;
    }

    CmxIoResults BatchPut(std::span<const CmxIoRequest> requests) override {
        std::lock_guard lock(mutex_);
        ++put_calls_;
        CmxIoResults results;
        results.reserve(requests.size());
        for (const auto& request : requests) {
            if (faults_.fail_put_timeout) {
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::RPC_FAIL));
                continue;
            }
            if (!faults_.supports_overwrite &&
                values_.contains(request.provider_key)) {
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS));
                continue;
            }
            std::string value;
            for (const auto& slice : request.slices) {
                value.append(static_cast<const char*>(slice.ptr), slice.size);
            }
            values_[request.provider_key] = std::move(value);
            results.emplace_back();
        }
        return results;
    }

    CmxIoResults BatchGet(std::span<const CmxIoRequest> requests) override {
        std::lock_guard lock(mutex_);
        ++get_calls_;
        CmxIoResults results;
        results.reserve(requests.size());
        for (const auto& request : requests) {
            auto it = values_.find(request.provider_key);
            if (it == values_.end()) {
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
                continue;
            }
            if (faults_.force_short_read ||
                request.size != it->second.size()) {
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::FILE_READ_FAIL));
                continue;
            }
            size_t offset = 0;
            for (const auto& slice : request.slices) {
                std::memcpy(slice.ptr, it->second.data() + offset, slice.size);
                offset += slice.size;
            }
            if (offset == it->second.size()) {
                results.emplace_back();
            } else {
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::INVALID_PARAMS));
            }
        }
        return results;
    }

    CmxIoResults BatchDelete(std::span<const ObjectKey> keys) override {
        std::lock_guard lock(mutex_);
        CmxIoResults results;
        results.reserve(keys.size());
        for (const auto& key : keys) {
            deleted_keys_.push_back(key);
            if (faults_.fail_delete) {
                results.emplace_back(tl::make_unexpected(ErrorCode::RPC_FAIL));
                continue;
            }
            values_.erase(key);
            results.emplace_back();
        }
        return results;
    }

    tl::expected<bool, ErrorCode> Exists(
        const ObjectKey& provider_key) override {
        std::lock_guard lock(mutex_);
        return values_.contains(provider_key);
    }

    tl::expected<std::vector<KeyInfo>, ErrorCode> ListKeys() override {
        std::lock_guard lock(mutex_);
        std::vector<KeyInfo> listed;
        listed.reserve(values_.size());
        for (const auto& [k, v] : values_) {
            listed.push_back({k, v.size()});
        }
        return listed;
    }

    FaultConfig& faults() { return faults_; }
    size_t put_calls() const { return put_calls_; }
    size_t get_calls() const { return get_calls_; }
    size_t health_calls() const { return health_calls_; }
    const std::vector<ObjectKey>& deleted_keys() const { return deleted_keys_; }

   private:
    mutable std::mutex mutex_;
    FaultConfig faults_;
    bool initialized_ = false;
    size_t put_calls_ = 0;
    size_t get_calls_ = 0;
    size_t health_calls_ = 0;
    std::map<ObjectKey, std::string> values_;
    std::vector<ObjectKey> deleted_keys_;
};

class ScopedCmxEnv {
   public:
    explicit ScopedCmxEnv(std::initializer_list<const char*> names) {
        for (const char* name : names) {
            const char* value = std::getenv(name);
            saved_.emplace_back(
                name, value ? std::optional<std::string>(value) : std::nullopt);
            ::unsetenv(name);
        }
    }

    ~ScopedCmxEnv() {
        for (const auto& [name, value] : saved_) {
            if (value.has_value()) {
                ::setenv(name.c_str(), value->c_str(), 1);
            } else {
                ::unsetenv(name.c_str());
            }
        }
    }

    void Set(const char* name, const char* value) {
        ::setenv(name, value, 1);
    }

   private:
    std::vector<std::pair<std::string, std::optional<std::string>>> saved_;
};

TEST(CmxKeyEncodingTest, ReversibleEncodingAndDeterministicAkey16) {
    const std::string logical_key = std::string("a/b\0c:1", 7);
    const std::string prefix = "ns/";
    const ObjectKey encoded = EncodeCmxKey(logical_key, prefix);
    EXPECT_TRUE(IsCmxKeyStringSafe(encoded));
    EXPECT_EQ(encoded.find('\0'), std::string::npos);

    auto decoded = DecodeCmxKey(encoded, prefix);
    ASSERT_TRUE(decoded);
    EXPECT_EQ(*decoded, logical_key);

    EXPECT_EQ(DeriveCmxAkey16(encoded), DeriveCmxAkey16(encoded));
    EXPECT_NE(DeriveCmxAkey16(encoded),
              DeriveCmxAkey16(EncodeCmxKey("other", prefix)));
}

TEST(CmxConfigTest, LoadsDefaultsAndOverlaysYaml) {
    ScopedCmxEnv env({
        "MOONCAKE_CMX_ROUTES_CONFIG",
        "MOONCAKE_CMX_TRANSPORT_PROFILE",
        "MOONCAKE_CMX_RDMA_DEVICE",
        "MOONCAKE_CMX_PAYLOAD_MEMORY_LOCATION",
        "MOONCAKE_CMX_MAX_VALUE_SIZE",
        "MOONCAKE_CMX_IO_DEPTH",
    });
    env.Set("MOONCAKE_CMX_RDMA_DEVICE", "mlx5_0");
    env.Set("MOONCAKE_CMX_PAYLOAD_MEMORY_LOCATION", "hbm");

    const auto temp_yaml = std::filesystem::temp_directory_path() /
                           ("cmx_config_test_" + std::to_string(::getpid()) +
                            ".yaml");
    {
        std::ofstream out(temp_yaml);
        out << "routes_config_file: /etc/cmx/routes.json\n"
            << "io_depth: 32\n"
            << "key_prefix: cmx-l4/\n"
            << "max_value_size: 4194304\n"
            << "route_subscription:\n"
            << "  endpoint: https://10.17.20.173:9999\n"
            << "  insecure_lab: true\n";
    }

    auto loaded = LoadCmxConfig(temp_yaml.string());
    std::filesystem::remove(temp_yaml);
    ASSERT_TRUE(loaded);
    EXPECT_EQ(loaded->rdma_device_name, "mlx5_0");
    EXPECT_EQ(loaded->payload_memory_location, CmxPayloadMemoryLocation::kHbm);
    EXPECT_EQ(loaded->routes_config_file, "/etc/cmx/routes.json");
    EXPECT_EQ(loaded->io_depth, 32u);
    EXPECT_EQ(loaded->key_prefix, "cmx-l4/");
    EXPECT_EQ(loaded->max_value_size, 4194304ULL);
    EXPECT_EQ(loaded->route_subscription.endpoint,
              "https://10.17.20.173:9999");
    EXPECT_TRUE(loaded->route_subscription.insecure_lab);
}

TEST(CmxConfigTest, RejectsOversizePayloadLimit) {
    ScopedCmxEnv env({"MOONCAKE_CMX_MAX_VALUE_SIZE"});
    env.Set("MOONCAKE_CMX_MAX_VALUE_SIZE",
            std::to_string(kCmxDefaultMaxValueSize + 1).c_str());
    auto loaded = LoadCmxConfig();
    ASSERT_FALSE(loaded);
    EXPECT_EQ(loaded.error(), ErrorCode::INVALID_PARAMS);
}

TEST(CmxObjectStorageAdapterTest, PutGetExistsListAndDeleteRoundTrip) {
    auto driver = std::make_unique<FakeCmxDriver>();
    auto* driver_ptr = driver.get();
    CmxObjectStorageAdapter adapter(std::move(driver));
    ASSERT_TRUE(adapter.Init());
    EXPECT_STREQ(adapter.GetName(), "cmx");
    EXPECT_TRUE(adapter.CheckHealth());

    const char part1[] = "hello-";
    const char part2[] = "cmx";
    std::array<iovec, 2> iovs{
        iovec{const_cast<char*>(part1), sizeof(part1) - 1},
        iovec{const_cast<char*>(part2), sizeof(part2) - 1},
    };
    ASSERT_TRUE(adapter.PutV("k1", iovs.data(), 2));
    ASSERT_TRUE(adapter.Put("k2", std::span<const char>("world", 5)));

    auto exists = adapter.Exists("k1");
    ASSERT_TRUE(exists);
    EXPECT_TRUE(*exists);

    std::array<char, 9> buf1{};
    auto get1 = adapter.Get("k1", buf1.data(), buf1.size());
    ASSERT_TRUE(get1);
    EXPECT_EQ(*get1, 9u);
    EXPECT_EQ(std::string(buf1.data(), 9), "hello-cmx");

    auto listed = adapter.ListKeys();
    ASSERT_TRUE(listed);
    EXPECT_EQ(listed->size(), 2u);

    // Overwrite when driver supports overwrite directly.
    ASSERT_TRUE(adapter.Put("k1", std::span<const char>("new-value", 9)));
    auto get1_after = adapter.Get("k1", buf1.data(), buf1.size());
    ASSERT_TRUE(get1_after);
    EXPECT_EQ(std::string(buf1.data(), 9), "new-value");
    EXPECT_TRUE(driver_ptr->deleted_keys().empty());

    ASSERT_TRUE(adapter.Delete("k1"));
    auto exists_after = adapter.Exists("k1");
    ASSERT_TRUE(exists_after);
    EXPECT_FALSE(*exists_after);
    auto miss = adapter.Get("k1", buf1.data(), buf1.size());
    ASSERT_FALSE(miss);
    EXPECT_EQ(miss.error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST(CmxObjectStorageAdapterTest, InsertOnlyModePreDeletesBeforeOverwrite) {
    FakeCmxDriver::FaultConfig faults;
    faults.supports_overwrite = false;
    auto driver = std::make_unique<FakeCmxDriver>(faults);
    auto* driver_ptr = driver.get();
    CmxObjectStorageAdapter adapter(std::move(driver));
    ASSERT_TRUE(adapter.Init());

    ASSERT_TRUE(adapter.Put("k1", std::span<const char>("v1", 2)));
    ASSERT_TRUE(adapter.Put("k1", std::span<const char>("v2", 2)));
    EXPECT_EQ(driver_ptr->deleted_keys().size(), 2u);
    std::array<char, 2> out{};
    ASSERT_TRUE(adapter.Get("k1", out.data(), out.size()));
    EXPECT_EQ(std::string(out.data(), 2), "v2");
}

TEST(CmxObjectStorageAdapterTest, EnforcesLimitsAndIsolatesBatchErrors) {
    FakeCmxDriver::FaultConfig faults;
    faults.max_value_size = 8;
    auto driver = std::make_unique<FakeCmxDriver>(faults);
    auto* driver_ptr = driver.get();
    CmxObjectStorageAdapter adapter(std::move(driver));
    ASSERT_TRUE(adapter.Init());

    const std::string too_big(9, 'x');
    const std::string ok_val = "1234";
    iovec big_iov{const_cast<char*>(too_big.data()), too_big.size()};
    iovec ok_iov{const_cast<char*>(ok_val.data()), ok_val.size()};
    auto put_results = adapter.PutBatch({
        {"oversize", &big_iov, 1},
        {"ok", &ok_iov, 1},
        {"ok", &ok_iov, 1},
    });
    ASSERT_EQ(put_results.size(), 3u);
    EXPECT_EQ(put_results[0].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_TRUE(put_results[1]);
    EXPECT_EQ(put_results[2].error(), ErrorCode::INVALID_PARAMS);

    std::array<char, 4> buf{};
    auto get_miss = adapter.GetBatch({
        {"ok", buf.data(), buf.size()},
        {"missing", buf.data(), buf.size()},
    });
    ASSERT_EQ(get_miss.size(), 2u);
    EXPECT_TRUE(get_miss[0]);
    EXPECT_EQ(get_miss[1].error(), ErrorCode::OBJECT_NOT_FOUND);

    // Short read fault must fail explicitly.
    driver_ptr->faults().force_short_read = true;
    auto short_read = adapter.Get("ok", buf.data(), buf.size());
    ASSERT_FALSE(short_read);
    EXPECT_EQ(short_read.error(), ErrorCode::FILE_READ_FAIL);
}

TEST(CmxCapacityProviderTest, ValidatesCapacityAndDeletesEncodedKey) {
    FakeCmxDriver::FaultConfig faults;
    faults.capacity = CmxCapacityStat{.total_bytes = 1000, .used_bytes = 400};
    auto driver = std::make_unique<FakeCmxDriver>(faults);
    auto* driver_ptr = driver.get();
    CmxCapacityProvider provider(std::move(driver));

    auto cap = provider.GetCapacity();
    ASSERT_TRUE(cap);
    EXPECT_TRUE(cap->enabled);
    EXPECT_EQ(cap->capacity_bytes, 1000u);
    EXPECT_EQ(cap->used_bytes, 400u);

    ASSERT_TRUE(provider.DeleteObject("evict-me"));
    ASSERT_EQ(driver_ptr->deleted_keys().size(), 1u);
    EXPECT_EQ(driver_ptr->deleted_keys().front(),
              EncodeCmxKey("evict-me", "cluster-a/"));

    driver_ptr->faults().capacity =
        CmxCapacityStat{.total_bytes = 100, .used_bytes = 101};
    auto invalid_cap = provider.GetCapacity();
    ASSERT_FALSE(invalid_cap);
    EXPECT_EQ(invalid_cap.error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
}

TEST(CmxObjectStorageAdapterTest, BackendRejectsRangeReadAndRoutesHealthProbe) {
    auto driver = std::make_unique<FakeCmxDriver>();
    auto* driver_ptr = driver.get();
    auto adapter = std::make_unique<CmxObjectStorageAdapter>(std::move(driver));

    DistributedStorageConfig dist_cfg;
    dist_cfg.fs_adapter_type = "cmx";
    FileStorageConfig file_cfg;
    DistributedStorageBackend backend(file_cfg, dist_cfg, nullptr,
                                      std::move(adapter));
    EXPECT_TRUE(backend.UsesObjectStorage());
    EXPECT_TRUE(backend.UsesCmx());
    EXPECT_TRUE(backend.UsesObjectDfsReplica());
    ASSERT_TRUE(backend.Init());

    std::string payload = "cmx-data";
    DistributedFSDescriptor desc;
    desc.object_size = payload.size();
    desc.aligned_size = payload.size();
    desc.shard_idx = -1;
    auto write_res = backend.BatchWrite(
        {{"obj1", desc, {{payload.data(), payload.size()}}}});
    ASSERT_EQ(write_res.size(), 1u);
    EXPECT_TRUE(write_res[0]);

    std::array<char, 8> read_buf{};
    DfsReadRequest range_req;
    range_req.key = "obj1";
    range_req.descriptor = desc;
    range_req.slices = {{read_buf.data(), read_buf.size()}};
    range_req.range_read = true;
    range_req.value_offset = 2;
    auto range_res = backend.BatchRead({range_req});
    ASSERT_EQ(range_res.size(), 1u);
    ASSERT_FALSE(range_res[0]);
    EXPECT_EQ(range_res[0].error(), ErrorCode::NOT_SUPPORTED);

    EXPECT_TRUE(backend.ProbeRead());
    EXPECT_TRUE(backend.ProbeWrite());
    EXPECT_EQ(driver_ptr->health_calls(), 2u);

    driver_ptr->faults().fail_health = true;
    auto failed_probe = backend.ProbeRead();
    ASSERT_FALSE(failed_probe);
    EXPECT_EQ(failed_probe.error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
}

TEST(CmxObjectStorageAdapterTest, MissingSdkIsExplicitlyUnsupported) {
    CmxObjectStorageAdapter adapter;
    auto init = adapter.Init();
    ASSERT_FALSE(init);
#ifdef MOONCAKE_CMX_TEST_NO_SDK
    EXPECT_EQ(init.error(), ErrorCode::NOT_SUPPORTED);
#endif
}

}  // namespace
}  // namespace mooncake
