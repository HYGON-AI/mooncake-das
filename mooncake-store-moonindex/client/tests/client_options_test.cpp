#include "client_options.h"

#include <gtest/gtest.h>

#include <cstdlib>
#include <optional>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <utility>

#ifdef MOONCAKE_WITH_MOONINDEX
#include "moonindex/client.h"
#include "moonindex/setup.h"
#endif

namespace mooncake {
namespace {

using Config = std::unordered_map<std::string, std::string>;

constexpr auto kMaster = "MOONCAKE_MASTER";
constexpr auto kMetadata = "MOONCAKE_TE_META_DATA_SERVER";
constexpr auto kCluster = "MOONCAKE_MOONINDEX_CLUSTER";
constexpr auto kEndpoints = "MOONCAKE_MOONINDEX_ETCD_ENDPOINTS";
constexpr auto kRoot = "MOONCAKE_MOONINDEX_ROOT_DIR";
constexpr auto kCapacity = "MOONCAKE_MOONINDEX_BUCKET_CAPACITY";
constexpr auto kAlignment = "MOONCAKE_MOONINDEX_ALIGNMENT";
constexpr auto kNamespace = "MOONCAKE_MOONINDEX_NAMESPACE";
constexpr auto kTimeout = "MOONCAKE_MOONINDEX_TIMEOUT_MS";

class ClientOptionsTest : public ::testing::Test {
   protected:
    void SetUp() override {
        for (const char* name : {
                 kMaster,
                 kMetadata,
                 kCluster,
                 kEndpoints,
                 kRoot,
                 kCapacity,
                 kAlignment,
                 kNamespace,
                 kTimeout,
                 "MC_STORE_MEMCPY",
                 "MC_DISABLE_HIP",
                 "MOONCAKE_DFS_ROOT_DIR",
                 "MOONCAKE_DFS_BUCKET_CAPACITY",
                 "MOONCAKE_DFS_ALIGNMENT",
                 "MOONCAKE_DFS_DIRECT_WRITE_ENABLED",
                 "MOONCAKE_MOONINDEX_FD_READ_CAPACITY",
                 "MOONCAKE_MOONINDEX_FD_WRITE_CAPACITY",
                 "MOONCAKE_MOONINDEX_FD_IDLE_TIMEOUT_MS",
                 "MOONCAKE_MOONINDEX_FD_SWEEP_INTERVAL_MS",
                 "SGLANG_HICACHE_DIRECT_ROUTE_SPAN",
             }) {
            auto& value = saved_[name];
            if (const char* old = std::getenv(name)) value = old;
            ASSERT_EQ(unsetenv(name), 0);
        }
    }

    void TearDown() override {
        for (const auto& [key, value] : saved_) {
            const char* name = key.c_str();
            EXPECT_EQ(value ? setenv(name, value->c_str(), 1) : unsetenv(name),
                      0);
        }
    }

    void Set(const char* name, const char* value) {
        ASSERT_EQ(setenv(name, value, 1), 0);
    }

    void SetCluster() {
        Set(kCluster, "cluster-env");
        Set(kEndpoints, "etcd-a:2379,etcd-b:2379");
        Set(kRoot, "/mnt/mi-env");
    }

    Config ExplicitCluster() {
        return {{"moonindex.cluster", "cluster-config"},
                {"moonindex.etcd_endpoints", "etcd-c:2379"},
                {"moonindex.fsdir", "/mnt/mi-config"}};
    }

    void ExpectInvalid(const Config& config, const std::string& field) {
        try {
            ResolveClientStartup(config);
            FAIL() << "Expected invalid " << field;
        } catch (const std::invalid_argument& error) {
            const std::string message = error.what();
            EXPECT_NE(message.find(field), std::string::npos) << message;
        }
    }

   private:
    std::unordered_map<std::string, std::optional<std::string>> saved_;
};

TEST_F(ClientOptionsTest, LegacyKeepsDefaultsAndHonorsExplicitEmptyMaster) {
    const auto legacy = ResolveClientStartup({});
    EXPECT_EQ(legacy.mode, ClientMode::Legacy);
    EXPECT_EQ(legacy.master_server_addr, "127.0.0.1:50051");
    EXPECT_TRUE(legacy.metadata_server.empty());

    Set(kMaster, "master:50051");
    Set(kMetadata, "metadata:8080");
    const auto env = ResolveClientStartup({});
    EXPECT_EQ(env.mode, ClientMode::Legacy);
    EXPECT_EQ(env.master_server_addr, "master:50051");
    EXPECT_EQ(env.metadata_server, "metadata:8080");

    const auto explicit_empty = ResolveClientStartup(
        {{"master_server_addr", ""}, {"metadata_server", "P2PHANDSHAKE"}});
    EXPECT_EQ(explicit_empty.mode, ClientMode::Legacy);
    EXPECT_TRUE(explicit_empty.master_server_addr.empty());
    EXPECT_EQ(explicit_empty.metadata_server, "P2PHANDSHAKE");
    Config aliases{{"master_server_addr", ""},
                   {"master_server_address", "other:50051"}};
    ExpectInvalid(aliases, "master_server_addr");
}

TEST_F(ClientOptionsTest, TuningAndGenericDfsDoNotEnableMoonIndex) {
    Set("MOONCAKE_MOONINDEX_FD_READ_CAPACITY", "20");
    Set("MOONCAKE_MOONINDEX_FD_WRITE_CAPACITY", "4");
    Set("MOONCAKE_MOONINDEX_FD_IDLE_TIMEOUT_MS", "500");
    Set("MOONCAKE_MOONINDEX_FD_SWEEP_INTERVAL_MS", "100");
    EXPECT_EQ(ResolveClientStartup({}).mode, ClientMode::Legacy);
    Set("SGLANG_HICACHE_DIRECT_ROUTE_SPAN", "32");
    Set("MOONCAKE_DFS_ROOT_DIR", "/mnt/master");
    Set(kCapacity, "4294967296");
    Set(kAlignment, "4096");
    Set(kNamespace, "route");
    Set(kTimeout, "2000");
    EXPECT_EQ(ResolveClientStartup({}).mode, ClientMode::Legacy);
}

TEST_F(ClientOptionsTest, ExplicitEngineSelectionConflictsWithSharedEngine) {
    ClientOptions options;
    options.transfer_engine.emplace();
    EXPECT_THROW(ResolveClientStartup({}, options, true),
                 std::invalid_argument);
    const auto owned = ResolveClientStartup({}, options);
    ASSERT_TRUE(owned.client_options);
    EXPECT_TRUE(owned.client_options->transfer_engine);
}

TEST_F(ClientOptionsTest, AnyRequiredDeploymentVariableTriggersValidation) {
    for (const char* name : {kRoot, kCluster, kEndpoints}) {
        SCOPED_TRACE(name);
        Set(name, "partial");
        EXPECT_THROW(ResolveClientStartup({}), std::invalid_argument);
        ASSERT_EQ(unsetenv(name), 0);
    }
}

#if defined(MOONCAKE_WITH_MOONINDEX) && defined(STORE_USE_ETCD)

TEST_F(ClientOptionsTest, L4DefaultsIgnoreGenericDfsAndDeferConnections) {
    SetCluster();
    Set("MOONCAKE_DFS_ROOT_DIR", "/wrong");
    Set("MOONCAKE_DFS_BUCKET_CAPACITY", "268435456");
    Set("MOONCAKE_DFS_ALIGNMENT", "8192");
    Set("MOONCAKE_DFS_DIRECT_WRITE_ENABLED", "0");
    const auto result = ResolveClientStartup({});
    EXPECT_EQ(result.mode, ClientMode::L4Only);
    EXPECT_TRUE(result.master_server_addr.empty());
    EXPECT_EQ(result.metadata_server, "P2PHANDSHAKE");
    ASSERT_TRUE(result.client_options);
    const auto& index = result.client_options->moonindex;
    ASSERT_TRUE(index);
    EXPECT_FALSE(index->router);
    EXPECT_FALSE(index->backend);
    ASSERT_TRUE(index->setup);
    const auto& setup = *index->setup;
    EXPECT_EQ(setup.storage.fsdir, "/mnt/mi-env");
    EXPECT_EQ(setup.storage.bucket_capacity, 4ULL << 30);
    EXPECT_EQ(setup.storage.alignment, 4096);
    EXPECT_EQ(setup.storage.fs_adapter_type, "posix");
    EXPECT_EQ(setup.storage.allocator_type, DfsAllocatorType::BUCKET);
    EXPECT_TRUE(setup.storage.direct_write_enabled);
    EXPECT_TRUE(setup.storage.direct_read_enabled);
    EXPECT_TRUE(setup.storage.single_tenant);
    EXPECT_FALSE(setup.storage.eviction_enabled);
    EXPECT_EQ(setup.storage.batch_get_timeout_ms, 10000);
    EXPECT_EQ(setup.routing_namespace, "default");
    EXPECT_EQ(setup.timeout_ms, 3000);
}

TEST_F(ClientOptionsTest, HybridUsesAllSevenDeploymentVariables) {
    SetCluster();
    Set(kMaster, "master:50051");
    Set(kMetadata, "metadata:8080");
    Set(kCapacity, "8589934592");
    Set(kAlignment, "8192");
    Set(kNamespace, "route-env");
    Set(kTimeout, "4567");
    const auto result = ResolveClientStartup({});
    EXPECT_EQ(result.mode, ClientMode::Hybrid);
    EXPECT_EQ(result.master_server_addr, "master:50051");
    EXPECT_EQ(result.metadata_server, "metadata:8080");
    ASSERT_TRUE(result.client_options);
    const auto& index = result.client_options->moonindex;
    ASSERT_TRUE(index && index->setup);
    const auto& setup = *index->setup;
    EXPECT_EQ(setup.cluster, "cluster-env");
    EXPECT_EQ(setup.endpoints, "etcd-a:2379,etcd-b:2379");
    EXPECT_EQ(setup.storage.fsdir, "/mnt/mi-env");
    EXPECT_EQ(setup.storage.bucket_capacity, 8ULL << 30);
    EXPECT_EQ(setup.storage.alignment, 8192);
    EXPECT_EQ(setup.routing_namespace, "route-env");
    EXPECT_EQ(setup.timeout_ms, 4567);
}

TEST_F(ClientOptionsTest, ExplicitFieldsOverrideOnlyTheirOwnEnvironment) {
    SetCluster();
    Set(kMaster, "master:50051");
    Set(kMetadata, "metadata:8080");
    Set(kCapacity, "invalid");
    Set(kTimeout, "5000");
    Set(kNamespace, "route-env");
    ExpectInvalid({}, "moonindex.bucket_capacity");
    Config fields{{"master_server_address", ""},
                  {"metadata_server", "P2PHANDSHAKE"},
                  {"moonindex.cluster", "cluster-config"},
                  {"moonindex.direct_read_enabled", "False"},
                  {"moonindex.bucket_capacity", "8388608"},
                  {"moonindex.alignment", "8192"},
                  {"moonindex.namespace", "route-config"}};
    Set("MC_STORE_MEMCPY", "1");
    ClientOptions options;
    options.memcpy_enabled = false;
    const auto result = ResolveClientStartup(fields, options);
    EXPECT_EQ(result.mode, ClientMode::L4Only);
    EXPECT_TRUE(result.master_server_addr.empty());
    EXPECT_EQ(result.metadata_server, "P2PHANDSHAKE");
    ASSERT_TRUE(result.client_options);
    EXPECT_EQ(result.client_options->memcpy_enabled, false);
    EXPECT_FALSE(options.moonindex);
    const auto& index = result.client_options->moonindex;
    ASSERT_TRUE(index && index->setup);
    const auto& setup = *index->setup;
    EXPECT_EQ(setup.cluster, "cluster-config");
    EXPECT_EQ(setup.endpoints, "etcd-a:2379,etcd-b:2379");
    EXPECT_EQ(setup.storage.fsdir, "/mnt/mi-env");
    EXPECT_FALSE(setup.storage.direct_read_enabled);
    EXPECT_EQ(setup.storage.bucket_capacity, 8ULL << 20);
    EXPECT_EQ(setup.storage.alignment, 8192);
    EXPECT_EQ(setup.routing_namespace, "route-config");
    EXPECT_EQ(setup.timeout_ms, 5000);
    fields["master_server_address"] = "explicit:50051";
    const auto hybrid = ResolveClientStartup(fields);
    EXPECT_EQ(hybrid.mode, ClientMode::Hybrid);
    EXPECT_EQ(hybrid.master_server_addr, "explicit:50051");
}

TEST_F(ClientOptionsTest, SharedEngineKeepsMemcpyButNotEngineSelection) {
    SetCluster();
    Set("MC_STORE_MEMCPY", "0");
    Set("MC_DISABLE_HIP", "1");
    const auto owned = ResolveClientStartup({});
    ASSERT_TRUE(owned.client_options);
    ASSERT_TRUE(owned.client_options->transfer_engine);
    EXPECT_TRUE(owned.client_options->transfer_engine->disable_hip);
    const auto shared = ResolveClientStartup({}, std::nullopt, true);
    EXPECT_TRUE(shared.metadata_server.empty());
    ASSERT_TRUE(shared.client_options);
    EXPECT_FALSE(shared.client_options->transfer_engine);
    EXPECT_EQ(shared.client_options->memcpy_enabled, false);
    ASSERT_TRUE(shared.client_options->moonindex);
    EXPECT_THROW(ResolveClientStartup({}, owned.client_options, true),
                 std::invalid_argument);
}

TEST_F(ClientOptionsTest, PreconfiguredMoonIndexPreservesItsIdentity) {
    const auto initial = ResolveClientStartup(ExplicitCluster());
    ASSERT_TRUE(initial.client_options);
    const auto& original = initial.client_options->moonindex;
    ASSERT_TRUE(original);
    Set(kCluster, "incomplete-environment");
    const auto result = ResolveClientStartup(
        {{"master_server_addr", "master:50051"}}, initial.client_options);
    EXPECT_EQ(result.mode, ClientMode::Hybrid);
    ASSERT_TRUE(result.client_options);
    EXPECT_EQ(result.client_options->moonindex, original);
    EXPECT_THROW(
        ResolveClientStartup(ExplicitCluster(), initial.client_options),
        std::invalid_argument);
    auto invalid = ExplicitCluster();
    invalid["moonindex.timeot_ms"] = "33";
    EXPECT_THROW(ResolveClientStartup(invalid), std::invalid_argument);
}

TEST_F(ClientOptionsTest, RequiredFieldsCannotBeOmittedOrExplicitlyEmpty) {
    ExpectInvalid({{"moonindex", ""}}, "moonindex.cluster");
    ExpectInvalid({{"moonindex.timeout_ms", "1"}}, "moonindex.cluster");
    for (const auto& entry : ExplicitCluster()) {
        auto fields = ExplicitCluster();
        fields.erase(entry.first);
        ExpectInvalid(fields, entry.first);
    }
    SetCluster();
    for (const auto& entry : ExplicitCluster()) {
        ExpectInvalid({{entry.first, ""}}, entry.first);
    }
}

TEST_F(ClientOptionsTest, RejectsInvalidLayoutDiscoveryAndTimeout) {
    const std::pair<const char*, const char*> invalid[] = {
        {"cluster", "bad/id"},
        {"etcd_endpoints", " , "},
        {"etcd_endpoints", "one:2379,,two:2379"},
        {"fsdir", "relative/path"},
        {"namespace", ""},
        {"namespace", "   "},
        {"bucket_capacity", "0"},
        {"bucket_capacity", "4097"},
        {"bucket_capacity", "18446744073709551616"},
        {"alignment", "2048"},
        {"alignment", "6144"},
        {"timeout_ms", "0"},
        {"timeout_ms", "-1"},
        {"timeout_ms", "1ms"},
        {"timeout_ms", "4294967296"},
        {"direct_read_enabled", "invalid"},
    };
    for (const auto& [field, value] : invalid) {
        SCOPED_TRACE(std::string(field) + "=" + value);
        auto config = ExplicitCluster();
        const auto key = std::string("moonindex.") + field;
        config[key] = value;
        ExpectInvalid(config, key);
    }
}

#else

TEST_F(ClientOptionsTest, MissingBackendCannotFallBackToLegacy) {
#ifdef MOONCAKE_WITH_MOONINDEX
    constexpr auto feature = "STORE_USE_ETCD";
#else
    constexpr auto feature = "WITH_MOONINDEX";
#endif
    ExpectInvalid(ExplicitCluster(), feature);
    SetCluster();
    ExpectInvalid({}, feature);
}

#endif

}  // namespace
}  // namespace mooncake
