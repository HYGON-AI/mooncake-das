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
constexpr auto kDirect = "MOONCAKE_DFS_DIRECT_READ_ENABLED";
constexpr auto kRpc = "MC_RPC_TIMEOUT_MS";
constexpr auto kPoll = "MOONCAKE_MOONINDEX_ETCD_POLL_INTERVAL_MS";
constexpr auto kRetry = "MOONCAKE_MOONINDEX_RETRY_INTERVAL_MS";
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
                 kDirect,
                 kRpc,
                 kPoll,
                 kRetry,
                 "MC_RPC_CONNECT_TIMEOUT_MS",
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
    Set(kPoll, "0");
    Set(kRetry, "bad");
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

TEST_F(ClientOptionsTest, DefaultsKeepIndependentLayoutAndDeferConnections) {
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
    EXPECT_EQ(setup.files.read_capacity, 65536);
    EXPECT_EQ(setup.files.write_capacity, 1024);
    EXPECT_EQ(setup.files.idle_timeout.count(), 60000);
    EXPECT_EQ(setup.files.sweep_interval.count(), 5000);
    EXPECT_EQ(setup.etcd_poll_interval.count(), 30000);
    EXPECT_EQ(setup.retry_interval.count(), 1000);
}

MoonIndexSetup Settings(const Config& fields = {},
                        std::optional<bool> direct = std::nullopt) {
    auto result = ResolveClientStartup(fields, {}, false, direct);
    return *result.client_options.value().moonindex->setup;
}

TEST_F(ClientOptionsTest, DirectReadInheritsDfsUnlessOverridden) {
    SetCluster();
    Set(kDirect, "false");
    EXPECT_FALSE(Settings().storage.direct_read_enabled);
    EXPECT_TRUE(Settings({}, true).storage.direct_read_enabled);
    Set(kDirect, "true");
    EXPECT_FALSE(Settings({}, false).storage.direct_read_enabled);
    Config fields{{"moonindex.direct_read_enabled", "1"}};
    EXPECT_TRUE(Settings(fields, false).storage.direct_read_enabled);
    Set(kMaster, "master:50051");
    fields["moonindex.direct_read_enabled"] = "0";
    EXPECT_FALSE(Settings(fields, true).storage.direct_read_enabled);
}

TEST_F(ClientOptionsTest, BudgetUsesRequestTimeoutAfterLegacyOverrides) {
    SetCluster();
    Set("MC_RPC_CONNECT_TIMEOUT_MS", "42");
    EXPECT_EQ(Settings().timeout_ms, 3000);
    for (auto raw : {"0", "-1", "invalid"}) {
        Set(kRpc, raw);
        EXPECT_EQ(Settings().timeout_ms, 3000);
    }
    Set(kRpc, "9000");
    EXPECT_EQ(Settings().timeout_ms, 9000);
    Set(kRpc, "4294967296");
    ExpectInvalid({}, kRpc);
    Set(kTimeout, "4321");
    EXPECT_EQ(Settings().timeout_ms, 4321);
    Set(kTimeout, "bad");
    ExpectInvalid({}, kTimeout);
    EXPECT_EQ(Settings({{"moonindex.timeout_ms", "12"}}).timeout_ms, 12);
}

TEST_F(ClientOptionsTest, PerClientTuningIsResolvedOnceAndFieldByField) {
    SetCluster();
    Set("MOONCAKE_MOONINDEX_FD_READ_CAPACITY", "21");
    Set("MOONCAKE_MOONINDEX_FD_WRITE_CAPACITY", "22");
    Set("MOONCAKE_MOONINDEX_FD_IDLE_TIMEOUT_MS", "23");
    Set("MOONCAKE_MOONINDEX_FD_SWEEP_INTERVAL_MS", "24");
    Set(kPoll, "25");
    Set(kRetry, "26");
    auto first = ResolveClientStartup({});
    Set(kPoll, "invalid");
    ExpectInvalid({}, kPoll);
    const auto second = Settings({{"moonindex.fd_read_capacity", "10"},
                                  {"moonindex.fd_idle_timeout_ms", "12"},
                                  {"moonindex.etcd_poll_interval_ms", "14"}});
    const auto& env = *first.client_options->moonindex->setup;
    EXPECT_EQ(env.files.read_capacity, 21);
    EXPECT_EQ(env.files.write_capacity, 22);
    EXPECT_EQ(env.files.idle_timeout.count(), 23);
    EXPECT_EQ(env.files.sweep_interval.count(), 24);
    EXPECT_EQ(env.etcd_poll_interval.count(), 25);
    EXPECT_EQ(env.retry_interval.count(), 26);
    EXPECT_EQ(second.files.read_capacity, 10);
    EXPECT_EQ(second.files.write_capacity, 22);
    EXPECT_EQ(second.files.idle_timeout.count(), 12);
    EXPECT_EQ(second.files.sweep_interval.count(), 24);
    EXPECT_EQ(second.etcd_poll_interval.count(), 14);
    EXPECT_EQ(second.retry_interval.count(), 26);
}

TEST_F(ClientOptionsTest, TuningMustBePositiveAndFitUint32) {
    SetCluster();
    for (auto name : {"fd_read_capacity", "fd_write_capacity",
                      "fd_idle_timeout_ms", "fd_sweep_interval_ms",
                      "etcd_poll_interval_ms", "retry_interval_ms"}) {
        const auto key = std::string("moonindex.") + name;
        SCOPED_TRACE(key);
        for (auto value : {"", "-1", "0", "1ms", "4294967296"}) {
            ExpectInvalid({{key, value}}, key);
        }
    }
    Set(kRetry, "-1");
    ExpectInvalid({}, kRetry);
    EXPECT_EQ(Settings({{"moonindex.retry_interval_ms", "4294967295"}})
                  .retry_interval.count(),
              UINT32_MAX);
}

TEST_F(ClientOptionsTest, HybridUsesDeploymentVariables) {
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
