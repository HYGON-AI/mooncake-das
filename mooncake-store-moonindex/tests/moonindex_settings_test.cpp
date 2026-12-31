#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <thread>
#include <set>
#include <vector>

#include <asio/ip/tcp.hpp>
#include <gflags/gflags.h>
#include <json/json.h>

#include "moonindex/http_server.h"
#include "moonindex/server_cli.h"
#include "scoped_temp_dir.h"

namespace mooncake::moonindex {
namespace {

void SetFlag(const char* key, const std::string& value) {
    ASSERT_FALSE(gflags::SetCommandLineOption(key, value.c_str()).empty())
        << key;
}

Json::Value JsonBody(const ConfigReply& reply) {
    EXPECT_EQ(reply.status, 200) << reply.body;
    Json::Value out;
    std::istringstream input(reply.body);
    input >> out;
    return out;
}

struct CliOutput {
    int code;
    std::string out;
    std::string error;
};

CliOutput Cli(std::vector<std::string> options) {
    std::vector<char*> args;
    for (auto& s : options) args.push_back(s.data());
    std::ostringstream out, error;
    const auto rc = RunServerCli(args.size(), args.data(), out, error);
    return {rc, out.str(), error.str()};
}

class ServerSettingsTest : public testing::Test {
   protected:
    gflags::FlagSaver flags;
    ScopedTempDir dir;
    std::filesystem::path file;
    std::unique_ptr<ServerSettings> settings;

    void SetUp() override {
        ASSERT_FALSE(dir.path().empty());
        file = dir.path() / "settings.json";
        SetFlag("dfs_root", "/private/mount");
        SetFlag("cluster_id", "test");
        SetFlag("etcd_endpoints", "private:2379");
        SetFlag("listen_address", "127.0.0.1");
        SetFlag("bucket_capacity", "65536");
        settings = ServerSettings::Load(false);
        ASSERT_TRUE(settings);
        settings->BindEpoch("one", 1234);
        settings->SetHttpPort(5678);
    }

    void UseFile(const std::string& initial = "{}") {
        std::ofstream(file) << initial;
        SetFlag("config_file", file.string());
        settings = ServerSettings::Load(false);
        ASSERT_TRUE(settings);
        settings->BindEpoch("one", 1234);
        settings->SetHttpPort(5678);
    }

    Json::Value Read(const char* name = "") {
        return JsonBody(settings->ListParams(name));
    }

    ConfigReply Write(const std::string& body) {
        return settings->UpdateParams(body);
    }
};

TEST_F(ServerSettingsTest, RegistryMatchesFlagsAndMasksSecrets) {
    const auto root = Read();
    EXPECT_EQ(root["server_epoch"], "one");
    EXPECT_EQ(root["bound_rpc_port"], 1234);
    EXPECT_EQ(root["bound_metrics_port"], 5678);
    const auto& params = root["parameters"];
    ASSERT_TRUE(params.isArray());
    ASSERT_EQ(params.size(), 80u);
    std::set<std::string> names;
    int live = 0;
    for (const auto& p : params) {
        const auto name = p["name"].asString();
        ASSERT_TRUE(names.insert(name).second);
        gflags::CommandLineFlagInfo info;
        ASSERT_TRUE(gflags::GetCommandLineFlagInfo(name.c_str(), &info));
        EXPECT_EQ(p["type"].asString(), info.type);
        EXPECT_TRUE(p.isMember("default"));
        EXPECT_TRUE(p.isMember("value"));
        EXPECT_EQ(p["flag"].asString(), "--" + name);
        EXPECT_TRUE(p["env"].isNull());
        EXPECT_TRUE(p["dynamic"].isBool());
        EXPECT_FALSE(p["description"].asString().empty());
        EXPECT_FALSE(p["unit"].asString().empty());
        if (name.ends_with("_ms")) EXPECT_EQ(p["unit"], "ms");
        if (p["dynamic"].asBool()) ++live;
    }
    EXPECT_EQ(live, 27);
    EXPECT_EQ(Read("rpc_io_threads")["parameters"][0]["default"], 8);
    EXPECT_EQ(Read("low_utilization_threshold_pct")["parameters"][0]["value"],
              5);
    EXPECT_EQ(settings->ListParams("high_watermark_buckets").status, 404);
    EXPECT_EQ(Read("write_lanes")["parameters"][0]["value"], 8);
    EXPECT_EQ(Read("bucket_capacity")["parameters"][0]["source"], "flag");
    EXPECT_EQ(Read("dfs_root")["parameters"][0]["value"], "***");
    EXPECT_EQ(settings->ListParams().body.find("private"), std::string::npos);
    EXPECT_EQ(settings->ListParams("bogus").status, 404);
}

TEST_F(ServerSettingsTest, ReadGroupsAndPackedKeysAtStartup) {
    EXPECT_EQ(settings->Startup().read_pool_groups, 1u);
    EXPECT_EQ(settings->Startup().arena_reclaim_concurrency, 2u);
    EXPECT_TRUE(settings->Startup().rpc_packed_keys);
    EXPECT_EQ(Read("read_pool_groups")["parameters"][0]["dynamic"], false);
    EXPECT_EQ(Read("arena_reclaim_concurrency")["parameters"][0]["dynamic"],
              false);
    EXPECT_EQ(Read("rpc_packed_keys")["parameters"][0]["dynamic"], false);

    SetFlag("read_pool_groups", "8");
    SetFlag("arena_reclaim_concurrency", "3");
    SetFlag("rpc_packed_keys", "false");
    auto loaded = ServerSettings::Load(false);
    ASSERT_TRUE(loaded);
    EXPECT_EQ(loaded->Startup().read_pool_groups, 8u);
    EXPECT_EQ(loaded->Startup().arena_reclaim_concurrency, 3u);
    EXPECT_FALSE(loaded->Startup().rpc_packed_keys);

    ASSERT_NO_FATAL_FAILURE(UseFile(
        R"({"read_pool_groups":4,"arena_reclaim_concurrency":4,"rpc_packed_keys":false})"));
    EXPECT_EQ(settings->Startup().read_pool_groups, 4u);
    EXPECT_EQ(settings->Startup().arena_reclaim_concurrency, 4u);
    EXPECT_FALSE(settings->Startup().rpc_packed_keys);

    for (auto bad : {R"({"read_pool_groups":0})",
                     R"({"read_pool_groups":33})",
                     R"({"read_pool_groups":3,"read_pool_queue_size":2})",
                     R"({"read_pool_groups":"bad"})",
                     R"({"arena_reclaim_concurrency":0})",
                     R"({"arena_reclaim_concurrency":5})",
                     R"({"rpc_packed_keys":"yes"})",
                     R"({"rpc_packed_keys":1})"}) {
        std::ofstream(file) << bad;
        EXPECT_FALSE(ServerSettings::Load(true)) << bad;
    }
}

TEST_F(ServerSettingsTest, GcRenewTimeoutIsAStartupOnlySetting) {
    const char* name = "gc_lease_renew_timeout_ms";
    const auto item = Read(name)["parameters"][0];
    EXPECT_EQ(item["default"], 2000);
    EXPECT_EQ(item["flag"], "--gc_lease_renew_timeout_ms");
    EXPECT_EQ(item["unit"], "ms");
    EXPECT_EQ(item["dynamic"], false);
    EXPECT_EQ(settings->ListParams("gc_etcd_timeout_ms").status, 404);
    gflags::CommandLineFlagInfo info;
    EXPECT_FALSE(gflags::GetCommandLineFlagInfo("gc_etcd_timeout_ms", &info));
    SetFlag(name, "3499");
    auto from_flag = ServerSettings::Load(false);
    ASSERT_TRUE(from_flag);
    EXPECT_EQ(from_flag->Startup().gc_lease_renew_timeout_ms, 3499u);
    ASSERT_NO_FATAL_FAILURE(UseFile(R"({"gc_lease_renew_timeout_ms":700})"));
    EXPECT_EQ(settings->Startup().gc_lease_renew_timeout_ms, 700u);
    EXPECT_EQ(settings->Startup().registration_timeout_ms, 1500u);
    EXPECT_EQ(settings->Startup().gc_peer_timeout_ms, 2000u);
    const auto edit =
        Write(R"({"name":"gc_lease_renew_timeout_ms","value":1})");
    EXPECT_EQ(edit.status, 400);
    EXPECT_EQ(Read(name)["parameters"][0]["value"], 700);
    for (auto bad : {R"({"gc_lease_renew_timeout_ms":0})",
                     R"({"gc_lease_renew_timeout_ms":3500})",
                     R"({"gc_etcd_timeout_ms":500})"}) {
        std::ofstream(file) << bad;
        EXPECT_FALSE(ServerSettings::Load(true)) << bad;
        EXPECT_FALSE(ServerSettings::Load(false)) << bad;
    }
}

TEST_F(ServerSettingsTest, StartupAndCheckValidateBeforeNarrowing) {
    SetFlag("write_lanes", "16");
    SetFlag("max_cluster_buckets", "0");
    SetFlag("offline_delete_concurrency", "12");
    auto loaded = ServerSettings::Load(false);
    ASSERT_TRUE(loaded);
    EXPECT_EQ(loaded->Startup().max_cluster_buckets, 0u);
    EXPECT_EQ(loaded->Startup().write_lanes_per_server, 16u);
    EXPECT_EQ(loaded->Startup().offline_delete_concurrency, 12u);
    SetFlag("local_mem_low_watermark_pct", "257");
    EXPECT_FALSE(ServerSettings::Load(true));
    EXPECT_FALSE(ServerSettings::Load(false));
    SetFlag("local_mem_low_watermark_pct", "75");
    SetFlag("pending_ttl_ms", "30001");
    EXPECT_FALSE(ServerSettings::Load(true));
    SetFlag("submission_protection_ms", "33001");
    EXPECT_TRUE(ServerSettings::Load(true));
}

TEST_F(ServerSettingsTest, CapacityLimitsAndIndexReservation) {
    SetFlag("object_index_shards", "16");
    SetFlag("object_index_initial_slots_per_shard", "17");
    EXPECT_FALSE(ServerSettings::Load(true));
    SetFlag("object_index_initial_slots_per_shard", "64");
    ASSERT_NO_FATAL_FAILURE(UseFile(R"({"max_cluster_buckets":101})"));
    const auto worker = settings->Startup();
    EXPECT_EQ(worker.object_index_initial_slots_per_shard, 64u);
    EXPECT_EQ(worker.GcHighWatermarkBuckets(), 85u);
    EXPECT_EQ(worker.GcRoundEvictionBuckets(), 11u);
    EXPECT_EQ(worker.low_utilization_evict_batch_size, 4u);
    EXPECT_EQ(Write(R"({"name":"memory_budget_bytes","value":1024})").status,
              400);
    ASSERT_EQ(Write(R"({"name":"gc_high_watermark_pct","value":80})").status,
              200);
    ASSERT_EQ(Write(R"({"name":"gc_eviction_ratio_pct","value":5})").status,
              200);
    EXPECT_EQ(worker.Current().GcHighWatermarkBuckets(), 80u);
    EXPECT_EQ(worker.Current().GcRoundEvictionBuckets(), 6u);
}

TEST_F(ServerSettingsTest, LowUtilizationScanIntervalIsLive) {
    const char* name = "low_utilization_check_interval_ms";
    const auto item = Read(name)["parameters"][0];
    EXPECT_EQ(item["default"], 30000);
    EXPECT_EQ(item["unit"], "ms");
    EXPECT_EQ(item["dynamic"], true);
    auto worker = settings->Startup();
    const auto set = [&](int ms) {
        return Write(std::string("{\"name\":\"") + name +
                     "\",\"value\":" + std::to_string(ms) + "}");
    };
    EXPECT_EQ(set(999).status, 400);
    EXPECT_EQ(worker.Current().low_utilization_check_interval_ms, 30000u);
    EXPECT_EQ(set(1000).status, 200);
    EXPECT_EQ(worker.Current().low_utilization_check_interval_ms, 1000u);
    EXPECT_EQ(worker.Current().local_mem_check_interval_ms, 1000u);
    EXPECT_EQ(Write(R"({"name":"low_utilization_check_interval_ms"})").status,
              200);
    EXPECT_EQ(worker.Current().low_utilization_check_interval_ms, 30000u);
}

TEST_F(ServerSettingsTest, RejectFixedMemoryAtWriteCutoff) {
    SetFlag("object_index_shards", "16");
    SetFlag("object_index_initial_slots_per_shard", "64");
    SetFlag("memory_budget_bytes", "10000");
    const auto bytes = 16 * 64 * kObjectIndexSlotBytes;
    const auto margin = 9500 - bytes;
    SetFlag("local_mem_base_overhead_bytes", std::to_string(margin));
    EXPECT_FALSE(ServerSettings::Load(true));
    EXPECT_FALSE(ServerSettings::Load(false));
    SetFlag("local_mem_base_overhead_bytes", std::to_string(margin - 1));
    ASSERT_NO_FATAL_FAILURE(UseFile());
    const auto initial = Read();
    EXPECT_EQ(initial["warnings"].size(), 1u);
    for (const auto* edit :
         {R"({"name":"memory_budget_bytes","value":9999})",
          R"({"name":"local_mem_hard_reject_watermark_pct","value":94})",
          R"({"name":"local_mem_base_overhead_bytes","value":10000})",
          R"({"name":"local_mem_base_overhead_bytes",)"
          R"("value":18446744073709551615})"}) {
        EXPECT_EQ(Write(edit).status, 400) << edit;
    }
    EXPECT_EQ(Read(), initial);
    EXPECT_EQ(settings->Startup().Current().memory_budget_bytes, 10000u);
    auto edit =
        JsonBody(Write(R"({"name":"memory_budget_bytes","value":20000})"));
    EXPECT_FALSE(edit.isMember("warnings"));
}

TEST_F(ServerSettingsTest, OverheadAloneCannotBlockAllWrites) {
    SetFlag("memory_budget_bytes", "10000");
    SetFlag("local_mem_base_overhead_bytes", "9500");
    EXPECT_FALSE(ServerSettings::Load(true));
    SetFlag("memory_budget_bytes", "18446744073709551615");
    SetFlag("local_mem_hard_reject_watermark_pct", "100");
    SetFlag("local_mem_base_overhead_bytes", "18446744073709551614");
    EXPECT_TRUE(ServerSettings::Load(true));
    SetFlag("local_mem_base_overhead_bytes", "18446744073709551615");
    EXPECT_FALSE(ServerSettings::Load(true));
}

TEST_F(ServerSettingsTest, SameTimingLimitsAtStartupAndDuringUpdates) {
    ASSERT_NO_FATAL_FAILURE(UseFile());
    const auto before = Read();
    struct InvalidOption {
        const char* name;
        const char* value;
    };
    const InvalidOption cases[] = {{"summary_report_interval_ms", "15000"},
                                   {"gc_peer_timeout_ms", "1"},
                                   {"local_mem_check_interval_ms", "99"}};
    for (const auto& [name, bad] : cases) {
        std::ofstream(file) << "{\"" << name << "\":" << bad << "}";
        EXPECT_FALSE(ServerSettings::Load(true)) << name;
        EXPECT_FALSE(ServerSettings::Load(false)) << name;
        const auto edit =
            std::string("{\"name\":\"") + name + "\",\"value\":" + bad + "}";
        EXPECT_EQ(Write(edit).status, 400) << name;
    }
    EXPECT_EQ(Read(), before);
    EXPECT_EQ(Write(R"({"name":"gc_peer_timeout_ms","value":2})").status, 200);
    EXPECT_EQ(
        Write(R"({"name":"local_mem_check_interval_ms","value":100})").status,
        200);
    auto warn = JsonBody(
        Write(R"({"name":"summary_report_interval_ms","value":14999})"));
    EXPECT_EQ(warn["warnings"].size(), 1u);
    EXPECT_EQ(Write(R"({"name":"summary_report_interval_ms"})").status, 200);
    EXPECT_FALSE(Read().isMember("warnings"));
}

TEST_F(ServerSettingsTest, ShortDecisionIntervalWarnsWithoutChangingPolicy) {
    ASSERT_NO_FATAL_FAILURE(UseFile(R"({"max_cluster_buckets":1000})"));
    auto reply = JsonBody(
        Write(R"({"name":"eviction_check_interval_ms","value":1000})"));
    EXPECT_EQ(reply["warnings"].size(), 1u);
    EXPECT_EQ(Read()["warnings"], reply["warnings"]);
    EXPECT_EQ(settings->Startup().Current().GcRoundEvictionBuckets(), 100u);
    EXPECT_EQ(Write(R"({"name":"max_cluster_buckets"})").status, 200);
    EXPECT_FALSE(Read().isMember("warnings"));
}

TEST_F(ServerSettingsTest, EveryListedNameObeysDynamicFlag) {
    ASSERT_NO_FATAL_FAILURE(UseFile());
    const auto params = Read()["parameters"];
    Json::Value changes;
    for (const auto& p : params) {
        const auto name = p["name"].asString();
        changes[name] = p["value"];
        auto reply = Write("{\"name\":\"" + name + "\"}");
        EXPECT_EQ(reply.status, p["dynamic"].asBool() ? 200 : 400) << name;
    }
    changes.removeMember("config_file");
    changes["dfs_root"] = "/new/root";
    changes["etcd_endpoints"] = "new:2379";
    changes["bucket_capacity"] = 131072;
    changes["alignment"] = 8192;
    changes["write_lanes"] = 5;
    changes["ready_buckets_per_lane"] = 4;
    changes["enable_metrics"] = false;
    changes["local_mem_base_overhead_bytes"] = Json::UInt64(1ULL << 32);
    changes["max_cluster_buckets"] = 0;
    ASSERT_NO_FATAL_FAILURE(UseFile(changes.toStyledString()));
    EXPECT_EQ(settings->Startup().ReadyBucketTarget(), 20u);
    EXPECT_EQ(settings->Startup().dfs_root, "/new/root");
    EXPECT_EQ(settings->Startup().etcd_endpoints, "new:2379");
    const auto loaded = Read()["parameters"];
    for (const auto& p : loaded) {
        const auto name = p["name"].asString();
        if (name == "dfs_root" || name == "etcd_endpoints" ||
            name == "config_file")
            continue;
        EXPECT_EQ(p["value"].asString(), changes[name].asString()) << name;
    }
}

TEST_F(ServerSettingsTest, ValidateProcessDeadlinesAndLayoutTogether) {
    ASSERT_NO_FATAL_FAILURE(UseFile());
    for (const auto* bad :
         {R"({"lease_watchdog_interval_ms":1000})",
          R"({"mount_max_age_ms":1000})",
          R"({"bucket_create_retry_max_ms":999})",
          R"({"listen_address":"0.0.0.0"})",
          R"({"ready_buckets_per_lane":4294967295})", R"({"write_lanes":0})",
          R"({"bucket_table_shards":3})", R"({"alignment":131072})",
          R"({"metrics_host":"invalid"})", R"({"config_file":"/tmp/x"})",
          R"({"metrics_port":65536})"}) {
        std::ofstream(file) << bad;
        EXPECT_FALSE(ServerSettings::Load(true));
        EXPECT_FALSE(ServerSettings::Load(false));
    }
    EXPECT_EQ(Read()["version"], 1);
}

TEST_F(ServerSettingsTest, SharedHttpUsesMasterFlagsAndOwnPort) {
    const auto& initial = settings->Startup();
    EXPECT_EQ(initial.listen_port, 50051);
    EXPECT_EQ(initial.metrics_port, 9104);
    EXPECT_EQ(initial.metrics_host, "0.0.0.0");
    EXPECT_TRUE(initial.enable_metrics);
    ASSERT_TRUE(initial.runtime);
    EXPECT_EQ(Read("metrics_port")["parameters"][0]["default"], 9104);
    SetFlag("metrics_port", "19103");
    SetFlag("metrics_host", "127.0.0.2");
    auto custom = ServerSettings::Load(false);
    ASSERT_TRUE(custom);
    EXPECT_EQ(custom->Startup().metrics_port, 19103);
    EXPECT_EQ(custom->Startup().metrics_host, "127.0.0.2");
    EXPECT_EQ(custom->Startup().listen_port, 50051);
}

TEST_F(ServerSettingsTest, NoOtherHttpListenerNamesOrMetadataServer) {
    SetFlag("config_file", file.string());
    for (const auto* key :
         {"config_host", "config_port", "http_host", "http_port",
          "enable_http_metadata_server", "http_metadata_server_port"}) {
        gflags::CommandLineFlagInfo info;
        EXPECT_FALSE(gflags::GetCommandLineFlagInfo(key, &info)) << key;
        EXPECT_EQ(settings->ListParams(key).status, 404) << key;
        std::ofstream(file) << "{\"" << key << "\":0}";
        EXPECT_FALSE(ServerSettings::Load(true)) << key;
    }
}

TEST_F(ServerSettingsTest, FileRetainsSharedEndpointAfterEdit) {
    ASSERT_NO_FATAL_FAILURE(
        UseFile(R"({"metrics_port":19103,"metrics_host":"127.0.0.1"})"));
    EXPECT_EQ(settings->Startup().metrics_port, 19103);
    EXPECT_EQ(settings->Startup().metrics_host, "127.0.0.1");
    EXPECT_EQ(
        Write(R"({"name":"offline_delete_concurrency","value":2})").status,
        200);
    Json::Value saved;
    std::ifstream input(file);
    input >> saved;
    EXPECT_EQ(saved["metrics_port"], 19103);
    EXPECT_EQ(saved["metrics_host"], "127.0.0.1");
    EXPECT_FALSE(saved.isMember("config_port"));
}

TEST_F(ServerSettingsTest, ExplicitListenerFlagsOverrideFileLikeMaster) {
    SetFlag("metrics_host", "127.0.0.1");
    SetFlag("metrics_port", "0");
    ASSERT_NO_FATAL_FAILURE(
        UseFile(R"({"metrics_port":19103,"metrics_host":"0.0.0.0"})"));
    EXPECT_EQ(settings->Startup().metrics_host, "127.0.0.1");
    EXPECT_EQ(settings->Startup().metrics_port, 0);
    EXPECT_EQ(Read("metrics_port")["parameters"][0]["source"], "flag");
    ASSERT_EQ(
        Write(R"({"name":"offline_delete_concurrency","value":2})").status,
        200);
    Json::Value saved;
    std::ifstream input(file);
    input >> saved;
    EXPECT_EQ(saved["metrics_host"], "0.0.0.0");
    EXPECT_EQ(saved["metrics_port"], 19103);
}

TEST_F(ServerSettingsTest, EditAndResetOnlyAffectCurrentProcess) {
    SetFlag("max_cluster_buckets", "55");
    ASSERT_NO_FATAL_FAILURE(UseFile());
    const auto worker = settings->Startup();
    auto response =
        JsonBody(Write(R"({"name":"max_cluster_buckets","value":0})"));
    EXPECT_EQ(response["persistent"], false);
    EXPECT_EQ(Read()["persistent"], false);
    EXPECT_EQ(response["previous"], 55);
    EXPECT_EQ(response["value"], 0);
    EXPECT_EQ(worker.Current().max_cluster_buckets, 0u);
    EXPECT_EQ(Read("max_cluster_buckets")["parameters"][0]["source"],
              "runtime");
    auto restart = ServerSettings::Load(false);
    ASSERT_TRUE(restart);
    EXPECT_EQ(restart->Startup().max_cluster_buckets, 55u);
    auto reset = JsonBody(Write(R"({"name":"max_cluster_buckets"})"));
    EXPECT_TRUE(reset["reset"].asBool());
    EXPECT_TRUE(reset["value"].isNull());
    EXPECT_FALSE(worker.Current().max_cluster_buckets);
    restart = ServerSettings::Load(false);
    ASSERT_TRUE(restart);
    EXPECT_EQ(restart->Startup().max_cluster_buckets, 55u);
    EXPECT_EQ(Read()["version"], 3);
}

TEST_F(ServerSettingsTest, RejectBadTypeRangeAliasAndBatch) {
    ASSERT_NO_FATAL_FAILURE(UseFile());
    const auto before = Read();
    for (const auto* edit :
         {R"({"name":"unknown","value":1})",
          R"({"name":"--offline_delete_concurrency","value":1})",
          R"({"name":"write_lanes_per_server","value":3})",
          R"({"name":"bucket_capacity","value":131072})",
          R"({"name":"local_mem_low_watermark_pct","value":90})",
          R"({"name":"local_mem_low_watermark_pct","value":257})",
          R"({"name":"cleaning_retry_min_ms","value":300001})",
          R"({"name":"offline_delete_concurrency","value":257})",
          R"({"name":"offline_deletes_per_second","value":0})",
          R"({"name":"memory_budget_bytes","value":1.0})",
          R"({"name":"memory_budget_bytes","value":-1})",
          R"({"name":"memory_budget_bytes","value":null})",
          R"({"name":"memory_budget_bytes","value":"1"})",
          R"({"name":"memory_budget_bytes","value":1,"value":2})",
          R"({"name":"memory_budget_bytes","value":1,"extra":2})",
          R"({"name":"low_utilization_threshold_pct","value":true})",
          R"({"name":"low_utilization_evict_batch_size","value":0})",
          R"({"name":"gc_high_watermark_pct","value":101})",
          R"({"name":"gc_eviction_ratio_pct","value":0})",
          R"({"name":"gc_eviction_ratio_pct","value":257})",
          R"({"name":"high_watermark_buckets","value":12})",
          R"({"name":"gc_peer_timeout_ms","value":4294967296})",
          R"({"changes":{"memory_budget_bytes":42}})",
          R"({"rollback":true})",
          "{}",
          "[]",
          "null"}) {
        EXPECT_EQ(Write(edit).status, 400) << edit;
    }
    EXPECT_EQ(Read(), before);
    EXPECT_EQ(settings->Startup().Current().memory_budget_bytes,
              ServerConfig{}.memory_budget_bytes);
}

TEST_F(ServerSettingsTest, ResetAlsoChecksDependentWatermarks) {
    ASSERT_EQ(
        Write(R"({"name":"local_mem_low_watermark_pct","value":60})").status,
        200);
    ASSERT_EQ(
        Write(R"({"name":"local_mem_evict_watermark_pct","value":70})").status,
        200);
    EXPECT_EQ(Write(R"({"name":"local_mem_low_watermark_pct"})").status, 400);
    EXPECT_EQ(settings->Startup().Current().local_mem_low_watermark_pct, 60);
    EXPECT_EQ(Read()["version"], 3);
}

TEST_F(ServerSettingsTest, ConditionalWritesSerializeCompetingWriters) {
    const auto edit = R"({"name":"offline_deletes_per_second","value":42})";
    auto tag = settings->ListParams().etag;
    ASSERT_FALSE(tag.empty());
    EXPECT_EQ(settings->UpdateParams(edit, "stale").status, 412);
    std::atomic<int> wins{0}, conflicts{0};
    auto race = [&] {
        const auto status = settings->UpdateParams(edit, tag).status;
        if (status == 200) ++wins;
        if (status == 412) ++conflicts;
    };
    std::thread a(race), b(race);
    a.join();
    b.join();
    EXPECT_EQ(wins, 1);
    EXPECT_EQ(conflicts, 1);
    EXPECT_EQ(Read()["version"], 2);
    EXPECT_EQ(settings->Startup().Current().offline_deletes_per_second, 42u);
}

TEST_F(ServerSettingsTest, PreserveExternalEditsAndReloadOnlyAtStartup) {
    ASSERT_NO_FATAL_FAILURE(UseFile(R"({"offline_delete_concurrency":7})"));
    const std::string staged =
        R"({"rpc_io_threads":16, "offline_delete_concurrency":9})";
    std::ofstream(file) << staged;
    auto edit =
        JsonBody(Write(R"({"name":"offline_delete_concurrency","value":5})"));
    EXPECT_EQ(edit["previous"], 7);
    EXPECT_EQ(settings->Startup().Current().offline_delete_concurrency, 5u);
    EXPECT_EQ(Write(R"({"name":"offline_delete_concurrency"})").status, 200);
    EXPECT_EQ(settings->Startup().Current().offline_delete_concurrency, 8u);
    std::ifstream input(file);
    std::string line;
    ASSERT_TRUE(std::getline(input, line));
    EXPECT_EQ(line, staged);
    auto restart = ServerSettings::Load(false);
    ASSERT_TRUE(restart);
    EXPECT_EQ(restart->Startup().rpc_io_threads, 16u);
    EXPECT_EQ(restart->Startup().offline_delete_concurrency, 9u);
}

TEST_F(ServerSettingsTest, LiveChangesNeedNoConfigFileAccess) {
    ASSERT_NO_FATAL_FAILURE(UseFile());
    std::filesystem::remove(file);
    std::filesystem::create_directory(file);
    EXPECT_EQ(
        Write(R"({"name":"offline_delete_concurrency","value":5})").status,
        200);
    EXPECT_EQ(Read()["version"], 2);
    EXPECT_EQ(settings->Startup().Current().offline_delete_concurrency, 5u);
    EXPECT_TRUE(std::filesystem::is_directory(file));
    EXPECT_FALSE(ServerSettings::Load(true));
}

TEST_F(ServerSettingsTest, CliHelpAndInvalidArgumentsNeedNoServer) {
    auto help = Cli({"--help"});
    ASSERT_EQ(help.code, 0);
    EXPECT_NE(help.out.find("127.0.0.1:9104"), std::string::npos);
    EXPECT_NE(help.out.find("--command=update_params"), std::string::npos);
    EXPECT_NE(help.out.find("--pretty"), std::string::npos);
    for (const auto* bad :
         {"--addr=localhost:1", "--addr=127.0.0.1:0", "--addr=127.0.0.1:65536",
          "--name=x", "--value=3", "--pretty=yes", "--config_port=1",
          "--command=list_params"}) {
        auto result = Cli({"--command=list_params", bad});
        EXPECT_NE(result.code, 0);
        EXPECT_TRUE(result.out.empty());
        EXPECT_FALSE(result.error.empty());
    }
    const std::string name = "--name=offline_delete_concurrency";
    for (const auto* bad :
         {"--value=", "--value=-1", "--value=1s", "--value=4294967296",
          "--value=true", "--name=local_mem_low_watermark_pct"}) {
        auto result = Cli({"--command=update_params", name, bad});
        EXPECT_NE(result.code, 0);
        EXPECT_TRUE(result.out.empty());
        EXPECT_EQ(result.error.find("connect"), std::string::npos);
    }
    auto missing = Cli({"--command=update_params"});
    EXPECT_NE(missing.code, 0);
    EXPECT_NE(missing.error.find("name"), std::string::npos);
}

std::string Scrape(bool summary) {
    return summary ? "summary_count 1\n" : "full_count 2\n";
}

std::string Request(uint16_t port, const std::string& path,
                    const std::string& body = "") {
    asio::ip::tcp::iostream socket;
    socket.expires_after(std::chrono::seconds(3));
    socket.connect("127.0.0.1", std::to_string(port));
    socket << (body.empty() ? "GET " : "POST ") << path
           << " HTTP/1.1\r\nHost: localhost\r\n"
           << "Content-Type: application/json\r\n"
           << "Content-Length: " << body.size() << "\r\n"
           << "Connection: close\r\n\r\n"
           << body << std::flush;
    std::stringstream response;
    response << socket.rdbuf();
    return response.str();
}

TEST_F(ServerSettingsTest, LoopbackHttpLifecycleAndPortConflict) {
    ASSERT_NO_FATAL_FAILURE(
        UseFile(R"({"metrics_host":"127.0.0.1","metrics_port":0})"));
    HttpServer http;
    const auto ready = [] { return true; };
    EXPECT_FALSE(http.Start(*settings, {}, ready));
    ASSERT_TRUE(http.Start(*settings, Scrape, ready));
    EXPECT_NE(http.Port(), 0);
    EXPECT_FALSE(http.Start(*settings, Scrape, ready));
    std::ofstream(file) << R"({"metrics_host":"127.0.0.1","metrics_port":)"
                        << http.Port() << "}";
    auto other = ServerSettings::Load(false);
    ASSERT_TRUE(other);
    HttpServer conflict;
    EXPECT_FALSE(conflict.Start(*other, Scrape, ready));
    http.Stop();
    http.Stop();
    EXPECT_EQ(http.Port(), 0);
    ASSERT_TRUE(http.Start(*settings, Scrape, ready));
}

TEST_F(ServerSettingsTest, LoopbackHttpCliListsEditsAndResets) {
    ASSERT_NO_FATAL_FAILURE(
        UseFile(R"({"metrics_host":"127.0.0.1","metrics_port":0})"));
    HttpServer server;
    std::atomic<bool> ready{true};
    ASSERT_TRUE(server.Start(*settings, Scrape, [&] { return ready.load(); }));
    const auto addr = "--addr=127.0.0.1:" + std::to_string(server.Port());
    auto list = Cli({addr, "--command=list_params"});
    ASSERT_EQ(list.code, 0) << list.error;
    ASSERT_TRUE(list.error.empty());
    EXPECT_EQ(JsonBody({200, list.out}), Read());
    const std::string cmd = "--command=update_params";
    const std::string key = "--name=offline_delete_concurrency";
    auto edit = Cli({cmd, addr, key, "--value=6"});
    ASSERT_EQ(edit.code, 0) << edit.error;
    EXPECT_EQ(JsonBody({200, edit.out})["value"], 6);
    EXPECT_EQ(settings->Startup().Current().offline_delete_concurrency, 6u);
    auto table = Cli({addr, "--pretty=true", "--command=list_params"});
    ASSERT_EQ(table.code, 0) << table.error;
    std::istringstream input(table.out);
    std::string header, line;
    ASSERT_TRUE(std::getline(input, header));
    EXPECT_TRUE(header.starts_with("NAME "));
    EXPECT_NE(header.find("DESCRIPTION"), std::string::npos);
    ASSERT_TRUE(std::getline(input, line));
    EXPECT_EQ(line.find_first_not_of(" -"), std::string::npos);
    EXPECT_EQ(table.out.find('|'), std::string::npos);
    EXPECT_EQ(table.out.find('+'), std::string::npos);
    size_t rows = 0;
    while (std::getline(input, line)) {
        ++rows;
        if (line.starts_with("offline_delete_concurrency ")) {
            EXPECT_EQ(line.at(header.find("VALUE")), '6');
        }
    }
    EXPECT_EQ(rows, 79u);
    EXPECT_NE(Cli({cmd, addr, key, "--value=0"}).code, 0);
    EXPECT_EQ(settings->Startup().Current().offline_delete_concurrency, 6u);
    auto reset = Cli({cmd, addr, key, "--pretty=true"});
    ASSERT_EQ(reset.code, 0) << reset.error;
    EXPECT_TRUE(JsonBody({200, reset.out})["reset"].asBool());
    EXPECT_EQ(settings->Startup().Current().offline_delete_concurrency, 8u);
    ready = false;
    EXPECT_NE(Cli({cmd, addr, key, "--value=1"}).code, 0);
    EXPECT_EQ(settings->Startup().Current().offline_delete_concurrency, 8u);
    server.Stop();
}

TEST_F(ServerSettingsTest, LoopbackMetricsAndParamsShareOnePort) {
    ASSERT_NO_FATAL_FAILURE(
        UseFile(R"({"metrics_host":"127.0.0.1","metrics_port":0})"));
    std::atomic<bool> ready{false};
    HttpServer http;
    ASSERT_TRUE(http.Start(*settings, Scrape, [&] { return ready.load(); }));
    const auto port = http.Port();
    const auto list = Read();
    EXPECT_EQ(list["bound_metrics_port"], port);
    EXPECT_NE(Request(port, "/metrics").find("full_count 2"),
              std::string::npos);
    EXPECT_NE(Request(port, "/metrics/summary").find("summary_count 1"),
              std::string::npos);
    EXPECT_TRUE(Request(port, "/health").starts_with("HTTP/1.1 503"));
    EXPECT_TRUE(Request(port, "/list_params").starts_with("HTTP/1.1 200"));
    const auto query = Request(port, "/config?name=write_lanes");
    EXPECT_NE(query.find("write_lanes"), std::string::npos);
    EXPECT_EQ(query.find("dfs_root"), std::string::npos);
    const auto edit = R"({"name":"offline_delete_concurrency","value":3})";
    auto reply = Request(port, "/update_params", edit);
    EXPECT_TRUE(reply.starts_with("HTTP/1.1 503"));
    EXPECT_EQ(settings->Startup().Current().offline_delete_concurrency, 8u);
    ready = true;
    EXPECT_TRUE(Request(port, "/health").starts_with("HTTP/1.1 200"));
    reply = Request(port, "/config", edit);
    EXPECT_TRUE(reply.starts_with("HTTP/1.1 200"));
    EXPECT_EQ(settings->Startup().Current().offline_delete_concurrency, 3u);
    EXPECT_TRUE(Request(port, "/metrics").starts_with("HTTP/1.1 200"));
}

TEST_F(ServerSettingsTest, LoopbackDisablingMetricsKeepsManagement) {
    SetFlag("enable_metrics", "false");
    ASSERT_NO_FATAL_FAILURE(
        UseFile(R"({"metrics_host":"127.0.0.1","metrics_port":0})"));
    HttpServer http;
    ASSERT_TRUE(http.Start(*settings, {}, [] { return true; }));
    const auto port = http.Port();
    EXPECT_EQ(Read()["bound_metrics_port"], port);
    EXPECT_TRUE(Request(port, "/metrics").starts_with("HTTP/1.1 404"));
    EXPECT_TRUE(Request(port, "/metrics/summary").starts_with("HTTP/1.1 404"));
    EXPECT_TRUE(Request(port, "/health").starts_with("HTTP/1.1 200"));
    EXPECT_TRUE(Request(port, "/list_params").starts_with("HTTP/1.1 200"));
    const auto edit = R"({"name":"offline_delete_concurrency","value":2})";
    const auto reply = Request(port, "/update_params", edit);
    EXPECT_TRUE(reply.starts_with("HTTP/1.1 200"));
    EXPECT_EQ(settings->Startup().Current().offline_delete_concurrency, 2u);
}

}  // namespace
}  // namespace mooncake::moonindex
