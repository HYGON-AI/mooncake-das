#include "moonindex/server_settings.h"

#include <charconv>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <mutex>
#include <type_traits>
#include <utility>

#include <asio/ip/address.hpp>
#include <gflags/gflags.h>
#include <glog/logging.h>
#include <json/json.h>

DEFINE_uint32(max_read_batch_keys, 0, "Deprecated and ignored");

namespace {
const mooncake::moonindex::ServerOptions defaults;
template <typename T>
T FlagDefault(T value) {
    return value;
}
uint64_t FlagDefault(std::optional<uint64_t> value) {
    return value.value_or(0);
}
}  // namespace

#define MI_PARAM(type, name, ...) MI_ALIAS(type, name, name, __VA_ARGS__)
#define MI_ALIAS(type, name, field, mode, scope, unit, bounds, help) \
    DEFINE_##type(name, FlagDefault(defaults.field),                 \
                  help " (" unit ", " bounds ", " #mode ")");
#include "server_parameters.inc"
#undef MI_ALIAS

namespace mooncake::moonindex {
namespace {
using Json::Value;
constexpr size_t kMaxBytes = 65536;

template <class T>
Value Encode(const T& value) {
    if constexpr (std::is_same_v<T, std::optional<uint64_t>>) {
        return value ? Value(Json::UInt64(*value)) : Value{};
    } else if constexpr (std::is_unsigned_v<T> && !std::is_same_v<T, bool>) {
        return Json::UInt64(value);
    } else {
        return value;
    }
}

bool Unsigned(const Value& v) {
    return (v.type() == Json::uintValue || v.type() == Json::intValue) &&
           v.isUInt64();
}

template <class T>
bool Decode(T& out, const Value& value, const T& initial) {
    if (value.isNull()) {
        out = initial;
    } else if constexpr (std::is_same_v<T, std::string>) {
        if (!value.isString()) return false;
        out = value.asString();
        if (out.find('\0') != out.npos) return false;
    } else if constexpr (std::is_same_v<T, bool>) {
        if (!value.isBool()) return false;
        out = value.asBool();
    } else {
        if (!Unsigned(value)) return false;
        if constexpr (std::is_integral_v<T>) {
            if (value.asUInt64() > std::numeric_limits<T>::max()) {
                return false;
            }
        }
        out = value.asUInt64();
    }
    return true;
}

struct Parameter {
    const char* name;
    const char* type;
    const char* scope;
    const char* unit;
    const char* bounds;
    const char* description;
    bool live;
    Value (*flag)();
    Value (*get)(const ServerOptions&);
    bool (*set)(ServerOptions&, const Value&);

    Value Display(const ServerOptions& options) const {
        if ((name == std::string_view("config_file") ||
             name == std::string_view("etcd_endpoints") ||
             name == std::string_view("dfs_root")) &&
            !get(options).asString().empty()) {
            return "***";
        }
        return get(options);
    }
};

#define MI_ALIAS(type, name, field, mode, scope, unit, bounds, help) \
    {#name,                                                          \
     #type,                                                          \
     #scope,                                                         \
     unit,                                                           \
     bounds,                                                         \
     help,                                                           \
     #mode == std::string_view("live"),                              \
     [] { return Encode(FLAGS_##name); },                            \
     [](const ServerOptions& o) { return Encode(o.field); },         \
     [](ServerOptions& o, const Value& v) {                          \
         return Decode(o.field, v, defaults.field);                  \
     }},
const Parameter parameters[] = {
#include "server_parameters.inc"
};
#undef MI_ALIAS
#undef MI_PARAM

const Parameter* FindParameter(std::string_view name) {
    for (const auto& p : parameters) {
        if (name == p.name) return &p;
    }
    return nullptr;
}

bool Parse(std::string_view text, Value& out) {
    if (text.empty() || text.size() > kMaxBytes) return false;
    Json::CharReaderBuilder builder;
    Json::CharReaderBuilder::strictMode(&builder.settings_);
    builder["rejectDupKeys"] = true;
    builder["failIfExtra"] = true;
    builder["stackLimit"] = 16;
    std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
    try {
        return reader->parse(text.data(), text.data() + text.size(), &out,
                             nullptr) &&
               out.isObject();
    } catch (const Json::Exception&) {
        return false;
    }
}

std::string Dump(const Value& value) {
    Json::StreamWriterBuilder builder;
    builder["indentation"] = "";
    return Json::writeString(builder, value);
}

bool ReadOverrides(const std::string& path, Value& out) {
    if (path.empty()) return true;
    std::error_code ec;
    if (!std::filesystem::is_regular_file(
            std::filesystem::symlink_status(path, ec))) {
        return false;
    }
    std::ifstream input(path);
    std::string data(kMaxBytes + 1, '\0');
    input.read(data.data(), data.size());
    data.resize(input.gcount());
    return input.eof() && !input.bad() && Parse(data, out);
}

bool Identifier(const std::string& s) {
    return !s.empty() && s.size() <= 128 &&
           s.find_first_not_of(
               "abcdefghijklmnopqrstuvwxyz"
               "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
               "0123456789-_.") == s.npos;
}

bool Validate(ServerOptions o, const Value& sources, bool check) {
    // The lightweight check may omit required deployment-specific fields.
    auto required = [&](const char* key) {
        return !check || sources.isMember(key);
    };
    if (!required("bucket_capacity")) o.bucket_capacity = o.alignment;
    // Keep fail-stop within the registration safety margin. This is
    // specific to the process watchdog, not the standalone lease client.
    const auto stop =
        uint64_t{o.lease_watchdog_interval_ms} + o.server_exit_timeout_ms;
    if (stop >= o.lease_safety_margin_ms || !o.Validate() ||
        !BucketSlabPool::IsValidSlabSize(o.slab_size) ||
        !o.startup_timeout_ms) {
        return false;
    }
    const auto port = [](int v) { return v >= 0 && v <= UINT16_MAX; };
    if (!port(o.listen_port) || !port(o.metrics_port)) return false;
    asio::error_code host_error;
    asio::ip::make_address(o.metrics_host, host_error);
    if (host_error || o.metrics_host.find('%') != std::string::npos) {
        return false;
    }
    if (required("listen_address")) {
        asio::error_code ec;
        const auto ip = asio::ip::make_address(o.listen_address, ec);
        if (ec || ip.is_unspecified() ||
            o.listen_address.find('%') != std::string::npos ||
            (ip.is_v6() && ip.to_v6().is_v4_mapped())) {
            return false;
        }
    }
    return (!required("cluster_id") || Identifier(o.cluster_id)) &&
           (!required("dfs_root") || !o.dfs_root.empty()) &&
           (!required("etcd_endpoints") ||
            o.etcd_endpoints.find_first_not_of(" ,\t\r\n") !=
                std::string::npos);
}

struct Revision {
    ServerOptions target;
    Value sources{Json::objectValue};
    Value warnings{Json::arrayValue};

    void CheckWarnings(bool check) {
        warnings.clear();
        const auto warn = [&](const char* message) {
            warnings.append(message);
            if (check) {
                std::cerr << "WARNING: " << message << '\n';
            } else {
                LOG(WARNING) << message;
            }
        };
        if (!target.FixedMemoryFits(target.local_mem_evict_watermark_pct)) {
            warn(
                "Index reservation and fixed overhead reach the local "
                "eviction watermark");
        }
        if (uint64_t{target.summary_report_interval_ms} +
                target.gc_peer_timeout_ms >=
            target.max_snapshot_age_ms) {
            warn(
                "Report interval plus peer timeout may exhaust the "
                "snapshot lifetime");
        }
        if (target.HasGcCapacityConfig() &&
            target.eviction_check_interval_ms <
                target.gc_retire_grace_period_ms) {
            warn("GC can run again before retired buckets can be deleted");
        }
    }

    bool LoadFile(const Value& patch) {
        if (!patch.isObject()) return false;
        size_t found = 0;
        for (const auto& p : parameters) {
            if (!patch.isMember(p.name)) continue;
            const auto& value = patch[p.name];
            if (!p.set(target, value)) return false;
            sources[p.name] = value.isNull() ? "default" : "file";
            ++found;
        }
        return found == patch.size();
    }
};

ConfigReply Error(int status, const std::string& message) {
    Value out;
    out["error"] = message;
    return {status, Dump(out)};
}
}  // namespace

ConfigReply EncodeParamEdit(std::string_view name,
                            std::optional<std::string_view> value) {
    const auto* p = FindParameter(name);
    if (!p) return Error(400, "unknown parameter (see list_params)");
    if (!p->live) return Error(400, "parameter requires restart");
    Value request;
    request["name"] = p->name;
    if (value) {
        const auto text = *value;
        const std::string_view type = p->type;
        if (type == "string") {
            request["value"] = std::string(text);
        } else if (type == "bool") {
            if (text != "true" && text != "false") {
                return Error(400, "expected true or false");
            }
            request["value"] = text == "true";
        } else {
            uint64_t n = 0;
            const auto* end = text.data() + text.size();
            auto result = std::from_chars(text.data(), end, n);
            if (result.ec != std::errc{} || result.ptr != end ||
                (type == "uint32" && n > UINT32_MAX) ||
                (type == "int32" && n > INT32_MAX)) {
                return Error(400, std::string("expected ") + p->type);
            }
            request["value"] = Json::UInt64(n);
        }
    }
    return {200, Dump(request)};
}

struct ServerSettings::State {
    std::mutex mutex;
    std::string epoch;
    uint16_t rpc_port = 0, http_port = 0;
    ServerOptions startup;
    uint64_t version = 1;
    std::unique_ptr<Revision> current = std::make_unique<Revision>();
    std::string Tag() const {
        return "\"" + epoch + ":" + std::to_string(version) + "\"";
    }

    Value Header() const {
        Value out;
        out["server_epoch"] = epoch;
        out["version"] = Json::UInt64(version);
        out["persistent"] = false;
        if (!current->warnings.empty()) out["warnings"] = current->warnings;
        out["bound_rpc_port"] = rpc_port;
        out["bound_metrics_port"] = http_port;
        return out;
    }
};

ServerSettings::ServerSettings() : state_(std::make_unique<State>()) {}
ServerSettings::~ServerSettings() = default;

std::unique_ptr<ServerSettings> ServerSettings::Load(bool check) {
    auto result = std::unique_ptr<ServerSettings>(new ServerSettings);
    auto& s = *result->state_;
    auto& current = *s.current;
    for (const auto& p : parameters) {
        if (gflags::GetCommandLineFlagInfoOrDie(p.name).is_default) continue;
        if (!p.set(current.target, p.flag())) {
            LOG(ERROR) << "Invalid flag --" << p.name;
            return nullptr;
        }
        current.sources[p.name] = "flag";
    }
    if (FLAGS_max_read_batch_keys) {
        LOG(WARNING) << "--max_read_batch_keys is deprecated and ignored";
    }
    Value overrides(Json::objectValue);
    if (!ReadOverrides(current.target.config_file, overrides) ||
        overrides.isMember("config_file") || !current.LoadFile(overrides)) {
        LOG(ERROR) << "Invalid MoonIndex server config file";
        return nullptr;
    }
    // Match Master: an explicit listener flag overrides the file, including
    // loopback and port zero for isolated test processes.
    for (const char* key : {"metrics_host", "metrics_port"}) {
        if (gflags::GetCommandLineFlagInfoOrDie(key).is_default) continue;
        const auto* p = FindParameter(key);
        if (!p || !p->set(current.target, p->flag())) return nullptr;
        current.sources[key] = "flag";
    }
    if (!Validate(current.target, current.sources, check)) {
        LOG(ERROR) << "Invalid MoonIndex server options or config file";
        return nullptr;
    }
    current.CheckWarnings(check);
    s.startup = current.target;
    s.startup.runtime = std::make_shared<RuntimeConfig>(s.startup);
    return result;
}

auto ServerSettings::Startup() const -> const ServerOptions& {
    return state_->startup;
}

void ServerSettings::BindEpoch(std::string epoch, uint16_t rpc_port) {
    state_->epoch = std::move(epoch);
    state_->rpc_port = rpc_port;
}

void ServerSettings::SetHttpPort(uint16_t port) {
    std::lock_guard lock(state_->mutex);
    state_->http_port = port;
}

ConfigReply ServerSettings::ListParams(std::string_view name) const {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    auto out = s.Header();
    auto& entries = out["parameters"];
    ServerOptions active = s.startup;
    static_cast<ServerConfig&>(active) = s.startup.Current();
    for (const auto& p : parameters) {
        if (!name.empty() && name != p.name) continue;
        Value item;
        item["name"] = p.name;
        item["value"] = p.Display(active);
        item["default"] = p.Display(defaults);
        item["flag"] = std::string("--") + p.name;
        item["env"] = Json::Value{};
        item["dynamic"] = p.live;
        item["description"] = p.description;
        item["unit"] = p.unit;
        item["type"] = p.type;
        item["range"] = p.bounds;
        item["scope"] = p.scope;
        item["source"] = s.current->sources.get(p.name, "default");
        entries.append(std::move(item));
    }
    if (entries.empty()) return Error(404, "unknown parameter");
    return {200, Dump(out), s.Tag()};
}

ConfigReply ServerSettings::UpdateParams(std::string_view body,
                                         std::string_view if_match) {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    Value diff(Json::objectValue);
    const auto audit = [&](int status, const std::string& reason) {
        LOG(INFO) << "MoonIndex config epoch=" << s.epoch
                  << " version=" << s.version << " status=" << status
                  << " result=" << reason << " diff=" << Dump(diff);
        return status == 200 ? ConfigReply{} : Error(status, reason);
    };
    if (s.epoch.empty()) return audit(503, "not ready");
    if (!if_match.empty() && if_match != s.Tag()) {
        return audit(412, "stale epoch or version");
    }
    Value request;
    if (!Parse(body, request) || !request.isMember("name") ||
        !request["name"].isString()) {
        return audit(400, "expected a parameter name");
    }
    const bool reset = !request.isMember("value");
    if (request.size() != (reset ? 1u : 2u) ||
        (!reset && request["value"].isNull())) {
        return audit(400, "send only name and optional non-null value");
    }
    const auto* p = FindParameter(request["name"].asString());
    if (!p) return audit(400, "unknown parameter (see list_params)");
    if (!p->live) return audit(400, "parameter requires restart");

    // Publish only in memory. The JSON file is a startup input.
    auto next = std::make_unique<Revision>(*s.current);
    const auto& value = request["value"];
    if (!p->set(next->target, value)) {
        return audit(400, std::string(p->name) + " expects " + p->type +
                              " in range " + p->bounds);
    }
    diff["name"] = p->name;
    diff["from"] = p->Display(s.current->target);
    diff["to"] = p->Display(next->target);
    next->sources[p->name] = reset ? "default" : "runtime";
    if (!Validate(next->target, next->sources, false)) {
        return audit(400, std::string(p->name) +
                              ": invalid range or combination (" + p->bounds +
                              ")");
    }
    next->CheckWarnings(false);
    auto snapshot = std::make_shared<const ServerConfig>(next->target);
    s.current = std::move(next);
    s.startup.runtime->Publish(std::move(snapshot));
    ++s.version;
    audit(200, reset ? "reset" : "updated");
    auto out = s.Header();
    out["name"] = p->name;
    out["value"] = diff["to"];
    out["previous"] = diff["from"];
    out["reset"] = reset;
    return {200, Dump(out), s.Tag()};
}

}  // namespace mooncake::moonindex
