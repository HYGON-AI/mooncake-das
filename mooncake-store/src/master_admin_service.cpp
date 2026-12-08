#include "master_admin_service.h"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <exception>
#include <iomanip>
#include <limits>
#include <locale>
#include <map>
#include <sstream>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include <asio/executor_work_guard.hpp>
#include <glog/logging.h>
#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>
#else
#include <json/json.h>
#endif
#include <ylt/coro_io/coro_io.hpp>
#include <ylt/reflection/user_reflect_macro.hpp>
#include <ylt/struct_json/json_reader.h>
#include <ylt/struct_json/json_writer.h>
#include <ylt/util/tl/expected.hpp>

#include "allocator.h"
#include "config/distributed_storage_config.h"
#include "ha_metric_manager.h"
#include "master_metric_manager.h"
#include "runtime_log_config.h"
#include "rpc_service.h"
#include "types.h"
#include "version.h"

namespace mooncake {

const uint64_t kMetricReportIntervalSeconds = 10;

namespace {

std::string AppendMetricSections(std::string primary, std::string secondary) {
    if (!primary.empty() && primary.back() != '\n') {
        primary.push_back('\n');
    }
    primary += secondary;
    return primary;
}

struct HttpErrorResponse {
    bool success{false};
    int32_t error_code{0};
    std::string error_message;
};
YLT_REFL(HttpErrorResponse, success, error_code, error_message);

struct HttpSimpleErrorResponse {
    bool success{false};
    std::string error;
};
YLT_REFL(HttpSimpleErrorResponse, success, error);

template <typename T>
void WriteJsonResponse(coro_http::coro_http_response& resp,
                       coro_http::status_type status, const T& payload) {
    std::string json;
    struct_json::to_json(payload, json);
    resp.add_header("Content-Type", "application/json; charset=utf-8");
    resp.set_status_and_content(status, std::move(json));
}

template <typename T>
std::string EnumToString(const T& value) {
    std::ostringstream oss;
    oss << value;
    return oss.str();
}

coro_http::status_type ErrorCodeToHttpStatus(ErrorCode error) {
    switch (error) {
        case ErrorCode::INVALID_PARAMS:
            return coro_http::status_type::bad_request;
        case ErrorCode::JOB_NOT_FOUND:
        case ErrorCode::SEGMENT_NOT_FOUND:
        case ErrorCode::OBJECT_NOT_FOUND:
        case ErrorCode::TENANT_NOT_REGISTERED:
            return coro_http::status_type::not_found;
        case ErrorCode::UNAVAILABLE_IN_CURRENT_MODE:
        case ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS:
        case ErrorCode::TENANT_NOT_EMPTY:
            return coro_http::status_type::conflict;
        default:
            return coro_http::status_type::internal_server_error;
    }
}

void WriteErrorResponse(coro_http::coro_http_response& resp,
                        coro_http::status_type status, ErrorCode error,
                        std::string message = {}) {
    HttpErrorResponse payload;
    payload.error_code = toInt(error);
    payload.error_message =
        message.empty() ? toString(error) : std::move(message);
    WriteJsonResponse(resp, status, payload);
}

void WriteSimpleErrorResponse(coro_http::coro_http_response& resp,
                              coro_http::status_type status,
                              std::string error) {
    HttpSimpleErrorResponse payload;
    payload.error = std::move(error);
    WriteJsonResponse(resp, status, payload);
}

void SetServiceUnavailable(coro_http::coro_http_response& resp,
                           std::string message) {
    WriteErrorResponse(resp, coro_http::status_type::service_unavailable,
                       ErrorCode::UNAVAILABLE_IN_CURRENT_MODE,
                       std::move(message));
}

tl::expected<UUID, ErrorCode> ParseJobId(std::string_view job_id_view) {
    if (job_id_view.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    UUID job_id;
    if (!StringToUuid(std::string(job_id_view), job_id)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    return job_id;
}

std::string EscapeJson(std::string_view input) {
    std::string escaped;
    escaped.reserve(input.size());
    for (char ch : input) {
        switch (ch) {
            case '\\':
                escaped += "\\\\";
                break;
            case '"':
                escaped += "\\\"";
                break;
            case '\n':
                escaped += "\\n";
                break;
            case '\r':
                escaped += "\\r";
                break;
            case '\t':
                escaped += "\\t";
                break;
            default:
                escaped.push_back(ch);
                break;
        }
    }
    return escaped;
}

std::string EscapePrometheusLabel(std::string_view input) {
    std::string escaped;
    escaped.reserve(input.size());
    for (char ch : input) {
        switch (ch) {
            case '\\':
                escaped += "\\\\";
                break;
            case '"':
                escaped += "\\\"";
                break;
            case '\n':
                escaped += "\\n";
                break;
            default:
                escaped.push_back(ch);
                break;
        }
    }
    return escaped;
}

// Renders a ratio in plain decimal notation. The JSON writer shipped with
// ylt/iguana emits the shortest round-trip form, which turns values below 1
// into scientific notation (0.9 becomes "9E-1") and makes CLI output of the
// tuning endpoints hard to read. This wrapper keeps the wire format a plain
// decimal fraction while staying a JSON number, so readers keep parsing it as
// a double.
class JsonRatio {
   public:
    JsonRatio() = default;
    explicit JsonRatio(double value) : value_(value) {}

    double value() const { return value_; }

   private:
    double value_{0.0};
};

// Plain-decimal text that parses back to exactly the same double. The caller
// only passes watermarks, which are validated into [0, 1].
//
// Streams are explicitly imbued with the classic locale: the master can be
// embedded in a host process (embedded_master.cpp also starts this server), and
// a comma decimal separator from the host's LC_NUMERIC would emit "0,9", which
// is not valid JSON. Each precision is tried in increasing order and the first
// one that round-trips wins. This is not always the mathematically shortest
// form -- where adjacent doubles are unevenly spaced (powers of two) one extra
// digit can survive -- but it is short enough to read and never longer than
// needed to stay exact. Fixed notation needs up to 324 fractional digits for
// the smallest denormal (5e-324), so the loop covers the whole [0, 1] range.
std::string FormatJsonRatio(double value) {
    // A non-finite value here would mean state corruption rather than a user
    // typo. Report it as 0 rather than leaking "nan"/"inf" into the JSON body,
    // which would make the whole response unparseable. Log it because silently
    // reporting a watermark of 0 reads like "always evicting" and is harder to
    // trace back than a log line.
    if (!std::isfinite(value)) {
        LOG(ERROR) << "Non-finite DFS bucket tuning ratio reported, value="
                   << value << "; emitting 0.0 instead";
        return "0.0";
    }
    constexpr int kMaxFixedDecimals = 330;
    std::ostringstream out;
    out.imbue(std::locale::classic());
    for (int decimals = 0; decimals <= kMaxFixedDecimals; ++decimals) {
        out.str("");
        out.clear();
        out << std::fixed << std::setprecision(decimals) << value;
        std::istringstream parsed(out.str());
        parsed.imbue(std::locale::classic());
        double readback = 0.0;
        parsed >> readback;
        // A denormal underflow sets failbit while still yielding the exact
        // value, so the numeric comparison is the only reliable check.
        if (readback == value) {
            std::string text = out.str();
            // Keep the value visibly fractional so callers do not mistake it
            // for an integer knob.
            if (text.find('.') == std::string::npos) text += ".0";
            return text;
        }
    }
    // Unreachable for the validated [0, 1] range. Fall back to a form that is
    // correct for any finite double rather than reporting a wrong 0, even
    // though it may use an exponent.
    LOG(ERROR) << "Failed to format DFS bucket tuning ratio as a plain decimal, "
                  "falling back to default notation, value="
               << value;
    std::ostringstream fallback;
    fallback.imbue(std::locale::classic());
    fallback << std::setprecision(std::numeric_limits<double>::max_digits10)
             << value;
    return fallback.str();
}

template <bool Is_writing_escape, typename Stream>
void to_json_impl(Stream& ss, const JsonRatio& ratio) {
    const std::string text = FormatJsonRatio(ratio.value());
    ss.append(text.data(), text.size());
}

struct HttpDfsShardCountResponse {
    bool success{true};
    int shard_count{0};
};
YLT_REFL(HttpDfsShardCountResponse, success, shard_count);

struct HttpTenantQuotaSnapshot {
    std::string tenant_id;
    uint64_t requested_quota_bytes{0};
    uint64_t effective_quota_bytes{0};
    uint64_t charged_bytes{0};
    bool admission_closed{true};
    bool over_quota{false};
    bool has_explicit_policy{false};
};
YLT_REFL(HttpTenantQuotaSnapshot, tenant_id, requested_quota_bytes,
         effective_quota_bytes, charged_bytes, admission_closed, over_quota,
         has_explicit_policy);

HttpTenantQuotaSnapshot ToHttpTenantQuotaSnapshot(
    const TenantQuotaSnapshot& snapshot) {
    return HttpTenantQuotaSnapshot{
        .tenant_id = snapshot.tenant_id.value(),
        .requested_quota_bytes = snapshot.requested_quota_bytes,
        .effective_quota_bytes = snapshot.effective_quota_bytes,
        .charged_bytes = snapshot.charged_bytes,
        .admission_closed = snapshot.admission_closed,
        .over_quota = snapshot.over_quota,
        .has_explicit_policy = snapshot.has_explicit_policy,
    };
}

struct HttpTenantQuotaListResponse {
    bool success{true};
    std::vector<HttpTenantQuotaSnapshot> data;
};
YLT_REFL(HttpTenantQuotaListResponse, success, data);

struct HttpTenantQuotaResponse {
    bool success{true};
    HttpTenantQuotaSnapshot data;
};
YLT_REFL(HttpTenantQuotaResponse, success, data);

struct HttpTenantQuotaDeleteResponse {
    bool success{true};
    std::optional<HttpTenantQuotaSnapshot> data;
};
YLT_REFL(HttpTenantQuotaDeleteResponse, success, data);

struct HttpTenantQuotaPolicyRequest {
    uint64_t requested_quota_bytes{0};
};
YLT_REFL(HttpTenantQuotaPolicyRequest, requested_quota_bytes);

struct HttpDfsMaxBucketCountRequest {
    int64_t max_bucket_count{0};
};
YLT_REFL(HttpDfsMaxBucketCountRequest, max_bucket_count);

struct HttpDfsMaxBucketCountResponse {
    bool success{true};
    int64_t old_value{0};
    int64_t new_value{0};
};
YLT_REFL(HttpDfsMaxBucketCountResponse, success, old_value, new_value);

struct HttpDfsHeartbeatIntervalRequest {
    uint32_t interval_seconds{0};
};
YLT_REFL(HttpDfsHeartbeatIntervalRequest, interval_seconds);

struct HttpDfsHeartbeatIntervalResponse {
    bool success{true};
    uint32_t old_value{0};
    uint32_t new_value{0};
};
YLT_REFL(HttpDfsHeartbeatIntervalResponse, success, old_value, new_value);

struct HttpDfsBatchTimeoutFixedMsRequest {
    std::optional<uint64_t> timeout_ms;
};
YLT_REFL(HttpDfsBatchTimeoutFixedMsRequest, timeout_ms);

struct HttpDfsBatchTimeoutFixedMsResponse {
    bool success{true};
    uint64_t old_value{0};
    uint64_t new_value{0};
};
YLT_REFL(HttpDfsBatchTimeoutFixedMsResponse, success, old_value, new_value);

struct HttpDfsFilterModeRequest {
    std::optional<uint32_t> filter_mode;
};
YLT_REFL(HttpDfsFilterModeRequest, filter_mode);

struct HttpDfsFilterModeResponse {
    bool success{true};
    uint32_t old_value{0};
    uint32_t new_value{0};
};
YLT_REFL(HttpDfsFilterModeResponse, success, old_value, new_value);

// Partial runtime tuning update. Every field is optional: an unset field means
// "leave it alone", which keeps one endpoint usable for reading a single knob
// back or changing just one value.
struct HttpDfsBucketTuningUpdate {
    std::optional<int64_t> ready_bucket_count;
    std::optional<int64_t> bucket_allocation_timeout_ms;
    std::optional<double> eviction_high_watermark;
    std::optional<double> eviction_low_watermark;
    std::optional<int64_t> eviction_check_interval_seconds;
};
YLT_REFL(HttpDfsBucketTuningUpdate, ready_bucket_count,
         bucket_allocation_timeout_ms, eviction_high_watermark,
         eviction_low_watermark, eviction_check_interval_seconds);

// GET and PUT share this shape so a caller can diff old/new field by field.
// The watermarks are ratios in [0, 1] and are serialised as plain decimals so
// the terminal shows "0.9" instead of "9E-1".
struct HttpDfsBucketTuningResponse {
    bool success{true};
    int64_t ready_bucket_count{0};
    int64_t bucket_allocation_timeout_ms{0};
    JsonRatio eviction_high_watermark{};
    JsonRatio eviction_low_watermark{};
    int64_t eviction_check_interval_seconds{0};
    // False when the allocator cannot honour a change at runtime; the value is
    // still reported so the caller sees what the process is really using.
    bool ready_bucket_count_dynamic_mutable{false};
};
YLT_REFL(HttpDfsBucketTuningResponse, success, ready_bucket_count,
         bucket_allocation_timeout_ms, eviction_high_watermark,
         eviction_low_watermark, eviction_check_interval_seconds,
         ready_bucket_count_dynamic_mutable);

struct HttpDfsBucketTuningUpdateResponse {
    bool success{true};
    HttpDfsBucketTuningResponse old_value;
    HttpDfsBucketTuningResponse new_value;
};
YLT_REFL(HttpDfsBucketTuningUpdateResponse, success, old_value, new_value);

struct HttpLoggingUpdateRequest {
    std::optional<std::string> minloglevel;
    std::optional<int> vlog_level;
    std::optional<std::string> ylt_severity;
    std::optional<bool> dfs_read_trace;
};
YLT_REFL(HttpLoggingUpdateRequest, minloglevel, vlog_level, ylt_severity,
         dfs_read_trace);

struct HttpLoggingResponse {
    bool success{true};
    std::string minloglevel;
    int vlog_level{0};
    std::string ylt_severity;
    bool dfs_read_trace{false};
};
YLT_REFL(HttpLoggingResponse, success, minloglevel, vlog_level, ylt_severity,
         dfs_read_trace);

void FillLoggingResponse(HttpLoggingResponse* response) {
    const auto config = GetRuntimeLogConfig();
    response->minloglevel = config.minloglevel;
    response->vlog_level = config.vlog_level;
    response->ylt_severity = config.ylt_severity;
    response->dfs_read_trace = config.dfs_read_trace;
}


tl::expected<std::string, ErrorCode> ParseAdminTenantId(
    coro_http::coro_http_request& req) {
    auto tenant_id_view = req.get_decode_query_value("tenant_id");
    if (tenant_id_view.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    TenantId tenant_id{std::string(tenant_id_view)};
    if (!tenant_id.IsValid()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return tenant_id.value();
}

tl::expected<HttpTenantQuotaPolicyRequest, std::string> ParseQuotaPolicyBody(
    coro_http::coro_http_request& req) {
    HttpTenantQuotaPolicyRequest request;
    try {
        struct_json::from_json(request, req.get_body());
    } catch (const std::exception& e) {
        return tl::make_unexpected(std::string("Invalid JSON body: ") +
                                   e.what());
    }
    return request;
}

// Buckets are addressed through DistributedFSDescriptor::shard_idx, an int
// serialized as int32, so the count must stay within int32 range. Keep in
// sync with kMaxBucketId in storage/distributed/bucket_entry_layout.h.
constexpr int64_t kDfsMaxBucketCountLimit =
    static_cast<int64_t>(std::numeric_limits<int32_t>::max());

tl::expected<HttpDfsMaxBucketCountRequest, std::string>
ParseDfsMaxBucketCountBody(coro_http::coro_http_request& req) {
    HttpDfsMaxBucketCountRequest request;
    try {
        struct_json::from_json(request, req.get_body());
    } catch (const std::exception& e) {
        return tl::make_unexpected(std::string("Invalid JSON body: ") +
                                   e.what());
    }
    if (request.max_bucket_count <= 0) {
        return tl::make_unexpected(
            "max_bucket_count must be positive (>0)");
    }
    if (request.max_bucket_count > kDfsMaxBucketCountLimit) {
        return tl::make_unexpected(
            "max_bucket_count exceeds maximum addressable bucket id (" +
            std::to_string(kDfsMaxBucketCountLimit) + ")");
    }
    return request;
}

tl::expected<HttpDfsHeartbeatIntervalRequest, std::string>
ParseDfsHeartbeatIntervalBody(coro_http::coro_http_request& req) {
    HttpDfsHeartbeatIntervalRequest request;
    try {
        struct_json::from_json(request, req.get_body());
    } catch (const std::exception& e) {
        return tl::make_unexpected(std::string("Invalid JSON body: ") +
                                   e.what());
    }
    if (request.interval_seconds == 0) {
        return tl::make_unexpected("interval_seconds must be positive (>0)");
    }
    return request;
}

tl::expected<HttpDfsBatchTimeoutFixedMsRequest, std::string>
ParseDfsBatchTimeoutFixedMsBody(coro_http::coro_http_request& req) {
    HttpDfsBatchTimeoutFixedMsRequest request;
    try {
        struct_json::from_json(request, req.get_body());
    } catch (const std::exception& e) {
        return tl::make_unexpected(std::string("Invalid JSON body: ") +
                                   e.what());
    }
    if (!request.timeout_ms.has_value()) {
        return tl::make_unexpected("timeout_ms is required");
    }
    return request;
}

tl::expected<HttpDfsFilterModeRequest, std::string> ParseDfsFilterModeBody(
    coro_http::coro_http_request& req) {
    HttpDfsFilterModeRequest request;
    try {
        struct_json::from_json(request, req.get_body());
    } catch (const std::exception& e) {
        return tl::make_unexpected(std::string("Invalid JSON body: ") +
                                   e.what());
    }
    if (!request.filter_mode.has_value()) {
        return tl::make_unexpected("filter_mode is required");
    }
    if (*request.filter_mode > 1) {
        return tl::make_unexpected("filter_mode must be 0 or 1");
    }
    return request;
}

// Per-field validation happens here so a bad value is reported before the
// allocator is touched. Cross-field checks (low < high) run inside the
// allocator, which is the only place that knows the merged values.
tl::expected<HttpDfsBucketTuningUpdate, std::string>
ParseDfsBucketTuningBody(coro_http::coro_http_request& req) {
    HttpDfsBucketTuningUpdate request;
    const auto body = req.get_body();
    if (body.empty()) {
        return tl::make_unexpected(
            "request body is required; supply at least one tunable field");
    }
    Json::CharReaderBuilder builder;
    builder["rejectDupKeys"] = true;
    builder["failIfExtra"] = true;
    std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
    Json::Value json;
    std::string errors;
    if (!reader->parse(body.data(), body.data() + body.size(), &json,
                       &errors) ||
        !json.isObject()) {
        return tl::make_unexpected("Invalid JSON body: " + errors);
    }
    static const std::unordered_set<std::string> allowed_fields = {
        "ready_bucket_count", "bucket_allocation_timeout_ms",
        "eviction_high_watermark", "eviction_low_watermark",
        "eviction_check_interval_seconds"};
    for (const auto& name : json.getMemberNames()) {
        if (!allowed_fields.contains(name)) {
            return tl::make_unexpected("Unknown field: " + name);
        }
    }
    try {
        struct_json::from_json(request, body);
    } catch (const std::exception& e) {
        return tl::make_unexpected(std::string("Invalid JSON body: ") +
                                   e.what());
    }
    // An all-empty document is rejected rather than treated as a no-op, so a
    // mistyped field name surfaces as a 400 instead of a silent success.
    if (!request.ready_bucket_count && !request.bucket_allocation_timeout_ms &&
        !request.eviction_high_watermark && !request.eviction_low_watermark &&
        !request.eviction_check_interval_seconds) {
        return tl::make_unexpected(
            "no tunable field supplied; at least one of "
            "ready_bucket_count, bucket_allocation_timeout_ms, "
            "eviction_high_watermark, eviction_low_watermark, "
            "eviction_check_interval_seconds is required");
    }
    if (request.ready_bucket_count.has_value() &&
        *request.ready_bucket_count <= 0) {
        return tl::make_unexpected("ready_bucket_count must be positive (>0)");
    }
    if (request.bucket_allocation_timeout_ms.has_value() &&
        (*request.bucket_allocation_timeout_ms <= 0 ||
         *request.bucket_allocation_timeout_ms >
             kMaxDfsRuntimeBucketAllocationTimeoutMs)) {
        return tl::make_unexpected(
            "bucket_allocation_timeout_ms must be in (0, " +
            std::to_string(kMaxDfsRuntimeBucketAllocationTimeoutMs) + "]");
    }
    if (request.eviction_check_interval_seconds.has_value() &&
        (*request.eviction_check_interval_seconds <= 0 ||
         *request.eviction_check_interval_seconds >
             kMaxDfsRuntimeEvictionIntervalSeconds)) {
        return tl::make_unexpected(
            "eviction_check_interval_seconds must be in (0, " +
            std::to_string(kMaxDfsRuntimeEvictionIntervalSeconds) + "]");
    }
    const auto valid_watermark = [](double value) {
        return value >= 0.0 && value <= 1.0;
    };
    if (request.eviction_high_watermark.has_value() &&
        !valid_watermark(*request.eviction_high_watermark)) {
        return tl::make_unexpected(
            "eviction_high_watermark must be in [0, 1]");
    }
    if (request.eviction_low_watermark.has_value() &&
        !valid_watermark(*request.eviction_low_watermark)) {
        return tl::make_unexpected(
            "eviction_low_watermark must be in [0, 1]");
    }
    return request;
}

}  // namespace

MasterAdminServer::MasterAdminServer(uint16_t http_port,
                                     bool enable_metric_reporting,
                                     std::string http_host)
    : http_port_(http_port),
      http_host_(std::move(http_host)),
      enable_metric_reporting_(enable_metric_reporting),
      http_server_(4, http_port, http_host_) {}

MasterAdminServer::~MasterAdminServer() { Stop(); }

bool MasterAdminServer::Start() {
    if (started_.load()) {
        return true;
    }

    RegisterHandler();

    auto ec = http_server_.async_start();
    if (ec.hasResult()) {
        LOG(ERROR) << "Failed to start master admin server on " << http_host_
                   << ":" << http_port_ << ": " << ec.value().message();
        return false;
    }

    started_.store(true);
    if (enable_metric_reporting_) {
        metric_report_running_.store(true);
        metric_report_thread_ = std::thread([this]() {
            while (metric_report_running_.load()) {
                RefreshStorageMetrics();
                const auto snapshot = SnapshotState();
                std::ostringstream log_stream;
                log_stream << "Master Admin Metrics: role="
                           << ha::MasterRuntimeRoleToString(snapshot.state)
                           << ", state="
                           << ha::MasterRuntimeStateToString(snapshot.state)
                           << ", service_ready="
                           << (snapshot.service_available ? "true" : "false")
                           << ", master={"
                           << MasterMetricManager::instance()
                                  .get_summary_string_and_update_snapshot()
                           << "}"
                           << ", ha={"
                           << HAMetricManager::instance().get_summary_string()
                           << "}";
                if (snapshot.leader_view.has_value()) {
                    log_stream
                        << ", leader=" << snapshot.leader_view->leader_address
                        << ", view_version="
                        << snapshot.leader_view->view_version;
                }
                LOG(INFO) << log_stream.str();
                if (metric_report_stop_sem_.try_acquire_for(
                        std::chrono::seconds(kMetricReportIntervalSeconds))) {
                    break;
                }
            }
        });
    }

    LOG(INFO) << "Master admin server started on port " << http_server_.port();
    return true;
}

void MasterAdminServer::Stop() {
    metric_report_running_.store(false, std::memory_order_relaxed);
    if (started_.exchange(false)) {
        http_server_.stop();
    }
    if (metric_report_thread_.joinable()) {
        metric_report_stop_sem_.release();
        metric_report_thread_.join();
    }
}

void MasterAdminServer::SetRuntimeState(ha::MasterRuntimeState state) {
    std::lock_guard<std::mutex> lock(state_mutex_);
    state_ = state;
}

void MasterAdminServer::SetObservedLeader(
    const std::optional<ha::MasterView>& leader_view) {
    std::lock_guard<std::mutex> lock(state_mutex_);
    leader_view_ = leader_view;
}

void MasterAdminServer::SetServiceDelegate(
    std::shared_ptr<WrappedMasterService> service) {
    std::lock_guard<std::mutex> refresh_lock(storage_metrics_refresh_mutex_);
    bool clear_storage_metrics = false;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        service_ = std::move(service);
        if (!service_) {
            service_available_ = false;
        }
        clear_storage_metrics = !service_available_;
    }
    if (clear_storage_metrics) {
        auto& metrics = MasterMetricManager::instance();
        metrics.project_storage_usage({});
        metrics.set_dfs_storage_usage(0, 0, false);
    }
}

void MasterAdminServer::SetServiceAvailable(bool available) {
    std::lock_guard<std::mutex> refresh_lock(storage_metrics_refresh_mutex_);
    bool service_available = false;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        service_available_ = available && service_ != nullptr;
        service_available = service_available_;
    }
    if (!service_available) {
        auto& metrics = MasterMetricManager::instance();
        metrics.project_storage_usage({});
        metrics.set_dfs_storage_usage(0, 0, false);
    }
}

MasterAdminServer::RuntimeSnapshot MasterAdminServer::SnapshotState() const {
    std::lock_guard<std::mutex> lock(state_mutex_);
    return RuntimeSnapshot{
        .state = state_,
        .leader_view = leader_view_,
        .service = service_,
        .service_available = service_available_,
    };
}

std::string MasterAdminServer::BuildMetricsText() const {
    RefreshStorageMetrics();
    std::string metrics = AppendMetricSections(
        MasterMetricManager::instance().serialize_metrics(),
        HAMetricManager::instance().serialize_metrics());
    auto tenant_metrics = BuildTenantQuotaMetricsText();
    if (tenant_metrics.empty()) {
        return metrics;
    }
    return AppendMetricSections(std::move(metrics), std::move(tenant_metrics));
}

std::string MasterAdminServer::BuildTenantQuotaMetricsText() const {
    auto service = GetActiveService();
    if (!service) {
        return "";
    }
    auto snapshots_result = service->ListTenantQuotaSnapshots();
    auto capacity_result = service->GetTenantQuotaAllocatableCapacityBytes();
    if (!snapshots_result || !capacity_result) {
        return "";
    }

    const auto& snapshots = snapshots_result.value();
    uint64_t requested_sum = 0;
    uint64_t effective_sum = 0;
    std::ostringstream tenant_metrics;
    tenant_metrics
        << "# HELP mooncake_tenant_quota_requested_bytes Requested tenant "
           "quota policy in bytes\n"
        << "# TYPE mooncake_tenant_quota_requested_bytes gauge\n"
        << "# HELP mooncake_tenant_quota_effective_bytes Effective tenant "
           "quota in bytes\n"
        << "# TYPE mooncake_tenant_quota_effective_bytes gauge\n"
        << "# HELP mooncake_tenant_quota_charged_bytes Tenant quota charge in "
           "bytes\n"
        << "# TYPE mooncake_tenant_quota_charged_bytes gauge\n"
        << "# HELP mooncake_tenant_quota_admission_closed Tenant quota "
           "admission-closed flag\n"
        << "# TYPE mooncake_tenant_quota_admission_closed gauge\n"
        << "# HELP mooncake_tenant_quota_over_quota Tenant over-quota flag\n"
        << "# TYPE mooncake_tenant_quota_over_quota gauge\n"
        << "# HELP mooncake_tenant_quota_explicit_policy Tenant explicit "
           "policy flag\n"
        << "# TYPE mooncake_tenant_quota_explicit_policy gauge\n";
    for (const auto& snapshot : snapshots) {
        requested_sum += snapshot.requested_quota_bytes;
        effective_sum += snapshot.effective_quota_bytes;
        const auto tenant = EscapePrometheusLabel(snapshot.tenant_id.value());
        tenant_metrics << "mooncake_tenant_quota_requested_bytes{tenant_id=\""
                       << tenant << "\"} " << snapshot.requested_quota_bytes
                       << "\n";
        tenant_metrics << "mooncake_tenant_quota_effective_bytes{tenant_id=\""
                       << tenant << "\"} " << snapshot.effective_quota_bytes
                       << "\n";
        tenant_metrics << "mooncake_tenant_quota_charged_bytes{tenant_id=\""
                       << tenant << "\"} " << snapshot.charged_bytes << "\n";
        tenant_metrics << "mooncake_tenant_quota_admission_closed{tenant_id=\""
                       << tenant << "\"} "
                       << (snapshot.admission_closed ? 1 : 0) << "\n";
        tenant_metrics << "mooncake_tenant_quota_over_quota{tenant_id=\""
                       << tenant << "\"} " << (snapshot.over_quota ? 1 : 0)
                       << "\n";
        tenant_metrics << "mooncake_tenant_quota_explicit_policy{tenant_id=\""
                       << tenant << "\"} "
                       << (snapshot.has_explicit_policy ? 1 : 0) << "\n";
    }
    tenant_metrics
        << "# HELP mooncake_tenant_quota_allocatable_capacity_bytes Global "
           "tenant quota allocatable capacity in bytes\n"
        << "# TYPE mooncake_tenant_quota_allocatable_capacity_bytes gauge\n"
        << "mooncake_tenant_quota_allocatable_capacity_bytes "
        << capacity_result.value() << "\n"
        << "# HELP mooncake_tenant_quota_requested_bytes_sum Global requested "
           "tenant quota sum in bytes\n"
        << "# TYPE mooncake_tenant_quota_requested_bytes_sum gauge\n"
        << "mooncake_tenant_quota_requested_bytes_sum " << requested_sum << "\n"
        << "# HELP mooncake_tenant_quota_effective_bytes_sum Global effective "
           "tenant quota sum in bytes\n"
        << "# TYPE mooncake_tenant_quota_effective_bytes_sum gauge\n"
        << "mooncake_tenant_quota_effective_bytes_sum " << effective_sum
        << "\n";

    return tenant_metrics.str();
}

std::string MasterAdminServer::BuildMetricsSummaryText() const {
    RefreshStorageMetrics();
    const auto snapshot = SnapshotState();
    std::ostringstream oss;
    oss << "role=" << ha::MasterRuntimeRoleToString(snapshot.state)
        << ", state=" << ha::MasterRuntimeStateToString(snapshot.state)
        << ", service_ready=" << (snapshot.service_available ? "true" : "false")
        << ", master={" << MasterMetricManager::instance().get_summary_string()
        << "}, ha={" << HAMetricManager::instance().get_summary_string() << "}";
    if (snapshot.leader_view.has_value()) {
        oss << ", leader=" << snapshot.leader_view->leader_address
            << ", view_version=" << snapshot.leader_view->view_version;
    }
    return oss.str();
}

struct HttpHealthResponse {
    std::string status;
    std::string role;
    std::string ha_state;
    bool service_ready{false};
    std::optional<std::string> leader_address;
    std::optional<uint64_t> view_version;
};
YLT_REFL(HttpHealthResponse, status, role, ha_state, service_ready,
         leader_address, view_version);

void MasterAdminServer::HandleHealth(coro_http::coro_http_request&,
                                     coro_http::coro_http_response& resp) {
    const auto snapshot = SnapshotState();
    HttpHealthResponse payload;
    payload.status = "ok";
    payload.role = ha::MasterRuntimeRoleToString(snapshot.state);
    payload.ha_state = ha::MasterRuntimeStateToString(snapshot.state);
    payload.service_ready = snapshot.service_available;
    if (snapshot.leader_view.has_value()) {
        payload.leader_address = snapshot.leader_view->leader_address;
        payload.view_version = snapshot.leader_view->view_version;
    }
    WriteJsonResponse(resp, coro_http::status_type::ok, payload);
}

struct HttpVersionResponse {
    std::string version;
    std::string display_version;
};
YLT_REFL(HttpVersionResponse, version, display_version);

void MasterAdminServer::HandleVersion(coro_http::coro_http_request&,
                                      coro_http::coro_http_response& resp) {
    WriteJsonResponse(
        resp, coro_http::status_type::ok,
        HttpVersionResponse{.version = GetMooncakeStoreVersion(),
                            .display_version = MOONCAKE_DISPLAY_VERSION});
}

struct HttpLeaderResponse {
    bool present{false};
    std::optional<std::string> leader_address;
    std::optional<uint64_t> view_version;
};
YLT_REFL(HttpLeaderResponse, present, leader_address, view_version);

void MasterAdminServer::HandleLeader(coro_http::coro_http_request&,
                                     coro_http::coro_http_response& resp) {
    const auto snapshot = SnapshotState();
    HttpLeaderResponse payload;
    payload.present = snapshot.leader_view.has_value();
    if (snapshot.leader_view.has_value()) {
        payload.leader_address = snapshot.leader_view->leader_address;
        payload.view_version = snapshot.leader_view->view_version;
    }
    WriteJsonResponse(resp, coro_http::status_type::ok, payload);
}

std::shared_ptr<WrappedMasterService> MasterAdminServer::GetActiveService()
    const {
    const auto snapshot = SnapshotState();
    if (!snapshot.service_available) {
        return nullptr;
    }
    return snapshot.service;
}

void MasterAdminServer::RefreshStorageMetrics() const {
    std::lock_guard<std::mutex> refresh_lock(storage_metrics_refresh_mutex_);
    const auto runtime = SnapshotState();
    const auto storage = runtime.service_available && runtime.service
                             ? runtime.service->GetStorageUsageSnapshot()
                             : TieredStorageUsageSnapshot{};
    auto& metrics = MasterMetricManager::instance();
    metrics.project_storage_usage(storage);
    if (runtime.service_available && runtime.service) {
        runtime.service->RefreshDfsMetrics();
    } else {
        metrics.set_dfs_storage_usage(0, 0, false);
    }
}

template <typename Handler>
void MasterAdminServer::WithActiveService(coro_http::coro_http_response& resp,
                                          Handler&& handler) const {
    auto service = GetActiveService();
    if (!service) {
        SetServiceUnavailable(resp, "service plane is not active");
        return;
    }
    std::forward<Handler>(handler)(service);
}

void MasterAdminServer::HandleMetrics(coro_http::coro_http_request&,
                                      coro_http::coro_http_response& resp) {
    resp.add_header("Content-Type", "text/plain; version=0.0.4");
    resp.set_status_and_content(coro_http::status_type::ok, BuildMetricsText());
}

void MasterAdminServer::HandleMetricsSummary(
    coro_http::coro_http_request&, coro_http::coro_http_response& resp) {
    resp.add_header("Content-Type", "text/plain; version=0.0.4");
    resp.set_status_and_content(coro_http::status_type::ok,
                                BuildMetricsSummaryText());
}

void MasterAdminServer::HandleRole(coro_http::coro_http_request&,
                                   coro_http::coro_http_response& resp) {
    const auto snapshot = SnapshotState();
    resp.add_header("Content-Type", "text/plain; charset=utf-8");
    resp.set_status_and_content(coro_http::status_type::ok,
                                ha::MasterRuntimeRoleToString(snapshot.state));
}

void MasterAdminServer::HandleHaStatus(coro_http::coro_http_request&,
                                       coro_http::coro_http_response& resp) {
    const auto snapshot = SnapshotState();
    resp.add_header("Content-Type", "text/plain; charset=utf-8");
    resp.set_status_and_content(coro_http::status_type::ok,
                                ha::MasterRuntimeStateToString(snapshot.state));
}

struct HttpKvEventsStatusResponse {
    bool enabled{false};
    uint64_t published_batches{0};
    uint64_t published_events{0};
    uint64_t dropped_events{0};
    uint64_t skipped_keyless_events{0};
};
YLT_REFL(HttpKvEventsStatusResponse, enabled, published_batches,
         published_events, dropped_events, skipped_keyless_events);

void MasterAdminServer::HandleKvEventsStatus(
    coro_http::coro_http_request&, coro_http::coro_http_response& resp) {
    WithActiveService(
        resp, [&](const std::shared_ptr<WrappedMasterService>& service) {
            const auto stats = service->GetKvEventStats();
            HttpKvEventsStatusResponse payload;
            payload.enabled = service->KvEventsEnabled();
            payload.published_batches = stats.published_batches;
            payload.published_events = stats.published_events;
            payload.dropped_events = stats.dropped_events;
            payload.skipped_keyless_events = stats.skipped_keyless_events;
            WriteJsonResponse(resp, coro_http::status_type::ok, payload);
        });
}

void MasterAdminServer::HandleQueryKey(coro_http::coro_http_request& req,
                                       coro_http::coro_http_response& resp) {
    WithActiveService(resp, [&](auto service) {
        auto key = req.get_query_value("key");
        auto get_result = service->GetReplicaList(std::string(key), "default");
        resp.add_header("Content-Type", "application/json; charset=utf-8");
        if (get_result) {
            std::string ss = "{\"success\":true,\"data\":[";
            const auto& replicas = get_result.value().replicas;
            bool first = true;
            for (const auto& replica : replicas) {
                if (!replica.is_memory_replica()) {
                    continue;
                }
                std::string tmp;
                struct_json::to_json(
                    replica.get_memory_descriptor().buffer_descriptor, tmp);
                if (!first) {
                    ss += ",";
                }
                ss += tmp;
                first = false;
            }
            ss += "]}";
            resp.set_status_and_content(coro_http::status_type::ok,
                                        std::move(ss));
            return;
        }

        resp.set_status_and_content(
            coro_http::status_type::not_found,
            std::string("{\"success\":false,\"error_code\":") +
                std::to_string(toInt(get_result.error())) +
                ",\"error_message\":\"" +
                EscapeJson(toString(get_result.error())) + "\"}");
    });
}

void MasterAdminServer::HandleGetAllKeys(coro_http::coro_http_request&,
                                         coro_http::coro_http_response& resp) {
    WithActiveService(resp, [&](auto service) {
        resp.add_header("Content-Type", "text/plain; version=0.0.4");
        auto result = service->GetAllKeysForAdmin();
        if (!result) {
            resp.set_status_and_content(
                coro_http::status_type::internal_server_error,
                "Failed to get all keys");
            return;
        }

        std::string body;
        for (const auto& key : result.value()) {
            body += key;
            body += "\n";
        }
        resp.set_status_and_content(coro_http::status_type::ok,
                                    std::move(body));
    });
}

void MasterAdminServer::HandleGetAllSegments(
    coro_http::coro_http_request&, coro_http::coro_http_response& resp) {
    WithActiveService(resp, [&](auto service) {
        resp.add_header("Content-Type", "text/plain; version=0.0.4");
        auto result = service->GetAllSegmentsForAdmin();
        if (!result) {
            resp.set_status_and_content(
                coro_http::status_type::internal_server_error,
                "Failed to get all segments");
            return;
        }

        std::string body;
        for (const auto& segment_name : result.value()) {
            body += segment_name;
            body += "\n";
        }
        resp.set_status_and_content(coro_http::status_type::ok,
                                    std::move(body));
    });
}

struct HttpSegmentDetailItem {
    std::string segment_name;
    std::string segment_id;
    std::string client_id;
    std::string base_address;
    uint64_t size_bytes{0};
    std::string size_human;
    std::string te_endpoint;
    std::string protocol;
    std::string status;
    uint64_t allocator_used_bytes{0};
    uint64_t allocator_capacity_bytes{0};
    double allocator_usage_percent{0.0};
};
YLT_REFL(HttpSegmentDetailItem, segment_name, segment_id, client_id,
         base_address, size_bytes, size_human, te_endpoint, protocol, status,
         allocator_used_bytes, allocator_capacity_bytes,
         allocator_usage_percent);

struct HttpSegmentsDetailResponse {
    uint64_t total_segments{0};
    std::vector<HttpSegmentDetailItem> segments;
};
YLT_REFL(HttpSegmentsDetailResponse, total_segments, segments);

void MasterAdminServer::HandleGetSegmentsDetail(
    coro_http::coro_http_request&, coro_http::coro_http_response& resp) {
    WithActiveService(resp, [&](auto service) {
        auto result = service->GetSegmentsDetailForAdmin();
        if (!result) {
            WriteErrorResponse(resp,
                               coro_http::status_type::internal_server_error,
                               result.error(), "Failed to get segments detail");
            return;
        }

        HttpSegmentsDetailResponse payload;
        payload.total_segments = result.value().size();
        for (const auto& info : result.value()) {
            HttpSegmentDetailItem item;
            item.segment_name = info.segment_name;
            item.segment_id = UuidToString(info.segment_id);
            item.client_id = UuidToString(info.client_id);

            std::ostringstream addr_oss;
            addr_oss << "0x" << std::hex << info.base_address;
            item.base_address = addr_oss.str();

            item.size_bytes = info.size_bytes;
            std::ostringstream size_oss;
            size_oss << (info.size_bytes / 1024.0 / 1024.0 / 1024.0) << " GiB";
            item.size_human = size_oss.str();

            item.te_endpoint = info.te_endpoint;
            item.protocol = info.protocol;
            item.status = EnumToString(info.status);
            item.allocator_used_bytes = info.allocator_used_bytes;
            item.allocator_capacity_bytes = info.allocator_capacity_bytes;
            item.allocator_usage_percent =
                info.allocator_capacity_bytes > 0
                    ? (static_cast<double>(info.allocator_used_bytes) /
                       info.allocator_capacity_bytes * 100.0)
                    : 0.0;
            payload.segments.push_back(std::move(item));
        }
        WriteJsonResponse(resp, coro_http::status_type::ok, payload);
    });
}

void MasterAdminServer::HandleQuerySegment(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    WithActiveService(resp, [&](auto service) {
        auto segment = req.get_query_value("segment");
        resp.add_header("Content-Type", "text/plain; version=0.0.4");
        auto result = service->QuerySegmentForAdmin(std::string(segment));
        if (!result) {
            resp.set_status_and_content(
                coro_http::status_type::internal_server_error,
                "Failed to query segment");
            return;
        }

        const auto [used, capacity] = result.value();
        std::string body(segment);
        body += "\nUsed(bytes): ";
        body += std::to_string(used);
        body += "\nCapacity(bytes) : ";
        body += std::to_string(capacity);
        body += "\n";
        resp.set_status_and_content(coro_http::status_type::ok,
                                    std::move(body));
    });
}

struct HttpCreateDrainJobResponse {
    bool success{false};
    std::string job_id;
    std::string status;
    int32_t error_code{0};
    std::string error_message;
};
YLT_REFL(HttpCreateDrainJobResponse, success, job_id, status, error_code,
         error_message);

void MasterAdminServer::HandleGetDfsShardCount(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    WithActiveService(resp, [&](auto service) {
        auto result = service->GetDfsShardCount();
        if (!result) {
            WriteErrorResponse(resp, ErrorCodeToHttpStatus(result.error()),
                               result.error());
            return;
        }
        WriteJsonResponse(resp, coro_http::status_type::ok,
                          HttpDfsShardCountResponse{true, *result});
    });
}

async_simple::coro::Lazy<void> MasterAdminServer::HandleExpandDfsShards(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    Json::CharReaderBuilder builder;
    builder["rejectDupKeys"] = true;
    builder["failIfExtra"] = true;
    std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
    Json::Value body;
    std::string errors;
    const auto text = req.get_body();
    const bool parsed =
        reader->parse(text.data(), text.data() + text.size(), &body, &errors);
    if (!parsed || !body.isObject() || !body.isMember("shard_count") ||
        (body["shard_count"].type() != Json::intValue &&
         body["shard_count"].type() != Json::uintValue) ||
        !body["shard_count"].isInt() || body["shard_count"].asInt() <= 0) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           ErrorCode::INVALID_PARAMS,
                           "shard_count must be an integer in [1, INT_MAX]");
        co_return;
    }
    const int shard_count = body["shard_count"].asInt();
    auto service = GetActiveService();
    if (!service) {
        SetServiceUnavailable(resp, "Master service is not available");
        co_return;
    }
    auto running = dfs_expansion_running_;
    if (running->exchange(true)) {
        WriteErrorResponse(resp, coro_http::status_type::conflict,
                           ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS,
                           "A DFS expansion is already in progress");
        co_return;
    }
    struct ResetRunning {
        std::shared_ptr<std::atomic<bool>> flag;
        ~ResetRunning() { flag->store(false); }
    } reset{running};
    // Filesystem preparation can block, especially on a shared filesystem.
    // Retain the HTTP executor until the worker finishes: server stop() drains
    // that executor, but does not wait for the global blocking pool itself.
    const auto io_executor =
        req.get_conn()->get_executor()->get_asio_executor();
    auto work = asio::make_work_guard(io_executor);
    // Keep the owning callable and pending operation in the coroutine frame.
    auto expand = [service, shard_count]() {
        return service->ExpandDfsShards(shard_count);
    };
    auto pending = coro_io::post(expand);
    auto completion = co_await std::move(pending);
    // post() resumes on the worker. Response/socket handling must return to
    // the connection's executor before releasing its outstanding work.
    co_await coro_io::dispatch(io_executor);
    if (completion.hasError()) {
        WriteErrorResponse(resp, coro_http::status_type::internal_server_error,
                           ErrorCode::INTERNAL_ERROR);
        co_return;
    }
    auto result = std::move(completion).value();
    if (!result) {
        WriteErrorResponse(resp, ErrorCodeToHttpStatus(result.error()),
                           result.error());
        co_return;
    }
    WriteJsonResponse(resp, coro_http::status_type::ok,
                      HttpDfsShardCountResponse{true, *result});
}

void MasterAdminServer::HandleCreateDrainJob(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    CreateDrainJobRequest request;
    try {
        struct_json::from_json(request, req.get_body());
    } catch (const std::exception& e) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           ErrorCode::INVALID_PARAMS,
                           std::string("Invalid JSON body: ") + e.what());
        return;
    }

    WithActiveService(resp, [&](auto service) {
        auto result = service->CreateDrainJob(request);
        if (!result.has_value()) {
            WriteErrorResponse(resp, ErrorCodeToHttpStatus(result.error()),
                               result.error());
            return;
        }

        HttpCreateDrainJobResponse payload;
        payload.success = true;
        payload.job_id = UuidToString(result.value());
        payload.status = "CREATED";
        WriteJsonResponse(resp, coro_http::status_type::ok, payload);
    });
}

struct HttpQueryDrainJobResponse {
    bool success{false};
    std::string job_id;
    int32_t type{0};
    std::string type_name;
    int32_t status{0};
    std::string status_name;
    int64_t created_at_ms_epoch{0};
    int64_t last_updated_at_ms_epoch{0};
    std::vector<std::string> segments;
    uint64_t succeeded_units{0};
    uint64_t failed_units{0};
    uint64_t blocked_units{0};
    uint64_t active_units{0};
    uint64_t migrated_bytes{0};
    std::string message;
    int32_t error_code{0};
    std::string error_message;
};
YLT_REFL(HttpQueryDrainJobResponse, success, job_id, type, type_name, status,
         status_name, created_at_ms_epoch, last_updated_at_ms_epoch, segments,
         succeeded_units, failed_units, blocked_units, active_units,
         migrated_bytes, message, error_code, error_message);

namespace {

HttpQueryDrainJobResponse ToHttpQueryDrainJobResponse(
    const QueryJobResponse& job) {
    HttpQueryDrainJobResponse payload;
    payload.success = true;
    payload.job_id = UuidToString(job.id);
    payload.type = static_cast<int32_t>(job.type);
    payload.type_name = EnumToString(job.type);
    payload.status = static_cast<int32_t>(job.status);
    payload.status_name = EnumToString(job.status);
    payload.created_at_ms_epoch = job.created_at_ms_epoch;
    payload.last_updated_at_ms_epoch = job.last_updated_at_ms_epoch;
    payload.segments = job.segments;
    payload.succeeded_units = job.succeeded_units;
    payload.failed_units = job.failed_units;
    payload.blocked_units = job.blocked_units;
    payload.active_units = job.active_units;
    payload.migrated_bytes = job.migrated_bytes;
    payload.message = job.message;
    return payload;
}

}  // namespace

void MasterAdminServer::HandleQueryDrainJob(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    auto job_id_result = ParseJobId(req.get_decode_query_value("job_id"));
    if (!job_id_result.has_value()) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           job_id_result.error(), "Missing or invalid job_id");
        return;
    }

    WithActiveService(resp, [&](auto service) {
        auto result = service->QueryDrainJob(job_id_result.value());
        if (!result.has_value()) {
            WriteErrorResponse(resp, ErrorCodeToHttpStatus(result.error()),
                               result.error());
            return;
        }

        WriteJsonResponse(resp, coro_http::status_type::ok,
                          ToHttpQueryDrainJobResponse(result.value()));
    });
}

struct HttpCancelDrainJobResponse {
    bool success{false};
    std::string job_id;
    std::string status;
    int32_t error_code{0};
    std::string error_message;
};
YLT_REFL(HttpCancelDrainJobResponse, success, job_id, status, error_code,
         error_message);

void MasterAdminServer::HandleCancelDrainJob(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    auto job_id_result = ParseJobId(req.get_decode_query_value("job_id"));
    if (!job_id_result.has_value()) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           job_id_result.error(), "Missing or invalid job_id");
        return;
    }

    WithActiveService(resp, [&](auto service) {
        auto result = service->CancelDrainJob(job_id_result.value());
        if (!result.has_value()) {
            WriteErrorResponse(resp, ErrorCodeToHttpStatus(result.error()),
                               result.error());
            return;
        }

        HttpCancelDrainJobResponse payload;
        payload.success = true;
        payload.job_id = UuidToString(job_id_result.value());
        payload.status = "CANCELED";
        WriteJsonResponse(resp, coro_http::status_type::ok, payload);
    });
}

struct HttpSegmentStatusResponse {
    bool success{false};
    std::string segment;
    int32_t status{0};
    std::string status_name;
    int32_t error_code{0};
    std::string error_message;
};
YLT_REFL(HttpSegmentStatusResponse, success, segment, status, status_name,
         error_code, error_message);

void MasterAdminServer::HandleSegmentStatus(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    auto segment_name = req.get_decode_query_value("segment");
    if (segment_name.empty()) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           ErrorCode::INVALID_PARAMS,
                           "Missing segment query parameter");
        return;
    }

    WithActiveService(resp, [&](auto service) {
        auto result = service->QuerySegmentStatus(std::string(segment_name));
        if (!result.has_value()) {
            WriteErrorResponse(resp, ErrorCodeToHttpStatus(result.error()),
                               result.error());
            return;
        }

        HttpSegmentStatusResponse payload;
        payload.success = true;
        payload.segment = std::string(segment_name);
        payload.status = static_cast<int32_t>(result.value());
        payload.status_name = EnumToString(result.value());
        WriteJsonResponse(resp, coro_http::status_type::ok, payload);
    });
}

struct HttpSetSegmentStatusRequest {
    std::string status;
};
YLT_REFL(HttpSetSegmentStatusRequest, status);

void MasterAdminServer::HandleSetSegmentStatus(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    const std::string segment_name(req.get_decode_query_value("segment"));
    if (segment_name.empty()) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           ErrorCode::INVALID_PARAMS,
                           "Missing segment query parameter");
        return;
    }

    HttpSetSegmentStatusRequest request;
    try {
        struct_json::from_json(request, req.get_body());
    } catch (const std::exception& e) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           ErrorCode::INVALID_PARAMS,
                           std::string("Invalid JSON body: ") + e.what());
        return;
    }
    SegmentStatus status;
    if (request.status == "OK") {
        status = SegmentStatus::OK;
    } else if (request.status == "DRAINING") {
        status = SegmentStatus::DRAINING;
    } else {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           ErrorCode::INVALID_PARAMS,
                           "status must be OK or DRAINING");
        return;
    }

    WithActiveService(resp, [&](auto service) {
        auto result = service->SetSegmentStatus(segment_name, status);
        if (!result.has_value()) {
            WriteErrorResponse(resp, ErrorCodeToHttpStatus(result.error()),
                               result.error());
            return;
        }

        HttpSegmentStatusResponse payload;
        payload.success = true;
        payload.segment = segment_name;
        payload.status = static_cast<int32_t>(status);
        payload.status_name = EnumToString(status);
        WriteJsonResponse(resp, coro_http::status_type::ok, payload);
    });
}

struct HttpDiskReplicaInfo {
    std::string file_path;
    uint64_t object_size = 0;
    YLT_REFL(HttpDiskReplicaInfo, file_path, object_size);
};

struct HttpLocalDiskReplicaInfo {
    std::string client_id;
    uint64_t object_size = 0;
    std::string transport_endpoint;
    YLT_REFL(HttpLocalDiskReplicaInfo, client_id, object_size,
             transport_endpoint);
};

struct HttpDfsReplicaInfo {
    std::string file_path;
    uint64_t offset = 0;
    uint64_t object_size = 0;
    uint64_t aligned_size = 0;
    int shard_idx = 0;
    YLT_REFL(HttpDfsReplicaInfo, file_path, offset, object_size, aligned_size,
             shard_idx);
};

struct HttpBatchQueryKeyResult {
    bool ok{false};
    std::optional<std::string> error;
    std::optional<std::vector<AllocatedBuffer::Descriptor>> values;
    std::optional<std::vector<HttpDiskReplicaInfo>> disk_values;
    std::optional<std::vector<HttpLocalDiskReplicaInfo>> local_disk_values;
    std::optional<std::vector<AllocatedBuffer::Descriptor>> nof_values;
    std::optional<std::vector<HttpDfsReplicaInfo>> dfs_values;
};
YLT_REFL(HttpBatchQueryKeyResult, ok, error, values, disk_values,
         local_disk_values, nof_values, dfs_values);

struct HttpBatchQueryKeysResponse {
    bool success{false};
    std::map<std::string, HttpBatchQueryKeyResult> data;
};
YLT_REFL(HttpBatchQueryKeysResponse, success, data);

void MasterAdminServer::HandleBatchQueryKeys(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    WithActiveService(resp, [&](auto service) {
        auto keys_str = req.get_decode_query_value("keys");
        std::vector<std::string> keys;
        if (!keys_str.empty()) {
            std::string_view sv(keys_str);
            size_t pos = 0;
            while ((pos = sv.find(',')) != std::string_view::npos) {
                keys.emplace_back(sv.substr(0, pos));
                sv.remove_prefix(pos + 1);
            }
            keys.emplace_back(sv);
        }

        if (keys.empty()) {
            WriteSimpleErrorResponse(
                resp, coro_http::status_type::bad_request,
                "No keys provided. Use ?keys=key1,key2,...");
            return;
        }

        auto results = service->BatchGetReplicaListForAdmin(keys, "default");
        const size_t n = std::min(keys.size(), results.size());
        HttpBatchQueryKeysResponse payload;
        payload.success = true;

        for (size_t i = 0; i < n; ++i) {
            const auto& result = results[i];
            HttpBatchQueryKeyResult item;
            if (!result.has_value()) {
                item.error = toString(result.error());
                payload.data.emplace(keys[i], std::move(item));
                continue;
            }

            item.ok = true;
            item.values = std::vector<AllocatedBuffer::Descriptor>{};
            for (const auto& replica : result.value().replicas) {
                if (replica.is_memory_replica()) {
                    item.values->emplace_back(
                        replica.get_memory_descriptor().buffer_descriptor);
                } else if (replica.is_disk_replica()) {
                    if (!item.disk_values.has_value()) {
                        item.disk_values = std::vector<HttpDiskReplicaInfo>{};
                    }
                    auto& d = replica.get_disk_descriptor();
                    item.disk_values->emplace_back(
                        HttpDiskReplicaInfo{d.file_path, d.object_size});
                } else if (replica.is_local_disk_replica()) {
                    if (!item.local_disk_values.has_value()) {
                        item.local_disk_values =
                            std::vector<HttpLocalDiskReplicaInfo>{};
                    }
                    auto& d = replica.get_local_disk_descriptor();
                    item.local_disk_values->emplace_back(
                        HttpLocalDiskReplicaInfo{UuidToString(d.client_id),
                                                 d.object_size,
                                                 d.transport_endpoint});
                } else if (replica.is_nof_replica()) {
                    if (!item.nof_values.has_value()) {
                        item.nof_values =
                            std::vector<AllocatedBuffer::Descriptor>{};
                    }
                    item.nof_values->emplace_back(
                        replica.get_nof_descriptor().buffer_descriptor);
                } else if (replica.is_dfs_replica()) {
                    if (!item.dfs_values.has_value()) {
                        item.dfs_values = std::vector<HttpDfsReplicaInfo>{};
                    }
                    auto& d = replica.get_dfs_descriptor();
                    item.dfs_values->emplace_back(HttpDfsReplicaInfo{
                        d.file_path, d.offset, d.object_size, d.aligned_size,
                        d.shard_idx});
                }
            }
            payload.data.emplace(keys[i], std::move(item));
        }

        if (results.size() != keys.size()) {
            LOG(WARNING) << "BatchGetReplicaListForAdmin size mismatch: keys="
                         << keys.size() << " results=" << results.size();
        }
        WriteJsonResponse(resp, coro_http::status_type::ok, payload);
    });
}

void MasterAdminServer::HandleGetTenantQuotas(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    auto tenant_id_view = req.get_decode_query_value("tenant_id");
    WithActiveService(resp, [&](auto service) {
        if (tenant_id_view.empty()) {
            auto result = service->ListTenantQuotaSnapshots();
            if (!result.has_value()) {
                WriteErrorResponse(resp, ErrorCodeToHttpStatus(result.error()),
                                   result.error());
                return;
            }
            HttpTenantQuotaListResponse payload;
            payload.data.reserve(result->size());
            for (const auto& snapshot : result.value()) {
                payload.data.push_back(ToHttpTenantQuotaSnapshot(snapshot));
            }
            WriteJsonResponse(resp, coro_http::status_type::ok, payload);
            return;
        }

        auto tenant_id_result = ParseAdminTenantId(req);
        if (!tenant_id_result.has_value()) {
            WriteErrorResponse(resp, coro_http::status_type::bad_request,
                               ErrorCode::INVALID_PARAMS, "Invalid tenant_id");
            return;
        }
        auto result = service->GetTenantQuotaSnapshot(tenant_id_result.value());
        if (!result.has_value()) {
            WriteErrorResponse(resp, ErrorCodeToHttpStatus(result.error()),
                               result.error());
            return;
        }
        WriteJsonResponse(
            resp, coro_http::status_type::ok,
            HttpTenantQuotaResponse{
                .data = ToHttpTenantQuotaSnapshot(result.value())});
    });
}

void MasterAdminServer::HandleUpsertTenantQuota(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    auto tenant_id_result = ParseAdminTenantId(req);
    if (!tenant_id_result.has_value()) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           tenant_id_result.error(),
                           "Missing or invalid tenant_id");
        return;
    }
    auto body_result = ParseQuotaPolicyBody(req);
    if (!body_result.has_value()) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           ErrorCode::INVALID_PARAMS, body_result.error());
        return;
    }
    if (body_result->requested_quota_bytes == 0 ||
        body_result->requested_quota_bytes >
            TenantQuotaAccount::kMaxChargedBytes) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           ErrorCode::INVALID_PARAMS,
                           "Tenant quota must be in [1, 2^63 - 1] bytes");
        return;
    }

    WithActiveService(resp, [&](auto service) {
        auto result = service->UpsertTenantQuotaPolicy(
            tenant_id_result.value(), body_result->requested_quota_bytes);
        if (!result.has_value()) {
            WriteErrorResponse(resp, ErrorCodeToHttpStatus(result.error()),
                               result.error());
            return;
        }
        WriteJsonResponse(
            resp, coro_http::status_type::ok,
            HttpTenantQuotaResponse{
                .data = ToHttpTenantQuotaSnapshot(result.value())});
    });
}

void MasterAdminServer::HandleDeleteTenantQuota(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    auto tenant_id_result = ParseAdminTenantId(req);
    if (!tenant_id_result.has_value()) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           tenant_id_result.error(),
                           "Missing or invalid tenant_id");
        return;
    }

    WithActiveService(resp, [&](auto service) {
        auto result =
            service->DeleteTenantQuotaPolicy(tenant_id_result.value());
        if (!result.has_value()) {
            WriteErrorResponse(resp, ErrorCodeToHttpStatus(result.error()),
                               result.error());
            return;
        }
        HttpTenantQuotaDeleteResponse payload;
        if (result.value().has_value()) {
            payload.data = ToHttpTenantQuotaSnapshot(result.value().value());
        }
        WriteJsonResponse(resp, coro_http::status_type::ok, payload);
    });
}

struct HttpSoftPinRequest {
    std::string tenant_id{"default"};
    std::vector<std::string> keys;
    std::optional<uint64_t> ttl_ms;
};
YLT_REFL(HttpSoftPinRequest, tenant_id, keys, ttl_ms);

struct HttpSoftPinResult {
    std::string key;
    int32_t error_code{0};
};
YLT_REFL(HttpSoftPinResult, key, error_code);

struct HttpSoftPinResponse {
    std::vector<HttpSoftPinResult> results;
};
YLT_REFL(HttpSoftPinResponse, results);

void MasterAdminServer::HandleSoftPin(coro_http::coro_http_request& req,
                                      coro_http::coro_http_response& resp,
                                      bool unpin) {
    HttpSoftPinRequest request;
    try {
        const auto body = req.get_body();
        auto cursor = body.begin();
        auto end = body.end();
        struct_json::from_json(request, cursor, end);
        if (!std::all_of(cursor, end, [](char ch) {
                return ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n';
            })) {
            WriteErrorResponse(resp, coro_http::status_type::bad_request,
                               ErrorCode::INVALID_PARAMS,
                               "Unexpected content after JSON body");
            return;
        }
    } catch (const std::exception& e) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           ErrorCode::INVALID_PARAMS,
                           std::string("Invalid JSON body: ") + e.what());
        return;
    }
    if (request.keys.empty() || request.keys.size() > 4096 ||
        !TenantId(request.tenant_id).IsValid() ||
        (unpin ? request.ttl_ms.has_value() : !request.ttl_ms.has_value())) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           ErrorCode::INVALID_PARAMS,
                           "Expected 1..4096 keys, a valid tenant, and ttl_ms "
                           "only for soft_pin");
        return;
    }
    WithActiveService(resp, [&](auto service) {
        const auto results = service->BatchUpdateSoftPin(
            request.keys, unpin ? 0 : *request.ttl_ms, request.tenant_id);
        HttpSoftPinResponse payload;
        payload.results.reserve(results.size());
        for (size_t i = 0; i < results.size(); ++i) {
            payload.results.push_back(
                {request.keys[i],
                 static_cast<int32_t>(results[i] ? ErrorCode::OK
                                                 : results[i].error())});
        }
        WriteJsonResponse(resp, coro_http::status_type::ok, payload);
    });
}

struct HttpRemoveAllResponse {
    bool success{true};
    long removed_count{0};
};
YLT_REFL(HttpRemoveAllResponse, success, removed_count);

void MasterAdminServer::HandleRemoveAll(coro_http::coro_http_request& req,
                                        coro_http::coro_http_response& resp) {
    bool force = false;
    if (auto it = req.get_query_value("force"); !it.empty()) {
        force = (it == "true" || it == "1");
    }
    std::string tenant_id;
    if (auto it = req.get_query_value("tenant_id"); !it.empty()) {
        tenant_id = std::string(it);
    }

    WithActiveService(resp, [&](auto service) {
        // Empty tenant_id => clear all tenants; pass "" so WrappedMasterService
        // dispatches to the global (broadcast) RemoveAll, not the "default"
        // tenant-scoped one.
        long count = service->RemoveAll(force, tenant_id);
        WriteJsonResponse(resp, coro_http::status_type::ok,
                          HttpRemoveAllResponse{.removed_count = count});
    });
}

void MasterAdminServer::HandleSetDfsMaxBucketCount(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    auto body_result = ParseDfsMaxBucketCountBody(req);
    if (!body_result.has_value()) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           ErrorCode::INVALID_PARAMS, body_result.error());
        return;
    }

    WithActiveService(resp, [&](auto service) {
        auto result =
            service->SetDfsMaxBucketCount(body_result->max_bucket_count);
        if (!result.has_value()) {
            WriteErrorResponse(resp, ErrorCodeToHttpStatus(result.error()),
                               result.error());
            return;
        }
        HttpDfsMaxBucketCountResponse response;
        response.success = true;
        response.old_value = result.value();
        response.new_value = body_result->max_bucket_count;
        WriteJsonResponse(resp, coro_http::status_type::ok, response);
    });
}

void MasterAdminServer::HandleSetDfsHeartbeatInterval(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    auto body_result = ParseDfsHeartbeatIntervalBody(req);
    if (!body_result.has_value()) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           ErrorCode::INVALID_PARAMS, body_result.error());
        return;
    }

    WithActiveService(resp, [&](auto service) {
        auto result = service->SetDfsHeartbeatInterval(
            body_result->interval_seconds);
        if (!result.has_value()) {
            WriteErrorResponse(resp, ErrorCodeToHttpStatus(result.error()),
                               result.error());
            return;
        }
        HttpDfsHeartbeatIntervalResponse response;
        response.old_value = result.value();
        response.new_value = body_result->interval_seconds;
        WriteJsonResponse(resp, coro_http::status_type::ok, response);
    });
}

void MasterAdminServer::HandleSetDfsBatchTimeoutFixedMs(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    auto body_result = ParseDfsBatchTimeoutFixedMsBody(req);
    if (!body_result.has_value()) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           ErrorCode::INVALID_PARAMS, body_result.error());
        return;
    }

    WithActiveService(resp, [&](auto service) {
        HttpDfsBatchTimeoutFixedMsResponse response;
        response.old_value = service->SetDfsBatchTimeoutFixedMs(
            *body_result->timeout_ms);
        response.new_value = *body_result->timeout_ms;
        WriteJsonResponse(resp, coro_http::status_type::ok, response);
    });
}

void MasterAdminServer::HandleGetDfsFilterMode(
    coro_http::coro_http_request&, coro_http::coro_http_response& resp) {
    WithActiveService(resp, [&](auto service) {
        const auto current = service->GetDfsFilterMode();
        WriteJsonResponse(resp, coro_http::status_type::ok,
                          HttpDfsFilterModeResponse{.old_value = current,
                                                    .new_value = current});
    });
}

void MasterAdminServer::HandleSetDfsFilterMode(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    auto body_result = ParseDfsFilterModeBody(req);
    if (!body_result.has_value()) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           ErrorCode::INVALID_PARAMS, body_result.error());
        return;
    }

    WithActiveService(resp, [&](auto service) {
        auto result = service->SetDfsFilterMode(*body_result->filter_mode);
        if (!result.has_value()) {
            WriteErrorResponse(resp, ErrorCodeToHttpStatus(result.error()),
                               result.error());
            return;
        }
        WriteJsonResponse(
            resp, coro_http::status_type::ok,
            HttpDfsFilterModeResponse{.old_value = result.value(),
                                      .new_value = *body_result->filter_mode});
    });
}

namespace {

// Fills the wire response from a service-level tuning snapshot. The ready pool
// is only mutable at runtime when creation workers exist, so the flag is
// derived from the allocator rather than assumed.
HttpDfsBucketTuningResponse ToWireTuning(
    const MasterService::DfsBucketTuning& tuning,
    bool ready_bucket_count_dynamic_mutable) {
    HttpDfsBucketTuningResponse response;
    response.ready_bucket_count = tuning.ready_bucket_count;
    response.bucket_allocation_timeout_ms = tuning.bucket_allocation_timeout_ms;
    response.eviction_high_watermark =
        JsonRatio(tuning.eviction_high_watermark);
    response.eviction_low_watermark = JsonRatio(tuning.eviction_low_watermark);
    response.eviction_check_interval_seconds =
        tuning.eviction_check_interval_seconds;
    response.ready_bucket_count_dynamic_mutable =
        ready_bucket_count_dynamic_mutable;
    return response;
}

}  // namespace

void MasterAdminServer::HandleGetDfsBucketTuning(
    coro_http::coro_http_request&, coro_http::coro_http_response& resp) {
    WithActiveService(resp, [&](auto service) {
        auto tuning = service->GetDfsBucketTuning();
        if (!tuning.has_value()) {
            WriteErrorResponse(resp, ErrorCodeToHttpStatus(tuning.error()),
                               tuning.error());
            return;
        }
        WriteJsonResponse(resp, coro_http::status_type::ok,
                          ToWireTuning(tuning.value(),
                                       service->UsesDfsBucketCreateWorkers()));
    });
}

void MasterAdminServer::HandleSetDfsBucketTuning(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    auto body_result = ParseDfsBucketTuningBody(req);
    if (!body_result.has_value()) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           ErrorCode::INVALID_PARAMS, body_result.error());
        return;
    }

    MasterService::DfsBucketTuningUpdate update;
    update.ready_bucket_count = body_result->ready_bucket_count;
    update.bucket_allocation_timeout_ms =
        body_result->bucket_allocation_timeout_ms;
    update.eviction_high_watermark = body_result->eviction_high_watermark;
    update.eviction_low_watermark = body_result->eviction_low_watermark;
    update.eviction_check_interval_seconds =
        body_result->eviction_check_interval_seconds;

    WithActiveService(resp, [&](auto service) {
        auto result = service->SetDfsBucketTuning(update);
        if (!result.has_value()) {
            std::string message = service->GetLastDfsBucketTuningError();
            if (message.empty()) {
                message = "DFS bucket tuning update was rejected: " +
                          toString(result.error());
            }
            WriteErrorResponse(resp, ErrorCodeToHttpStatus(result.error()),
                               result.error(), std::move(message));
            return;
        }
        const bool ready_mutable = service->UsesDfsBucketCreateWorkers();
        HttpDfsBucketTuningUpdateResponse response;
        response.old_value = ToWireTuning(result->previous, ready_mutable);
        response.new_value = ToWireTuning(result->current, ready_mutable);
        WriteJsonResponse(resp, coro_http::status_type::ok, response);
    });
}

void MasterAdminServer::RegisterHandler() {
    using namespace coro_http;

    http_server_.set_http_handler<POST>(
        "/api/v1/soft_pin",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleSoftPin(req, resp, false);
        });
    http_server_.set_http_handler<POST>(
        "/api/v1/soft_unpin",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleSoftPin(req, resp, true);
        });

    http_server_.set_http_handler<GET>(
        "/metrics", [this](coro_http_request& req, coro_http_response& resp) {
            HandleMetrics(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/metrics/summary",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleMetricsSummary(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/health", [this](coro_http_request& req, coro_http_response& resp) {
            HandleHealth(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/version", [this](coro_http_request& req, coro_http_response& resp) {
            HandleVersion(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/role", [this](coro_http_request& req, coro_http_response& resp) {
            HandleRole(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/ha_status", [this](coro_http_request& req, coro_http_response& resp) {
            HandleHaStatus(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/kv_events/status",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleKvEventsStatus(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/leader", [this](coro_http_request& req, coro_http_response& resp) {
            HandleLeader(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/query_key", [this](coro_http_request& req, coro_http_response& resp) {
            HandleQueryKey(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/get_all_keys",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleGetAllKeys(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/get_all_segments",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleGetAllSegments(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/get_segments_detail",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleGetSegmentsDetail(req, resp);
        });

    http_server_.set_http_handler<GET>(
        "/query_segment",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleQuerySegment(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/api/v1/dfs/shard_count",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleGetDfsShardCount(req, resp);
        });
    http_server_.set_http_handler<PUT>(
        "/api/v1/dfs/shard_count",
        [this](coro_http_request& req, coro_http_response& resp) {
            return HandleExpandDfsShards(req, resp);
        });
    http_server_.set_http_handler<POST>(
        "/api/v1/drain_jobs",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleCreateDrainJob(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/api/v1/drain_jobs/query",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleQueryDrainJob(req, resp);
        });
    http_server_.set_http_handler<POST>(
        "/api/v1/drain_jobs/cancel",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleCancelDrainJob(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/api/v1/segments/status",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleSegmentStatus(req, resp);
        });
    http_server_.set_http_handler<PUT>(
        "/api/v1/segments/status",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleSetSegmentStatus(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/api/v1/tenant_quotas",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleGetTenantQuotas(req, resp);
        });
    http_server_.set_http_handler<PUT>(
        "/api/v1/tenant_quotas",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleUpsertTenantQuota(req, resp);
        });
    http_server_.set_http_handler<DEL>(
        "/api/v1/tenant_quotas",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleDeleteTenantQuota(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/batch_query_keys",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleBatchQueryKeys(req, resp);
        });
    http_server_.set_http_handler<POST>(
        "/api/v1/remove_all",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleRemoveAll(req, resp);
        });
    http_server_.set_http_handler<PUT>(
        "/api/v1/dfs/max_bucket_count",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleSetDfsMaxBucketCount(req, resp);
        });
    http_server_.set_http_handler<PUT>(
        "/api/v1/dfs/heartbeat_interval",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleSetDfsHeartbeatInterval(req, resp);
        });
    http_server_.set_http_handler<PUT>(
        "/api/v1/dfs/batch_timeout_fixed_ms",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleSetDfsBatchTimeoutFixedMs(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/api/v1/dfs/filter_mode",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleGetDfsFilterMode(req, resp);
        });
    http_server_.set_http_handler<PUT>(
        "/api/v1/dfs/filter_mode",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleSetDfsFilterMode(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/api/v1/dfs/bucket_tuning",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleGetDfsBucketTuning(req, resp);
        });
    http_server_.set_http_handler<PUT>(
        "/api/v1/dfs/bucket_tuning",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleSetDfsBucketTuning(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/api/v1/logging",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleGetLogging(req, resp);
        });
    http_server_.set_http_handler<PUT>(
        "/api/v1/logging",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleUpdateLogging(req, resp);
        });
}

void MasterAdminServer::HandleGetLogging(
    coro_http::coro_http_request&, coro_http::coro_http_response& resp) {
    HttpLoggingResponse response;
    FillLoggingResponse(&response);
    WriteJsonResponse(resp, coro_http::status_type::ok, response);
}

void MasterAdminServer::HandleUpdateLogging(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    HttpLoggingUpdateRequest request;
    try {
        struct_json::from_json(request, req.get_body());
    } catch (const std::exception& e) {
        WriteSimpleErrorResponse(resp, coro_http::status_type::bad_request,
                                 std::string("Invalid JSON body: ") + e.what());
        return;
    }

    RuntimeLogConfigUpdate update{
        .minloglevel = request.minloglevel,
        .vlog_level = request.vlog_level,
        .ylt_severity = request.ylt_severity,
        .dfs_read_trace = request.dfs_read_trace,
    };
    std::string error;
    if (!UpdateRuntimeLogConfig(update, &error)) {
        WriteSimpleErrorResponse(resp, coro_http::status_type::bad_request,
                                 std::move(error));
        return;
    }

    HttpLoggingResponse response;
    FillLoggingResponse(&response);
    WriteJsonResponse(resp, coro_http::status_type::ok, response);
}
}  // namespace mooncake
