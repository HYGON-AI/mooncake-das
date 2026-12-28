#include "moonindex/server_event_writer.h"

#include <chrono>
#include <sstream>
#include <utility>

#include <glog/logging.h>

namespace mooncake::moonindex {
namespace {

int64_t SteadyNowNs() {
    const auto elapsed = std::chrono::steady_clock::now().time_since_epoch();
    return std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed)
        .count();
}

std::string EscapeJson(const std::string& input) {
    std::string out;
    out.reserve(input.size() + 4);
    for (char c : input) {
        switch (c) {
            case '"':
                out += "\\\"";
                break;
            case '\\':
                out += "\\\\";
                break;
            case '\n':
                out += "\\n";
                break;
            case '\r':
                out += "\\r";
                break;
            case '\t':
                out += "\\t";
                break;
            default:
                out.push_back(c);
                break;
        }
    }
    return out;
}

const char* TriggerName(ReclaimTrigger trigger) {
    switch (trigger) {
        case ReclaimTrigger::kLowUtilization:
            return "low_utilization";
        case ReclaimTrigger::kGlobalPolicy:
            return "global_policy";
        case ReclaimTrigger::kLocalSelfEvict:
            return "local_self_evict";
        case ReclaimTrigger::kMissingBucket:
            return "missing_bucket";
        case ReclaimTrigger::kOnlineReconcile:
            return "online_reconcile";
    }
    return "unknown";
}

const char* StageName(ReclaimEventStage stage) {
    switch (stage) {
        case ReclaimEventStage::kRetired:
            return "retired";
        case ReclaimEventStage::kArenaCleaned:
            return "arena_cleaned";
        case ReclaimEventStage::kDiskUnlinked:
            return "disk_unlinked";
        case ReclaimEventStage::kUnlinkFailed:
            return "unlink_failed";
        case ReclaimEventStage::kBucketRemoved:
            return "bucket_removed";
    }
    return "unknown";
}

const char* ServingStateName(ServingState state) {
    switch (state) {
        case ServingState::STOPPED:
            return "STOPPED";
        case ServingState::READY:
            return "READY";
        case ServingState::DRAINING:
            return "DRAINING";
    }
    return "UNKNOWN";
}

}  // namespace

ServerEventWriter::ServerEventWriter(std::string server_id,
                                     const ServerEpoch& local_epoch,
                                     const std::string& path)
    : server_id_(std::move(server_id)) {
    const auto formatted = FormatServerEpoch(local_epoch);
    epoch_str_ = formatted.value_or("");
    if (path.empty() || epoch_str_.empty()) {
        return;
    }
    stream_.open(path, std::ios::out | std::ios::app);
    if (!stream_.is_open()) {
        LOG(WARNING) << "Cannot open MoonIndex reclaim events file: " << path;
        return;
    }
    enabled_.store(true, std::memory_order_release);
}

ServerEventWriter::~ServerEventWriter() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (stream_.is_open()) {
        stream_.flush();
        stream_.close();
    }
    enabled_.store(false, std::memory_order_release);
}

void ServerEventWriter::WriteLine(const std::string& json_line) {
    if (!Enabled()) {
        return;
    }
    std::lock_guard<std::mutex> lock(mutex_);
    if (!stream_.is_open()) {
        return;
    }
    stream_ << json_line << '\n';
    stream_.flush();
    if (stream_.good()) {
        written_events_.fetch_add(1, std::memory_order_relaxed);
    } else {
        LOG(WARNING) << "MoonIndex reclaim event write failed; disabling sink";
        stream_.close();
        enabled_.store(false, std::memory_order_release);
    }
}

void ServerEventWriter::RecordPolicyRound(const GcPolicyRoundEvent& event) {
    if (!Enabled()) {
        return;
    }
    std::ostringstream oss;
    oss << "{\"event\":\"policy_round\""
        << ",\"time_ns\":" << SteadyNowNs() << ",\"server_id\":\""
        << EscapeJson(server_id_) << "\""
        << ",\"epoch\":\"" << epoch_str_ << "\""
        << ",\"leader_term\":" << event.leader_term
        << ",\"round_id\":" << event.round_id
        << ",\"selected_count\":" << event.selected_count
        << ",\"retired_count\":" << event.retired_count
        << ",\"skipped_count\":" << event.skipped_count
        << ",\"status\":" << static_cast<int>(event.status) << "}";
    WriteLine(oss.str());
}

void ServerEventWriter::RecordReclaimEvent(const ReclaimEvent& event) {
    if (!Enabled()) {
        return;
    }
    std::ostringstream oss;
    oss << "{\"event\":\"reclaim_event\""
        << ",\"time_ns\":" << SteadyNowNs() << ",\"server_id\":\""
        << EscapeJson(server_id_) << "\""
        << ",\"epoch\":\"" << epoch_str_ << "\""
        << ",\"round_id\":" << event.round_id
        << ",\"bucket_id\":" << event.bucket_id << ",\"trigger\":\""
        << TriggerName(event.trigger) << "\""
        << ",\"stage\":\"" << StageName(event.stage) << "\""
        << ",\"removed_entries\":" << event.removed_entries
        << ",\"skipped_superseded\":" << event.skipped_superseded
        << ",\"slab_reclaimed_bytes\":" << event.slab_reclaimed_bytes << "}";
    WriteLine(oss.str());
}

void ServerEventWriter::RecordStatusSnapshot(
    const ServerStatusEventSnapshot& status) {
    if (!Enabled()) {
        return;
    }
    std::ostringstream oss;
    oss << "{\"event\":\"server_status\""
        << ",\"time_ns\":" << SteadyNowNs() << ",\"server_id\":\""
        << EscapeJson(server_id_) << "\""
        << ",\"epoch\":\"" << epoch_str_ << "\""
        << ",\"serving_state\":\"" << ServingStateName(status.serving_state)
        << "\""
        << ",\"mem_effective_bytes\":" << status.memory.effective_bytes
        << ",\"mem_self_evict_active\":"
        << (status.memory.self_evict_active ? "true" : "false")
        << ",\"mem_hard_reject_active\":"
        << (status.memory.hard_reject_active ? "true" : "false")
        << ",\"reclaim_retired_total\":" << status.reclaim.retired_total
        << ",\"reclaim_arena_cleaned_total\":"
        << status.reclaim.arena_cleaned_total
        << ",\"reclaim_disk_unlinked_total\":"
        << status.reclaim.disk_unlinked_total
        << ",\"reclaim_cleaning_backlog\":" << status.reclaim.cleaning_backlog
        << ",\"gc_is_leader\":" << (status.gc.is_leader ? "true" : "false")
        << ",\"gc_term\":" << status.gc.current_term
        << ",\"gc_selected_total\":" << status.gc.buckets_selected_total
        << ",\"gc_retired_total\":" << status.gc.buckets_retired_total
        << ",\"missing_marked_cleaning_total\":"
        << status.missing_verifier.marked_cleaning_total
        << ",\"reconcile_offline_epochs_cleaned\":"
        << status.reconciler.offline_epochs_cleaned_total
        << ",\"reconcile_online_breaker_tripped\":"
        << status.reconciler.online_circuit_breaker_tripped_total << "}";
    WriteLine(oss.str());
}

}  // namespace mooncake::moonindex
