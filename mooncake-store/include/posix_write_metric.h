#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <map>
#include <string>
#include <string_view>

namespace mooncake {

// One disjoint slot per POSIX write. Derive the overlapping counters from
// a single set of loads at scrape time, including zero-valued series.
class PosixWriteMetric {
   public:
    explicit PosixWriteMetric(
        const std::map<std::string, std::string>& labels = {}) {
        for (const auto& [name, value] : labels) {
            static_labels_.append(name).append("=\"");
            for (char c : value) {
                if (c == '\\' || c == '"') static_labels_ += '\\';
                if (c == '\n') {
                    static_labels_ += "\\n";
                } else {
                    static_labels_ += c;
                }
            }
            static_labels_ += "\",";
        }
    }

    void Observe(std::string_view path, bool success, bool unaligned_512k,
                 uint64_t bytes) noexcept {
        const bool direct = path == "direct";
        if (!direct && path != "buffered") return;
        counts_[direct][success][unaligned_512k][SizeBucket(bytes)].fetch_add(
            1, std::memory_order_relaxed);
    }

    void serialize(std::string& str) const {
        // Four independent path/result combinations. Each cell is sampled
        // once so lt_1m <= lt_2m <= lt_3m <= lt_4m even during concurrent I/O.
        uint64_t snapshot[2][2][7]{};
        for (size_t path = 0; path < 2; ++path) {
            for (size_t result = 0; result < 2; ++result) {
                auto& values = snapshot[path][result];
                for (size_t i = 0; i < 6; ++i) {
                    const auto& bins = counts_[path][result];
                    const auto unaligned =
                        bins[1][i].load(std::memory_order_relaxed);
                    values[i] =
                        bins[0][i].load(std::memory_order_relaxed) + unaligned;
                    values[6] += unaligned;
                }
                for (size_t i = 1; i < 4; ++i) values[i] += values[i - 1];
            }
        }

        static constexpr std::array<std::string_view, 7> names = {
            "mooncake_dfs_posix_write_lt_1m_ops_total",
            "mooncake_dfs_posix_write_lt_2m_ops_total",
            "mooncake_dfs_posix_write_lt_3m_ops_total",
            "mooncake_dfs_posix_write_lt_4m_ops_total",
            "mooncake_dfs_posix_write_4m_ops_total",
            "mooncake_dfs_posix_write_gt_4m_ops_total",
            "mooncake_dfs_posix_write_unaligned_512k_ops_total"};
        static constexpr std::array<std::string_view, 7> descriptions = {
            "requesting less than 1 MiB",
            "requesting less than 2 MiB",
            "requesting less than 3 MiB",
            "requesting less than 4 MiB",
            "requesting exactly 4 MiB",
            "requesting more than 4 MiB",
            "starting off a 512 KiB file offset boundary"};
        for (size_t i = 0; i < names.size(); ++i) {
            str.append("# HELP ").append(names[i]).append(
                " DFS POSIX write calls ");
            str.append(descriptions[i])
                .append("\n# TYPE ")
                .append(names[i])
                .append(" counter\n");
            for (size_t path = 0; path < 2; ++path) {
                for (size_t result = 0; result < 2; ++result) {
                    str.append(names[i]).append("{").append(static_labels_);
                    str.append(path ? "path=\"direct\","
                                    : "path=\"buffered\",");
                    str.append(result ? "result=\"success\"} "
                                      : "result=\"failure\"} ");
                    str.append(std::to_string(snapshot[path][result][i]))
                        .append("\n");
                }
            }
        }
    }

   private:
    static constexpr size_t SizeBucket(uint64_t bytes) noexcept {
        constexpr uint64_t mib = 1ULL << 20;
        if (bytes == 4 * mib) return 4;
        if (bytes >= 3 * mib && bytes < 4 * mib) return 3;
        if (bytes >= 2 * mib && bytes < 3 * mib) return 2;
        if (bytes >= mib && bytes < 2 * mib) return 1;
        if (bytes < mib) return 0;
        return 5;  // > 4 MiB
    }

    // [direct][success][unaligned][whole MiB below 4, exactly 4, above 4]
    std::atomic<uint64_t> counts_[2][2][2][6]{};
    std::string static_labels_;
};

}  // namespace mooncake
