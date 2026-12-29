#include "dfs_mount_health.h"

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <set>
#include <sstream>
#include <stdexcept>
#include <vector>

#include "dfs_filesystem.h"

namespace mooncake {
namespace {
namespace fs = std::filesystem;
constexpr const char* kDefaultTypes =
    "parastor,storage,kingstorage,hdcfs,storage_uni";
const std::set<std::string> kVendorTypes = {
    "parastor", "storage", "kingstorage", "hdcfs", "storage_uni"};
const std::set<std::string> kExcluded = {"dcache", "icache", "param",
                                         "pgcache"};

std::string Trim(const std::string& value,
                 const char* whitespace = " \t\r\n\v\f") {
    const auto begin = value.find_first_not_of(whitespace);
    if (begin == std::string::npos) return {};
    return value.substr(begin, value.find_last_not_of(whitespace) - begin + 1);
}

bool IsDirectory(const fs::directory_entry& entry) {
    // Do not follow symlinks in proc storage enumeration.
    return fs::is_directory(entry.symlink_status());
}

DfsMountCheckResult CheckVendorSource(const std::string& expected_source,
                                      const std::string& storage_path) {
    std::error_code ec;
    fs::directory_iterator numbers(storage_path, ec);
    if (ec == std::errc::no_such_file_or_directory) {
        return {DfsMountStatus::kMissing, "proc storage directory is missing"};
    }
    if (ec)
        throw fs::filesystem_error("enumerate proc storage", storage_path, ec);
    // Complete the top-level enumeration before accepting any evidence.
    const std::vector<fs::directory_entry> number_entries(
        numbers, fs::directory_iterator{});
    bool enumeration_failed = false;
    for (const auto& number : number_entries) {
        const auto name = number.path().filename().string();
        if (name.empty() ||
            name.find_first_not_of("0123456789") != std::string::npos)
            continue;
        std::vector<fs::directory_entry> children;
        try {
            if (!IsDirectory(number)) continue;
            for (const auto& child : fs::directory_iterator(number.path()))
                children.push_back(child);
        } catch (const fs::filesystem_error& error) {
            if (error.code() != std::errc::no_such_file_or_directory)
                enumeration_failed = true;
            continue;
        }
        for (const auto& child : children) {
            const auto cache = child.path().filename().string();
            if (kExcluded.count(cache)) continue;
            try {
                if (!IsDirectory(child)) continue;
                std::ifstream stream(child.path() / "sysname");
                if (!stream) continue;
                std::ostringstream contents;
                contents << stream.rdbuf();
                if (stream.bad() || contents.bad()) continue;
                const auto sysname = Trim(contents.str());
                if (sysname.empty()) continue;
                const auto source = sysname + "_" + cache;
                if (source == expected_source) {
                    return {
                        DfsMountStatus::kPresent,
                        "source=" + source + " proc=" + child.path().string()};
                }
            } catch (const fs::filesystem_error&) {
                // Skip missing or unreadable sysnames, as in SGLang.
                continue;
            }
        }
    }
    if (enumeration_failed) {
        return {DfsMountStatus::kError,
                "Unable to enumerate all proc storage directories"};
    }
    return {DfsMountStatus::kMissing, "No matching proc source evidence"};
}
}  // namespace

bool IsVendorDfsType(const std::string& fs_type) {
    return kVendorTypes.count(fs_type) != 0;
}

DfsMountCheckResult CheckDfsMount(const std::string& root, int root_fd,
                                  const std::string& mounts_path,
                                  const std::string& storage_path) {
    try {
        if (root.empty() || root.front() != '/' ||
            root.find('\0') != std::string::npos)
            return {DfsMountStatus::kError,
                    "DFS root must be an absolute path"};
        DfsMountInfo selected;
        if (root_fd >= 0) {
            // The descriptor is authoritative, including bind and overmounts.
            // Never let a pathname ancestor provide evidence for this mount.
            selected = ReadDfsMountInfo(root_fd);
        } else {
            // Match whole path components, then prefer the deepest mount.
            // Equal depths replace earlier records: the last is the top layer.
            // Normalize POSIX components without resolving DFS symlinks.
            std::istringstream components(root);
            std::vector<std::string> parts;
            std::string part;
            while (std::getline(components, part, '/')) {
                if (part.empty() || part == ".") continue;
                if (part == "..") {
                    if (!parts.empty()) parts.pop_back();
                } else {
                    parts.push_back(part);
                }
            }
            std::set<std::string> ancestors{"/"};
            std::string path;
            for (const auto& component : parts) {
                path += "/" + component;
                ancestors.insert(path);
            }
            std::ifstream mounts(mounts_path);
            if (!mounts) throw std::runtime_error("Cannot read mount table");
            size_t selected_depth = 0;
            std::string line;
            while (std::getline(mounts, line)) {
                std::istringstream row(line);
                std::string source, point, type, options, dump, pass;
                if (!(row >> source >> point >> type >> options >> dump >>
                      pass))
                    throw std::runtime_error("Malformed mount record");
                point = DecodeDfsMountField(point);
                if (ancestors.count(point) && point.size() >= selected_depth) {
                    selected_depth = point.size();
                    selected = {{},
                                DecodeDfsMountField(type),
                                DecodeDfsMountField(source)};
                }
            }
            if (mounts.bad())
                throw std::runtime_error("Cannot read mount table");
        }
        if (selected.fs_type.empty()) {
            constexpr auto missing = DfsMountStatus::kMissing;
            return {missing, "Cannot identify DFS root mount"};
        }
        const auto& actual = selected.fs_type;
        const char* configured = std::getenv("MOONCAKE_DFS_ALLOWED_FS_TYPES");
        const std::string allowed = configured ? configured : kDefaultTypes;
        std::istringstream types(allowed);
        std::string type;
        while (!actual.empty() && std::getline(types, type, ',')) {
            if (Trim(type, " \t\r\n") == actual) {
                // The allowlist applies to every filesystem. Vendor source
                // evidence is an additional check, never an admission bypass.
                if (IsVendorDfsType(actual))
                    return CheckVendorSource(selected.source, storage_path);
                return {DfsMountStatus::kPresent, "fstype=" + actual};
            }
        }
        return {DfsMountStatus::kMissing,
                "DFS root filesystem is not allowed: fstype=" + actual +
                    " allowed_fstypes=" + allowed};
    } catch (const std::exception& error) {
        return {DfsMountStatus::kError,
                std::string("Mount inspection failed: ") + error.what()};
    }
}
}  // namespace mooncake
