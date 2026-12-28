#pragma once

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <fstream>
#include <sstream>
#include <string>

namespace mooncake {

struct DfsMountInfo {
    std::string mount_id;
    std::string fs_type;
    std::string source;
};

inline std::string DecodeDfsMountField(const std::string& value) {
    const auto octal = [](char c) { return c >= '0' && c <= '7'; };
    std::string result;
    for (size_t i = 0; i < value.size(); ++i) {
        if (value[i] == '\\' && i + 3 < value.size() && octal(value[i + 1]) &&
            octal(value[i + 2]) && octal(value[i + 3])) {
            result += static_cast<char>((value[i + 1] - '0') * 64 +
                                        (value[i + 2] - '0') * 8 +
                                        value[i + 3] - '0');
            i += 3;
        } else {
            result += value[i];
        }
    }
    return result;
}

inline DfsMountInfo ReadDfsMountInfo(int root_fd) {
    struct stat st{};
    if (::fstat(root_fd, &st) != 0 || !S_ISDIR(st.st_mode)) return {};
    // Identify the opened mount even if the pathname has changed.
    std::ifstream fdinfo("/proc/self/fdinfo/" + std::to_string(root_fd));
    std::string line;
    std::string mount_id;
    while (std::getline(fdinfo, line)) {
        std::istringstream row(line);
        std::string field;
        if (row >> field && field == "mnt_id:") {
            row >> mount_id;
            break;
        }
    }
    if (mount_id.empty()) return {};
    std::ifstream mountinfo("/proc/self/mountinfo");
    while (std::getline(mountinfo, line)) {
        std::istringstream row(line);
        std::string field;
        if (!(row >> field) || field != mount_id) continue;
        while (row >> field) {
            if (field == "-") {
                std::string type, source;
                if (!(row >> type >> source)) return {};
                return {mount_id, DecodeDfsMountField(type),
                        DecodeDfsMountField(source)};
            }
        }
    }
    return {};
}

inline std::string ReadDfsFilesystemType(int root_fd) {
    return ReadDfsMountInfo(root_fd).fs_type;
}

inline std::string ReadDfsFilesystemType(const std::string& root) {
    const int fd = ::open(root.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0) return {};
    const auto type = ReadDfsFilesystemType(fd);
    ::close(fd);
    return type;
}

}  // namespace mooncake
