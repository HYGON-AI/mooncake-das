#include "moonindex/server_mount.h"

#include <dirent.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <string_view>
#include <unordered_map>
#include <utility>

#include "dfs_filesystem.h"
#include "dfs_mount_health.h"
#include "dfs_root_file.h"
#include "integer_parser.h"

namespace mooncake::moonindex {
namespace {

constexpr auto kMarker = ".mooncake_dfs_root_identity";
constexpr size_t kMaxMarkerBytes = 256;
constexpr int kDirFlags = O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC;

struct Fd {
    explicit Fd(int fd) : value(fd) {}
    Fd(const Fd&) = delete;
    Fd& operator=(const Fd&) = delete;
    ~Fd() {
        if (value >= 0) ::close(value);
    }

    int value;
};

// O_NOFOLLOW only checks the final component of each open.
bool OpenRoot(const std::string& root, Fd& dir) {
    if (root.empty() || root.front() != '/' ||
        root.find('\0') != std::string::npos) {
        return false;
    }
    dir.value = ::open("/", kDirFlags);
    if (dir.value < 0) return false;
    for (const auto& part : std::filesystem::path(root).relative_path()) {
        if (part.empty() || part == ".") continue;
        if (part == "..") return false;
        int next = ::openat(dir.value, part.c_str(), kDirFlags);
        if (next < 0) return false;
        ::close(std::exchange(dir.value, next));
    }
    return true;
}

bool SameFile(const struct stat& a, const struct stat& b) {
    return a.st_dev == b.st_dev && a.st_ino == b.st_ino;
}

// Store serializes two canonical unsigned decimal numbers, never 0-0.
bool ValidMarker(std::string_view bytes, const std::string& cluster) {
    constexpr auto alphabet =
        "abcdefghijklmnopqrstuvwxyz"
        "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-";
    if (cluster.empty() || cluster.size() > 128 ||
        cluster.find_first_not_of(alphabet) != std::string::npos) {
        return false;
    }
    const auto prefix = "mooncake-dfs-root-identity-v1\n" + cluster + "\n";
    if (!bytes.starts_with(prefix) || bytes.size() <= prefix.size() ||
        bytes.back() != '\n') {
        return false;
    }
    bytes.remove_prefix(prefix.size());
    bytes.remove_suffix(1);
    const auto dash = bytes.find('-');
    if (dash == bytes.npos) return false;
    const auto a = TryParseInteger<uint64_t>(bytes.substr(0, dash));
    const auto b = TryParseInteger<uint64_t>(bytes.substr(dash + 1));
    return a && b && (*a || *b) &&
           bytes == std::to_string(*a) + "-" + std::to_string(*b);
}

bool ReadMarker(int dir, std::string& marker) {
    struct stat expected{}, actual{};
    if (::fstatat(dir, kMarker, &expected, AT_SYMLINK_NOFOLLOW) != 0 ||
        !S_ISREG(expected.st_mode) || expected.st_size <= 0 ||
        expected.st_size > static_cast<off_t>(kMaxMarkerBytes)) {
        return false;
    }
    constexpr int flags = O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC;
    Fd fd(::openat(dir, kMarker, flags));
    if (fd.value < 0 || ::fstat(fd.value, &actual) != 0 ||
        !SameFile(expected, actual)) {
        return false;
    }
    std::array<char, kMaxMarkerBytes + 1> buf;
    size_t count = 0;
    while (count < buf.size()) {
        const auto left = buf.size() - count;
        const auto n = ::read(fd.value, buf.data() + count, left);
        if (n < 0 && errno == EINTR) continue;
        if (n < 0) return false;
        if (!n) break;
        count += static_cast<size_t>(n);
    }
    if (count != static_cast<size_t>(expected.st_size) ||
        ::fstatat(dir, kMarker, &actual, AT_SYMLINK_NOFOLLOW) != 0 ||
        !SameFile(expected, actual)) {
        return false;
    }
    marker.assign(buf.data(), count);
    return true;
}

}  // namespace

struct ServerMount::Binding {
    Fd root{-1};
    struct stat directory{};
    DfsMountInfo mount;
    std::string marker;

    // Probe checks /proc/storage for vendor mounts. The test allowlist
    // alone must never authorize reconciliation on a local filesystem.
    bool SharedEpoch(int fd) const {
        return IsVendorDfsType(mount.fs_type) &&
               ReadDfsMountInfo(fd).mount_id == mount.mount_id;
    }

    bool Probe(const std::string& path, const std::string& cluster,
               const Binding* expected = nullptr) noexcept {
        try {
            if (!OpenRoot(path, root) || ::fstat(root.value, &directory) ||
                CheckDfsMount(path, root.value).status !=
                    DfsMountStatus::kPresent) {
                return false;
            }
            mount = ReadDfsMountInfo(root.value);
            if (mount.mount_id.empty()) return false;
            if (expected && (!SameFile(directory, expected->directory) ||
                             mount.mount_id != expected->mount.mount_id ||
                             mount.fs_type != expected->mount.fs_type ||
                             mount.source != expected->mount.source)) {
                return false;
            }
            // A rename or overmount during the read must not renew an old
            // binding just because its open directory still works.
            Fd current(-1);
            struct stat actual{};
            if (!ReadMarker(root.value, marker) || !OpenRoot(path, current) ||
                ::fstat(current.value, &actual) ||
                !SameFile(directory, actual) ||
                ReadDfsMountInfo(current.value).mount_id != mount.mount_id) {
                return false;
            }
            return expected ? marker == expected->marker
                            : ValidMarker(marker, cluster);
        } catch (...) {
            return false;
        }
    }
};

struct ServerMount::OnlineEpoch {
    ServerEpoch epoch{};
    Fd dir{-1};
    struct stat identity{};
};

struct ServerMount::OfflineEpoch {
    ServerEpoch epoch{};
    Fd dir{-1};
    struct stat identity{};
    std::unordered_map<uint32_t, std::pair<dev_t, ino_t>> files;
};

bool ServerMount::MatchesOfflineEpoch(const OfflineScan& scan,
                                      const ServerEpoch& epoch) const {
    if (!scan || epoch != scan->epoch) return false;
    std::shared_ptr<const Binding> root;
    {
        std::lock_guard lock(mutex_);
        root = original_;
    }
    const auto name = EpochDirName(epoch);
    if (!root || !name) return false;
    Fd current(::openat(root->root.value, name->c_str(), kDirFlags));
    struct stat st{};
    return current.value >= 0 && !::fstat(current.value, &st) &&
           SameFile(st, scan->identity) && root->SharedEpoch(current.value);
}

BucketUnlinkResult ServerMount::UnlinkOfflineBucket(
    const OfflineScan& scan, const BucketKey& key,
    const std::function<bool()>& allowed) const noexcept {
    using Result = BucketUnlinkResult;
    try {
        if (!allowed || !MatchesOfflineEpoch(scan, key.server_epoch)) {
            return Result::kMountUnhealthy;
        }
        const auto name = BucketFileName(key.bucket_id);
        const auto it = scan->files.find(key.bucket_id);
        if (!name || it == scan->files.end()) return Result::kIoError;
        const int fd = scan->dir.value;
        struct stat st{};
        if (::fstatat(fd, name->c_str(), &st, AT_SYMLINK_NOFOLLOW)) {
            if (errno == ENOENT) return Result::kAlreadyMissing;
            return Result::kIoError;
        }
        if (!S_ISREG(st.st_mode) || st.st_dev != it->second.first ||
            st.st_ino != it->second.second || !allowed()) {
            return Result::kIoError;
        }
        if (!::unlinkat(fd, name->c_str(), 0)) return Result::kUnlinked;
        return errno == ENOENT ? Result::kAlreadyMissing : Result::kIoError;
    } catch (...) {
        return Result::kIoError;
    }
}

bool ServerMount::BindOnlineEpoch(const ServerEpoch& epoch) noexcept {
    try {
        std::shared_ptr<const Binding> original;
        {
            std::lock_guard lock(mutex_);
            if (stopping_ || !original_ || online_) return false;
            original = original_;
        }
        const auto name = EpochDirName(epoch);
        if (!name || !VerifyNow()) return false;
        auto bound = std::make_shared<OnlineEpoch>();
        bound->epoch = epoch;
        bound->dir.value =
            ::openat(original->root.value, name->c_str(), kDirFlags);
        if (bound->dir.value < 0 || !original->SharedEpoch(bound->dir.value) ||
            ::fstat(bound->dir.value, &bound->identity)) {
            return false;
        }
        std::lock_guard lock(mutex_);
        if (stopping_ || online_ || original_ != original) return false;
        online_ = std::move(bound);
        return true;
    } catch (...) {
        return false;
    }
}

bool ServerMount::MatchesOnlineEpoch(const ServerEpoch& epoch, int fd) const {
    std::shared_ptr<const OnlineEpoch> bound;
    std::shared_ptr<const Binding> original;
    {
        std::lock_guard lock(mutex_);
        if (stopping_ || !online_ || online_->epoch != epoch) return false;
        bound = online_;
        original = original_;
    }
    struct stat current{};
    return original && original->SharedEpoch(fd) && !::fstat(fd, &current) &&
           SameFile(current, bound->identity);
}

ServerMount::ServerMount(std::string root, std::string cluster_id,
                         std::chrono::milliseconds period,
                         std::chrono::milliseconds max_age)
    : root_(std::move(root)),
      cluster_id_(std::move(cluster_id)),
      period_(period),
      max_age_(max_age) {}

ServerMount::~ServerMount() { Stop(); }

bool ServerMount::Healthy() const noexcept {
    const auto deadline = valid_until_.load(std::memory_order_acquire);
    return Clock::now() < deadline;
}

BucketFileProbeStatus ServerMount::ProbeBucketFile(
    const BucketKey& key, bool online_reconcile) const noexcept {
    try {
        std::shared_ptr<const Binding> expected;
        {
            std::lock_guard lock(mutex_);
            if (stopping_ || !original_) {
                return BucketFileProbeStatus::kUnavailable;
            }
            expected = original_;
        }

        const auto epoch_dir = EpochDirName(key.server_epoch);
        const auto file_name = BucketFileName(key.bucket_id);
        if (!epoch_dir || !file_name) {
            return BucketFileProbeStatus::kUnavailable;
        }

        Binding live;
        if (!live.Probe(root_, cluster_id_, expected.get())) {
            return BucketFileProbeStatus::kUnavailable;
        }

        auto confirm_missing = [&] {
            Binding current;
            if (!current.Probe(root_, cluster_id_, expected.get())) {
                return BucketFileProbeStatus::kUnavailable;
            }
            if (online_reconcile) {
                Fd child(::openat(current.root.value, epoch_dir->c_str(),
                                  kDirFlags));
                if (child.value < 0 ||
                    !MatchesOnlineEpoch(key.server_epoch, child.value)) {
                    return BucketFileProbeStatus::kUnavailable;
                }
            }
            return BucketFileProbeStatus::kMissing;
        };

        Fd dir(::openat(live.root.value, epoch_dir->c_str(), kDirFlags));
        if (dir.value < 0) {
            return BucketFileProbeStatus::kUnavailable;
        }

        if (online_reconcile &&
            !MatchesOnlineEpoch(key.server_epoch, dir.value)) {
            return BucketFileProbeStatus::kUnavailable;
        }
        struct stat st{};
        if (::fstatat(dir.value, file_name->c_str(), &st,
                      AT_SYMLINK_NOFOLLOW) == 0) {
            return S_ISREG(st.st_mode) ? BucketFileProbeStatus::kExists
                                       : BucketFileProbeStatus::kUnavailable;
        }
        return errno == ENOENT ? confirm_missing()
                               : BucketFileProbeStatus::kUnavailable;
    } catch (...) {
        return BucketFileProbeStatus::kUnavailable;
    }
}

BucketUnlinkResult ServerMount::UnlinkBucketFile(
    const BucketKey& key, const std::function<bool()>& guard,
    bool online_reconcile) const noexcept {
    try {
        std::shared_ptr<const Binding> expected;
        {
            std::lock_guard lock(mutex_);
            if (stopping_ || !original_) {
                return BucketUnlinkResult::kMountUnhealthy;
            }
            expected = original_;
        }

        const auto epoch_dir = EpochDirName(key.server_epoch);
        const auto file_name = BucketFileName(key.bucket_id);
        if (!epoch_dir || !file_name) {
            return BucketUnlinkResult::kIoError;
        }

        Binding live;
        if (!live.Probe(root_, cluster_id_, expected.get())) {
            return BucketUnlinkResult::kMountUnhealthy;
        }

        Fd dir(::openat(live.root.value, epoch_dir->c_str(), kDirFlags));
        if (online_reconcile &&
            (!guard || dir.value < 0 ||
             !MatchesOnlineEpoch(key.server_epoch, dir.value))) {
            return BucketUnlinkResult::kMountUnhealthy;
        }
        if (dir.value < 0) {
            if (errno == ENOENT) {
                return Binding{}.Probe(root_, cluster_id_, expected.get())
                           ? BucketUnlinkResult::kAlreadyMissing
                           : BucketUnlinkResult::kMountUnhealthy;
            }
            return BucketUnlinkResult::kIoError;
        }

        // A scanned path may have been replaced since the directory walk.
        if (guard) {
            struct stat st{};
            if (::fstatat(dir.value, file_name->c_str(), &st,
                          AT_SYMLINK_NOFOLLOW) != 0) {
                if (errno != ENOENT) return BucketUnlinkResult::kIoError;
                return Binding{}.Probe(root_, cluster_id_, expected.get())
                           ? BucketUnlinkResult::kAlreadyMissing
                           : BucketUnlinkResult::kMountUnhealthy;
            } else if (!S_ISREG(st.st_mode)) {
                return BucketUnlinkResult::kIoError;
            }
            if (!guard()) return BucketUnlinkResult::kIoError;
        }
        if (::unlinkat(dir.value, file_name->c_str(), 0) == 0) {
            return BucketUnlinkResult::kUnlinked;
        }
        if (errno == ENOENT) {
            return Binding{}.Probe(root_, cluster_id_, expected.get())
                       ? BucketUnlinkResult::kAlreadyMissing
                       : BucketUnlinkResult::kMountUnhealthy;
        }
        return BucketUnlinkResult::kIoError;
    } catch (...) {
        return BucketUnlinkResult::kIoError;
    }
}

bool ServerMount::VerifyNow() const noexcept {
    try {
        std::shared_ptr<const Binding> expected;
        {
            std::lock_guard lock(mutex_);
            if (stopping_ || !original_) return false;
            expected = original_;
        }
        return Binding{}.Probe(root_, cluster_id_, expected.get());
    } catch (...) {
        return false;
    }
}

bool ServerMount::ScanTopLevelEpochs(
    std::vector<ServerEpoch>& out) const noexcept {
    try {
        out.clear();
        std::shared_ptr<const Binding> expected;
        {
            std::lock_guard lock(mutex_);
            if (stopping_ || !original_) return false;
            expected = original_;
        }
        Binding live;
        if (!live.Probe(root_, cluster_id_, expected.get())) {
            return false;
        }
        const int dup_fd = ::dup(live.root.value);
        if (dup_fd < 0) return false;
        DIR* dir = ::fdopendir(dup_fd);
        if (!dir) {
            ::close(dup_fd);
            return false;
        }
        struct DirGuard {
            DIR* d;
            ~DirGuard() {
                if (d) ::closedir(d);
            }
        } guard{dir};

        errno = 0;
        while (const struct dirent* ent = ::readdir(dir)) {
            const std::string_view name(ent->d_name);
            const auto parsed = ParseEpochDirName(name);
            if (!parsed) {
                errno = 0;
                continue;
            }
            struct stat st{};
            if (::fstatat(live.root.value, ent->d_name, &st,
                          AT_SYMLINK_NOFOLLOW)) {
                if (errno != ENOENT) return false;
            } else if (S_ISDIR(st.st_mode)) {
                out.push_back(*parsed);
            }
            errno = 0;
        }
        return errno == 0;
    } catch (...) {
        out.clear();
        return false;
    }
}

bool ServerMount::ScanEpochBucketFiles(const ServerEpoch& epoch,
                                       std::vector<uint32_t>& out, bool online,
                                       OfflineScan* scan,
                                       bool* changed) const noexcept {
    if (scan) scan->reset();
    if (changed) *changed = false;
    try {
        out.clear();
        std::shared_ptr<const Binding> expected;
        {
            std::lock_guard lock(mutex_);
            if (stopping_ || !original_) return false;
            expected = original_;
        }
        const auto epoch_dir = EpochDirName(epoch);
        if (!epoch_dir) return false;

        Binding live;
        if (!live.Probe(root_, cluster_id_, expected.get())) {
            return false;
        }
        const int dir_fd =
            ::openat(live.root.value, epoch_dir->c_str(), kDirFlags);
        if (dir_fd < 0) {
            if (!online && !scan && errno == ENOENT) {
                return Binding{}.Probe(root_, cluster_id_, expected.get());
            }
            return false;
        }
        DIR* dir = ::fdopendir(dir_fd);
        if (!dir) {
            ::close(dir_fd);
            return false;
        }
        struct DirGuard {
            DIR* d;
            ~DirGuard() {
                if (d) ::closedir(d);
            }
        } guard{dir};
        if (online && !MatchesOnlineEpoch(epoch, dir_fd)) {
            return false;
        }

        std::shared_ptr<OfflineEpoch> pinned;
        if (scan) {
            pinned = std::make_shared<OfflineEpoch>();
            pinned->epoch = epoch;
            pinned->dir.value = ::fcntl(dir_fd, F_DUPFD_CLOEXEC, 0);
            if (pinned->dir.value < 0 || !live.SharedEpoch(dir_fd) ||
                ::fstat(dir_fd, &pinned->identity)) {
                return false;
            }
        }

        errno = 0;
        while (const struct dirent* ent = ::readdir(dir)) {
            const std::string_view name(ent->d_name);
            const auto bucket_id = ParseBucketFileName(name);
            if (!bucket_id) {
                errno = 0;
                continue;
            }
            struct stat st{};
            if (::fstatat(dir_fd, ent->d_name, &st, AT_SYMLINK_NOFOLLOW)) {
                if (changed && errno == ENOENT) *changed = true;
                // A partial inventory must never authorize repairs.
                out.clear();
                return false;
            }
            if (S_ISREG(st.st_mode)) {
                out.push_back(*bucket_id);
                if (pinned) {
                    pinned->files.emplace(*bucket_id,
                                          std::pair{st.st_dev, st.st_ino});
                }
            }
            errno = 0;
        }
        if (errno) return false;
        if (scan) *scan = std::move(pinned);
        return true;
    } catch (...) {
        out.clear();
        return false;
    }
}

EpochRemoval ServerMount::RemoveOfflineEpochDir(
    const ServerEpoch& epoch, const std::function<bool()>& allowed,
    const OfflineScan* scan) const noexcept {
    try {
        std::shared_ptr<const Binding> expected;
        {
            std::lock_guard lock(mutex_);
            if (stopping_ || !original_) return false;
            expected = original_;
        }
        const auto epoch_dir = EpochDirName(epoch);
        if (!epoch_dir) return false;

        Binding live;
        if (!live.Probe(root_, cluster_id_, expected.get())) {
            return false;
        }
        if (scan && !MatchesOfflineEpoch(*scan, epoch)) return false;
        if (allowed && !allowed()) return false;
        if (::unlinkat(live.root.value, epoch_dir->c_str(), AT_REMOVEDIR) ==
            0) {
            return true;
        }
        if (errno == ENOENT) {
            return Binding{}.Probe(root_, cluster_id_, expected.get());
        }
        return {false, errno == ENOTEMPTY || errno == EEXIST};
    } catch (...) {
        return false;
    }
}

bool ServerMount::Start() {
    if (stopping_ || worker_.joinable()) return false;
    // Keep the original root open to prevent inode reuse after replacement.
    auto original = std::make_shared<Binding>();
    auto expires = Clock::now() + max_age_;
    if (!original->Probe(root_, cluster_id_) || Clock::now() >= expires) {
        return false;
    }
    // Every Server can initialize the shared probes before registration.
    // A submount must not redirect a probe outside the validated root.
    const auto valid = [&](int fd) {
        return ReadDfsMountInfo(fd).mount_id == original->mount.mount_id &&
               Binding{}.Probe(root_, cluster_id_, original.get());
    };
    const auto suffix = [] {
        return FormatServerEpoch(GenerateServerEpoch()).value();
    };
    if (!EnsureDfsReadProbes(original->root.value, original->marker, valid,
                             suffix)) {
        return false;
    }
    // Probe initialization can outlast the first mount health snapshot.
    expires = Clock::now() + max_age_;
    if (!Binding{}.Probe(root_, cluster_id_, original.get()) ||
        Clock::now() >= expires) {
        return false;
    }
    std::lock_guard lock(mutex_);
    try {
        worker_ = std::thread([this, original] {
            std::unique_lock lock(mutex_);
            while (!wake_.wait_for(lock, period_, [&] { return stopping_; })) {
                lock.unlock();
                // Expiry starts before I/O. A stalled probe cannot keep the
                // previous snapshot valid or refresh it with a late result.
                const auto deadline = Clock::now() + max_age_;
                const bool ok =
                    Binding{}.Probe(root_, cluster_id_, original.get());
                lock.lock();
                if (stopping_) break;
                valid_until_.store(ok ? deadline : Clock::time_point::min(),
                                   std::memory_order_release);
            }
        });
    } catch (const std::system_error&) {
        return false;
    }
    original_ = std::move(original);
    valid_until_.store(expires, std::memory_order_release);
    return true;
}

void ServerMount::Stop() {
    {
        std::lock_guard lock(mutex_);
        stopping_ = true;
        online_.reset();
        original_.reset();
        valid_until_.store(Clock::time_point::min());
    }
    wake_.notify_one();
    if (worker_.joinable()) worker_.join();
}

}  // namespace mooncake::moonindex
