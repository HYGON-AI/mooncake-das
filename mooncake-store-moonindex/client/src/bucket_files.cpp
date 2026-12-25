#include "storage/distributed/distributed_storage_backend.h"

#include <list>

#include "client_service.h"
#include "moonindex/bucket_file.h"
#include "moonindex/client.h"

namespace mooncake {

bool MoonIndexClient::SameBucketCreator(const DistributedFSDescriptor& left,
                                        const DistributedFSDescriptor& right) {
    // Legacy paths may differ across mounts. A MoonIndex UUID identifies
    // the creator, including when a session transitions between backends.
    return left.file_path == right.file_path ||
           (!moonindex::ParseServerEpoch(left.file_path) &&
            !moonindex::ParseServerEpoch(right.file_path));
}

struct MoonIndexClient::BucketFiles {
    using OpenFileHandle = DistributedStorageBackend::OpenFileHandle;
    using ResolvedTarget = DistributedStorageBackend::ResolvedTarget;
    tl::expected<ResolvedTarget, ErrorCode> Resolve(
        const DistributedFSDescriptor& desc, bool read, bool direct);
    tl::expected<ResolvedTarget, ErrorCode> Open(const std::string& name,
                                                 bool read, bool direct);
    explicit BucketFiles(DistributedStorageBackend& owner) : backend(owner) {}
    DistributedStorageBackend& backend;
    using Clock = std::chrono::steady_clock;
    struct Entry {
        std::string key;
        std::shared_ptr<OpenFileHandle> handle;
        Clock::time_point used;
    };

    std::mutex mutex;
    std::list<Entry> lru;
    std::unordered_map<std::string, std::list<Entry>::iterator> entries;

    std::shared_ptr<OpenFileHandle> Get(
        const std::string& key, std::shared_ptr<OpenFileHandle> opened = {}) {
        std::lock_guard lock(mutex);
        const auto now = Clock::now();
        constexpr size_t kMaxHandles = 256;
        constexpr auto kIdle = std::chrono::seconds(30);
        while (!lru.empty() && now - lru.back().used >= kIdle) {
            entries.erase(lru.back().key);
            lru.pop_back();
        }
        auto it = entries.find(key);
        if (it != entries.end()) {
            it->second->used = now;
            lru.splice(lru.begin(), lru, it->second);
            return it->second->handle;
        }
        if (opened) {
            if (lru.size() >= kMaxHandles) {
                entries.erase(lru.back().key);
                lru.pop_back();
            }
            lru.push_front({key, opened, now});
            entries.emplace(key, lru.begin());
        }
        return opened;
    }
};

// A dedicated backend uses its local root binding, never the L3 epoch.
bool MoonIndexClient::AttachStorage(DistributedStorageBackend& backend,
                                    EffectiveDfsConfig* effective) {
    const auto& config = backend.distributed_config_;
    if (!backend.IsInitialized() || !backend.IsBucketMode() ||
        backend.UsesObjectStorage() || backend.master_epoch_provider_ ||
        backend.bucket_resolver_ || config.fs_adapter_type != "posix" ||
        !config.direct_write_enabled ||
        context_.layout.bucket_capacity != config.bucket_capacity ||
        context_.layout.alignment != config.alignment) {
        return false;
    }
    if (effective) {
        const auto root = std::atomic_load(&backend.root_binding_);
        *effective = EffectiveDfsConfig{config, root->identity, config.fsdir};
    }
    auto files = std::make_shared<BucketFiles>(backend);
    backend.bucket_resolver_ = [files](const auto& desc, bool read,
                                       bool direct) {
        return files->Resolve(desc, read, direct);
    };
    return true;
}

tl::expected<MoonIndexClient::BucketFiles::ResolvedTarget, ErrorCode>
MoonIndexClient::BucketFiles::Resolve(const DistributedFSDescriptor& desc,
                                      bool read, bool direct) {
    const auto epoch = moonindex::ParseServerEpoch(desc.file_path);
    if (!epoch || desc.shard_idx <= 0) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    const auto path = moonindex::BucketRelativePath(
        {*epoch, static_cast<uint32_t>(desc.shard_idx)});
    if (!path) return tl::unexpected(ErrorCode::INVALID_PARAMS);
    auto result = Open(*path, read, direct);
    if (result || result.error() != ErrorCode::FILE_NOT_FOUND) return result;

    // A missing file in a live epoch may already have been reclaimed.
    // Only a missing epoch directory permits the old flat layout.
    const auto dir = backend.canonical_root_dir_ + "/" +
                     moonindex::EpochDirName(*epoch).value();
    auto exists = backend.fs_adapter_->FileExists(dir);
    if (!exists) return tl::unexpected(exists.error());
    if (*exists) return result;
    auto id = std::to_string(desc.shard_idx);
    if (id.size() < 6) id.insert(0, 6 - id.size(), '0');
    return Open("bucket_" + desc.file_path + "_" + id + ".data", read, direct);
}

tl::expected<MoonIndexClient::BucketFiles::ResolvedTarget, ErrorCode>
MoonIndexClient::BucketFiles::Open(const std::string& name, bool read,
                                   bool direct) {
    const auto key = (read ? (direct ? "d:" : "r:") : "w:") + name;
    auto handle = Get(key);
    if (!handle) {
        auto opened = std::make_shared<OpenFileHandle>();
        opened->path = backend.canonical_root_dir_ + "/" + name;
        opened->adapter = backend.fs_adapter_.get();
        // Only existing files. A buffered write would require fdatasync
        // before publication, so never silently downgrade a direct write.
        auto fd = !read ? backend.fs_adapter_->OpenFileDirectReadWriteExisting(
                              opened->path)
                  : direct
                      ? backend.fs_adapter_->OpenFileDirect(opened->path)
                      : backend.fs_adapter_->OpenFileReadOnly(opened->path);
        if (!fd) return tl::unexpected(fd.error());
        opened->fd = *fd;
        opened->direct_write = !read;
        handle = Get(key, std::move(opened));
    }
    return ResolvedTarget{handle->fd, nullptr, read && direct, !read,
                          std::move(handle)};
}

}  // namespace mooncake
