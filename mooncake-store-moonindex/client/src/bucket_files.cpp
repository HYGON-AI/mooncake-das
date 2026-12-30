#include "storage/distributed/distributed_storage_backend.h"
#include "storage/distributed/posix_fs_adapter.h"

#include <stdexcept>

#include "bucket_fd_cache.h"
#include "bucket_fd_sweeper.h"
#include "client_metric.h"
#include "environ.h"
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

struct MoonIndexClient::BucketFiles final
    : DistributedStorageBackend::BucketResolver {
    using Config = moonindex::BucketFdConfig;
    using OpenFileHandle = DistributedStorageBackend::OpenFileHandle;
    using ResolvedTarget = DistributedStorageBackend::ResolvedTarget;
    tl::expected<ResolvedTarget, ErrorCode> Resolve(
        const DistributedFSDescriptor& desc, bool read, bool direct) override;
    tl::expected<ResolvedTarget, ErrorCode> Open(const std::string& name,
                                                 bool read, bool direct);
    using Gauge = ylt::metric::gauge_t;
    static std::shared_ptr<Gauge> Size(
        const std::shared_ptr<ClientMetric>& metrics,
        Gauge DfsMetric::* member) {
        if (!metrics) return {};
        return {metrics, &(metrics->dfs_metric.*member)};
    }

    BucketFiles(DistributedStorageBackend& owner, const Config& config,
                const std::shared_ptr<ClientMetric>& metrics)
        : backend(owner),
          reads(config.read_capacity, config.idle_timeout,
                Size(metrics, &DfsMetric::moonindex_read_fds)),
          writes(config.write_capacity, config.idle_timeout,
                 Size(metrics, &DfsMetric::moonindex_write_fds)),
          sweeper(config.sweep_interval, [&r = reads, &w = writes] {
              r.Sweep();
              w.Sweep();
          }) {}

    void BufferGc(std::chrono::milliseconds period) override {
        sweeper.BufferGc(period);
    }

    static std::string Key(const std::string& name, bool read, bool direct) {
        return (read ? (direct ? "d:" : "r:") : "w:") + name;
    }

    void Invalidate(const ResolvedTarget& target) override {
        const auto& handle = target.keepalive;
        const auto prefix = backend.canonical_root_dir_.size() + 1;
        const auto key = Key(handle->path.substr(prefix), !target.direct_write,
                             target.direct_read);
        (target.direct_write ? writes : reads).Invalidate(key, handle);
    }

    DistributedStorageBackend& backend;
    moonindex::BucketFdCache<OpenFileHandle> reads;
    moonindex::BucketFdCache<OpenFileHandle> writes;
    // Destroy first so a timer can never outlive either cache.
    moonindex::BucketFdSweeper sweeper;
};

// A dedicated backend uses its local root binding, never the L3 epoch.
bool MoonIndexClient::AttachStorage(DistributedStorageBackend& backend,
                                    EffectiveDfsConfig* effective) {
    return AttachStorage(
        backend, effective,
        moonindex::BucketFdConfig::FromEnvironment(Environ::Process()));
}

bool MoonIndexClient::AttachStorage(DistributedStorageBackend& backend,
                                    EffectiveDfsConfig* effective,
                                    const moonindex::BucketFdConfig& files) {
    if (!files.read_capacity || !files.write_capacity ||
        files.idle_timeout.count() <= 0 || files.sweep_interval.count() <= 0) {
        return false;
    }
    const auto& config = backend.distributed_config_;
    if (!backend.IsInitialized() || !backend.IsBucketMode() ||
        backend.UsesObjectStorage() || backend.master_epoch_provider_ ||
        backend.bucket_resolver_ || config.fs_adapter_type != "posix" ||
        !config.direct_write_enabled ||
        context_.layout.bucket_capacity != config.bucket_capacity ||
        context_.layout.alignment != config.alignment) {
        return false;
    }
    auto resolver =
        std::make_unique<BucketFiles>(backend, files, context_.metrics);
    if (effective) {
        const auto root = std::atomic_load(&backend.root_binding_);
        *effective = EffectiveDfsConfig{config, root->identity, config.fsdir};
    }
    if (auto* posix =
            dynamic_cast<PosixFsAdapter*>(backend.fs_adapter_.get())) {
        posix->EnableImmutableBucketReads();
    }
    backend.bucket_resolver_ = std::move(resolver);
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
    // The replica names its creator. A missing epoch or bucket is final.
    return Open(*path, read, direct);
}

tl::expected<MoonIndexClient::BucketFiles::ResolvedTarget, ErrorCode>
MoonIndexClient::BucketFiles::Open(const std::string& name, bool read,
                                   bool direct) {
    const auto key = Key(name, read, direct);
    auto& cache = read ? reads : writes;
    moonindex::BucketFdCache<OpenFileHandle>::OpenAttempt attempt;
    auto handle = cache.Get(key, {}, &attempt);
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
        if (!fd) {
            if (read && direct && fd.error() == ErrorCode::NOT_SUPPORTED) {
                return Open(name, true, false);
            }
            return tl::unexpected(fd.error());
        }
        opened->fd = *fd;
        opened->direct_write = !read;
        handle = cache.Get(key, std::move(opened), &attempt);
    }
    return ResolvedTarget{handle->fd, nullptr, read && direct, !read,
                          std::move(handle)};
}

}  // namespace mooncake
