#include <fcntl.h>
#include <gtest/gtest.h>
#include <sys/stat.h>
#include <unistd.h>
#include <ylt/struct_pack.hpp>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <future>
#include <iterator>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "bool_parser.h"
#include "replica.h"
#include "ext/dfe_loader.h"
#include "metadata_store.h"
#include "rpc_types.h"
#include "storage/distributed/bucket_entry_layout.h"
#include "storage/distributed/immutable_bucket_allocator.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "storage/distributed/dfs_root_identity.h"
#include "storage/distributed/dfs_read_probe.h"
#include "storage/distributed/posix_fs_adapter.h"
#include "storage_backend.h"

namespace mooncake::test {

namespace {

constexpr uint64_t kAlignment = 4096;
constexpr uint64_t kBucketCapacity = 1024 * 1024;
const std::string kTestDfsRootIdentity =
    SerializeDfsRootIdentity("dfs_backend_test", UUID{1, 2});

void WriteTestDfsReadProbe(const std::string& root,
                           const std::string& identity = kTestDfsRootIdentity) {
    for (size_t probe_index = 0;
         probe_index < kDfsReadProbeDirectoryNames.size(); ++probe_index) {
        const std::filesystem::path directory =
            std::filesystem::path(root) /
            kDfsReadProbeDirectoryNames[probe_index];
        std::filesystem::create_directory(directory);
        std::ofstream output(directory / kDfsReadProbeFileName,
                             std::ios::binary | std::ios::trunc);
        const auto contents = BuildDfsReadProbeContents(identity, probe_index);
        output.write(contents.data(), contents.size());
    }
}

// Read merging defaults to off and only an explicit enabled value turns it on;
// the same spelling set as the provider's own boolean parser.
bool DfsReadMergingConfigured() {
    const char* raw = std::getenv("MOONCAKE_DFS_BATCH_READ_MERGE_ENABLED");
    if (raw == nullptr) return false;
    const auto parsed = TryParseBool(raw);
    return parsed.has_value() && *parsed;
}

// Exact pre-epoch struct_pack layouts, including the nested replica variant.
struct LegacyDfsDescriptor {
    std::string file_path;
    uint64_t offset = 0;
    uint64_t object_size = 0;
    uint64_t aligned_size = 0;
    int shard_idx = 0;
};
struct LegacyPingResponse {
    ViewVersionId view_version_id;
    ClientStatus client_status;
};
YLT_REFL(LegacyPingResponse, view_version_id, client_status);

TEST(DfsEpochSerializationTest, PingBindingIsCompatibleWithLegacyPeers) {
    LegacyPingResponse old{42, ClientStatus::OK};
    auto current =
        struct_pack::deserialize<PingResponse>(struct_pack::serialize(old));
    ASSERT_TRUE(current);
    EXPECT_EQ(current->view_version_id, 42u);
    EXPECT_FALSE(current->dfs_root_binding.has_value());

    current->dfs_root_binding = DfsRootBinding{kTestDfsRootIdentity, {3, 4}};
    const auto bytes = struct_pack::serialize(*current);
    auto legacy = struct_pack::deserialize<LegacyPingResponse>(bytes);
    ASSERT_TRUE(legacy);
    EXPECT_EQ(legacy->view_version_id, old.view_version_id);
    EXPECT_EQ(legacy->client_status, old.client_status);
    auto roundtrip = struct_pack::deserialize<PingResponse>(bytes);
    ASSERT_TRUE(roundtrip);
    ASSERT_TRUE(roundtrip->dfs_root_binding.has_value());
    EXPECT_EQ(roundtrip->dfs_root_binding->identity, kTestDfsRootIdentity);
    EXPECT_EQ(roundtrip->dfs_root_binding->epoch, (UUID{3, 4}));
}
struct LegacyReplicaDescriptor {
    ReplicaID id;
    std::variant<MemoryDescriptor, NoFDescriptor, DiskDescriptor,
                 LocalDiskDescriptor, LegacyDfsDescriptor>
        descriptor_variant;
    ReplicaStatus status;
};
struct LegacyMetadataPayload {
    UUID client_id{0, 0};
    uint64_t size{0};
    std::vector<LegacyReplicaDescriptor> replicas;
    struct_pack::compatible<std::string, 1> group_id;
    struct_pack::compatible<ObjectDataType, 1> data_type;
    struct_pack::compatible<bool, 1> hard_pinned;
};
struct LegacyGetReplicaListResponse {
    std::vector<LegacyReplicaDescriptor> replicas;
    uint64_t lease_ttl_ms{0};
    std::optional<uint64_t> object_checksum;
};
struct LegacyStandbyObjectMetadata {
    UUID client_id{0, 0};
    uint64_t size{0};
    std::vector<LegacyReplicaDescriptor> replicas;
    std::string group_id;
    ObjectDataType data_type{ObjectDataType::UNKNOWN};
};

// The checksum-and-affinity-era layout of the payload: object_checksum is v3
// and residency_affinity_id is v4, exactly as MetadataPayload has them today,
// but the nested DFS descriptor predates allocation_generation.
struct ChecksumDfsDescriptor {
    std::string file_path;
    uint64_t offset = 0;
    uint64_t object_size = 0;
    uint64_t aligned_size = 0;
    int shard_idx = 0;
    struct_pack::compatible<UUID, 2> master_epoch;
};
struct ChecksumReplicaDescriptor {
    ReplicaID id;
    std::variant<MemoryDescriptor, NoFDescriptor, DiskDescriptor,
                 LocalDiskDescriptor, ChecksumDfsDescriptor>
        descriptor_variant;
    ReplicaStatus status;
};
struct ChecksumMetadataPayload {
    UUID client_id{0, 0};
    uint64_t size{0};
    std::vector<ChecksumReplicaDescriptor> replicas;
    struct_pack::compatible<std::string, 1> group_id;
    struct_pack::compatible<ObjectDataType, 1> data_type;
    struct_pack::compatible<bool, 1> hard_pinned;
    struct_pack::compatible<std::string, 2> session_id;
    struct_pack::compatible<uint64_t, 3> object_checksum;
    struct_pack::compatible<std::string, 4> residency_affinity_id;
};
struct ChecksumGetReplicaListResponse {
    std::vector<ChecksumReplicaDescriptor> replicas;
    uint64_t lease_ttl_ms{0};
    std::optional<uint64_t> object_checksum;
    struct_pack::compatible<std::string, 1> resolved_tenant_id;
};
struct ChecksumStandbyObjectMetadata {
    UUID client_id{0, 0};
    uint64_t size{0};
    std::vector<ChecksumReplicaDescriptor> replicas;
    std::string group_id;
    ObjectDataType data_type{ObjectDataType::UNKNOWN};
    struct_pack::compatible<bool, 1> hard_pinned;
    struct_pack::compatible<std::string, 2> session_id;
    struct_pack::compatible<uint64_t, 3> object_checksum;
    struct_pack::compatible<std::string, 4> residency_affinity_id;
};

TEST(DfsEpochSerializationTest, WireTypeCodesMatchHistoricalLayouts) {
    EXPECT_EQ(struct_pack::get_type_code<DistributedFSDescriptor>(),
              struct_pack::get_type_code<LegacyDfsDescriptor>());
    EXPECT_EQ(struct_pack::get_type_code<DistributedFSDescriptor>(),
              struct_pack::get_type_code<ChecksumDfsDescriptor>());

    EXPECT_EQ(struct_pack::get_type_code<Replica::Descriptor>(),
              struct_pack::get_type_code<LegacyReplicaDescriptor>());
    EXPECT_EQ(struct_pack::get_type_code<Replica::Descriptor>(),
              struct_pack::get_type_code<ChecksumReplicaDescriptor>());

    EXPECT_EQ(struct_pack::get_type_code<GetReplicaListResponse>(),
              struct_pack::get_type_code<LegacyGetReplicaListResponse>());
    EXPECT_EQ(struct_pack::get_type_code<GetReplicaListResponse>(),
              struct_pack::get_type_code<ChecksumGetReplicaListResponse>());

    EXPECT_EQ(struct_pack::get_type_code<MetadataPayload>(),
              struct_pack::get_type_code<LegacyMetadataPayload>());
    EXPECT_EQ(struct_pack::get_type_code<MetadataPayload>(),
              struct_pack::get_type_code<ChecksumMetadataPayload>());

    EXPECT_EQ(struct_pack::get_type_code<StandbyObjectMetadata>(),
              struct_pack::get_type_code<LegacyStandbyObjectMetadata>());
    EXPECT_EQ(struct_pack::get_type_code<StandbyObjectMetadata>(),
              struct_pack::get_type_code<ChecksumStandbyObjectMetadata>());
}

// allocation_generation must not share a compatible version with a sibling
// field of the enclosing payload. struct_pack collects compatible versions
// recursively and writes one group per version, so a nested field numbered 3
// would join object_checksum's group and shift what either side reads. This
// pairs every field that is easy to mis-associate with a distinct value.
TEST(DfsEpochSerializationTest, ChecksumAndAffinitySurviveBidirectionalReads) {
    // Old layout (no allocation_generation) read by the current one.
    ChecksumMetadataPayload old;
    old.client_id = UUID{11, 12};
    old.size = 4096;
    old.group_id = "tenant-group";
    old.session_id = "session-x";
    old.object_checksum = 0xABCD;
    old.residency_affinity_id = "opaque-affinity";
    ChecksumReplicaDescriptor old_replica;
    old_replica.id = 3;
    old_replica.status = ReplicaStatus::COMPLETE;
    old_replica.descriptor_variant = ChecksumDfsDescriptor{
        "/dfs/bucket_1.data", 4096, 4096, 4096, 1, {}};
    old.replicas.push_back(old_replica);

    auto current = struct_pack::deserialize<MetadataPayload>(
        struct_pack::serialize(old));
    ASSERT_TRUE(current.has_value());
    EXPECT_EQ(current->object_checksum.value_or(0), 0xABCDu);
    EXPECT_EQ(current->residency_affinity_id.value_or(""), "opaque-affinity");
    EXPECT_EQ(current->session_id.value_or(""), "session-x");
    ASSERT_EQ(current->replicas.size(), 1u);
    ASSERT_TRUE(current->replicas[0].is_dfs_replica());
    EXPECT_EQ(current->replicas[0].get_dfs_descriptor().file_path,
              "/dfs/bucket_1.data");
    // The old allocation never had an identity; it must read back as absent,
    // not as some unrelated field's value.
    EXPECT_FALSE(current->replicas[0].get_dfs_descriptor()
                     .allocation_generation.has_value());

    // Current layout, now with an allocation, read by the old one.
    current->replicas[0].get_dfs_descriptor().allocation_generation = 77;
    current->object_checksum = 0xBEEF;
    current->residency_affinity_id = "affinity-2";
    auto restored = struct_pack::deserialize<ChecksumMetadataPayload>(
        struct_pack::serialize(*current));
    ASSERT_TRUE(restored.has_value());
    EXPECT_EQ(restored->object_checksum.value_or(0), 0xBEEFu);
    EXPECT_EQ(restored->residency_affinity_id.value_or(""), "affinity-2");
    EXPECT_EQ(restored->session_id.value_or(""), "session-x");
    ASSERT_EQ(restored->replicas.size(), 1u);
    ASSERT_EQ(restored->replicas[0].descriptor_variant.index(), 4u);
    const auto& dfs = std::get<ChecksumDfsDescriptor>(
        restored->replicas[0].descriptor_variant);
    EXPECT_EQ(dfs.offset, 4096u);
    EXPECT_EQ(dfs.file_path, "/dfs/bucket_1.data");

    // And the current layout must round-trip the new field on its own.
    auto roundtrip = struct_pack::deserialize<MetadataPayload>(
        struct_pack::serialize(*current));
    ASSERT_TRUE(roundtrip.has_value());
    ASSERT_EQ(roundtrip->replicas.size(), 1u);
    EXPECT_EQ(roundtrip->replicas[0].get_dfs_descriptor().file_path,
              "/dfs/bucket_1.data");
    EXPECT_EQ(roundtrip->replicas[0].get_dfs_descriptor()
                  .allocation_generation.value_or(0),
              77u);
    EXPECT_EQ(roundtrip->object_checksum.value_or(0), 0xBEEFu);
}

TEST(DfsEpochSerializationTest, OldAndNewOplogPayloadsRemainReadable) {
    for (const bool dfs : {false, true}) {
        SCOPED_TRACE(dfs);
        LegacyMetadataPayload old;
        old.client_id = UUID{7, 8};
        old.size = 4096;
        old.group_id = "tenant-group";
        LegacyReplicaDescriptor replica;
        replica.id = 1;
        replica.status = ReplicaStatus::COMPLETE;
        if (dfs) {
            replica.descriptor_variant =
                LegacyDfsDescriptor{"/dfs/bucket_0.data", 8192, 4096, 4096, 0};
        } else {
            replica.descriptor_variant = MemoryDescriptor{};
        }
        old.replicas.push_back(replica);
        const auto old_bytes = struct_pack::serialize(old);
        auto current = struct_pack::deserialize<MetadataPayload>(old_bytes);
        ASSERT_TRUE(current.has_value());
        ASSERT_EQ(current->replicas.size(), 1u);
        EXPECT_EQ(current->client_id, old.client_id);
        EXPECT_EQ(current->group_id.value_or(""), "tenant-group");
        if (dfs) {
            auto& descriptor = current->replicas[0].get_dfs_descriptor();
            EXPECT_EQ(descriptor.file_path, "/dfs/bucket_0.data");
            EXPECT_EQ(descriptor.MasterEpoch(), UUID{});
            descriptor.master_epoch = UUID{9, 10};
        }
        const auto new_bytes = struct_pack::serialize(*current);
        auto restored =
            struct_pack::deserialize<LegacyMetadataPayload>(new_bytes);
        ASSERT_TRUE(restored.has_value());
        ASSERT_EQ(restored->replicas.size(), 1u);
        EXPECT_EQ(restored->replicas[0].descriptor_variant.index(),
                  dfs ? 4u : 0u);
        EXPECT_EQ(restored->size, old.size);
        if (dfs) {
            const auto& restored_dfs = std::get<LegacyDfsDescriptor>(
                restored->replicas[0].descriptor_variant);
            EXPECT_EQ(restored_dfs.file_path, "/dfs/bucket_0.data");
            EXPECT_EQ(restored_dfs.offset, 8192u);
        }
    }
}

void WriteTestDfsRootIdentity(const std::filesystem::path& root,
                              const std::string& identity =
                                  kTestDfsRootIdentity) {
    std::ofstream marker(root / kDfsRootIdentityFileName,
                         std::ios::binary | std::ios::trunc);
    marker.write(identity.data(), static_cast<std::streamsize>(identity.size()));
}

class BucketTempDir {
   public:
    explicit BucketTempDir(const std::string& prefix) {
        static std::atomic<int64_t> counter{0};
        path_ = std::filesystem::temp_directory_path() /
                (prefix + "_" + std::to_string(::getpid()) + "_" +
                 std::to_string(++counter));
        path_str_ = path_.string();
        std::filesystem::create_directories(path_);
        WriteTestDfsRootIdentity(path_);
    }

    ~BucketTempDir() {
        std::error_code ec;
        std::filesystem::remove_all(path_, ec);
    }

    BucketTempDir(const BucketTempDir&) = delete;
    BucketTempDir& operator=(const BucketTempDir&) = delete;

    const std::string& path() const { return path_str_; }
    std::string file(const std::string& name) const {
        return (path_ / name).string();
    }

   private:
    std::filesystem::path path_;
    std::string path_str_;
};

class AlignedBuffer {
   public:
    explicit AlignedBuffer(size_t size) : size_(size) {
        void* ptr = nullptr;
        if (::posix_memalign(&ptr, kAlignment, size) == 0) {
            ptr_ = static_cast<char*>(ptr);
        }
    }
    ~AlignedBuffer() { ::free(ptr_); }

    AlignedBuffer(const AlignedBuffer&) = delete;
    AlignedBuffer& operator=(const AlignedBuffer&) = delete;

    char* data() { return ptr_; }
    size_t size() const { return size_; }

   private:
    char* ptr_ = nullptr;
    size_t size_ = 0;
};

// Injects failures on the Nth WriteAt/ReadAt, and can force short results, to
// exercise the backend's partial-I/O and error paths.
class FaultyPosixFsAdapter : public PosixFsAdapter {
   public:
    void FailWriteCall(int call) { fail_write_call_.store(call); }
    void FailReadCall(int call) { fail_read_call_.store(call); }
    void FailWriteOffset(int64_t offset) { fail_write_offset_.store(offset); }
    void DisableDirectOpen() { direct_open_disabled_.store(true); }
    void RejectDirectReadBuffer() { reject_direct_buffer_.store(true); }
    // Truncates the Nth write to `bytes`, simulating a short pwritev.
    void ShortWriteCall(int call, size_t bytes) {
        short_write_call_.store(call);
        short_write_bytes_.store(bytes);
    }
    int WriteCalls() const { return write_calls_.load(); }
    int ReadCalls() const { return read_calls_.load(); }
    int DirectReadCalls() const { return direct_read_calls_.load(); }
    int AlignedDirectReads() const { return aligned_direct_reads_.load(); }
    int StagedDirectReads() const { return staged_direct_reads_.load(); }

    tl::expected<int, ErrorCode> OpenFileDirect(
        const std::string& path) override {
        if (direct_open_disabled_.load()) {
            return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
        }
        return PosixFsAdapter::OpenFileDirect(path);
    }

    tl::expected<size_t, ErrorCode> WriteAt(int fd, const iovec* iov,
                                            int iovcnt,
                                            int64_t offset) override {
        const int call = ++write_calls_;
        if (call == fail_write_call_.load() ||
            offset == fail_write_offset_.load()) {
            return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        }
        if (call == short_write_call_.load()) {
            // Write only the first `bytes` bytes of the first iov.
            const size_t limit = short_write_bytes_.load();
            std::vector<iovec> trimmed;
            size_t remaining = limit;
            for (int i = 0; i < iovcnt && remaining > 0; ++i) {
                const size_t take = std::min(iov[i].iov_len, remaining);
                trimmed.push_back({iov[i].iov_base, take});
                remaining -= take;
            }
            if (trimmed.empty()) return size_t{0};
            return PosixFsAdapter::WriteAt(
                fd, trimmed.data(), static_cast<int>(trimmed.size()), offset);
        }
        return PosixFsAdapter::WriteAt(fd, iov, iovcnt, offset);
    }

    tl::expected<size_t, ErrorCode> ReadAt(int fd, iovec* iov, int iovcnt,
                                           int64_t offset) override {
        const int call = ++read_calls_;
        if (call == fail_read_call_.load()) {
            return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
        }
        return PosixFsAdapter::ReadAt(fd, iov, iovcnt, offset);
    }

    tl::expected<size_t, ErrorCode> DirectReadAt(int fd, iovec* iov, int iovcnt,
                                                 int64_t offset) override {
        ++direct_read_calls_;
        const int call = ++read_calls_;
        if (call == fail_read_call_.load()) {
            return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
        }
        if (reject_direct_buffer_.load()) {
            return tl::make_unexpected(ErrorCode::FILE_INVALID_BUFFER);
        }
        return PosixFsAdapter::DirectReadAt(fd, iov, iovcnt, offset);
    }

   protected:
    tl::expected<size_t, ErrorCode> DirectReadAtAligned(
        int fd, iovec* iov, int iovcnt, int64_t offset) override {
        ++aligned_direct_reads_;
        return PosixFsAdapter::DirectReadAtAligned(fd, iov, iovcnt, offset);
    }

    tl::expected<size_t, ErrorCode> DirectReadAtStaged(
        int fd, iovec* iov, int iovcnt, int64_t offset) override {
        ++staged_direct_reads_;
        return PosixFsAdapter::DirectReadAtStaged(fd, iov, iovcnt, offset);
    }

   private:
    std::atomic<int> write_calls_{0};
    std::atomic<int> read_calls_{0};
    std::atomic<int> direct_read_calls_{0};
    std::atomic<int> aligned_direct_reads_{0};
    std::atomic<int> staged_direct_reads_{0};
    std::atomic<bool> direct_open_disabled_{false};
    std::atomic<bool> reject_direct_buffer_{false};
    std::atomic<int> fail_write_call_{-1};
    std::atomic<int64_t> fail_write_offset_{-1};
    std::atomic<int> fail_read_call_{-1};
    std::atomic<int> short_write_call_{-1};
    std::atomic<size_t> short_write_bytes_{0};
};

// Counts direct-write opens and writes, and can force the direct open to fail
// as an unsupported adapter would, to exercise the failure path.
//
// The "direct" handle here is a normal buffered fd on purpose: this suite only
// verifies the backend's routing and fallback logic, and real O_DIRECT is not
// available everywhere (e.g. macOS), so using it would make the assertions
// platform-dependent.
class DirectWriteTrackingAdapter : public PosixFsAdapter {
   public:
    void DisableDirectWriteOpen() { direct_write_disabled_.store(true); }
    int DirectWriteOpens() const { return direct_write_opens_.load(); }
    int DirectWriteCalls() const { return direct_write_calls_.load(); }
    int BufferedWriteCalls() const { return buffered_write_calls_.load(); }

    tl::expected<int, ErrorCode> OpenFileDirectReadWriteExisting(
        const std::string& path) override {
        ++direct_write_opens_;
        if (direct_write_disabled_.load()) {
            return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
        }
        return PosixFsAdapter::OpenFileReadWriteExisting(path);
    }

    tl::expected<size_t, ErrorCode> DirectWriteAt(int fd, const iovec* iov,
                                                  int iovcnt,
                                                  int64_t offset) override {
        ++direct_write_calls_;
        // Route through the buffered write: the fd is not really O_DIRECT, but
        // the backend still treats it as a direct target.
        return PosixFsAdapter::WriteAt(fd, iov, iovcnt, offset);
    }

    tl::expected<size_t, ErrorCode> WriteAt(int fd, const iovec* iov,
                                            int iovcnt,
                                            int64_t offset) override {
        ++buffered_write_calls_;
        return PosixFsAdapter::WriteAt(fd, iov, iovcnt, offset);
    }

   private:
    std::atomic<bool> direct_write_disabled_{false};
    std::atomic<int> direct_write_opens_{0};
    std::atomic<int> direct_write_calls_{0};
    std::atomic<int> buffered_write_calls_{0};
};

DistributedStorageConfig MakeBucketConfig(const std::string& fsdir) {
    DistributedStorageConfig config;
    config.fsdir = fsdir;
    config.fs_adapter_type = "posix";
    config.allocator_type = DfsAllocatorType::BUCKET;
    config.bucket_capacity = kBucketCapacity;
    config.max_bucket_count = 16;
    config.alignment = kAlignment;
    // Recovery must be on for the restart/recovery cases in this suite.
    config.bucket_recovery_enabled = true;
    config.single_tenant = true;
    config.eviction_enabled = false;
    config.deferred_free_duration = std::chrono::seconds(0);
    config.eviction_check_interval = std::chrono::seconds(1);
    config.shard_count = 1;
    config.shard_capacity = kBucketCapacity;
    // Fault-injection adapters override WriteAt/OpenFileReadWriteExisting; keep
    // those tests on the buffered path so injected failures stay observable.
    config.direct_write_enabled = false;
    return config;
}

std::shared_ptr<DistributedStorageBackend> MakeTestBackend(
    const FileStorageConfig& file_config,
    const DistributedStorageConfig& distributed_config,
    std::unique_ptr<FileSystemAdapter> adapter) {
    return std::make_shared<DistributedStorageBackend>(
        file_config, distributed_config, std::move(adapter),
        kTestDfsRootIdentity);
}

}  // namespace

class DfsBucketBackendTest : public ::testing::Test {
   protected:
    void SetUp() override {
        tmp_ = std::make_unique<BucketTempDir>("dfs_bucket_backend");
        config_ = MakeBucketConfig(tmp_->path());

        allocator_ = std::make_unique<ImmutableBucketAllocator>();
        ASSERT_TRUE(allocator_->Init(config_).has_value());

        FileStorageConfig file_config;
        file_config.storage_backend_type = StorageBackendType::kDistributed;
        file_config.storage_filepath = tmp_->path();

        auto adapter = std::make_unique<FaultyPosixFsAdapter>();
        adapter_ = adapter.get();
        backend_ = MakeTestBackend(file_config, config_, std::move(adapter));
        ASSERT_TRUE(backend_->Init().has_value());
    }

    void TearDown() override {
        backend_.reset();
        allocator_.reset();
        tmp_.reset();
    }

    // Writes `value` for `key` through the allocator + backend, as the client
    // would, and returns the descriptor.
    DistributedFSDescriptor WriteObject(const std::string& key,
                                        const std::string& value) {
        auto desc = allocator_->Allocate(key, value.size());
        EXPECT_TRUE(desc.has_value());
        if (!desc) return {};
        std::vector<Slice> slices{
            {const_cast<char*>(value.data()), value.size()}};
        auto results = backend_->BatchWrite({{key, *desc, slices}});
        EXPECT_EQ(results.size(), 1u);
        EXPECT_TRUE(results[0].has_value());
        EXPECT_TRUE(allocator_->MarkCommitted(key, *desc));
        return *desc;
    }

    std::string ReadObject(const std::string& key,
                           const DistributedFSDescriptor& desc) {
        std::string out(desc.object_size, '\0');
        std::vector<Slice> slices{{out.data(), out.size()}};
        auto results = backend_->BatchRead({{key, desc, slices}});
        EXPECT_EQ(results.size(), 1u);
        EXPECT_TRUE(results[0].has_value());
        return out;
    }

    std::string BucketDataFile(int64_t bucket_id) const {
        return tmp_->file(
            "bucket_" + ImmutableBucketAllocator::FormatBucketId(bucket_id) +
            ".data");
    }

    std::unique_ptr<BucketTempDir> tmp_;
    DistributedStorageConfig config_;
    std::unique_ptr<ImmutableBucketAllocator> allocator_;
    std::shared_ptr<DistributedStorageBackend> backend_;
    FaultyPosixFsAdapter* adapter_ = nullptr;
};

// A cold-open confirmation failure must remain visible as preparation time,
// without being mistaken for physical storage I/O.
TEST_F(DfsBucketBackendTest, ColdOpenConfirmationFailureReportsPrepareTiming) {
    const std::string key = "cold_open_timing";
    std::string value(4096, 'T');
    auto desc = allocator_->Allocate(key, value.size());
    ASSERT_TRUE(desc);
    const UUID epoch{9, 1};
    backend_->SetMasterEpochProvider(
        [&]() -> tl::expected<UUID, ErrorCode> { return epoch; });
    ASSERT_TRUE(backend_->UpdateDfsRootBinding({kTestDfsRootIdentity, epoch}));
    {
        auto guard = backend_->AcquireBucketEpoch(epoch);
        ASSERT_TRUE(guard);
    }
    desc->master_epoch = epoch;
    backend_->SetMasterEpochProvider([]() -> tl::expected<UUID, ErrorCode> {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        return tl::make_unexpected(ErrorCode::RPC_TIMEOUT);
    });
    const auto writes_before = adapter_->WriteCalls();
    DfsWriteStageTimings timings;
    const auto results = backend_->BatchWrite(
        {{key, *desc, {{value.data(), value.size()}}}}, &timings);
    ASSERT_EQ(results.size(), 1u);
    ASSERT_FALSE(results[0]);
    EXPECT_EQ(results[0].error(), ErrorCode::RPC_TIMEOUT);
    EXPECT_GE(timings.prepare_us, 10000u);
    EXPECT_EQ(timings.io_request_count, 0u);
    EXPECT_TRUE(timings.aborted_before_io);
    EXPECT_EQ(adapter_->WriteCalls(), writes_before);
}

TEST_F(DfsBucketBackendTest, WriteTimingCountsPreparedObjects) {
    const std::string key = "write_timing";
    std::string value(4096, 'T');
    auto desc = allocator_->Allocate(key, value.size());
    ASSERT_TRUE(desc);
    DfsWriteStageTimings timings;
    const auto results = backend_->BatchWrite(
        {{key, *desc, {{value.data(), value.size()}}}}, &timings);
    ASSERT_EQ(results.size(), 1u);
    ASSERT_TRUE(results[0]);
    EXPECT_EQ(timings.io_request_count, 1u);
    EXPECT_FALSE(timings.aborted_before_io);
}

TEST_F(DfsBucketBackendTest, HeartbeatBindingKeepsMountAndCachedEpochChecks) {
    const std::string key = "identity_binding";
    const std::string value(4096, 'A');
    auto desc = WriteObject(key, value);
    UUID epoch{9, 1};
    backend_->SetMasterEpochProvider(
        [&]() -> tl::expected<UUID, ErrorCode> { return epoch; });
    ASSERT_TRUE(backend_->UpdateDfsRootBinding({kTestDfsRootIdentity, epoch}));
    desc.master_epoch = epoch;
    EXPECT_EQ(ReadObject(key, desc), value);

    const DfsRootBinding next{
        SerializeDfsRootIdentity("dfs_backend_test", UUID{5, 6}), {9, 2}};
    // A stalled bucket operation must not stall the liveness/Ping publisher.
    auto held = backend_->AcquireBucketEpoch(epoch);
    ASSERT_TRUE(held);
    auto publish = std::async(std::launch::async, [&] {
        return backend_->UpdateDfsRootBinding(next);
    });
    const auto status = publish.wait_for(std::chrono::seconds(1));
    held->unlock();
    ASSERT_EQ(status, std::future_status::ready);
    ASSERT_TRUE(publish.get());
    epoch = next.epoch;
    EXPECT_FALSE(backend_->ProbeRead());  // Local mount still contains A.
    EXPECT_FALSE(backend_->ProbeWrite());
    const int writes = adapter_->WriteCalls();
    auto stale = backend_->BatchWrite(
        {{key, desc, {{const_cast<char*>(value.data()), value.size()}}}});
    ASSERT_FALSE(stale[0]);
    EXPECT_EQ(stale[0].error(), ErrorCode::DFS_STALE_HANDLE);
    EXPECT_EQ(adapter_->WriteCalls(), writes);

    const auto wrong_mount =
        SerializeDfsRootIdentity("dfs_backend_test", UUID{7, 8});
    WriteTestDfsRootIdentity(tmp_->path(), wrong_mount);
    WriteTestDfsReadProbe(tmp_->path(), wrong_mount);
    EXPECT_FALSE(backend_->ProbeRead());
    EXPECT_FALSE(backend_->ProbeWrite());
    std::ifstream marker(tmp_->file(kDfsRootIdentityFileName));
    EXPECT_EQ(std::string(std::istreambuf_iterator<char>(marker), {}),
              wrong_mount);  // The client must not rewrite an unexpected root.

    WriteTestDfsRootIdentity(tmp_->path(), next.identity);
    WriteTestDfsReadProbe(tmp_->path(), next.identity);
    EXPECT_TRUE(backend_->ProbeRead());
    EXPECT_TRUE(backend_->ProbeWrite());
    desc.master_epoch = epoch;
    auto write = backend_->BatchWrite(
        {{key, desc, {{const_cast<char*>(value.data()), value.size()}}}});
    ASSERT_TRUE(write[0]);
    EXPECT_EQ(ReadObject(key, desc), value);
}

TEST_F(DfsBucketBackendTest, InvalidHeartbeatBindingDoesNotReplaceIdentity) {
    const UUID epoch{8, 1};
    ASSERT_TRUE(backend_->UpdateDfsRootBinding({kTestDfsRootIdentity, epoch}));
    EXPECT_TRUE(backend_->UpdateDfsRootBinding({kTestDfsRootIdentity, epoch}));
    EXPECT_FALSE(backend_->UpdateDfsRootBinding({"malformed", {8, 2}}));
    EXPECT_FALSE(backend_->UpdateDfsRootBinding({kTestDfsRootIdentity, {}}));
    EXPECT_FALSE(backend_->UpdateDfsRootBinding(
        {SerializeDfsRootIdentity("different_cluster", {3, 4}), {8, 2}}));
    EXPECT_FALSE(backend_->UpdateDfsRootBinding(
        {SerializeDfsRootIdentity("dfs_backend_test", {3, 4}), epoch}));
    EXPECT_TRUE(backend_->ProbeWrite());
}

TEST_F(DfsBucketBackendTest, WriteThenReadRoundTrip) {
    const std::string key = "roundtrip_key";
    const std::string value(1000, 'A');
    auto desc = WriteObject(key, value);
    ASSERT_EQ(desc.object_size, value.size());
    EXPECT_EQ(ReadObject(key, desc), value);
}

TEST_F(DfsBucketBackendTest, RangeReadPreservesSliceBoundariesWithMergeEnabled) {
    const std::string key = "range_window";
    const std::string value = "0123456789abcdef";
    const auto desc = WriteObject(key, value);
    FileStorageConfig file_config;
    auto backend = MakeTestBackend(file_config, config_,
                                   std::make_unique<PosixFsAdapter>());
    ASSERT_TRUE(backend->Init());
    std::string first(5, '?'), second(6, '?');
    auto results = backend->BatchRead(
        {{key, desc, {{first.data() + 1, 3}, {second.data() + 1, 4}},
          nullptr, 3, true}});
    ASSERT_EQ(results.size(), 1u);
    ASSERT_TRUE(results[0]);
    EXPECT_EQ(first, "?345?");
    EXPECT_EQ(second, "?6789?");
}

TEST_F(DfsBucketBackendTest, RangeReadRejectsOverflowAndTruncatedWholeObject) {
    const std::string key = "range_invalid";
    const auto desc = WriteObject(key, "0123456789abcdef");
    std::string out(4, '?');
    auto results = backend_->BatchRead(
        {{key, desc, {{out.data(), out.size()}}, nullptr, 14, true}});
    ASSERT_EQ(results.size(), 1u);
    ASSERT_FALSE(results[0]);
    EXPECT_EQ(results[0].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(out, "????");

    // The requested prefix still exists; the missing tail must invalidate it.
    std::filesystem::resize_file(BucketDataFile(desc.shard_idx),
                                 desc.offset + 8);
    results = backend_->BatchRead(
        {{key, desc, {{out.data(), out.size()}}, nullptr, 0, true}});
    ASSERT_EQ(results.size(), 1u);
    ASSERT_FALSE(results[0]);
    EXPECT_EQ(results[0].error(), ErrorCode::FILE_READ_FAIL);
    EXPECT_EQ(out, "????");
}

TEST_F(DfsBucketBackendTest, CleanupDropsMissingInactiveBucketWithoutRecreatingIt) {
    const std::string value(4096, 'C');
    auto desc = WriteObject("cleanup_missing", value);
    const std::string data_path = BucketDataFile(desc.shard_idx);
    auto cleanup = backend_->CleanupStaleBucketFds({});
    ASSERT_TRUE(cleanup.has_value());
    EXPECT_EQ(*cleanup, 0u);  // A path that still exists keeps its handle.

    ASSERT_TRUE(std::filesystem::remove(data_path));
    cleanup = backend_->CleanupStaleBucketFds({desc.shard_idx});
    ASSERT_TRUE(cleanup.has_value());
    EXPECT_EQ(*cleanup, 0u);  // An active snapshot entry is not a candidate.
    cleanup = backend_->CleanupStaleBucketFds({});
    ASSERT_TRUE(cleanup.has_value());
    EXPECT_EQ(*cleanup, 1u);

    auto writes = backend_->BatchWrite(
        {{"cleanup_missing", desc,
          {{const_cast<char*>(value.data()), value.size()}}}});
    ASSERT_EQ(writes.size(), 1u);
    EXPECT_FALSE(writes[0].has_value());
    EXPECT_FALSE(std::filesystem::exists(data_path));
}

TEST_F(DfsBucketBackendTest, EpochInvalidationReopensReusedBucketPath) {
    const std::string old_value(4096, 'O');
    const std::string new_value(4096, 'N');
    auto desc = WriteObject("epoch_reuse", old_value);
    const std::string data_path = BucketDataFile(desc.shard_idx);
    EXPECT_EQ(ReadObject("epoch_reuse", desc), old_value);
    std::filesystem::rename(data_path, data_path + ".old");
    {
        std::ofstream replacement(data_path, std::ios::binary);
        replacement.seekp(static_cast<std::streamoff>(desc.offset));
        replacement.write(new_value.data(), new_value.size());
        ASSERT_TRUE(replacement.good());
    }
    // The cached handles still refer to the previous inode at the same path.
    EXPECT_EQ(ReadObject("epoch_reuse", desc), old_value);
    auto invalidated = backend_->InvalidateAllBucketFds();
    ASSERT_TRUE(invalidated.has_value());
    EXPECT_GE(*invalidated, 1u);
    EXPECT_EQ(ReadObject("epoch_reuse", desc), new_value);
}

TEST_F(DfsBucketBackendTest,
       EpochChangeRefreshesSymlinkRootBeforeReadAndWrite) {
    const std::string key = "symlink_epoch";
    const std::string old_value(4096, 'O');
    const std::string new_value(4096, 'N');
    auto desc = WriteObject(key, old_value);
    const std::filesystem::path bucket_path = BucketDataFile(desc.shard_idx);
    const auto bucket_name = bucket_path.filename();
    BucketTempDir replacement("dfs_bucket_symlink_replacement");
    BucketTempDir links("dfs_bucket_symlink_links");
    const auto alias = links.file("current");
    std::filesystem::create_directory_symlink(tmp_->path(), alias);
    std::filesystem::copy_file(
        bucket_path, std::filesystem::path(replacement.path()) / bucket_name);
    const auto new_identity =
        SerializeDfsRootIdentity("dfs_backend_test", UUID{7, 8});
    WriteTestDfsRootIdentity(replacement.path(), new_identity);
    WriteTestDfsReadProbe(replacement.path(), new_identity);

    auto config = config_;
    config.fsdir = alias;
    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = alias;
    auto adapter = std::make_unique<FaultyPosixFsAdapter>();
    adapter_ = adapter.get();
    backend_ = MakeTestBackend(file_config, config, std::move(adapter));
    ASSERT_TRUE(backend_->Init());
    UUID epoch{4, 1};
    backend_->SetMasterEpochProvider(
        [&]() -> tl::expected<UUID, ErrorCode> { return epoch; });
    ASSERT_TRUE(backend_->UpdateDfsRootBinding({kTestDfsRootIdentity, epoch}));
    desc.master_epoch = epoch;
    auto write = [&](const DistributedFSDescriptor& target,
                     const std::string& value) {
        return backend_->BatchWrite(
            {{key, target, {{const_cast<char*>(value.data()), value.size()}}}});
    };
    auto old_write = write(desc, old_value);
    ASSERT_EQ(old_write.size(), 1u);
    ASSERT_TRUE(old_write[0]);
    EXPECT_EQ(ReadObject(key, desc), old_value);

    ASSERT_TRUE(std::filesystem::remove(alias));
    std::filesystem::create_directory_symlink(replacement.path(), alias);
    epoch = UUID{4, 2};
    ASSERT_TRUE(backend_->UpdateDfsRootBinding({new_identity, epoch}));
    ASSERT_TRUE(backend_->ProbeRead());
    auto next = desc;
    next.master_epoch = epoch;
    auto new_write = write(next, new_value);
    ASSERT_EQ(new_write.size(), 1u);
    ASSERT_TRUE(new_write[0]);
    EXPECT_EQ(ReadObject(key, next), new_value);

    // Read each physical directory directly: a backend round trip alone could
    // succeed even if both operations incorrectly used the old directory.
    for (const auto& [root, expected] :
         std::vector<std::pair<std::string, std::string>>{
             {tmp_->path(), old_value}, {replacement.path(), new_value}}) {
        std::ifstream disk(std::filesystem::path(root) / bucket_name,
                           std::ios::binary);
        disk.seekg(static_cast<std::streamoff>(desc.offset));
        std::string bytes(expected.size(), '\0');
        disk.read(bytes.data(), bytes.size());
        ASSERT_TRUE(disk.good()) << root;
        EXPECT_EQ(bytes, expected) << root;
    }
    auto stale = write(desc, old_value);
    ASSERT_EQ(stale.size(), 1u);
    ASSERT_FALSE(stale[0]);
    EXPECT_EQ(stale[0].error(), ErrorCode::DFS_STALE_HANDLE);
}

TEST_F(DfsBucketBackendTest, MasterEpochReopensReusedBucketBeforeReadAndWrite) {
    const std::string key = "epoch_trigger";
    const std::string old_value(4096, 'O');
    const std::string new_value(4096, 'N');
    auto old_desc = WriteObject(key, old_value);
    const std::string data_path = BucketDataFile(old_desc.shard_idx);
    UUID current_epoch{1, 1};
    size_t confirmations = 0;
    backend_->SetMasterEpochProvider([&]() -> tl::expected<UUID, ErrorCode> {
        ++confirmations;
        return current_epoch;
    });
    old_desc.master_epoch = current_epoch;
    auto write = [&](const DistributedFSDescriptor& desc,
                     const std::string& value) {
        return backend_->BatchWrite(
            {{key, desc, {{const_cast<char*>(value.data()), value.size()}}}});
    };
    ASSERT_TRUE(write(old_desc, old_value)[0]);
    EXPECT_EQ(ReadObject(key, old_desc), old_value);
    const size_t cached_confirmations = confirmations;
    ASSERT_TRUE(write(old_desc, old_value)[0]);
    EXPECT_EQ(ReadObject(key, old_desc), old_value);
    EXPECT_EQ(confirmations, cached_confirmations);

    // Both cached handle types still refer to the unlinked old inode.
    ASSERT_TRUE(std::filesystem::remove(data_path));
    {
        std::ofstream replacement(data_path, std::ios::binary);
        replacement.seekp(static_cast<std::streamoff>(kBucketCapacity - 1));
        replacement.put('\0');
        ASSERT_TRUE(replacement.good());
    }
    current_epoch = UUID{1, 2};
    auto new_desc = old_desc;
    new_desc.master_epoch = current_epoch;
    ASSERT_TRUE(write(new_desc, new_value)[0]);
    EXPECT_EQ(ReadObject(key, new_desc), new_value);

    std::ifstream disk(data_path, std::ios::binary);
    disk.seekg(static_cast<std::streamoff>(new_desc.offset));
    std::string on_disk(new_value.size(), '\0');
    disk.read(on_disk.data(), on_disk.size());
    ASSERT_TRUE(disk.good());
    EXPECT_EQ(on_disk, new_value);

    const int writes_before_stale = adapter_->WriteCalls();
    const size_t confirmations_before_stale = confirmations;
    auto stale_write = write(old_desc, old_value);
    ASSERT_FALSE(stale_write[0]);
    EXPECT_EQ(stale_write[0].error(), ErrorCode::DFS_STALE_HANDLE);
    EXPECT_EQ(adapter_->WriteCalls(), writes_before_stale);
    EXPECT_EQ(confirmations, confirmations_before_stale);
    // A late old response must not discard the new epoch's cached handles.
    const size_t confirmations_after_stale = confirmations;
    EXPECT_EQ(ReadObject(key, new_desc), new_value);
    EXPECT_EQ(confirmations, confirmations_after_stale);
}

TEST_F(DfsBucketBackendTest, OldEpochCannotFirstOpenRecreatedBucket) {
    const std::string key = "queued_old_epoch";
    const std::string old_value(4096, 'O');
    const std::string new_value(4096, 'N');
    auto old_desc = WriteObject(key, old_value);
    const std::string data_path = BucketDataFile(old_desc.shard_idx);
    UUID current_epoch{2, 1};
    backend_->SetMasterEpochProvider(
        [&]() -> tl::expected<UUID, ErrorCode> { return current_epoch; });
    old_desc.master_epoch = current_epoch;
    EXPECT_EQ(ReadObject(key, old_desc), old_value);
    ASSERT_TRUE(backend_->InvalidateAllBucketFds());
    ASSERT_TRUE(std::filesystem::remove(data_path));
    {
        std::ofstream replacement(data_path, std::ios::binary);
        replacement.seekp(static_cast<std::streamoff>(old_desc.offset));
        replacement.write(new_value.data(), new_value.size());
        ASSERT_TRUE(replacement.good());
    }
    // No new-epoch descriptor has reached this backend yet.
    current_epoch = UUID{2, 2};
    const int writes_before = adapter_->WriteCalls();
    auto stale_write = backend_->BatchWrite(
        {{key,
          old_desc,
          {{const_cast<char*>(old_value.data()), old_value.size()}}}});
    ASSERT_FALSE(stale_write[0]);
    EXPECT_EQ(stale_write[0].error(), ErrorCode::DFS_STALE_HANDLE);
    EXPECT_EQ(adapter_->WriteCalls(), writes_before);
    std::string output(new_value.size(), '\0');
    auto stale_read = backend_->BatchRead(
        {{key, old_desc, {{output.data(), output.size()}}}});
    ASSERT_FALSE(stale_read[0]);
    EXPECT_EQ(stale_read[0].error(), ErrorCode::DFS_STALE_HANDLE);
    auto new_desc = old_desc;
    new_desc.master_epoch = current_epoch;
    EXPECT_EQ(ReadObject(key, new_desc), new_value);
}

TEST_F(DfsBucketBackendTest, ColdOpenRpcErrorsAreLocalToEachBatch) {
    std::string full(kBucketCapacity, 'W');
    std::string value(4096, 'C');
    auto warm = WriteObject("warm", full);
    auto cold = WriteObject("cold", value);
    auto next = WriteObject("next", value);
    ASSERT_NE(warm.shard_idx, cold.shard_idx);
    ASSERT_EQ(cold.shard_idx, next.shard_idx);
    const UUID epoch{6, 1};
    warm.master_epoch = cold.master_epoch = next.master_epoch = epoch;
    size_t calls = 0;
    ErrorCode failure = ErrorCode::OK;
    backend_->SetMasterEpochProvider([&]() -> tl::expected<UUID, ErrorCode> {
        ++calls;
        if (failure != ErrorCode::OK) return tl::make_unexpected(failure);
        return epoch;
    });

    // Warm both handle types after the epoch change invalidates old fds.
    const std::vector<Slice> large{{full.data(), full.size()}};
    const std::vector<Slice> small{{value.data(), value.size()}};
    ASSERT_TRUE(backend_->BatchWrite({{"warm", warm, large}})[0]);
    ASSERT_EQ(ReadObject("warm", warm), full);

    calls = 0;
    failure = ErrorCode::RPC_FAIL;
    auto writes = backend_->BatchWrite(
        {{"cold", cold, small}, {"warm", warm, large}, {"next", next, small}});
    ASSERT_EQ(writes.size(), 3u);
    ASSERT_FALSE(writes[0]);
    EXPECT_EQ(writes[0].error(), failure);
    EXPECT_TRUE(writes[1]);
    ASSERT_FALSE(writes[2]);
    EXPECT_EQ(writes[2].error(), failure);
    EXPECT_EQ(calls, 1u);

    calls = 0;
    failure = ErrorCode::RPC_TIMEOUT;
    std::string out(full.size(), '?');
    std::string other(value.size(), '?');
    auto reads =
        backend_->BatchRead({{"cold", cold, small},
                             {"warm", warm, {{out.data(), out.size()}}},
                             {"next", next, {{other.data(), other.size()}}}});
    ASSERT_EQ(reads.size(), 3u);
    ASSERT_FALSE(reads[0]);
    EXPECT_EQ(reads[0].error(), failure);
    ASSERT_TRUE(reads[1]);
    EXPECT_EQ(out, full);
    ASSERT_FALSE(reads[2]);
    EXPECT_EQ(reads[2].error(), failure);
    EXPECT_EQ(calls, 1u);

    failure = ErrorCode::OK;
    EXPECT_EQ(ReadObject("cold", cold), value);
    EXPECT_EQ(calls, 2u);
}

TEST_F(DfsBucketBackendTest, ColdOpenDoesNotShareEpochMismatch) {
    std::string value(4096, 'X');
    auto first = WriteObject("first", value);
    auto second = WriteObject("second", value);
    const UUID epoch{7, 1};
    first.master_epoch = second.master_epoch = epoch;
    size_t calls = 0;
    backend_->SetMasterEpochProvider([&]() -> tl::expected<UUID, ErrorCode> {
        // Confirm the batch, reject the first open, then accept the second.
        return ++calls == 2 ? UUID{7, 2} : epoch;
    });
    const std::vector<Slice> slices{{value.data(), value.size()}};
    auto writes = backend_->BatchWrite(
        {{"first", first, slices}, {"second", second, slices}});
    ASSERT_EQ(writes.size(), 2u);
    ASSERT_FALSE(writes[0]);
    EXPECT_EQ(writes[0].error(), ErrorCode::DFS_STALE_HANDLE);
    EXPECT_TRUE(writes[1]);
    EXPECT_EQ(calls, 3u);
}

TEST_F(DfsBucketBackendTest, FailedEpochConfirmationPreservesCachedHandles) {
    const std::string key = "epoch_confirmation_failure";
    const std::string value(4096, 'V');
    auto desc = WriteObject(key, value);
    UUID current_epoch{3, 1};
    bool unavailable = false;
    size_t confirmations = 0;
    backend_->SetMasterEpochProvider([&]() -> tl::expected<UUID, ErrorCode> {
        ++confirmations;
        if (unavailable) return tl::make_unexpected(ErrorCode::RPC_FAIL);
        return current_epoch;
    });
    desc.master_epoch = current_epoch;
    EXPECT_EQ(ReadObject(key, desc), value);
    auto unconfirmed = desc;
    unconfirmed.master_epoch = UUID{3, 2};
    unavailable = true;
    std::string output(value.size(), '\0');
    auto read = backend_->BatchRead(
        {{key, unconfirmed, {{output.data(), output.size()}}}});
    ASSERT_FALSE(read[0]);
    EXPECT_EQ(read[0].error(), ErrorCode::RPC_FAIL);
    const size_t confirmations_after_failure = confirmations;
    EXPECT_EQ(ReadObject(key, desc), value);
    EXPECT_EQ(confirmations, confirmations_after_failure);
}

TEST_F(DfsBucketBackendTest, FailedEpochConfirmationsShareFailureAndRecover) {
    std::atomic<size_t> confirmations{0};
    std::atomic<bool> unavailable{true};
    std::promise<void> entered;
    std::promise<void> release;
    auto released = release.get_future().share();
    const UUID epoch{3, 2};
    backend_->SetMasterEpochProvider([&]() -> tl::expected<UUID, ErrorCode> {
        if (++confirmations == 1) {
            entered.set_value();
            released.wait();
        }
        if (unavailable) return tl::unexpected(ErrorCode::RPC_TIMEOUT);
        return epoch;
    });
    const auto confirm = [&]() {
        auto guard = backend_->AcquireBucketEpoch(epoch);
        return guard ? ErrorCode::OK : guard.error();
    };
    auto first = std::async(std::launch::async, confirm);
    const auto entered_status =
        entered.get_future().wait_for(std::chrono::seconds(2));
    std::vector<std::future<ErrorCode>> waiting;
    for (size_t i = 0; i < 4; ++i) {
        waiting.push_back(std::async(std::launch::async, confirm));
    }
    release.set_value();
    EXPECT_EQ(entered_status, std::future_status::ready);
    EXPECT_EQ(first.get(), ErrorCode::RPC_TIMEOUT);
    for (auto& result : waiting)
        EXPECT_EQ(result.get(), ErrorCode::RPC_TIMEOUT);
    EXPECT_EQ(confirmations.load(), 1u);

    // Recovery is retried after the bounded failure cache expires.
    unavailable = false;
    EXPECT_EQ(confirm(), ErrorCode::RPC_TIMEOUT);
    EXPECT_EQ(confirmations.load(), 1u);
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    EXPECT_EQ(confirm(), ErrorCode::OK);
    EXPECT_EQ(confirmations.load(), 2u);
    EXPECT_EQ(confirm(), ErrorCode::OK);
    EXPECT_EQ(confirmations.load(), 2u);
}

TEST_F(DfsBucketBackendTest, EpochConfirmationDoesNotBlockCurrentCachedReads) {
    const std::string key = "epoch_confirm_concurrency";
    const std::string value(4096, 'C');
    auto desc = WriteObject(key, value);
    desc.master_epoch = UUID{4, 1};
    std::promise<void> entered;
    std::promise<void> release;
    auto released = release.get_future().share();
    bool block = false;
    backend_->SetMasterEpochProvider([&]() -> tl::expected<UUID, ErrorCode> {
        if (block) {
            entered.set_value();
            released.wait();
            return tl::make_unexpected(ErrorCode::RPC_TIMEOUT);
        }
        return UUID{4, 1};
    });
    EXPECT_EQ(ReadObject(key, desc), value);
    block = true;
    auto next = desc;
    next.master_epoch = UUID{4, 2};
    std::string next_output(value.size(), '\0');
    auto confirmation = std::async(std::launch::async, [&] {
        return backend_->BatchRead(
            {{key, next, {{next_output.data(), next_output.size()}}}});
    });
    const auto entered_status =
        entered.get_future().wait_for(std::chrono::seconds(2));
    std::string output(value.size(), '\0');
    auto cached = std::async(std::launch::async, [&] {
        return backend_->BatchRead(
            {{key, desc, {{output.data(), output.size()}}}});
    });
    const auto cached_status = cached.wait_for(std::chrono::seconds(2));
    release.set_value();
    auto failed = confirmation.get();
    auto read = cached.get();
    EXPECT_EQ(entered_status, std::future_status::ready);
    EXPECT_EQ(cached_status, std::future_status::ready);
    ASSERT_FALSE(failed[0]);
    EXPECT_EQ(failed[0].error(), ErrorCode::RPC_TIMEOUT);
    ASSERT_TRUE(read[0]);
    EXPECT_EQ(output, value);
}

TEST_F(DfsBucketBackendTest, ZeroAndMixedEpochsDoNotChangeCachedGeneration) {
    const std::string key = "invalid_epoch_batch";
    std::string value(4096, 'E');
    auto desc = WriteObject(key, value);
    desc.master_epoch = UUID{5, 1};
    size_t confirmations = 0;
    backend_->SetMasterEpochProvider([&]() -> tl::expected<UUID, ErrorCode> {
        ++confirmations;
        return UUID{5, 1};
    });
    EXPECT_EQ(ReadObject(key, desc), value);
    const auto before = confirmations;
    auto zero = desc;
    zero.master_epoch = UUID{};
    std::string output(value.size(), '\0');
    const std::vector<Slice> slices{{output.data(), output.size()}};
    auto missing = backend_->BatchRead({{key, zero, slices}});
    ASSERT_FALSE(missing[0]);
    EXPECT_EQ(missing[0].error(), ErrorCode::DFS_STALE_HANDLE);
    auto mixed_read =
        backend_->BatchRead({{key, zero, slices}, {key, desc, slices}});
    for (const auto& result : mixed_read) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::DFS_STALE_HANDLE);
    }
    auto mixed_write =
        backend_->BatchWrite({{key, zero, slices}, {key, desc, slices}});
    for (const auto& result : mixed_write) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }
    EXPECT_EQ(ReadObject(key, desc), value);
    EXPECT_EQ(confirmations, before);
}

TEST_F(DfsBucketBackendTest, WrittenEntryContainsOnlyObjectAndPadding) {
    const std::string key = "layout_key";
    const std::string value(64, 'Z');
    auto desc = WriteObject(key, value);

    const uint64_t entry_start = desc.offset;
    EXPECT_EQ(entry_start % kAlignment, 0u);
    const int fd = ::open(BucketDataFile(desc.shard_idx).c_str(), O_RDONLY);
    ASSERT_GE(fd, 0);
    std::vector<char> buffer(desc.aligned_size, '\0');
    ASSERT_EQ(::pread(fd, buffer.data(), buffer.size(),
                      static_cast<off_t>(entry_start)),
              static_cast<ssize_t>(buffer.size()));
    ::close(fd);

    EXPECT_EQ(std::string(buffer.data(), value.size()), value);
    EXPECT_TRUE(std::all_of(buffer.begin() + value.size(), buffer.end(),
                            [](char byte) { return byte == 0; }));
}

TEST_F(DfsBucketBackendTest, MultiSliceValueWriteAndRead) {
    const std::string key = "multi_slice";
    std::string part_a(500, 'X');
    std::string part_b(700, 'Y');
    auto desc = allocator_->Allocate(key, part_a.size() + part_b.size());
    ASSERT_TRUE(desc.has_value());

    std::vector<Slice> write_slices{{part_a.data(), part_a.size()},
                                    {part_b.data(), part_b.size()}};
    auto write_results = backend_->BatchWrite({{key, *desc, write_slices}});
    ASSERT_EQ(write_results.size(), 1u);
    ASSERT_TRUE(write_results[0].has_value());

    // Read back into differently-sized slices.
    std::vector<char> out_a(300), out_b(900);
    std::vector<Slice> read_slices{{out_a.data(), out_a.size()},
                                   {out_b.data(), out_b.size()}};
    auto read_results = backend_->BatchRead({{key, *desc, read_slices}});
    ASSERT_EQ(read_results.size(), 1u);
    ASSERT_TRUE(read_results[0].has_value());

    const std::string expected = part_a + part_b;
    std::string actual(out_a.begin(), out_a.end());
    actual.append(out_b.begin(), out_b.begin() + (expected.size() - 300));
    EXPECT_EQ(actual, expected);
}

TEST_F(DfsBucketBackendTest, DirectReadChoosesZeroCopyOrStagingByAlignment) {
    const std::string aligned_key = "direct_aligned";
    auto aligned_desc = allocator_->Allocate(aligned_key, 2 * kAlignment);
    ASSERT_TRUE(aligned_desc.has_value());
    AlignedBuffer source_a(kAlignment), source_b(kAlignment);
    AlignedBuffer output_a(kAlignment), output_b(kAlignment);
    ASSERT_NE(source_a.data(), nullptr);
    ASSERT_NE(source_b.data(), nullptr);
    ASSERT_NE(output_a.data(), nullptr);
    ASSERT_NE(output_b.data(), nullptr);
    std::memset(source_a.data(), 'A', source_a.size());
    std::memset(source_b.data(), 'B', source_b.size());
    auto write_results =
        backend_->BatchWrite({{aligned_key,
                               *aligned_desc,
                               {{source_a.data(), source_a.size()},
                                {source_b.data(), source_b.size()}}}});
    ASSERT_EQ(write_results.size(), 1u);
    ASSERT_TRUE(write_results[0].has_value());

    const int aligned_before = adapter_->AlignedDirectReads();
    const int staged_before = adapter_->StagedDirectReads();
    auto aligned_results =
        backend_->BatchRead({{aligned_key,
                              *aligned_desc,
                              {{output_a.data(), output_a.size()},
                               {output_b.data(), output_b.size()}}}});
    ASSERT_EQ(aligned_results.size(), 1u);
    ASSERT_TRUE(aligned_results[0].has_value());
    EXPECT_EQ(adapter_->AlignedDirectReads(), aligned_before + 1);
    EXPECT_EQ(adapter_->StagedDirectReads(), staged_before);
    EXPECT_EQ(std::memcmp(source_a.data(), output_a.data(), kAlignment), 0);
    EXPECT_EQ(std::memcmp(source_b.data(), output_b.data(), kAlignment), 0);

    const std::string unaligned_key = "direct_staged";
    const std::string unaligned_value(1234, 'U');
    auto unaligned_desc = WriteObject(unaligned_key, unaligned_value);
    AlignedBuffer short_output(kAlignment);
    ASSERT_NE(short_output.data(), nullptr);
    short_output.data()[unaligned_value.size()] = 'G';
    const int staged_before_unaligned = adapter_->StagedDirectReads();
    auto staged_results = backend_->BatchRead(
        {{unaligned_key,
          unaligned_desc,
          {{short_output.data(), unaligned_value.size()}}}});
    ASSERT_EQ(staged_results.size(), 1u);
    ASSERT_TRUE(staged_results[0].has_value());
    EXPECT_EQ(adapter_->StagedDirectReads(), staged_before_unaligned + 1);
    EXPECT_EQ(short_output.data()[unaligned_value.size()], 'G');
    EXPECT_EQ(std::memcmp(short_output.data(), unaligned_value.data(),
                          unaligned_value.size()),
              0);
}

TEST_F(DfsBucketBackendTest, BatchWriteAndBatchReadPreserveRequestOrder) {
    std::vector<std::string> keys{"batch_a", "batch_b", "batch_c"};
    std::vector<std::string> values{
        std::string(100, 'a'), std::string(200, 'b'), std::string(300, 'c')};

    std::vector<BatchAllocateRequest> requests;
    for (size_t i = 0; i < keys.size(); ++i) {
        requests.push_back({keys[i], values[i].size()});
    }
    auto allocations = allocator_->BatchAllocate(requests);
    ASSERT_EQ(allocations.size(), keys.size());

    std::vector<DfsWriteRequest> writes;
    std::vector<std::vector<Slice>> write_slices(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        ASSERT_TRUE(allocations[i].success);
        write_slices[i] = {{values[i].data(), values[i].size()}};
        writes.push_back({keys[i], allocations[i].descriptor, write_slices[i]});
    }
    auto write_results = backend_->BatchWrite(writes);
    ASSERT_EQ(write_results.size(), writes.size());
    for (size_t i = 0; i < write_results.size(); ++i) {
        EXPECT_TRUE(write_results[i].has_value()) << "entry " << i;
    }

    std::vector<std::string> outputs;
    std::vector<std::vector<Slice>> read_slices(keys.size());
    std::vector<DfsReadRequest> reads;
    outputs.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        outputs.emplace_back(values[i].size(), '\0');
    }
    for (size_t i = 0; i < keys.size(); ++i) {
        read_slices[i] = {{outputs[i].data(), outputs[i].size()}};
        reads.push_back({keys[i], allocations[i].descriptor, read_slices[i]});
    }
    auto read_results = backend_->BatchRead(reads);
    ASSERT_EQ(read_results.size(), reads.size());
    for (size_t i = 0; i < read_results.size(); ++i) {
        ASSERT_TRUE(read_results[i].has_value()) << "entry " << i;
        EXPECT_EQ(outputs[i], values[i]) << "entry " << i;
    }
}

TEST_F(DfsBucketBackendTest, LargeBucketIdIsAddressable) {
    // Bucket ids travel in `shard_idx`, which SHARD mode used as an index into
    // a small fixed table. Bucket mode must not inherit that limit: with a
    // one-entry bucket capacity the ids quickly exceed any shard_count.
    BucketTempDir dir("dfs_bucket_large_id");
    auto config = MakeBucketConfig(dir.path());
    config.bucket_capacity = kAlignment;
    config.max_bucket_count = 16;
    // shard_count stays 1, so a bucket id > 0 would be rejected by the old
    // shard-only validation.
    config.shard_count = 1;
    config.shard_capacity = kAlignment;

    ImmutableBucketAllocator allocator;
    ASSERT_TRUE(allocator.Init(config).has_value());

    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = dir.path();
    auto backend = MakeTestBackend(file_config, config,
                                   std::make_unique<PosixFsAdapter>());
    ASSERT_TRUE(backend->Init().has_value());

    // Push the id well past shard_count.
    DistributedFSDescriptor desc;
    std::string key;
    const std::string value(64, 'L');
    for (int i = 0; i < 6; ++i) {
        key = "large_id_" + std::to_string(i);
        auto allocated = allocator.Allocate(key, value.size());
        ASSERT_TRUE(allocated.has_value()) << "allocation " << i;
        desc = *allocated;
    }
    ASSERT_GT(desc.shard_idx, config.shard_count);

    std::vector<Slice> write_slices{
        {const_cast<char*>(value.data()), value.size()}};
    auto write_results = backend->BatchWrite({{key, desc, write_slices}});
    ASSERT_EQ(write_results.size(), 1u);
    ASSERT_TRUE(write_results[0].has_value())
        << "bucket id " << desc.shard_idx << " must be writable";

    std::string out(value.size(), '\0');
    std::vector<Slice> read_slices{{out.data(), out.size()}};
    auto read_results = backend->BatchRead({{key, desc, read_slices}});
    ASSERT_EQ(read_results.size(), 1u);
    ASSERT_TRUE(read_results[0].has_value());
    EXPECT_EQ(out, value);
}

TEST_F(DfsBucketBackendTest, RejectsInvalidAndMissingBucketId) {
    const std::string key = "bad_bucket_id";
    const std::string value(100, 'E');
    auto desc = WriteObject(key, value);

    auto negative_id = desc;
    negative_id.shard_idx = -1;
    std::string out(value.size(), '\0');
    std::vector<Slice> slices{{out.data(), out.size()}};
    auto negative_results = backend_->BatchRead({{key, negative_id, slices}});
    ASSERT_EQ(negative_results.size(), 1u);
    ASSERT_FALSE(negative_results[0].has_value());
    EXPECT_EQ(negative_results[0].error(), ErrorCode::INVALID_PARAMS);

    // A bucket id whose data file does not exist must fail without creating it.
    auto missing_id = desc;
    missing_id.shard_idx = 99;
    const std::string missing_path = BucketDataFile(missing_id.shard_idx);
    ASSERT_FALSE(std::filesystem::exists(missing_path));
    auto missing_results = backend_->BatchRead({{key, missing_id, slices}});
    ASSERT_EQ(missing_results.size(), 1u);
    ASSERT_FALSE(missing_results[0].has_value());
    EXPECT_EQ(missing_results[0].error(), ErrorCode::FILE_NOT_FOUND);
    EXPECT_FALSE(std::filesystem::exists(missing_path));
}

TEST_F(DfsBucketBackendTest, RejectsInconsistentDescriptors) {
    const std::string key = "bad_desc";
    const std::string value(100, 'B');
    auto desc = WriteObject(key, value);

    struct Case {
        const char* name;
        DistributedFSDescriptor descriptor;
    };
    std::vector<Case> cases;
    {
        auto bad = desc;
        bad.object_size = 0;
        cases.push_back({"zero object_size", bad});
    }
    {
        auto bad = desc;
        // aligned_size no longer matches the reserved size for this entry.
        bad.aligned_size = kAlignment * 2;
        cases.push_back({"wrong aligned_size", bad});
    }
    {
        auto bad = desc;
        // Bucket object offsets must stay alignment-aligned.
        bad.offset = 1;
        cases.push_back({"unaligned offset", bad});
    }
    {
        auto bad = desc;
        bad.shard_idx = -1;
        cases.push_back({"negative bucket id", bad});
    }
    {
        auto bad = desc;
        bad.object_size = kBucketCapacity;
        cases.push_back({"entry past bucket capacity", bad});
    }

    for (const auto& test_case : cases) {
        std::string out(std::max<uint64_t>(1, test_case.descriptor.object_size),
                        '\0');
        std::vector<Slice> slices{{out.data(), out.size()}};
        auto read_results =
            backend_->BatchRead({{key, test_case.descriptor, slices}});
        ASSERT_EQ(read_results.size(), 1u) << test_case.name;
        EXPECT_FALSE(read_results[0].has_value()) << test_case.name;

        auto write_results =
            backend_->BatchWrite({{key, test_case.descriptor, slices}});
        ASSERT_EQ(write_results.size(), 1u) << test_case.name;
        EXPECT_FALSE(write_results[0].has_value()) << test_case.name;
    }
}

TEST_F(DfsBucketBackendTest, PerKeyErrorsDoNotAffectOtherKeys) {
    std::vector<std::string> keys{"ok_key", "fail_key"};
    std::vector<std::string> values{std::string(100, 'o'),
                                    std::string(100, 'f')};
    std::vector<BatchAllocateRequest> requests{{keys[0], values[0].size()},
                                               {keys[1], values[1].size()}};
    auto allocations = allocator_->BatchAllocate(requests);
    ASSERT_EQ(allocations.size(), 2u);
    ASSERT_TRUE(allocations[0].success);
    ASSERT_TRUE(allocations[1].success);

    // Make only the second request invalid before I/O; the first request must
    // still be written successfully.
    auto failed_descriptor = allocations[1].descriptor;
    failed_descriptor.shard_idx = -1;

    std::vector<std::vector<Slice>> slices(2);
    std::vector<DfsWriteRequest> writes;
    for (size_t i = 0; i < keys.size(); ++i) {
        slices[i] = {{values[i].data(), values[i].size()}};
        writes.push_back(
            {keys[i], i == 1 ? failed_descriptor : allocations[i].descriptor,
             slices[i]});
    }
    auto results = backend_->BatchWrite(writes);
    ASSERT_EQ(results.size(), 2u);
    EXPECT_TRUE(results[0].has_value());
    ASSERT_FALSE(results[1].has_value());
    EXPECT_EQ(results[1].error(), ErrorCode::INVALID_PARAMS);

    // The successful key is intact and readable.
    EXPECT_EQ(ReadObject(keys[0], allocations[0].descriptor), values[0]);
}

TEST_F(DfsBucketBackendTest, ShortWriteIsResumedNotReportedAsFailure) {
    const std::string key = "short_write";
    const std::string value(2000, 'S');
    auto desc = allocator_->Allocate(key, value.size());
    ASSERT_TRUE(desc.has_value());

    // Force the first pwritev to stop after 16 bytes; the backend must resume
    // from where it left off rather than declaring a short write.
    adapter_->ShortWriteCall(adapter_->WriteCalls() + 1, 16);

    std::vector<Slice> slices{{const_cast<char*>(value.data()), value.size()}};
    auto results = backend_->BatchWrite({{key, *desc, slices}});
    ASSERT_EQ(results.size(), 1u);
    ASSERT_TRUE(results[0].has_value());
    EXPECT_EQ(ReadObject(key, *desc), value);
}

TEST_F(DfsBucketBackendTest, ReadFailurePropagates) {
    const std::string key = "read_fail";
    const std::string value(100, 'R');
    auto desc = WriteObject(key, value);

    adapter_->FailReadCall(adapter_->ReadCalls() + 1);
    std::string out(value.size(), '\0');
    std::vector<Slice> slices{{out.data(), out.size()}};
    auto results = backend_->BatchRead({{key, desc, slices}});
    ASSERT_EQ(results.size(), 1u);
    ASSERT_FALSE(results[0].has_value());
    EXPECT_EQ(results[0].error(), ErrorCode::FILE_READ_FAIL);
}

TEST_F(DfsBucketBackendTest, DirectOpenUnsupportedUsesBufferedReadFallback) {
    const std::string key = "buffered_fallback";
    const std::string value(4096, 'F');
    auto desc = WriteObject(key, value);

    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = tmp_->path();
    auto adapter = std::make_unique<FaultyPosixFsAdapter>();
    adapter->DisableDirectOpen();
    auto* fallback_adapter = adapter.get();
    backend_ = MakeTestBackend(file_config, config_, std::move(adapter));
    ASSERT_TRUE(backend_->Init().has_value());

    std::string out(value.size(), '\0');
    auto results =
        backend_->BatchRead({{key, desc, {{out.data(), out.size()}}}});
    ASSERT_EQ(results.size(), 1u);
    ASSERT_TRUE(results[0].has_value());
    EXPECT_EQ(out, value);
    EXPECT_GT(fallback_adapter->ReadCalls(), 0);
    EXPECT_EQ(fallback_adapter->DirectReadCalls(), 0);
}

TEST_F(DfsBucketBackendTest, DirectReadAddressFaultFallsBackForRangeAndBatch) {
    // Fill both halves of a bucket so the ranges stay contiguous even when
    // DFE aligns each allocation to its larger batch boundary.
    std::string first_value(kBucketCapacity / 2, 'A');
    first_value.replace(256, 128, 128, 'C');
    const std::string second_value(kBucketCapacity / 2, 'B');
    const auto first = WriteObject("first", first_value);
    const auto second = WriteObject("second", second_value);
    ASSERT_EQ(first.shard_idx, second.shard_idx);
    ASSERT_EQ(first.offset + first.aligned_size, second.offset);

    adapter_->RejectDirectReadBuffer();

    std::string range(128, '\0');
    const int initial_direct_calls = adapter_->DirectReadCalls();
    const int initial_read_calls = adapter_->ReadCalls();
    auto result = backend_->BatchRead(
        {{"first", first, {{range.data(), range.size()}}, {}, 256, true}});
    ASSERT_EQ(result.size(), 1u);
    ASSERT_TRUE(result.front().has_value());
    EXPECT_EQ(range, first_value.substr(256, range.size()));
    EXPECT_EQ(adapter_->DirectReadCalls(), initial_direct_calls + 1);
    EXPECT_EQ(adapter_->ReadCalls(), initial_read_calls + 2);

    std::string first_out(first_value.size(), '\0');
    std::string second_out(second_value.size(), '\0');
    const int direct_calls = adapter_->DirectReadCalls();
    const int read_calls = adapter_->ReadCalls();
    result = backend_->BatchRead(
        {{"first", first, {{first_out.data(), first_out.size()}}},
         {"second", second, {{second_out.data(), second_out.size()}}}});
    ASSERT_EQ(result.size(), 2u);
    EXPECT_TRUE(result[0].has_value());
    EXPECT_TRUE(result[1].has_value());
    EXPECT_EQ(first_out, first_value);
    EXPECT_EQ(second_out, second_value);
    const bool merged = mooncake::ext::DfeProvider::Instance().available() &&
                        DfsReadMergingConfigured();
    const int direct_attempts = merged ? 1 : 2;
    EXPECT_EQ(adapter_->DirectReadCalls(), direct_calls + direct_attempts);
    EXPECT_EQ(adapter_->ReadCalls(), read_calls + direct_attempts + 2);
}

TEST_F(DfsBucketBackendTest, UninitializedBackendFailsEveryRequest) {
    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = tmp_->path();
    auto backend = MakeTestBackend(file_config, config_,
                                   std::make_unique<PosixFsAdapter>());
    // Deliberately not Init()ed.

    DistributedFSDescriptor desc;
    desc.offset = 12;
    desc.object_size = 4;
    desc.aligned_size = kAlignment;
    std::string out(4, '\0');
    std::vector<Slice> slices{{out.data(), out.size()}};

    auto read_results = backend->BatchRead({{"k", desc, slices}});
    ASSERT_EQ(read_results.size(), 1u);
    ASSERT_FALSE(read_results[0].has_value());
    EXPECT_EQ(read_results[0].error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);

    auto write_results = backend->BatchWrite({{"k", desc, slices}});
    ASSERT_EQ(write_results.size(), 1u);
    ASSERT_FALSE(write_results[0].has_value());
    EXPECT_EQ(write_results[0].error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
}

TEST(DistributedStorageBackendRootTest, MissingRootIsNotCreatedByInitOrProbe) {
    BucketTempDir parent("dfs_bucket_missing_root");
    const std::string missing_root = parent.file("missing");
    ASSERT_FALSE(std::filesystem::exists(missing_root));

    auto config = MakeBucketConfig(missing_root);
    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = missing_root;
    DistributedStorageBackend backend(file_config, config,
                                      std::make_unique<PosixFsAdapter>(),
                                      kTestDfsRootIdentity);

    auto init_result = backend.Init();
    EXPECT_FALSE(init_result.has_value());
    EXPECT_FALSE(std::filesystem::exists(missing_root));

    auto probe_result = backend.ProbeWrite();
    EXPECT_FALSE(probe_result.has_value());
    EXPECT_FALSE(std::filesystem::exists(missing_root));
}

TEST(DistributedStorageBackendRootTest,
     EmptyRootWithoutMarkerDoesNotCreateProbeOrBucketFiles) {
    BucketTempDir parent("dfs_bucket_empty_root");
    const std::string empty_root = parent.file("empty");
    ASSERT_TRUE(std::filesystem::create_directory(empty_root));

    auto config = MakeBucketConfig(empty_root);
    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = empty_root;
    DistributedStorageBackend backend(file_config, config,
                                      std::make_unique<PosixFsAdapter>(),
                                      kTestDfsRootIdentity);

    auto init_result = backend.Init();
    ASSERT_FALSE(init_result.has_value());
    EXPECT_EQ(init_result.error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
    EXPECT_FALSE(backend.ProbeRead().has_value());
    EXPECT_FALSE(backend.ProbeWrite().has_value());
    EXPECT_TRUE(std::filesystem::is_empty(empty_root));

    WriteTestDfsRootIdentity(empty_root);
    std::ofstream(empty_root + "/" + kDfsRootMarkerFileName)
        << kDfsRootMarkerPayload;
    WriteTestDfsReadProbe(empty_root);
    EXPECT_TRUE(backend.ProbeWrite().has_value());
    EXPECT_TRUE(backend.ProbeRead().has_value());
    EXPECT_TRUE(backend.IsInitialized());
}

TEST(DistributedStorageBackendRootTest,
     MismatchedMarkerKeepsDfsUnavailableWithoutWriting) {
    BucketTempDir root("dfs_bucket_wrong_identity");
    const std::string wrong_identity =
        SerializeDfsRootIdentity("different_cluster", UUID{3, 4});
    WriteTestDfsRootIdentity(root.path(), wrong_identity);

    auto config = MakeBucketConfig(root.path());
    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = root.path();
    DistributedStorageBackend backend(file_config, config,
                                      std::make_unique<PosixFsAdapter>(),
                                      kTestDfsRootIdentity);

    auto init_result = backend.Init();
    ASSERT_FALSE(init_result.has_value());
    EXPECT_EQ(init_result.error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
    EXPECT_FALSE(backend.ProbeWrite().has_value());
    EXPECT_EQ(std::distance(std::filesystem::directory_iterator(root.path()),
                            std::filesystem::directory_iterator{}),
              1);
    std::ifstream marker(root.file(kDfsRootIdentityFileName),
                         std::ios::binary);
    const std::string contents((std::istreambuf_iterator<char>(marker)),
                               std::istreambuf_iterator<char>());
    EXPECT_EQ(contents, wrong_identity);
}

TEST(DistributedStorageBackendRootTest,
     SameLengthWrongIdentityKeepsDfsUnavailable) {
    BucketTempDir root("dfs_bucket_wrong_identity_contents");
    std::string wrong_identity = kTestDfsRootIdentity;
    ASSERT_FALSE(wrong_identity.empty());
    wrong_identity[0] ^= 1;
    WriteTestDfsRootIdentity(root.path(), wrong_identity);
    auto config = MakeBucketConfig(root.path());
    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = root.path();
    DistributedStorageBackend backend(file_config, config,
                                      std::make_unique<PosixFsAdapter>(),
                                      kTestDfsRootIdentity);
    auto result = backend.Init();
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
}

TEST(DistributedStorageBackendRootTest,
     OversizedExpectedIdentityKeepsDfsUnavailable) {
    BucketTempDir root("dfs_bucket_oversized_identity");
    auto config = MakeBucketConfig(root.path());
    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = root.path();
    DistributedStorageBackend backend(
        file_config, config, std::make_unique<PosixFsAdapter>(),
        std::string(kMaxDfsRootIdentitySize + 1, 'x'));
    auto result = backend.Init();
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
}

TEST(DistributedStorageBackendRootTest,
     EmptyExpectedIdentityFailsClosedEvenWhenMarkerExists) {
    BucketTempDir root("dfs_bucket_missing_expectation");

    auto config = MakeBucketConfig(root.path());
    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = root.path();
    DistributedStorageBackend backend(file_config, config,
                                      std::make_unique<PosixFsAdapter>());

    auto init_result = backend.Init();
    ASSERT_FALSE(init_result.has_value());
    EXPECT_EQ(init_result.error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
    EXPECT_FALSE(backend.ProbeWrite().has_value());
    EXPECT_EQ(std::distance(std::filesystem::directory_iterator(root.path()),
                            std::filesystem::directory_iterator{}),
              1);
}

// Exercises the direct-write path end to end: a DIO-enabled POSIX bucket config
// must route writes through DirectWriteAt, and direct-open failure must fail the
// write instead of falling back to buffered I/O.
class DfsBucketDirectWriteTest : public ::testing::Test {
   protected:
    void SetUp() override {
        tmp_ = std::make_unique<BucketTempDir>("dfs_bucket_direct_write");
        config_ = MakeBucketConfig(tmp_->path());
        config_.direct_write_enabled = true;

        allocator_ = std::make_unique<ImmutableBucketAllocator>();
        ASSERT_TRUE(allocator_->Init(config_).has_value());

        FileStorageConfig file_config;
        file_config.storage_backend_type = StorageBackendType::kDistributed;
        file_config.storage_filepath = tmp_->path();

        auto adapter = std::make_unique<DirectWriteTrackingAdapter>();
        adapter_ = adapter.get();
        backend_ = MakeTestBackend(file_config, config_, std::move(adapter));
        ASSERT_TRUE(backend_->Init().has_value());
    }

    void TearDown() override {
        backend_.reset();
        allocator_.reset();
        tmp_.reset();
    }

    DistributedFSDescriptor WriteObject(const std::string& key,
                                        const std::string& value) {
        auto desc = allocator_->Allocate(key, value.size());
        EXPECT_TRUE(desc.has_value());
        if (!desc) return {};
        std::vector<Slice> slices{
            {const_cast<char*>(value.data()), value.size()}};
        auto results = backend_->BatchWrite({{key, *desc, slices}});
        EXPECT_EQ(results.size(), 1u);
        EXPECT_TRUE(results[0].has_value());
        EXPECT_TRUE(allocator_->MarkCommitted(key, *desc));
        return *desc;
    }

    std::string ReadObject(const std::string& key,
                           const DistributedFSDescriptor& desc) {
        std::string out(desc.object_size, '\0');
        std::vector<Slice> slices{{out.data(), out.size()}};
        auto results = backend_->BatchRead({{key, desc, slices}});
        EXPECT_EQ(results.size(), 1u);
        EXPECT_TRUE(results[0].has_value());
        return out;
    }

    std::unique_ptr<BucketTempDir> tmp_;
    DistributedStorageConfig config_;
    std::unique_ptr<ImmutableBucketAllocator> allocator_;
    std::shared_ptr<DistributedStorageBackend> backend_;
    DirectWriteTrackingAdapter* adapter_ = nullptr;
};

TEST_F(DfsBucketDirectWriteTest, ColdOpenRpcFailureExpiresAfterBatch) {
    std::string value(4096, 'D');
    auto first = allocator_->Allocate("first", value.size());
    auto next = allocator_->Allocate("next", value.size());
    ASSERT_TRUE(first);
    ASSERT_TRUE(next);
    const UUID epoch{8, 1};
    first->master_epoch = next->master_epoch = epoch;
    size_t calls = 0;
    backend_->SetMasterEpochProvider([&]() -> tl::expected<UUID, ErrorCode> {
        // Confirm the epoch, then fail the first direct write open.
        if (++calls == 2) return tl::make_unexpected(ErrorCode::RPC_FAIL);
        return epoch;
    });
    const std::vector<Slice> slices{{value.data(), value.size()}};
    auto results = backend_->BatchWrite(
        {{"first", *first, slices}, {"next", *next, slices}});
    ASSERT_EQ(results.size(), 2u);
    for (const auto& result : results) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::RPC_FAIL);
    }
    EXPECT_EQ(calls, 2u);
    EXPECT_EQ(adapter_->DirectWriteCalls(), 0);
    ASSERT_TRUE(backend_->BatchWrite({{"first", *first, slices}})[0]);
    EXPECT_EQ(calls, 3u);
    EXPECT_GT(adapter_->DirectWriteCalls(), 0);
}

TEST_F(DfsBucketDirectWriteTest, WritesThroughDirectHandleAndReadsBack) {
    const std::string key = "direct_write_roundtrip";
    const std::string value(4096, 'D');
    const auto desc = WriteObject(key, value);
    ASSERT_EQ(desc.object_size, value.size());

    EXPECT_GT(adapter_->DirectWriteCalls(), 0);
    EXPECT_EQ(adapter_->BufferedWriteCalls(), 0);
    EXPECT_EQ(ReadObject(key, desc), value);
}

TEST_F(DfsBucketDirectWriteTest, FailsWhenDirectUnsupported) {
    adapter_->DisableDirectWriteOpen();

    const std::string key = "direct_write_unsupported";
    const std::string value(4096, 'F');
    auto desc = allocator_->Allocate(key, value.size());
    ASSERT_TRUE(desc.has_value());
    std::vector<Slice> slices{
        {const_cast<char*>(value.data()), value.size()}};
    auto results = backend_->BatchWrite({{key, *desc, slices}});
    ASSERT_EQ(results.size(), 1u);
    EXPECT_FALSE(results[0].has_value());
    EXPECT_EQ(results[0].error(), ErrorCode::NOT_SUPPORTED);
    EXPECT_EQ(adapter_->DirectWriteCalls(), 0);
    EXPECT_EQ(adapter_->BufferedWriteCalls(), 0);

    // Direct-open failure is not latched: every request fails fast and tells
    // the operator to disable DIO and restart the client.
    const int opens_after_first = adapter_->DirectWriteOpens();
    auto second_desc = allocator_->Allocate("direct_write_unsupported_2",
                                            value.size());
    ASSERT_TRUE(second_desc.has_value());
    results = backend_->BatchWrite({{"direct_write_unsupported_2", *second_desc,
                                      slices}});
    ASSERT_EQ(results.size(), 1u);
    EXPECT_FALSE(results[0].has_value());
    EXPECT_EQ(results[0].error(), ErrorCode::NOT_SUPPORTED);
    EXPECT_GT(adapter_->DirectWriteOpens(), opens_after_first);
}

namespace {

class InitTrackingPosixAdapter : public PosixFsAdapter {
   public:
    tl::expected<void, ErrorCode> Init(const std::string& root) override {
        if (before_init) before_init();
        return PosixFsAdapter::Init(root);
    }

    tl::expected<size_t, ErrorCode> ReadFile(const std::string& path,
                                             void* data, size_t size) override {
        ++read_calls;
        return PosixFsAdapter::ReadFile(path, data, size);
    }

    std::function<void()> before_init;
    std::atomic<int> read_calls{0};
};

}  // namespace

TEST(DistributedStorageBackendRootTest,
     SnapshotEpochAfterFailedInitializationDoesNotAccessAdapter) {
    BucketTempDir root("dfs_snapshot_failed_init");
    auto config = MakeBucketConfig(root.path());
    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = root.path();
    auto adapter = std::make_unique<InitTrackingPosixAdapter>();
    auto* tracked = adapter.get();
    DistributedStorageBackend backend(file_config, config, std::move(adapter));
    const UUID epoch{8, 1};
    int confirmations = 0;
    backend.SetMasterEpochProvider([&]() -> tl::expected<UUID, ErrorCode> {
        ++confirmations;
        return epoch;
    });

    EXPECT_FALSE(backend.Init());  // Master has not published an identity yet.
    ASSERT_FALSE(backend.IsInitialized());
    ASSERT_TRUE(backend.UpdateDfsRootBinding({kTestDfsRootIdentity, epoch}));
    const int reads = tracked->read_calls.load();
    // The DFS heartbeat calls this directly when a snapshot arrives.
    auto guard = backend.AcquireBucketEpoch(epoch);
    ASSERT_FALSE(guard);
    EXPECT_EQ(guard.error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
    EXPECT_EQ(confirmations, 0);
    EXPECT_EQ(tracked->read_calls.load(), reads);
    EXPECT_FALSE(backend.IsInitialized());

    ASSERT_TRUE(backend.ProbeWrite());
    EXPECT_TRUE(backend.AcquireBucketEpoch(epoch));
    EXPECT_EQ(confirmations, 1);
}

TEST(DistributedStorageBackendRootTest,
     SnapshotEpochDuringProbeInitializationWaitsForReadyBackend) {
    BucketTempDir root("dfs_snapshot_probe_init");
    auto config = MakeBucketConfig(root.path());
    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = root.path();
    auto adapter = std::make_unique<InitTrackingPosixAdapter>();
    auto* tracked = adapter.get();
    DistributedStorageBackend backend(file_config, config, std::move(adapter));
    EXPECT_FALSE(backend.Init());
    const UUID epoch{8, 2};
    int confirmations = 0;
    backend.SetMasterEpochProvider([&]() -> tl::expected<UUID, ErrorCode> {
        ++confirmations;
        return epoch;
    });
    ASSERT_TRUE(backend.UpdateDfsRootBinding({kTestDfsRootIdentity, epoch}));
    WriteTestDfsReadProbe(root.path());
    std::promise<void> entered;
    std::promise<void> release;
    auto released = release.get_future().share();
    tracked->before_init = [&] {
        entered.set_value();
        released.wait();
    };
    auto probe =
        std::async(std::launch::async, [&] { return backend.ProbeRead(); });
    const auto status = entered.get_future().wait_for(std::chrono::seconds(2));
    const int reads = tracked->read_calls.load();
    EXPECT_FALSE(backend.IsInitialized());
    auto snapshot = backend.AcquireBucketEpoch(epoch);
    EXPECT_FALSE(snapshot);
    if (!snapshot) {
        EXPECT_EQ(snapshot.error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    // Drop the snapshot guard before resuming the probe.
    if (snapshot) snapshot->unlock();
    EXPECT_EQ(confirmations, 0);
    EXPECT_EQ(tracked->read_calls.load(), reads);
    release.set_value();
    EXPECT_EQ(status, std::future_status::ready);
    ASSERT_TRUE(probe.get());
    EXPECT_TRUE(backend.IsInitialized());
    EXPECT_TRUE(backend.AcquireBucketEpoch(epoch));
    EXPECT_EQ(confirmations, 1);
}

TEST(DistributedStorageBackendRootTest,
     ProbeRefreshesEmptyStartupIdentityAndKeepsMountValidation) {
    BucketTempDir root("dfs_bucket_empty_identity_retry");
    auto config = MakeBucketConfig(root.path());
    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = root.path();
    DistributedStorageBackend backend(file_config, config,
                                      std::make_unique<PosixFsAdapter>());
    int fetches = 0;
    tl::expected<std::string, ErrorCode> master_identity = std::string{};
    backend.SetRootIdentityProvider([&] {
        ++fetches;
        return master_identity;
    });

    // DFS is disabled at startup, then the control-plane RPC briefly fails.
    EXPECT_FALSE(backend.Init().has_value());
    master_identity = tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    EXPECT_FALSE(backend.ProbeWrite().has_value());
    EXPECT_EQ(fetches, 2);

    // The master's recovered identity must still match the client's mount.
    master_identity = kTestDfsRootIdentity;
    WriteTestDfsRootIdentity(
        root.path(), SerializeDfsRootIdentity("wrong_mount", UUID{3, 4}));
    EXPECT_FALSE(backend.ProbeWrite().has_value());
    EXPECT_FALSE(backend.IsInitialized());
    EXPECT_EQ(std::distance(std::filesystem::directory_iterator(root.path()),
                            std::filesystem::directory_iterator{}),
              1);

    WriteTestDfsRootIdentity(root.path());
    std::ofstream(root.file(kDfsRootMarkerFileName)) << kDfsRootMarkerPayload;
    WriteTestDfsReadProbe(root.path());
    ASSERT_TRUE(backend.ProbeWrite().has_value());
    EXPECT_TRUE(backend.ProbeRead().has_value());
    EXPECT_TRUE(backend.IsInitialized());
    EXPECT_EQ(fetches, 3);

    // Once established, never replace the pinned identity with local contents.
    WriteTestDfsRootIdentity(
        root.path(), SerializeDfsRootIdentity("wrong_mount", UUID{3, 4}));
    EXPECT_FALSE(backend.ProbeWrite().has_value());
    EXPECT_EQ(fetches, 3);
}

TEST(DistributedStorageBackendRootTest,
     MarkerIsRequiredForEveryProbeAndBatchIoAndCanRecover) {
    BucketTempDir parent("dfs_bucket_marker_retry");
    const std::string root = parent.file("mount");
    ASSERT_TRUE(std::filesystem::create_directory(root));
    WriteTestDfsRootIdentity(root);

    auto config = MakeBucketConfig(root);
    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = root;
    DistributedStorageBackend backend(file_config, config,
                                      std::make_unique<PosixFsAdapter>(),
                                      kTestDfsRootIdentity);
    ASSERT_TRUE(backend.Init().has_value());

    const std::string marker_path = root + "/" + kDfsRootIdentityFileName;
    ASSERT_TRUE(std::filesystem::remove(marker_path));
    auto read_probe = backend.ProbeRead();
    ASSERT_FALSE(read_probe.has_value());
    EXPECT_EQ(read_probe.error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
    auto write_probe = backend.ProbeWrite();
    ASSERT_FALSE(write_probe.has_value());
    EXPECT_EQ(write_probe.error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);

    DistributedFSDescriptor descriptor{{}, 0, 4, kAlignment, 0};
    std::string value = "data";
    auto write_results = backend.BatchWrite(
        {{"marker_gate", descriptor, {{value.data(), value.size()}}}});
    ASSERT_EQ(write_results.size(), 1u);
    ASSERT_FALSE(write_results[0].has_value());
    EXPECT_EQ(write_results[0].error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);

    std::string output(value.size(), '\0');
    auto read_results = backend.BatchRead(
        {{"marker_gate", descriptor, {{output.data(), output.size()}}}});
    ASSERT_EQ(read_results.size(), 1u);
    ASSERT_FALSE(read_results[0].has_value());
    EXPECT_EQ(read_results[0].error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
    EXPECT_TRUE(std::filesystem::is_empty(root));

    WriteTestDfsRootIdentity(root);
    std::ofstream(root + "/" + kDfsRootMarkerFileName) << kDfsRootMarkerPayload;
    WriteTestDfsReadProbe(root);
    ASSERT_TRUE(backend.ProbeWrite().has_value());
    ASSERT_TRUE(backend.ProbeRead().has_value());
    // The master allocator must create the bucket before a client can write it.
    const std::string bucket_path =
        root + "/bucket_" +
        ImmutableBucketAllocator::FormatBucketId(descriptor.shard_idx) +
        ".data";
    std::ofstream(bucket_path, std::ios::binary).close();
    write_results = backend.BatchWrite(
        {{"marker_gate", descriptor, {{value.data(), value.size()}}}});
    ASSERT_EQ(write_results.size(), 1u);
    ASSERT_TRUE(write_results[0].has_value());
    read_results = backend.BatchRead(
        {{"marker_gate", descriptor, {{output.data(), output.size()}}}});
    ASSERT_EQ(read_results.size(), 1u);
    ASSERT_TRUE(read_results[0].has_value());
    EXPECT_EQ(output, value);
}

TEST(DistributedStorageBackendRootTest,
     ProbeRetriesInitializationAfterValidRootReturns) {
    BucketTempDir parent("dfs_bucket_probe_retry");
    const std::string root = parent.file("mount");
    auto config = MakeBucketConfig(root);
    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = root;
    DistributedStorageBackend backend(file_config, config,
                                      std::make_unique<PosixFsAdapter>(),
                                      kTestDfsRootIdentity);

    auto init_result = backend.Init();
    ASSERT_FALSE(init_result.has_value());
    EXPECT_FALSE(std::filesystem::exists(root));

    ASSERT_TRUE(std::filesystem::create_directory(root));
    WriteTestDfsRootIdentity(root);
    std::ofstream(root + "/" + kDfsRootMarkerFileName) << kDfsRootMarkerPayload;
    WriteTestDfsReadProbe(root);
    ASSERT_TRUE(backend.ProbeWrite().has_value());
    EXPECT_TRUE(backend.IsInitialized());
    EXPECT_TRUE(backend.ProbeRead().has_value());
}

TEST_F(DfsBucketBackendTest, ObjectsSurviveAcrossBucketRollover) {
    // Force many rollovers by using a tiny bucket capacity.
    BucketTempDir dir("dfs_bucket_rollover_io");
    auto config = MakeBucketConfig(dir.path());
    config.bucket_capacity = 2 * kAlignment;
    config.max_bucket_count = 16;

    ImmutableBucketAllocator allocator;
    ASSERT_TRUE(allocator.Init(config).has_value());

    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = dir.path();
    auto backend = MakeTestBackend(file_config, config,
                                   std::make_unique<PosixFsAdapter>());
    ASSERT_TRUE(backend->Init().has_value());

    std::vector<std::pair<std::string, DistributedFSDescriptor>> written;
    std::vector<std::string> values;
    for (int i = 0; i < 8; ++i) {
        const std::string key = "rollover_" + std::to_string(i);
        values.push_back(std::string(500, static_cast<char>('a' + i)));
        auto desc = allocator.Allocate(key, values.back().size());
        ASSERT_TRUE(desc.has_value()) << "allocation " << i;
        std::vector<Slice> slices{{values.back().data(), values.back().size()}};
        auto results = backend->BatchWrite({{key, *desc, slices}});
        ASSERT_EQ(results.size(), 1u);
        ASSERT_TRUE(results[0].has_value()) << "write " << i;
        written.emplace_back(key, *desc);
    }

    // Several buckets must have been created, and every object still reads back
    // correctly through its own bucket file.
    EXPECT_GT(allocator.GetBucketCount(), 1u);
    for (size_t i = 0; i < written.size(); ++i) {
        std::string out(values[i].size(), '\0');
        std::vector<Slice> slices{{out.data(), out.size()}};
        auto results =
            backend->BatchRead({{written[i].first, written[i].second, slices}});
        ASSERT_EQ(results.size(), 1u);
        ASSERT_TRUE(results[0].has_value()) << "read " << i;
        EXPECT_EQ(out, values[i]) << "entry " << i;
    }
}

TEST_F(DfsBucketBackendTest, ConcurrentReadsAndWritesOnSharedBucket) {
    constexpr int kKeys = 16;
    std::vector<std::string> keys;
    std::vector<std::string> values;
    std::vector<DistributedFSDescriptor> descriptors;
    for (int i = 0; i < kKeys; ++i) {
        keys.push_back("conc_" + std::to_string(i));
        values.push_back(std::string(512, static_cast<char>('A' + i % 26)));
        auto desc = allocator_->Allocate(keys.back(), values.back().size());
        ASSERT_TRUE(desc.has_value());
        descriptors.push_back(*desc);
    }

    // Concurrent writers on the same bucket file (distinct offsets).
    std::vector<std::thread> writers;
    for (int i = 0; i < kKeys; ++i) {
        writers.emplace_back([this, i, &keys, &values, &descriptors]() {
            std::vector<Slice> slices{{values[i].data(), values[i].size()}};
            auto results =
                backend_->BatchWrite({{keys[i], descriptors[i], slices}});
            EXPECT_EQ(results.size(), 1u);
            EXPECT_TRUE(results[0].has_value());
        });
    }
    for (auto& writer : writers) writer.join();

    // Concurrent readers must each see their own value, not a neighbour's.
    std::vector<std::string> outputs(kKeys);
    std::vector<std::thread> readers;
    for (int i = 0; i < kKeys; ++i) {
        readers.emplace_back([this, i, &keys, &values, &descriptors,
                              &outputs]() {
            outputs[i].assign(values[i].size(), '\0');
            std::vector<Slice> slices{{outputs[i].data(), outputs[i].size()}};
            auto results =
                backend_->BatchRead({{keys[i], descriptors[i], slices}});
            EXPECT_EQ(results.size(), 1u);
            EXPECT_TRUE(results[0].has_value());
        });
    }
    for (auto& reader : readers) reader.join();

    for (int i = 0; i < kKeys; ++i) {
        EXPECT_EQ(outputs[i], values[i]) << "entry " << i;
    }
}

TEST_F(DfsBucketBackendTest, ReadAfterAllocatorRecoveryReturnsSameBytes) {
    // Write data, drop the allocator, recover it, and read via the recovered
    // descriptors: recovery must restore usable descriptors, not just
    // bookkeeping.
    BucketTempDir dir("dfs_bucket_recover_io");
    auto config = MakeBucketConfig(dir.path());

    std::vector<std::string> keys{"rec_a", "rec_b"};
    std::vector<std::string> values{std::string(300, 'p'),
                                    std::string(400, 'q')};

    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = dir.path();
    auto backend = MakeTestBackend(file_config, config,
                                   std::make_unique<PosixFsAdapter>());
    ASSERT_TRUE(backend->Init().has_value());

    {
        ImmutableBucketAllocator allocator;
        ASSERT_TRUE(allocator.Init(config).has_value());
        for (size_t i = 0; i < keys.size(); ++i) {
            auto desc = allocator.Allocate(keys[i], values[i].size());
            ASSERT_TRUE(desc.has_value());
            std::vector<Slice> slices{{values[i].data(), values[i].size()}};
            auto results = backend->BatchWrite({{keys[i], *desc, slices}});
            ASSERT_EQ(results.size(), 1u);
            ASSERT_TRUE(results[0].has_value());
            ASSERT_TRUE(allocator.MarkCommitted(keys[i], *desc));
        }
        // Active buckets intentionally have no durable metadata. Force a
        // rollover so the bucket containing the test objects is sealed and
        // persisted before simulating a restart.
        ASSERT_TRUE(allocator.Allocate("seal_filler", config.bucket_capacity)
                        .has_value());
    }

    ImmutableBucketAllocator recovered;
    ASSERT_TRUE(recovered.Init(config).has_value());
    auto replicas = recovered.TakeRecoveredReplicas();
    ASSERT_EQ(replicas.size(), keys.size());

    for (const auto& replica : replicas) {
        const auto it = std::find(keys.begin(), keys.end(), replica.key);
        ASSERT_NE(it, keys.end());
        const size_t index = std::distance(keys.begin(), it);
        std::string out(replica.descriptor.object_size, '\0');
        std::vector<Slice> slices{{out.data(), out.size()}};
        auto results =
            backend->BatchRead({{replica.key, replica.descriptor, slices}});
        ASSERT_EQ(results.size(), 1u);
        ASSERT_TRUE(results[0].has_value()) << "key=" << replica.key;
        EXPECT_EQ(out, values[index]) << "key=" << replica.key;
    }
}

TEST_F(DfsBucketBackendTest, ParallelBatchReadAcrossBuckets) {
    // Test parallel reads across different buckets
    constexpr size_t kNumBuckets = 4;
    constexpr size_t kEntriesPerBucket = 5;

    std::vector<std::string> keys;
    std::vector<std::string> values;
    std::vector<DistributedFSDescriptor> descriptors;

    // Create multiple objects in each bucket
    for (size_t bucket = 0; bucket < kNumBuckets; ++bucket) {
        for (size_t i = 0; i < kEntriesPerBucket; ++i) {
            std::string key = "parallel_bucket_" + std::to_string(bucket) +
                              "_key_" + std::to_string(i);
            std::string value(100 + i * 10, static_cast<char>('A' + bucket));

            auto desc = allocator_->Allocate(key, value.size());
            ASSERT_TRUE(desc.has_value()) << "Allocate failed for " << key;

            std::vector<Slice> slices{
                {const_cast<char*>(value.data()), value.size()}};
            auto results = backend_->BatchWrite({{key, *desc, slices}});
            ASSERT_EQ(results.size(), 1u);
            ASSERT_TRUE(results[0].has_value()) << "Write failed for " << key;
            ASSERT_TRUE(allocator_->MarkCommitted(key, *desc));

            keys.push_back(key);
            values.push_back(value);
            descriptors.push_back(*desc);
        }
    }

    // Batch read all objects
    std::vector<std::string> outputs;
    std::vector<std::vector<Slice>> read_slices;
    std::vector<DfsReadRequest> reads;
    outputs.reserve(keys.size());
    read_slices.resize(keys.size());

    for (size_t i = 0; i < keys.size(); ++i) {
        outputs.emplace_back(values[i].size(), '\0');
    }
    for (size_t i = 0; i < keys.size(); ++i) {
        read_slices[i] = {{outputs[i].data(), outputs[i].size()}};
        reads.push_back({keys[i], descriptors[i], read_slices[i]});
    }

    auto read_results = backend_->BatchRead(reads);
    ASSERT_EQ(read_results.size(), reads.size());
    for (size_t i = 0; i < read_results.size(); ++i) {
        ASSERT_TRUE(read_results[i].has_value())
            << "Read failed for " << keys[i];
        EXPECT_EQ(outputs[i], values[i]) << "Mismatch for " << keys[i];
    }
}

TEST_F(DfsBucketBackendTest, NonContiguousEntriesInSameBucket) {
    // Test non-contiguous entries within the same bucket
    // Create multiple objects with gaps between them
    std::vector<std::string> keys{"key1", "key2", "key3"};
    std::vector<std::string> values{
        std::string(100, '1'), std::string(200, '2'), std::string(300, '3')};

    std::vector<DistributedFSDescriptor> descriptors;
    for (size_t i = 0; i < keys.size(); ++i) {
        auto desc = allocator_->Allocate(keys[i], values[i].size());
        ASSERT_TRUE(desc.has_value());

        std::vector<Slice> slices{
            {const_cast<char*>(values[i].data()), values[i].size()}};
        auto results = backend_->BatchWrite({{keys[i], *desc, slices}});
        ASSERT_TRUE(results[0].has_value());
        ASSERT_TRUE(allocator_->MarkCommitted(keys[i], *desc));
        descriptors.push_back(*desc);
    }

    // Shuffle read order
    std::vector<size_t> indices{2, 0, 1};
    std::vector<std::string> outputs;
    std::vector<std::vector<Slice>> read_slices;
    std::vector<DfsReadRequest> reads;
    read_slices.resize(keys.size());

    for (size_t i : indices) {
        outputs.emplace_back(values[i].size(), '\0');
    }
    size_t out_idx = 0;
    for (size_t i : indices) {
        read_slices[out_idx] = {
            {outputs[out_idx].data(), outputs[out_idx].size()}};
        reads.push_back({keys[i], descriptors[i], read_slices[out_idx]});
        ++out_idx;
    }

    auto read_results = backend_->BatchRead(reads);
    ASSERT_EQ(read_results.size(), reads.size());
    for (size_t i = 0; i < read_results.size(); ++i) {
        ASSERT_TRUE(read_results[i].has_value());
        EXPECT_EQ(outputs[i], values[indices[i]]);
    }
}

TEST_F(DfsBucketBackendTest, SingleBucketPathFallsBackToSequential) {
    // Test single bucket path falls back to sequential execution
    constexpr size_t kNumEntries = 10;
    std::vector<std::string> keys;
    std::vector<std::string> values;
    std::vector<DistributedFSDescriptor> descriptors;

    // Create multiple objects in the same bucket
    for (size_t i = 0; i < kNumEntries; ++i) {
        std::string key = "single_bucket_key_" + std::to_string(i);
        std::string value(100 + i * 50, static_cast<char>('A' + i));

        auto desc = allocator_->Allocate(key, value.size());
        ASSERT_TRUE(desc.has_value());

        std::vector<Slice> slices{
            {const_cast<char*>(value.data()), value.size()}};
        auto results = backend_->BatchWrite({{key, *desc, slices}});
        ASSERT_TRUE(results[0].has_value());
        ASSERT_TRUE(allocator_->MarkCommitted(key, *desc));

        keys.push_back(key);
        values.push_back(value);
        descriptors.push_back(*desc);
    }

    // Batch read
    std::vector<std::string> outputs;
    std::vector<std::vector<Slice>> read_slices;
    std::vector<DfsReadRequest> reads;
    outputs.reserve(keys.size());
    read_slices.resize(keys.size());

    for (size_t i = 0; i < keys.size(); ++i) {
        outputs.emplace_back(values[i].size(), '\0');
    }
    for (size_t i = 0; i < keys.size(); ++i) {
        read_slices[i] = {{outputs[i].data(), outputs[i].size()}};
        reads.push_back({keys[i], descriptors[i], read_slices[i]});
    }

    auto read_results = backend_->BatchRead(reads);
    ASSERT_EQ(read_results.size(), reads.size());
    for (size_t i = 0; i < read_results.size(); ++i) {
        ASSERT_TRUE(read_results[i].has_value());
        EXPECT_EQ(outputs[i], values[i]);
    }
}

TEST_F(DfsBucketBackendTest, ContiguousEntriesAreMerged) {
    // Test contiguous entries are merged for optimal IO
    constexpr size_t kNumEntries = 5;
    std::vector<std::string> keys;
    std::vector<std::string> values;
    std::vector<DistributedFSDescriptor> descriptors;

    // Create contiguous objects (same size to ensure alignment)
    for (size_t i = 0; i < kNumEntries; ++i) {
        std::string key = "contiguous_key_" + std::to_string(i);
        std::string value(kAlignment / 2, static_cast<char>('X' + i));

        auto desc = allocator_->Allocate(key, value.size());
        ASSERT_TRUE(desc.has_value());

        std::vector<Slice> slices{
            {const_cast<char*>(value.data()), value.size()}};
        auto results = backend_->BatchWrite({{key, *desc, slices}});
        ASSERT_TRUE(results[0].has_value());
        ASSERT_TRUE(allocator_->MarkCommitted(key, *desc));

        keys.push_back(key);
        values.push_back(value);
        descriptors.push_back(*desc);
    }

    // Reopen so this test exercises extraction from a combined
    // [object][padding] window.
    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = tmp_->path();
    auto adapter = std::make_unique<FaultyPosixFsAdapter>();
    adapter_ = adapter.get();
    backend_ = MakeTestBackend(file_config, config_, std::move(adapter));
    ASSERT_TRUE(backend_->Init().has_value());

    // Batch read
    std::vector<std::string> outputs;
    std::vector<std::vector<Slice>> read_slices;
    std::vector<DfsReadRequest> reads;
    outputs.reserve(keys.size());
    read_slices.resize(keys.size());

    for (size_t i = 0; i < keys.size(); ++i) {
        outputs.emplace_back(values[i].size(), '\0');
    }
    for (size_t i = 0; i < keys.size(); ++i) {
        read_slices[i] = {{outputs[i].data(), outputs[i].size()}};
        reads.push_back({keys[i], descriptors[i], read_slices[i]});
    }

    // Batch read through the default path.
    auto read_results = backend_->BatchRead(reads);
    ASSERT_EQ(read_results.size(), reads.size());
    for (size_t i = 0; i < read_results.size(); ++i) {
        ASSERT_TRUE(read_results[i].has_value());
        EXPECT_EQ(outputs[i], values[i]);
    }
}

TEST_F(DfsBucketBackendTest, BatchReadAcrossMultipleBuckets) {
    // Batch read many objects spread across multiple buckets.
    constexpr size_t kNumEntries = 20;
    std::vector<std::string> keys;
    std::vector<std::string> values;
    std::vector<DistributedFSDescriptor> descriptors;

    // Create objects across multiple buckets
    for (size_t i = 0; i < kNumEntries; ++i) {
        std::string key = "thread_count_key_" + std::to_string(i);
        std::string value(100 + i * 25, static_cast<char>('A' + i % 26));

        auto desc = allocator_->Allocate(key, value.size());
        ASSERT_TRUE(desc.has_value());

        std::vector<Slice> slices{
            {const_cast<char*>(value.data()), value.size()}};
        auto results = backend_->BatchWrite({{key, *desc, slices}});
        ASSERT_TRUE(results[0].has_value());
        ASSERT_TRUE(allocator_->MarkCommitted(key, *desc));

        keys.push_back(key);
        values.push_back(value);
        descriptors.push_back(*desc);
    }

    // Batch read
    std::vector<std::string> outputs;
    std::vector<std::vector<Slice>> read_slices;
    std::vector<DfsReadRequest> reads;
    outputs.reserve(keys.size());
    read_slices.resize(keys.size());

    for (size_t i = 0; i < keys.size(); ++i) {
        outputs.emplace_back(values[i].size(), '\0');
    }
    for (size_t i = 0; i < keys.size(); ++i) {
        read_slices[i] = {{outputs[i].data(), outputs[i].size()}};
        reads.push_back({keys[i], descriptors[i], read_slices[i]});
    }

    auto read_results = backend_->BatchRead(reads);
    ASSERT_EQ(read_results.size(), reads.size());
    for (size_t i = 0; i < read_results.size(); ++i) {
        ASSERT_TRUE(read_results[i].has_value())
            << "Failed read for entry " << i;
        EXPECT_EQ(outputs[i], values[i]) << "Mismatch for entry " << i;
    }
}

TEST_F(DfsBucketBackendTest, BatchReadMixedContiguousAndNonContiguous) {
    // Test mixed contiguous and non-contiguous entries
    // Create some contiguous objects and some scattered objects
    std::vector<std::string> keys;
    std::vector<std::string> values;
    std::vector<DistributedFSDescriptor> descriptors;

    // Create 3 contiguous objects
    for (size_t i = 0; i < 3; ++i) {
        std::string key = "mixed_contiguous_" + std::to_string(i);
        std::string value(200, static_cast<char>('A' + i));
        keys.push_back(key);
        values.push_back(value);
    }

    // Create 2 scattered objects (different sizes to break alignment)
    std::string key4 = "mixed_scattered_0";
    std::string value4(150, 'D');
    keys.push_back(key4);
    values.push_back(value4);

    std::string key5 = "mixed_scattered_1";
    std::string value5(250, 'E');
    keys.push_back(key5);
    values.push_back(value5);

    // Create 2 more contiguous objects
    std::string key6 = "mixed_contiguous_3";
    std::string value6(200, 'F');
    keys.push_back(key6);
    values.push_back(value6);

    std::string key7 = "mixed_contiguous_4";
    std::string value7(200, 'G');
    keys.push_back(key7);
    values.push_back(value7);

    // Write all objects
    for (size_t i = 0; i < keys.size(); ++i) {
        auto desc = allocator_->Allocate(keys[i], values[i].size());
        ASSERT_TRUE(desc.has_value()) << "Allocate failed for " << keys[i];

        std::vector<Slice> slices{
            {const_cast<char*>(values[i].data()), values[i].size()}};
        auto results = backend_->BatchWrite({{keys[i], *desc, slices}});
        ASSERT_TRUE(results[0].has_value()) << "Write failed for " << keys[i];
        ASSERT_TRUE(allocator_->MarkCommitted(keys[i], *desc));
        descriptors.push_back(*desc);
    }

    // Random order read
    std::vector<size_t> indices{6, 0, 4, 2, 5, 1, 3};
    std::vector<std::string> outputs;
    std::vector<std::vector<Slice>> read_slices;
    std::vector<DfsReadRequest> reads;
    read_slices.resize(keys.size());

    for (size_t i : indices) {
        outputs.emplace_back(values[i].size(), '\0');
    }

    size_t out_idx = 0;
    for (size_t i : indices) {
        read_slices[out_idx] = {
            {outputs[out_idx].data(), outputs[out_idx].size()}};
        reads.push_back({keys[i], descriptors[i], read_slices[out_idx]});
        ++out_idx;
    }

    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = tmp_->path();
    backend_ = MakeTestBackend(file_config, config_,
                               std::make_unique<FaultyPosixFsAdapter>());
    ASSERT_TRUE(backend_->Init().has_value());

    auto read_results = backend_->BatchRead(reads);
    ASSERT_EQ(read_results.size(), reads.size());
    for (size_t i = 0; i < read_results.size(); ++i) {
        ASSERT_TRUE(read_results[i].has_value())
            << "Read failed for index " << indices[i];
        EXPECT_EQ(outputs[i], values[indices[i]])
            << "Mismatch for index " << indices[i];
    }
}

TEST_F(DfsBucketBackendTest, BatchReadIssuesOneReadPerObjectWhenMergingOff) {
    // The assertion below is "one adapter read per object", which only holds
    // while DFS read merging is off. Merging is off by default and only turns
    // on with an explicit MOONCAKE_DFS_BATCH_READ_MERGE_ENABLED value, and it
    // needs a loaded provider to take effect at all. Skip on the merging
    // configuration rather than on the provider alone: a loaded provider with
    // merging off still issues one read per object.
    if (mooncake::ext::DfeProvider::Instance().available() &&
        DfsReadMergingConfigured()) {
        GTEST_SKIP() << "DFS read merging is enabled, so object reads collapse "
                        "into shared runs; run with "
                        "MOONCAKE_DFS_BATCH_READ_MERGE_ENABLED=0 to exercise "
                        "the per-object baseline";
    }
    const std::string key1 = "merged_task_key_1";
    const std::string key2 = "merged_task_key_2";
    const std::string key3 = "merged_task_key_3";
    const std::string value1(100, 'A');
    const std::string value2(100, 'B');
    const std::string value3(100, 'C');

    auto desc1 = WriteObject(key1, value1);
    auto desc2 = WriteObject(key2, value2);
    // Force a gap before key3 so a read plan cannot assume one contiguous run.
    ASSERT_TRUE(allocator_->Allocate("merged_task_spacer", 4096).has_value());
    auto desc3 = WriteObject(key3, value3);

    backend_.reset();
    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = tmp_->path();
    config_.direct_read_enabled = false;
    auto adapter = std::make_unique<FaultyPosixFsAdapter>();
    adapter_ = adapter.get();
    backend_ = MakeTestBackend(file_config, config_, std::move(adapter));
    ASSERT_TRUE(backend_->Init().has_value());

    std::string output1(value1.size(), '\0');
    std::string output2(value2.size(), '\0');
    std::string output3(value3.size(), '\0');
    const std::vector<DfsReadRequest> reads{
        {key1, desc1, {{output1.data(), output1.size()}}},
        {key2, desc2, {{output2.data(), output2.size()}}},
        {key3, desc3, {{output3.data(), output3.size()}}},
    };

    auto results = backend_->BatchRead(reads);
    ASSERT_EQ(results.size(), reads.size());
    for (const auto& result : results) EXPECT_TRUE(result.has_value());
    EXPECT_EQ(output1, value1);
    EXPECT_EQ(output2, value2);
    EXPECT_EQ(output3, value3);
    // Read merging and parallel dispatch live in the private data-plane
    // extension. Without it loaded, the baseline path issues one read per
    // object.
    EXPECT_EQ(adapter_->ReadCalls(), 3);
}

}  // namespace mooncake::test
