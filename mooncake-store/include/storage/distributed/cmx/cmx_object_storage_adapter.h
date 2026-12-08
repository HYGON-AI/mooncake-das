#pragma once

#include <memory>
#include <string>
#include <vector>

#include "storage/distributed/cmx/cmx_driver.h"
#include "storage/distributed/object_storage_adapter.h"

namespace mooncake {

inline constexpr char kCmxAdapterName[] = "cmx";

// Bridges Mooncake's ObjectStorageAdapter contract to CMX Object Storage.
// The adapter owns logical-key encoding, batching checks, and error mapping;
// the injected or SDK-backed CmxDriver owns data-plane I/O.
class CmxObjectStorageAdapter final : public ObjectStorageAdapter {
   public:
    explicit CmxObjectStorageAdapter(std::string config_path = {});
    explicit CmxObjectStorageAdapter(std::unique_ptr<CmxDriver> driver);
    ~CmxObjectStorageAdapter() override;

    tl::expected<void, ErrorCode> Put(const std::string& logical_key,
                                      std::span<const char> data) override;
    tl::expected<void, ErrorCode> PutV(const std::string& logical_key,
                                       const iovec* iov, int iovcnt) override;
    std::vector<tl::expected<void, ErrorCode>> PutBatch(
        const std::vector<ObjectPutRequest>& requests) override;

    tl::expected<size_t, ErrorCode> Get(const std::string& logical_key,
                                        void* buf, size_t len) override;
    std::vector<tl::expected<size_t, ErrorCode>> GetBatch(
        const std::vector<ObjectGetRequest>& requests) override;

    tl::expected<bool, ErrorCode> Exists(
        const std::string& logical_key) override;
    tl::expected<void, ErrorCode> Delete(
        const std::string& logical_key) override;
    ObjectStorageIoResults DeleteBatch(
        std::span<const std::string> logical_keys) override;
    tl::expected<std::vector<KeyInfo>, ErrorCode> ListKeys() override;

    tl::expected<void, ErrorCode> Init() override;
    tl::expected<void, ErrorCode> CheckHealth() override;
    const char* GetName() const override { return kCmxAdapterName; }

   private:
    tl::expected<ObjectKey, ErrorCode> EncodeKey(
        std::string_view logical_key) const;

    std::string config_path_;
    std::unique_ptr<CmxDriver> driver_;
    bool initialized_ = false;
};

}  // namespace mooncake
