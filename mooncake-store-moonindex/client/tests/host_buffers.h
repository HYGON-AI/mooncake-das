#pragma once

#include <cstdlib>
#include <cstring>

#include "device/accelerator_registry.h"
#include "pinned_buffer_pool.h"

namespace mooncake::moonindex::test {

// CPU-only CI uses host storage for the pinned allocator, just like the
// Store session tests. This process never issues DMA.
class HostDevice final : public device::AcceleratorDevice {
   public:
    device::AcceleratorVendor Vendor() const override {
        return device::AcceleratorVendor::kSunrise;
    }
    bool Available(bool = false) const override { return true; }
    device::PointerInfo QueryPointer(const void*) const override {
        return {device::MemoryKind::kHost, -1};
    }
    int32_t CurrentDeviceId() const override { return -1; }
    void SetContext(int32_t) const override {}
    bool Copy(void* dst, const void* src, size_t n,
              device::CopyDirection) const override {
        std::memcpy(dst, src, n);
        return true;
    }
    PinnedHostBuffer AllocatePinnedHost(size_t size) const override {
        void* p = nullptr;
        if (posix_memalign(&p, 4096, size)) return {};
        return {p, size, std::free};
    }
};

inline void EnableHostBuffers() {
    if (!PinnedBufferPool::AllocatePinned(4096).data) {
        static HostDevice host;
        device::AcceleratorDeviceRegistrar registration(host);
        device::GetAcceleratorRegistry().RuntimeAccelerators(true);
    }
}

}  // namespace mooncake::moonindex::test
