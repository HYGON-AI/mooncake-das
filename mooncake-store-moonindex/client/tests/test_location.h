#pragma once

#include "moonindex/router.h"
#include "storage/distributed/bucket_entry_layout.h"

namespace mooncake::moonindex::test {

inline Replicas Location(const char* file, int bucket, uint64_t offset,
                         uint64_t size, ReplicaStatus status, UUID owner = {},
                         uint64_t generation = 1) {
    auto layout = RebuildBucketEntryLayout(offset, size, 4096).value();
    auto desc = MakeBucketDescriptor(layout, bucket, generation);
    desc.file_path = file;
    if (owner == UUID{}) owner = StoreEpoch(ParseServerEpoch(file).value());
    desc.master_epoch = owner;
    return {Replica::Descriptor{1, std::move(desc), status}};
}

}  // namespace mooncake::moonindex::test
