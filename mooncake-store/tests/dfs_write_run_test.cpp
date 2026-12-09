/**
 * @file dfs_write_run_test.cpp
 * @brief Check the DFS bucket write-run planning arithmetic.
 *
 * The write path decides where a merged run ends, and the caller trusts that
 * every request it asked for was transferred in full before it commits the
 * object. These checks pin the rules that make that safe: a run never exceeds
 * the cap, a cut lands on a batch boundary, and a zero or unusable alignment
 * reproduces the pre-change whole-object merge.
 *
 * The merge loop below mirrors BatchWriteBucket in
 * distributed_storage_backend_l4.cpp, but the boundary arithmetic it calls is
 * the shared production implementation from dfs_write_run.h.
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <utility>
#include <vector>

#include "storage/distributed/dfs_write_run.h"

namespace mooncake {
namespace {

using dfs_write_run::CutToBoundary;
using dfs_write_run::kMaxMergedRun;
using dfs_write_run::RunCapacity;
using dfs_write_run::UsableAlignment;

constexpr uint64_t kBatchAlignment = 512ULL * 1024;
constexpr uint64_t kEntryAlignment = 4096;

struct Contribution {
    size_t position = 0;
    uint64_t bytes = 0;
};

struct Run {
    uint64_t offset = 0;
    uint64_t total = 0;
    std::vector<Contribution> contributions;
};

struct Object {
    uint64_t offset = 0;
    uint64_t size = 0;
};

// The run-planning loop from BatchWriteBucket with the fd/iovec plumbing
// factored out. `alignment` is the already-validated batch boundary, so 0 means
// "cutting disabled".
std::vector<Run> PlanRuns(const std::vector<Object>& objects,
                          uint64_t alignment) {
    std::vector<Run> runs;
    size_t pos = 0;
    uint64_t consumed = 0;
    const uint64_t capacity = RunCapacity(alignment);
    while (pos < objects.size()) {
        const uint64_t offset = objects[pos].offset + consumed;
        const uint64_t remaining = objects[pos].size - consumed;
        uint64_t take = 0;
        if (!runs.empty()) {
            Run& previous = runs.back();
            const bool contiguous =
                previous.offset + previous.total == offset;
            if (contiguous && previous.total < kMaxMergedRun) {
                const uint64_t room = kMaxMergedRun - previous.total;
                if (remaining <= room) {
                    take = remaining;
                } else {
                    take = CutToBoundary(previous.offset + previous.total,
                                         room, alignment);
                    if (take > remaining) take = remaining;
                }
            }
        }
        if (take > 0) {
            runs.back().total += take;
            runs.back().contributions.push_back({pos, take});
        } else {
            take = std::min(remaining, capacity);
            Run run;
            run.offset = offset;
            run.total = take;
            run.contributions.push_back({pos, take});
            runs.push_back(std::move(run));
        }
        consumed += take;
        if (consumed == objects[pos].size) {
            ++pos;
            consumed = 0;
        }
    }
    return runs;
}

std::vector<Object> EqualObjects(uint64_t object_size, size_t count) {
    std::vector<Object> objects;
    objects.reserve(count);
    uint64_t offset = 0;
    for (size_t i = 0; i < count; ++i) {
        objects.push_back({offset, object_size});
        offset += object_size;
    }
    return objects;
}

// Every run except the last must end on a batch boundary.
void ExpectAlignedExceptLast(const std::vector<Run>& runs, uint64_t alignment) {
    for (size_t i = 0; i + 1 < runs.size(); ++i) {
        EXPECT_EQ((runs[i].offset + runs[i].total) % alignment, 0u)
            << "run " << i << " does not end on a batch boundary";
    }
}

// No byte may be lost or double-counted: each object's contributions must add
// up to its full size, and every run must stay within the cap.
void ExpectFullCoverage(const std::vector<Run>& runs,
                        const std::vector<Object>& objects) {
    std::vector<uint64_t> summed(objects.size(), 0);
    for (const auto& run : runs) {
        EXPECT_LE(run.total, kMaxMergedRun) << "run exceeds the merge cap";
        EXPECT_GT(run.total, 0u) << "empty run";
        for (const auto& contribution : run.contributions) {
            ASSERT_LT(contribution.position, objects.size());
            summed[contribution.position] += contribution.bytes;
        }
    }
    for (size_t i = 0; i < objects.size(); ++i) {
        EXPECT_EQ(summed[i], objects[i].size)
            << "object " << i << " was not transferred in full";
    }
}

TEST(DfsWriteRunArithmetic, RunCapacityKeepsProgressPossible) {
    EXPECT_EQ(RunCapacity(0), kMaxMergedRun);
    EXPECT_EQ(RunCapacity(kBatchAlignment), kMaxMergedRun);
    EXPECT_EQ(RunCapacity(2 * kMaxMergedRun), kMaxMergedRun);
    // An alignment larger than the cap cannot be reached; keep the full cap.
    EXPECT_EQ(RunCapacity(kMaxMergedRun + 1), kMaxMergedRun);
    // A non-divisor floors the cap to its own largest multiple.
    const uint64_t odd = 3ULL * 1024 * 1024;
    EXPECT_EQ(RunCapacity(odd), odd);
    EXPECT_EQ(RunCapacity(odd + 1), odd + 1);
}

TEST(DfsWriteRunArithmetic, CutToBoundaryFindsLastReachableBoundary) {
    EXPECT_EQ(CutToBoundary(0, kMaxMergedRun, kBatchAlignment), kMaxMergedRun);
    // A run at 4032 KiB with 192 KiB of room can grow to 4224 KiB, so the last
    // boundary inside the cap is 4096 KiB: take 64 KiB.
    EXPECT_EQ(CutToBoundary(4032 * 1024, 192 * 1024, kBatchAlignment),
              64 * 1024);
    // Already on a boundary with no full boundary of room left.
    EXPECT_EQ(CutToBoundary(kMaxMergedRun, 100, kBatchAlignment), 0u);
    EXPECT_EQ(CutToBoundary(0, kMaxMergedRun, 0), 0u) << "alignment off";
    EXPECT_EQ(CutToBoundary(0, 0, kBatchAlignment), 0u) << "no room";
}

TEST(DfsWriteRunArithmetic, UsableAlignmentRejectsUnusableBoundaries) {
    EXPECT_EQ(UsableAlignment(kBatchAlignment, kEntryAlignment),
              kBatchAlignment);
    EXPECT_EQ(UsableAlignment(0, kEntryAlignment), 0u) << "boundary off";
    EXPECT_EQ(UsableAlignment(kBatchAlignment, 0), 0u) << "unknown geometry";
    EXPECT_EQ(UsableAlignment(1000, kEntryAlignment), 0u)
        << "not a multiple of the entry alignment";
    EXPECT_EQ(UsableAlignment(kBatchAlignment, 1024 * 1024), 0u)
        << "entry alignment does not divide the boundary";
}

TEST(DfsWriteRunArithmetic, SmallBatchStaysOneRun) {
    const auto objects = EqualObjects(96 * 1024, 10);  // 960 KiB
    const auto runs =
        PlanRuns(objects, UsableAlignment(kBatchAlignment, kEntryAlignment));
    ASSERT_EQ(runs.size(), 1u);
    ExpectFullCoverage(runs, objects);
}

TEST(DfsWriteRunArithmetic, ObjectLargerThanCapSplitsIntoCappedRuns) {
    // Before the cap was applied to a fresh run, a single oversized object was
    // pushed whole into one transfer.
    std::vector<Object> objects{{0, 10 * 1024 * 1024}};
    const auto runs =
        PlanRuns(objects, UsableAlignment(kBatchAlignment, kEntryAlignment));
    ASSERT_EQ(runs.size(), 3u);
    EXPECT_EQ(runs[0].total, kMaxMergedRun);
    EXPECT_EQ(runs[1].total, kMaxMergedRun);
    EXPECT_EQ(runs[2].total, 2 * 1024 * 1024);
    ExpectFullCoverage(runs, objects);
}

TEST(DfsWriteRunArithmetic, StraddlingObjectIsCutOnTheBoundary) {
    // The case this planning exists for: the object that would cross the cap is
    // cut at the batch boundary instead of being pushed whole into the next run.
    // 42 objects fill 4032 KiB; the 43rd would reach 4224 KiB.
    const auto objects = EqualObjects(96 * 1024, 50);
    const auto runs =
        PlanRuns(objects, UsableAlignment(kBatchAlignment, kEntryAlignment));
    ASSERT_EQ(runs.size(), 2u);
    EXPECT_EQ(runs[0].offset + runs[0].total, kMaxMergedRun);
    EXPECT_EQ(runs[0].total % kBatchAlignment, 0u);
    EXPECT_EQ(runs[1].offset % kBatchAlignment, 0u);
    ExpectAlignedExceptLast(runs, kBatchAlignment);
    ExpectFullCoverage(runs, objects);

    // Object 42 must be the one that spans the two runs.
    bool straddles = false;
    for (const auto& run : runs) {
        for (const auto& contribution : run.contributions) {
            if (contribution.position == 42 && run.offset > 0) straddles = true;
        }
    }
    EXPECT_TRUE(straddles);
}

TEST(DfsWriteRunArithmetic, ZeroAlignmentReproducesWholeObjectMerge) {
    const auto objects = EqualObjects(96 * 1024, 120);
    const auto runs = PlanRuns(objects, 0);
    std::vector<int> pieces(objects.size(), 0);
    for (const auto& run : runs) {
        for (const auto& contribution : run.contributions) {
            ++pieces[contribution.position];
        }
    }
    for (size_t i = 0; i < pieces.size(); ++i) {
        EXPECT_EQ(pieces[i], 1) << "object " << i << " was split with "
                                << "alignment disabled";
    }
    ExpectFullCoverage(runs, objects);
}

TEST(DfsWriteRunArithmetic, RunsCoverTheBatchContiguously) {
    const auto objects = EqualObjects(64 * 1024 + kEntryAlignment, 200);
    const auto runs =
        PlanRuns(objects, UsableAlignment(kBatchAlignment, kEntryAlignment));
    uint64_t expected_offset = 0;
    for (const auto& run : runs) {
        EXPECT_EQ(run.offset, expected_offset) << "run offsets must be "
                                                  "contiguous";
        expected_offset += run.total;
    }
    EXPECT_EQ(expected_offset, objects.back().offset + objects.back().size);
    ExpectFullCoverage(runs, objects);
}

TEST(DfsWriteRunArithmetic, ObjectsFillingABoundaryFillTheCap) {
    const auto objects = EqualObjects(kBatchAlignment, 12);  // 6 MiB
    const auto runs =
        PlanRuns(objects, UsableAlignment(kBatchAlignment, kEntryAlignment));
    ASSERT_GE(runs.size(), 1u);
    EXPECT_EQ(runs[0].total, kMaxMergedRun);
    ExpectAlignedExceptLast(runs, kBatchAlignment);
    ExpectFullCoverage(runs, objects);
}

}  // namespace
}  // namespace mooncake
