#pragma once

#include <cstdint>

namespace mooncake {

/**
 * @brief Boundary arithmetic for merging DFS bucket writes into runs.
 *
 * A merged run is capped so that one syscall round trip never spans an unbounded
 * amount of data or a very long latency. On the write path a run additionally
 * ends on a batch boundary whenever one is reachable under the cap: the master
 * may align the first object of each BatchPut to `bucket_batch_alignment`, and
 * ending the run there stops two adjacent runs of the same batch from sharing
 * a filesystem range-lock unit.
 *
 * Both rules are pure arithmetic that is easy to get subtly wrong, so they live
 * here where the backend can share one implementation.
 */
namespace dfs_write_run {

// Bound one merged run. Larger batches become a few contiguous runs rather than
// one oversized transfer. This is the write-run cap; it is separate from the
// batch boundary, which defaults to 512 KiB.
inline constexpr uint64_t kMaxMergedRun = 4ULL * 1024 * 1024;

/**
 * @brief Largest multiple of `alignment` that still fits the merge cap.
 *
 * A validated batch boundary is always a power-of-two multiple of the entry
 * alignment, so in production this either divides the cap exactly or exceeds it
 * (returning the full cap); `run_capacity` is therefore always the cap itself.
 * The floor branch only matters for callers that pass an unvalidated value.
 */
inline uint64_t RunCapacity(uint64_t alignment) {
    if (alignment == 0 || alignment > kMaxMergedRun) return kMaxMergedRun;
    const uint64_t aligned = kMaxMergedRun - (kMaxMergedRun % alignment);
    return aligned == 0 ? kMaxMergedRun : aligned;
}

/**
 * @brief Largest aligned end reachable from a run that currently ends at `end`,
 * within `room` more bytes.
 *
 * Used both when appending to an existing run and when sizing a new one, so a
 * run always ends on an absolute file-offset boundary even when the group
 * itself started off-boundary. Returns 0 when no boundary is reachable within
 * `room`, or when alignment is off; the caller then falls back to filling the
 * cap, which is the pre-change behaviour.
 */
inline uint64_t CutToBoundary(uint64_t end, uint64_t room,
                              uint64_t alignment) {
    if (alignment == 0 || room == 0) return 0;
    const uint64_t max_end = end + room;
    const uint64_t aligned_end = max_end - (max_end % alignment);
    if (aligned_end <= end) return 0;
    return aligned_end - end;
}

}  // namespace dfs_write_run
}  // namespace mooncake
