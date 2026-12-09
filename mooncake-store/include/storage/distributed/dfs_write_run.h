#pragma once

#include <cstdint>

namespace mooncake {

/**
 * @brief Boundary arithmetic for merging DFS bucket writes into runs.
 *
 * A merged run is capped so that one syscall round trip never pins a large
 * temporary buffer or a long latency. On the write path a run is additionally
 * expected to end on a batch boundary: the master may align the first object of
 * each BatchPut to `bucket_batch_alignment`, and ending the run there keeps a
 * single write inside one filesystem range-lock unit.
 *
 * Both rules are pure arithmetic that is easy to get subtly wrong, so they live
 * here where the backend and its unit test share one implementation.
 */
namespace dfs_write_run {

// Bound one merged run so a single syscall round trip never pins a large
// temporary buffer or a long latency. Larger batches become a few contiguous
// runs rather than one oversized transfer.
inline constexpr uint64_t kMaxMergedRun = 4ULL * 1024 * 1024;

/**
 * @brief Largest multiple of `alignment` that still fits the merge cap.
 *
 * An alignment that does not divide the cap evenly, or that exceeds it, keeps
 * the full cap so a run can always make progress.
 */
inline uint64_t RunCapacity(uint64_t alignment) {
    if (alignment == 0 || alignment > kMaxMergedRun) return kMaxMergedRun;
    const uint64_t aligned = kMaxMergedRun - (kMaxMergedRun % alignment);
    return aligned == 0 ? kMaxMergedRun : aligned;
}

/**
 * @brief Bytes to move into a run that currently ends at `end`, out of the
 * `room` bytes still available under the cap.
 *
 * The run grows to the largest batch boundary that fits, so it ends aligned and
 * the request's tail starts one too. Returns 0 when no boundary is reachable
 * without crossing the cap, or when alignment is off; the caller then starts a
 * fresh run, which is the pre-change behaviour.
 */
inline uint64_t CutToBoundary(uint64_t end, uint64_t room,
                              uint64_t alignment) {
    if (alignment == 0 || room == 0) return 0;
    const uint64_t max_end = end + room;
    const uint64_t aligned_end = max_end - (max_end % alignment);
    if (aligned_end <= end) return 0;
    return aligned_end - end;
}

/**
 * @brief Reject a batch boundary the bucket entry layout cannot honour.
 *
 * Entries start on a multiple of the entry alignment, so a boundary that is not
 * also a multiple of it can never be reached from an entry start. Returning 0
 * disables cutting, which restores the whole-object merge.
 *
 * @param entry_alignment The configured bucket entry alignment; 0 means the
 *        geometry is unknown and no boundary is trusted.
 */
inline uint64_t UsableAlignment(uint64_t alignment, uint64_t entry_alignment) {
    if (alignment == 0 || entry_alignment == 0) return 0;
    return alignment % entry_alignment == 0 ? alignment : 0;
}

}  // namespace dfs_write_run
}  // namespace mooncake
