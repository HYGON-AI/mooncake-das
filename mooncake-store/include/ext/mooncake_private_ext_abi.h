#pragma once

/**
 * @brief C ABI shared between the public tree and the private extension
 *        shared objects.
 *
 * The public tree only describes the shape of the data that crosses the
 * boundary. No algorithm, threshold, or tuning constant of the private
 * optimization belongs here: the provider owns every such decision.
 *
 * Two independent providers exist:
 *   - libmooncake_dfe.so.1 (DFS data-plane extension, pure POSIX, no device
 *     runtime). Loaded by client and, for the batch-placement hook, the master.
 *   - libmooncake_ahe.so.1 (accelerator host-to-device extension, links HIP).
 *     Loaded by the client only.
 *
 * Both use the same handshake: the public side fills abi_version and
 * struct_size, calls the exported entry point, and the provider fills the
 * remaining fields (user_data plus function pointers). A provider returns
 * MOONCAKE_EXT_STATUS_INVALID_ARGUMENT when the two sides disagree, and the
 * public side then keeps its own baseline behavior.
 */

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define MOONCAKE_DFE_ABI_VERSION 7u
#define MOONCAKE_AHE_ABI_VERSION 1u

enum {
    MOONCAKE_EXT_STATUS_OK = 0,
    MOONCAKE_EXT_STATUS_UNAVAILABLE = 1,
    MOONCAKE_EXT_STATUS_INVALID_ARGUMENT = 2,
    MOONCAKE_EXT_STATUS_IO_ERROR = 3,
    MOONCAKE_EXT_STATUS_NOT_SUPPORTED = 4,
    MOONCAKE_EXT_STATUS_NO_SPACE = 5,
    /* The provider was asked to act but its feature is switched off by
     * configuration. Distinct from NOT_SUPPORTED so the caller logs the real
     * reason instead of reporting an unsupported filesystem. */
    MOONCAKE_EXT_STATUS_DISABLED = 6,
};

typedef struct mooncake_ext_iovec {
    void* base;
    uint64_t length;
} mooncake_ext_iovec;

typedef enum mooncake_ext_io_op {
    MOONCAKE_EXT_IO_READ = 0,
    MOONCAKE_EXT_IO_WRITE = 1,
} mooncake_ext_io_op;

typedef int (*mooncake_ext_io_executor)(
    void* context, int64_t fd, mooncake_ext_iovec* iovecs,
    uint64_t iovec_count, uint64_t offset, uint64_t total_size,
    uint32_t op, uint32_t direct_io, uint64_t* bytes_done,
    int32_t* error_code);

/**
 * One logical I/O transfer. The public side always owns the buffers addressed
 * by `iovecs`; the provider must not retain any pointer after `io_batch`
 * returns. `offset` is the file offset of the first byte of `iovecs[0]`.
 *
 * When an executor is supplied, it owns the adapter-side direct-I/O handling.
 * The provider rejects direct runs whose offset or total size is not aligned to
 * its direct-I/O block before invoking the executor; the public side then
 * retries the affected request through adapter fallback. The provider forwards
 * the direct_io flag for aligned runs.
 *
 * When `executor` is non-null, every physical run derived from this request is
 * executed through that callback instead of provider-owned POSIX I/O. The
 * callback and `executor_context` are synchronous: the provider must not retain
 * either pointer, and all callback calls must finish before `io_batch` returns.
 * The callback may run concurrently on multiple read workers, must not throw,
 * and must not re-enter `io_batch`. The public owner must keep the context,
 * adapter and buffers alive until that return. Requests with equal executor and
 * context may be merged together.
 * The executor returns `MOONCAKE_EXT_STATUS_OK` only when `bytes_done` equals
 * `total_size`; any other byte count is a failed physical run.
 *
 * The public Store always sets `executor` and `executor_context`; the
 * provider-owned POSIX branch that runs when both are null exists only for
 * provider-side self-tests. Do not use it as a production fallback: it bypasses
 * the public adapter, so it loses both the adapter-level I/O metrics the
 * `IoScope` emits and the adapter's own direct-I/O bounce handling.
 *
 * `mergeable` tells the provider that this transfer may be coalesced with an
 * adjacent one that shares `fd` and a contiguous byte range. `worker_count` is
 * the caller's upper bound on parallelism for one call; zero means "provider
 * default".
 */
typedef struct mooncake_ext_io_request {
    int64_t fd;
    uint64_t offset;
    uint64_t total_size;
    uint32_t op;
    uint32_t direct_io;
    uint32_t mergeable;
    uint32_t worker_count;
    mooncake_ext_iovec* iovecs;
    uint64_t iovec_count;
    /* Public-side executor for each physical run. The public Store always
     * sets it; leaving it null selects the provider-owned POSIX branch that
     * exists for provider-side self-tests. */
    mooncake_ext_io_executor executor;
    void* executor_context;
    uint64_t reserved;
} mooncake_ext_io_request;

typedef struct mooncake_ext_io_result {
    int32_t status;
    /* Error code from the provider or public executor; it may be synthesized
     * for adapter-level mappings such as ENOENT/EOPNOTSUPP. */
    int32_t error_code;
    uint64_t bytes_done;
} mooncake_ext_io_result;

/**
 * Public-side raw environment accessor. The provider owns parsing, validation,
 * defaults, and diagnostics for its private-only variables. The pointer is
 * valid only during the initialization call.
 *
 * `log` is the only diagnostics channel back into the host; a null `log` means
 * the provider must stay silent. `get` returning null means "not set", which is
 * distinct from "set to an invalid value"; the provider reports the latter
 * through `log` and keeps its own default.
 */
/* Diagnostics levels passed to mooncake_ext_log. */
enum {
    MOONCAKE_EXT_LOG_INFO = 0,
    MOONCAKE_EXT_LOG_WARNING = 1,
    MOONCAKE_EXT_LOG_ERROR = 2,
};

typedef const char* (*mooncake_ext_env_get)(void* context, const char* name);
typedef void (*mooncake_ext_log)(void* context, uint32_t level,
                                 const char* message);

/**
 * The host passes this struct by pointer during `initialize` only.
 *
 * It carries no `struct_size`, so any change to its layout (including appending
 * a field) also requires bumping MOONCAKE_DFE_ABI_VERSION; the top-level struct
 * size alone cannot detect a mismatch here.
 */
typedef struct mooncake_ext_env {
    mooncake_ext_env_get get;
    mooncake_ext_log log;
    void* context;
} mooncake_ext_env;

/**
 * Provider-owned configuration initialized once after the ABI handshake.
 *
 * The caller must invoke `initialize` exactly once, after a successful
 * handshake and before any other callback. It must not be called concurrently
 * with itself. The provider must copy whatever it needs; neither the env
 * struct nor the pointers it carries stay valid after the call returns.
 *
 * The provider returns OK when the configuration it will actually use is
 * established (its own defaults included) and INVALID_ARGUMENT when the
 * handshake or the environment it was given is unusable; the caller then
 * disables the whole extension and keeps its baseline behavior. Until
 * `initialize` succeeds, the provider's other callbacks must return
 * MOONCAKE_EXT_STATUS_UNAVAILABLE rather than acting on uninitialized defaults.
 */
typedef int (*mooncake_ext_initialize)(void* user_data,
                                       const mooncake_ext_env* env);

/**
 * @brief DFS data-plane extension.
 *
 * The provider must implement the complete DFS data-plane contract exposed by
 * this ABI. Optional behavior is selected by the provider's status returns;
 * a loader must reject an extension with any required function pointer unset.
 *
 * New callbacks are only ever appended to this struct. The loader fills in the
 * abi_version and struct_size it compiled against; the provider compares both
 * exactly before publishing itself, so a provider built against a different
 * layout is rejected instead of being called with a shifted pointer.
 */
typedef struct mooncake_dfe_ext {
    uint32_t abi_version;
    uint32_t struct_size;
    void* user_data;

    /** Initialize and validate provider-owned environment configuration. */
    mooncake_ext_initialize initialize;

    /** Batched read/write. `requests[i].op` selects the direction. */
    int (*io_batch)(void* user_data, const mooncake_ext_io_request* requests,
                    mooncake_ext_io_result* results, size_t request_count);

    /**
     * Choose the start offset of one batch inside a bucket.
     *
     * @param append_offset current append offset inside the bucket
     * @param capacity      bucket capacity in bytes
     * @param object_size   bytes this allocation needs
     * @param out_offset    chosen start offset
     * @param out_alignment alignment the caller must pass when it asks for a
     *                      replacement bucket; zero means "no alignment"
     * @param fits          non-zero when out_offset + object_size fits
     * @return MOONCAKE_EXT_STATUS_OK on success
     */
    int (*align_batch_offset)(void* user_data, uint64_t append_offset,
                              uint64_t capacity, uint64_t object_size,
                              uint64_t* out_offset, uint64_t* out_alignment,
                              uint32_t* fits);

    /**
     * Prepare one bucket write handle.
     *
     * The public caller selects this optimization from its local adapter and
     * runtime configuration. The provider performs the ioctl and returns the
     * result; `dfs_root` is retained for ABI compatibility and provider-local
     * checks. Returns OK when the fd was configured, NOT_SUPPORTED/DISABLED
     * when the baseline write path must be used, and IO_ERROR for a hard fd
     * error. On failure the provider must leave the fd's write context
     * unchanged.
     */
    int (*prepare_bucket_write)(void* user_data, int fd,
                                uint64_t max_write_bytes,
                                const char* dfs_root);

    /**
     * Notify the provider that a bucket was sealed. Returns OK when the
     * notification completed, NOT_SUPPORTED/DISABLED/UNAVAILABLE when this
     * capability should be disabled, and IO_ERROR for a per-bucket failure.
     */
    int (*seal_bucket)(void* user_data, const char* bucket_path);

} mooncake_dfe_ext;

/**
 * @brief Accelerator host-to-device extension.
 *
 * The provider owns the returned handle and every pointer produced by
 * `alloc_mapped`; the public side must only pass them back to this provider.
 */
typedef struct mooncake_ahe_copy_range {
    const void* src;
    /**
     * Device-visible alias of `src` when it is mapped host memory, or NULL for
     * ordinary pinned memory. A batch that contains a NULL alias is copied
     * with plain DMA instead of a scatter kernel.
     */
    const void* src_device;
    uint64_t dst;
    uint64_t size;
} mooncake_ahe_copy_range;

typedef struct mooncake_ahe_ext {
    uint32_t abi_version;
    uint32_t struct_size;
    void* user_data;

    /** Create a submit handle for one device ordinal, or NULL on failure. */
    void* (*create)(void* user_data, int device_ordinal, uint32_t stream_count);
    /**
     * Queue ranges on the stream selected by `stream_key`. Ranges sharing a
     * key keep their submission order.
     */
    int (*submit)(void* user_data, void* handle,
                  const mooncake_ahe_copy_range* ranges, size_t range_count,
                  uint32_t stream_key);
    /** Wait for every queued range of `handle` to complete. */
    int (*sync)(void* user_data, void* handle);
    void (*destroy)(void* user_data, void* handle);

    /** Allocate host (mapped pinned) memory plus its device alias. */
    int (*alloc_mapped)(void* user_data, int device_ordinal, uint64_t size,
                        void** host_ptr, void** device_ptr);
    void (*free_mapped)(void* user_data, void* host_ptr);
} mooncake_ahe_ext;

int mooncake_dfe_extension_get(mooncake_dfe_ext* extension);
int mooncake_ahe_extension_get(mooncake_ahe_ext* extension);

#ifdef __cplusplus
}  // extern "C"
#endif
