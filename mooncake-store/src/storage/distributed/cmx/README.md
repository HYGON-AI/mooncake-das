# CMX Object Storage L4 backend

Select this backend with `MOONCAKE_DFS_FS_ADAPTER=cmx`. Following the same L4
object-replica contract as `kvcs-lowlevel`, Mooncake Master remains the sole
authority for key existence, object size, replica status, and conditional miss
reconciliation, while clients read and write CMX through `CmxObjectStorageAdapter`
and `DistributedStorageBackend` (`DistributedStorageMode::kObjectStorage`).

## Architecture

- `CmxConfig` (`cmx_config.h/.cpp`): loads environment variables (`MOONCAKE_CMX_*`)
  and optional YAML settings (`MOONCAKE_CMX_CONFIG`), including Burst-GIN aligned
  payload limits (`kCmxDefaultMaxValueSize = 64 MiB - 4 KiB`), RDMA/route
  parameters, and batch/timeout bounds.
- `CmxDriver` (`cmx_driver.h`): pure virtual SDK boundary isolating vendor headers
  from Mooncake's public storage path and enabling in-memory `FakeCmxDriver` unit
  testing without CMX-SDK installed.
- `CmxObjectStorageAdapter` (`cmx_object_storage_adapter.h/.cpp`): reversible key
  encoding (`prefix + "mc1:" + hex(logical_key)`), batch request validation, and
  error isolation.
- `CmxCapacityProvider` (`cmx_capacity_provider.h/.cpp`): optional
  `ObjectDfsCapacityProvider` implementation for Master watermark eviction.
- `CmxSdkDriver` (`cmx_sdk_driver.cpp`): conditional SDK binding gated on
  `MOONCAKE_HAVE_CMX_SDK` (builds a `NOT_SUPPORTED` stub when the SDK is absent).
