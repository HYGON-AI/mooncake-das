// Contract tests for the public side of the extension loader.
//
// DfeProvider is a process-wide singleton, so each scenario runs in a forked
// child: the parent never touches the provider, and every child starts from an
// unloaded state with its own environment.

#include <glog/logging.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cstdlib>
#include <string>
#include <vector>

#include "ext/dfe_loader.h"
#include "gtest/gtest.h"

#ifndef FAKE_DFE_PROVIDER_DIR
#error "FAKE_DFE_PROVIDER_DIR must point at the fake provider built by CMake"
#endif

namespace {

using mooncake::ext::DfeProvider;

#define CHILD_CHECK(condition)          \
    do {                                \
        if (!(condition)) {             \
            ::_exit(__LINE__);          \
        }                               \
    } while (0)

void PrepareEnv() {
    ::unsetenv("MOONCAKE_EXT_DIR");
    ::unsetenv("FAKE_DFE_BAD_ABI");
    ::unsetenv("FAKE_DFE_BAD_INIT");
    ::unsetenv("FAKE_DFE_NO_INITIALIZE");
    ::unsetenv("FAKE_DFE_PROBE");
    ::unsetenv("MOONCAKE_ENABLE_EXT");
}

// Runs `body` in a child process. Returns the child's exit status.
int RunInChild(void (*body)()) {
    const pid_t pid = ::fork();
    if (pid == 0) {
        body();
        ::_exit(0);
    }
    int status = 0;
    ::waitpid(pid, &status, 0);
    if (WIFEXITED(status)) return WEXITSTATUS(status);
    return -1;
}

const DfeProvider& LoadAndCheckLogs() {
    FLAGS_minloglevel = google::GLOG_INFO;
    ::testing::internal::CaptureStderr();
    const DfeProvider& provider = DfeProvider::Instance();
    const auto logs = ::testing::internal::GetCapturedStderr();
    const auto pid = " pid=" + std::to_string(::getpid());
    const auto start = logs.find("dfe_provider=");
    CHILD_CHECK(start != std::string::npos);
    const auto status = logs.substr(start, logs.find('\n', start) - start);
    CHILD_CHECK(status.ends_with(pid));
    if (provider.available()) {
        CHILD_CHECK(logs.find("[private-ext] fake provider initialized" + pid +
                              "\n") != std::string::npos);
    }
    return provider;
}

// Exercises every helper the public side may call when a real provider loads.
void LoadedScenario() {
    PrepareEnv();
    const DfeProvider& provider = LoadAndCheckLogs();
    CHILD_CHECK(provider.available());
    CHILD_CHECK(provider.state() == "loaded");

    // io_batch must reach the provider and report the exact byte count.
    std::vector<char> a(4096, '\xAA');
    std::vector<char> b(4096, '\xAA');
    mooncake_ext_iovec iovecs[2] = {{a.data(), a.size()}, {b.data(), b.size()}};
    mooncake_ext_io_request request{};
    request.fd = -1;
    request.offset = 2 * 4096;
    request.total_size = a.size() + b.size();
    request.op = MOONCAKE_EXT_IO_READ;
    request.direct_io = 0;
    request.mergeable = 1;
    request.worker_count = 0;
    request.iovecs = iovecs;
    request.iovec_count = 2;
    mooncake_ext_io_result result{};
    CHILD_CHECK(provider.IoBatch(&request, &result, 1));
    CHILD_CHECK(result.status == MOONCAKE_EXT_STATUS_OK);
    CHILD_CHECK(result.bytes_done == request.total_size);
    CHILD_CHECK(a[0] == '\x02' && a[4095] == '\x02');
    CHILD_CHECK(b[0] == '\x02' && b[4095] == '\x02');

    // The placement hook returns the provider's boundary and a fit verdict.
    uint64_t offset = 0;
    uint64_t alignment = 0;
    bool fits = false;
    CHILD_CHECK(provider.AlignBatchOffset(1000, 1u << 20, 4096, &offset,
                                          &alignment, &fits));
    CHILD_CHECK(offset == 65536);
    CHILD_CHECK(alignment == 65536);
    CHILD_CHECK(fits);
    CHILD_CHECK(provider.AlignBatchOffset((1u << 20) - 8192, 1u << 20, 4096,
                                          &offset, &alignment, &fits));
    CHILD_CHECK(!fits);

    // Bucket lifecycle hooks forward the provider status verbatim.
    CHILD_CHECK(provider.PrepareBucketWrite(0, 1u << 20, "/tmp") ==
                MOONCAKE_EXT_STATUS_OK);
    CHILD_CHECK(provider.PrepareBucketWrite(-1, 1u << 20, "/tmp") ==
                MOONCAKE_EXT_STATUS_INVALID_ARGUMENT);
    CHILD_CHECK(provider.SealBucket("bucket") == MOONCAKE_EXT_STATUS_OK);

    // Bucket lifecycle hooks forward the provider status verbatim.
}

// A legacy override must not load a provider when the package has none.
void AbsentScenario() {
    PrepareEnv();
    ::setenv("MOONCAKE_EXT_DIR", FAKE_DFE_PROVIDER_DIR, 1);
    const DfeProvider& provider = LoadAndCheckLogs();
    CHILD_CHECK(!provider.available());
    CHILD_CHECK(provider.state() == "absent");

    mooncake_ext_io_request request{};
    mooncake_ext_io_result result{};
    mooncake_ext_iovec iovec{};
    request.iovecs = &iovec;
    request.iovec_count = 1;
    CHILD_CHECK(!provider.IoBatch(&request, &result, 1));

    uint64_t offset = 0;
    uint64_t alignment = 0;
    bool fits = false;
    CHILD_CHECK(!provider.AlignBatchOffset(0, 1u << 20, 4096, &offset,
                                           &alignment, &fits));
    CHILD_CHECK(provider.PrepareBucketWrite(0, 1u << 20, "/tmp") ==
                MOONCAKE_EXT_STATUS_UNAVAILABLE);
    CHILD_CHECK(provider.SealBucket("bucket") ==
                MOONCAKE_EXT_STATUS_UNAVAILABLE);
}

// initialize() rejecting the configuration must disable the provider without
// publishing it, so the caller keeps its baseline behavior.
void InvalidConfigurationScenario() {
    PrepareEnv();
    ::setenv("FAKE_DFE_BAD_INIT", "1", 1);
    const DfeProvider& provider = LoadAndCheckLogs();
    CHILD_CHECK(!provider.available());
    CHILD_CHECK(provider.state() == "invalid_configuration");

    mooncake_ext_io_request request{};
    mooncake_ext_io_result result{};
    mooncake_ext_iovec iovec{};
    request.iovecs = &iovec;
    request.iovec_count = 1;
    CHILD_CHECK(!provider.IoBatch(&request, &result, 1));
}

// The host must forward its environment through the ABI getter, not only
// through the provider's own getenv: the fake echoes a variable back and fails
// initialization when the value it sees differs.
void EnvironmentForwardedScenario() {
    PrepareEnv();
    ::setenv("FAKE_DFE_PROBE", "forwarded-value", 1);
    const DfeProvider& provider = LoadAndCheckLogs();
    CHILD_CHECK(provider.available());
    CHILD_CHECK(provider.state() == "loaded");
}

// A provider that handshakes but leaves a required callback unset must be
// rejected as missing_required_callback rather than used with a null slot.
void MissingRequiredCallbackScenario() {
    PrepareEnv();
    ::setenv("FAKE_DFE_NO_INITIALIZE", "1", 1);
    const DfeProvider& provider = LoadAndCheckLogs();
    CHILD_CHECK(!provider.available());
    CHILD_CHECK(provider.state() == "abi_mismatch");
    CHILD_CHECK(provider.detail() == "missing_required_callback");
}

void DisabledScenario() {
    PrepareEnv();
    ::setenv("MOONCAKE_ENABLE_EXT", "0", 1);
    const DfeProvider& provider = LoadAndCheckLogs();
    CHILD_CHECK(!provider.available());
    CHILD_CHECK(provider.state() == "disabled");
}

void AbiMismatchScenario() {
    PrepareEnv();
    ::setenv("FAKE_DFE_BAD_ABI", "1", 1);
    const DfeProvider& provider = LoadAndCheckLogs();
    CHILD_CHECK(!provider.available());
    CHILD_CHECK(provider.state() == "abi_mismatch");
}

TEST(ExtensionLoaderTest, LoadedProviderSatisfiesContract) {
    EXPECT_EQ(RunInChild(&LoadedScenario), 0);
}

TEST(ExtensionLoaderTest, MissingLibraryFallsBackCleanly) {
    EXPECT_EQ(RunInChild(&AbsentScenario), 0);
}

TEST(ExtensionLoaderTest, InvalidConfigurationDisablesProvider) {
    EXPECT_EQ(RunInChild(&InvalidConfigurationScenario), 0);
}

TEST(ExtensionLoaderTest, EnvironmentIsForwardedToProvider) {
    EXPECT_EQ(RunInChild(&EnvironmentForwardedScenario), 0);
}

TEST(ExtensionLoaderTest, MissingRequiredCallbackIsRejected) {
    EXPECT_EQ(RunInChild(&MissingRequiredCallbackScenario), 0);
}

TEST(ExtensionLoaderTest, DisabledByEnvironment) {
    EXPECT_EQ(RunInChild(&DisabledScenario), 0);
}

TEST(ExtensionLoaderTest, AbiMismatchIsRejected) {
    EXPECT_EQ(RunInChild(&AbiMismatchScenario), 0);
}

}  // namespace
