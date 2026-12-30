#include "driver.h"
#include "jemalloc_status.h"

#include <array>
#include <atomic>
#include <charconv>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <iostream>
#include <map>
#include <mutex>
#include <stdexcept>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>
#else
#include <json/json.h>
#endif

namespace mooncake::moonindex::bench {
namespace {

namespace fs = std::filesystem;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using Ns = std::chrono::nanoseconds;

uint64_t Tick(Clock::time_point time = Clock::now()) {
    return std::chrono::duration_cast<Ns>(time.time_since_epoch()).count();
}

// A local launcher shares CLOCK_MONOTONIC. Remote launchers use Unix ns.
// Take one anchor per process so every gate round-trips exactly and clock
// adjustments cannot change a wait, a latency or the measured scheduling lag.
uint64_t UnixOffset() {
    const auto before = Tick();
    const auto wall = std::chrono::system_clock::now().time_since_epoch();
    const auto midpoint = before + (Tick() - before) / 2;
    return std::chrono::duration_cast<Ns>(wall).count() - midpoint;
}

uint64_t Decimal(std::string_view text) {
    uint64_t value;
    const auto end = text.data() + text.size();
    const auto [pos, error] = std::from_chars(text.data(), end, value);
    if (error != std::errc{} || pos != end) {
        throw std::invalid_argument("expected unsigned integer");
    }
    return value;
}

uint64_t Positive(const Json::Value& run, const char* field,
                  uint64_t limit = UINT64_MAX) {
    const auto& v = run[field];
    if ((v.type() != Json::intValue && v.type() != Json::uintValue) ||
        !v.isUInt64() || !v.asUInt64() || v.asUInt64() > limit) {
        throw std::invalid_argument(std::string("invalid ") + field);
    }
    return v.asUInt64();
}

Json::Value Config(const fs::path& dir) {
    Json::CharReaderBuilder parser;
    Json::CharReaderBuilder::strictMode(&parser.settings_);
    Json::Value run;
    std::ifstream input(dir / "run.json");
    if (!input || !Json::parseFromStream(parser, input, &run, nullptr) ||
        !run.isObject()) {
        throw std::runtime_error("invalid run.json");
    }
    for (auto field : {"root", "cluster", "endpoints"}) {
        if (!run[field].isString() || run[field].asString().empty()) {
            throw std::invalid_argument(std::string("invalid ") + field);
        }
    }
    return run;
}

void Signal(const fs::path& file) {
    if (!std::ofstream(file)) {
        throw std::runtime_error("cannot create " + file.string());
    }
}

uint64_t Wait(const fs::path& gate, uint64_t deadline, uint64_t offset) {
    while (Tick() < deadline) {
        std::ifstream input(gate);
        if (input) {
            std::string text;
            std::getline(input, text);
            const auto start = Decimal(text);
            if (start > offset && start - offset < deadline) {
                return start - offset;
            }
            throw std::runtime_error("invalid start in " + gate.string());
        }
        std::this_thread::sleep_for(5ms);
    }
    throw std::runtime_error("timeout waiting for " + gate.string());
}

struct Io {
    uint64_t calls = 0, bytes = 0, latency_us = 0, failed = 0;
    uint64_t direct = 0, staged = 0, buffered = 0;
};

struct Samples {
    std::vector<RpcSample> rpc;
    std::array<Io, 2> io{};
};

// Completion and I/O callbacks can run outside the requesting worker.
class Recorder final : public RpcObserver {
   public:
    void Begin(uint64_t start, size_t count) {
        std::lock_guard lock(mutex_);
        samples_.rpc.reserve(count * 2);
        start_ = start;
    }

    void Observe(const RpcSample& rpc) override {
        std::lock_guard lock(mutex_);
        if (Tick(rpc.start) < start_) return;
        try {
            samples_.rpc.push_back(rpc);
        } catch (...) {
            // The production channel deliberately swallows observer errors.
            lost_ = true;
        }
    }

    void RecordIo(const FsIoObservation& call) {
        std::lock_guard lock(mutex_);
        if (start_ == UINT64_MAX) return;
        auto& io = samples_.io[call.write];
        ++io.calls;
        io.bytes += call.bytes;
        io.latency_us += call.latency_us;
        io.failed += !call.success;
        io.direct += call.path == FsIoPath::kDirect;
        io.staged += call.path == FsIoPath::kStaged;
        io.buffered += call.path == FsIoPath::kBuffered;
    }

    Samples Finish() {
        std::lock_guard lock(mutex_);
        start_ = UINT64_MAX;
        if (lost_) throw std::runtime_error("incomplete RPC samples");
        return std::exchange(samples_, {});
    }

   private:
    std::mutex mutex_;
    uint64_t start_ = UINT64_MAX;
    bool lost_ = false;
    Samples samples_;
};

struct BatchSample {
    const Request* request;
    uint64_t due, start = 0, latency = 0;
    Result result{};
    bool finished = false;
};

using Method = ClientRpcMethod;
using Outcome = RpcOutcome;
const std::map<Method, const char*> methods{
    {Method::BatchPutStart, "BatchPutStart"},
    {Method::BatchPutEndV2, "BatchPutEndV2"},
    {Method::BatchPutRevokeV2, "BatchPutRevokeV2"},
    {Method::BatchGetReplicaList, "BatchGetReplicaList"},
    {Method::BatchExistKey, "BatchExistKey"},
    {Method::BatchInvalidateDfsBuckets, "BatchInvalidateDfsBuckets"}};
const std::map<Outcome, const char*> outcomes{
    {Outcome::Success, "Success"},
    {Outcome::Miss, "Miss"},
    {Outcome::BatchError, "BatchError"},
    {Outcome::ItemError, "ItemError"},
    {Outcome::Timeout, "Timeout"},
    {Outcome::Disconnected, "Disconnected"},
    {Outcome::InvalidResponse, "InvalidResponse"},
    {Outcome::Throttled, "Throttled"},
    {Outcome::NotSent, "NotSent"}};

void Save(std::ostream& out, const std::string& phase, uint64_t start,
          uint64_t elapsed, const std::vector<BatchSample>& batches,
          const Samples& samples, uint64_t offset) {
    Json::StreamWriterBuilder writer;
    writer["indentation"] = "";
    auto emit = [&](Json::Value& row, const char* kind) {
        row["kind"] = kind;
        row["phase"] = phase;
        out << Json::writeString(writer, row) << '\n';
    };
    Json::Value info;
    info["start_ns"] = start + offset;
    info["clock_offset_ns"] = offset;
    info["elapsed_ns"] = elapsed;
    emit(info, "phase");
    for (const auto& batch : batches) {
        Json::Value row;
        row["id"] = batch.request->id;
        row["op"] = batch.request->op;
        row["start_ns"] = batch.start ? batch.start + offset : 0;
        if (!batch.finished) {
            emit(row, "unfinished");
            continue;
        }
        row["latency_ns"] = batch.latency;
        row["lag_ns"] = batch.start - batch.due;
        const auto& r = batch.result;
        row["ok"] = r.ok;
        row["miss"] = r.miss;
        row["failed"] = r.failed;
        row["bytes"] = r.bytes;
        row["accepted"] = r.accepted;
        row["accepted_ns"] = r.accepted_ns;
        if (r.query_ns) row["query_ns"] = *r.query_ns;
        if (r.dfs_read_ns) row["dfs_read_ns"] = *r.dfs_read_ns;
        if (r.terminal_ns) row["terminal_ns"] = *r.terminal_ns;
        row["error"] = r.error;
        row["detached"] = r.detached;
        emit(row, "batch");
    }
    for (const auto& rpc : samples.rpc) {
        Json::Value row;
        if (rpc.batch_id) row["batch_id"] = *rpc.batch_id;
        row["method"] = methods.at(rpc.method);
        row["outcome"] = outcomes.at(rpc.outcome);
        row["address"] = rpc.address;
        row["epoch"] = FormatServerEpoch(rpc.epoch).value();
        row["start_ns"] = Tick(rpc.start) + offset;
        row["latency_ns"] = rpc.latency.count();
        row["key_count"] = Json::UInt64(rpc.key_count);
        row["status"] = static_cast<int>(rpc.status);
        row["succeeded"] = Json::UInt64(rpc.succeeded);
        row["misses"] = Json::UInt64(rpc.misses);
        row["failed"] = Json::UInt64(rpc.failed);
        emit(row, "rpc");
    }
    for (bool write : {false, true}) {
        Json::Value row;
        const auto& io = samples.io[write];
        row["write"] = write;
        row["calls"] = io.calls;
        row["direct_calls"] = io.direct;
        row["staged_calls"] = io.staged;
        row["buffered_calls"] = io.buffered;
        row["bytes"] = io.bytes;
        row["latency_us"] = io.latency_us;
        row["failed"] = io.failed;
        emit(row, "io");
    }
    out.flush();
}

void RunPhase(Engine& engine, Recorder& recorder, const std::string& phase,
              const std::vector<Request>& requests, uint64_t start,
              uint64_t deadline, uint64_t offset, std::ostream& out) {
    std::vector<BatchSample> batches;
    std::map<size_t, std::vector<size_t>> workers;
    for (const auto& req : requests) {
        if (req.phase != phase) continue;
        if (req.at_us > (deadline - start) / 1000) {
            throw std::runtime_error("request scheduled beyond timeout");
        }
        workers[req.worker].push_back(batches.size());
        batches.push_back({&req, start + req.at_us * 1000});
    }
    recorder.Begin(start, batches.size());
    std::atomic<bool> stopped{false};
    auto worker = [&](const std::vector<size_t>& indices) {
        for (auto index : indices) {
            auto& batch = batches[index];
            std::this_thread::sleep_until(Clock::time_point(Ns(batch.due)));
            if (stopped) return;
            batch.start = Tick();
            if (batch.start >= deadline) {
                throw std::runtime_error("run timeout");
            }
            try {
                batch.result = engine.Run(*batch.request);
            } catch (...) {
                stopped = true;
                throw;
            }
            batch.latency = Tick() - batch.start;
            batch.finished = true;
        }
    };
    std::vector<std::future<void>> tasks;
    for (const auto& [id, indices] : workers) {
        tasks.push_back(
            std::async(std::launch::async, worker, std::cref(indices)));
    }
    // Idle clients also participate in each barrier.
    std::this_thread::sleep_until(Clock::time_point(Ns(start)));
    std::exception_ptr error;
    for (auto& task : tasks) {
        try {
            task.get();
        } catch (...) {
            if (!error) error = std::current_exception();
        }
    }
    const auto elapsed = Tick() - start;
    Save(out, phase, start, elapsed, batches, recorder.Finish(), offset);
    if (error) std::rethrow_exception(error);
    for (const auto& batch : batches) {
        if (batch.result.detached) {
            throw std::runtime_error("incomplete I/O or missing feedback");
        }
        if (phase == "prepare" && batch.result.failed) {
            throw std::runtime_error("prepare failed");
        }
    }
}

std::string LocalAddress(const Json::Value& run, uint64_t client) {
    const auto& addresses = run["client_addresses"];
    if (!addresses.isArray() || addresses.size() != Positive(run, "clients") ||
        client >= addresses.size()) {
        throw std::invalid_argument("invalid client_addresses");
    }
    const auto& value = addresses[static_cast<Json::ArrayIndex>(client)];
    if (!value.isString()) throw std::invalid_argument("invalid address");
    auto address = value.asString();
    const auto sep = address.rfind(':');
    if (!sep || sep == address.npos || address.find('\0') != address.npos ||
        address.find_first_of(" \t\r\n") != address.npos) {
        throw std::invalid_argument("expected client host:port");
    }
    const auto port = Decimal(std::string_view(address).substr(sep + 1));
    if (!port || port > 65535) throw std::invalid_argument("invalid port");
    return address;
}

void Run(const fs::path& dir, uint64_t client) {
    const auto run = Config(dir);
    if (run["status"].asString() != "running") {
        throw std::invalid_argument("use run_benchmark.py to start clients");
    }
    const auto clock = run.get("clock", "monotonic").asString();
    if (clock != "monotonic" && clock != "unix") {
        throw std::invalid_argument("unknown run clock");
    }
    const auto offset = clock == "unix" ? UnixOffset() : 0;
    const auto now = Tick() + offset;
    constexpr uint64_t second = 1'000'000'000;
    const auto timeout =
        Positive(run, "run_timeout_s", (INT64_MAX - now) / second);
    const auto end = Positive(run, "deadline_ns", now + timeout * second);
    if (end <= now) throw std::runtime_error("expired run");
    const auto deadline = end - offset;
    const auto requests =
        ReadRequests((dir / "requests.jsonl").string(), client,
                     Positive(run, "clients"), Positive(run, "workers"));
    const auto ms = Positive(run, "timeout_ms", UINT32_MAX);
    Options cfg{run["root"].asString(),       run["cluster"].asString(),
                run["endpoints"].asString(),  Positive(run, "capacity"),
                Positive(run, "value_bytes"), Positive(run, "buffer_bytes"),
                static_cast<uint32_t>(ms),    Clock::time_point(Ns(deadline))};
    if (clock == "unix") {
        cfg.client_address = LocalAddress(run, client);
        cfg.dfs_write_threads = Positive(run, "dfs_write_threads", UINT32_MAX);
    }
    const auto id = std::to_string(client);
    std::ofstream out;
    out.exceptions(std::ios::failbit | std::ios::badbit);
    const auto samples = dir / ("client-" + id + ".jsonl");
    if (fs::exists(samples)) {
        throw std::runtime_error("client sample file already exists");
    }
    out.open(samples);
    auto recorder = std::make_shared<Recorder>();
    Engine engine(cfg, recorder, [recorder](const FsIoObservation& call) {
        recorder->RecordIo(call);
    });
    for (const std::string phase : {"prepare", "warmup", "measure"}) {
        const auto suffix = phase + "-" + id;
        Signal(dir / ("ready-" + suffix));
        const auto start = Wait(dir / ("go-" + phase), deadline, offset);
        RunPhase(engine, *recorder, phase, requests, start, deadline, offset,
                 out);
        if (Tick() >= deadline) throw std::runtime_error("run timeout");
        Signal(dir / ("done-" + suffix));
    }
    out.close();
}

}  // namespace
}  // namespace mooncake::moonindex::bench

int main(int argc, char** argv) {
    using namespace mooncake::moonindex::bench;
    try {
        if (argc != 3) {
            throw std::invalid_argument(
                "usage: moonindex_benchmark_client RUN_DIR CLIENT_ID");
        }
        const auto allocator = mooncake::JemallocStartupStatus();
        std::clog << "MoonIndex allocator " << allocator << '\n';
        Run(argv[1], Decimal(argv[2]));
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "MoonIndex benchmark: " << e.what() << '\n';
        return 1;
    }
}
