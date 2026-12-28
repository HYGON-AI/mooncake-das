#include "replay.h"

#include <algorithm>
#include <fstream>
#include <memory>
#include <stdexcept>
#include <utility>

#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>
#else
#include <json/json.h>
#endif

#include "moonindex/types.h"

namespace mooncake::moonindex::bench {
namespace {

void Require(bool valid, const char* reason) {
    if (!valid) throw std::runtime_error(reason);
}

uint64_t Number(const Json::Value& value, const char* field,
                uint64_t limit = SIZE_MAX) {
    // JsonCpp also treats integral doubles as UInt64.
    Require(
        (value.type() == Json::intValue || value.type() == Json::uintValue) &&
            value.isUInt64() && value.asUInt64() <= limit,
        field);
    return value.asUInt64();
}

std::string Key(const Json::Value& value) {
    Require(value.isString(), "expected string key");
    auto key = value.asString();
    Require(key.size() >= 16 && key.size() <= kMaxObjectKeyLength &&
                std::all_of(key.begin(), key.end(),
                            [](unsigned char c) { return c < 128; }),
            "invalid key");
    return key;
}

int Phase(const std::string& phase) {
    if (phase == "prepare") return 0;
    if (phase == "warmup") return 1;
    if (phase == "measure") return 2;
    throw std::runtime_error("invalid phase");
}

Request Decode(const Json::Value& row, size_t clients, size_t workers) {
    Require(row.isObject() && row.size() == 9 && row["phase"].isString() &&
                row["op"].isString() && row["keys"].isArray() &&
                !row["keys"].empty() && row["hits"].isArray() &&
                row["hits"].size() == row["keys"].size() &&
                row["route_hints"].isArray(),
            "invalid request fields");
    Request req{};
    req.id = Number(row["id"], "invalid id");
    req.phase = row["phase"].asString();
    req.client = Number(row["client"], "invalid client", clients - 1);
    req.worker = Number(row["worker"], "invalid worker", workers - 1);
    req.at_us = Number(row["at_us"], "invalid at_us", INT64_MAX);
    req.op = row["op"].asString();
    const bool write = req.op == "put" || req.op == "revoke";
    Require((write || req.op == "get" || req.op == "exist") &&
                (req.phase != "prepare" || req.op == "put"),
            "invalid operation");
    for (const auto& key : row["keys"]) req.keys.push_back(Key(key));
    for (const auto& hit : row["hits"]) {
        Require(hit.isBool() && (!write || hit.asBool()), "invalid hit");
        req.hits.push_back(hit.asBool());
    }
    for (const auto& hint : row["route_hints"]) {
        Require(hint.isArray() && hint.size() == 3, "invalid hint");
        req.route_hints.push_back(
            {Key(hint[0]), Number(hint[1], "start"), Number(hint[2], "end")});
    }
    Require(ValidateBatchRouteHints(req.keys, req.route_hints),
            "invalid route windows");
    return req;
}

}  // namespace

std::vector<Request> ReadRequests(const std::string& path, size_t client,
                                  size_t clients, size_t workers) {
    if (client >= clients || !workers) {
        throw std::invalid_argument("invalid client or worker count");
    }
    std::ifstream input(path);
    if (!input) throw std::runtime_error("cannot open " + path);
    Json::CharReaderBuilder builder;
    Json::CharReaderBuilder::strictMode(&builder.settings_);
    std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
    std::vector<Request> requests;
    int last_phase = -1;
    uint64_t id = 0, last_us = 0;
    std::string line;
    while (std::getline(input, line)) {
        try {
            Json::Value row;
            Require(reader->parse(line.data(), line.data() + line.size(), &row,
                                  nullptr),
                    "invalid JSON");
            auto req = Decode(row, clients, workers);
            Require(req.id == id, "nonconsecutive id");
            const auto phase = Phase(req.phase);
            Require(phase >= last_phase, "phase out of order");
            const bool first = phase != last_phase;
            Require(first ? req.at_us == 0 : req.at_us >= last_us,
                    "invalid phase timestamp");
            last_phase = phase;
            last_us = req.at_us;
            if (req.client == client) requests.push_back(std::move(req));
            ++id;
        } catch (const std::exception& e) {
            throw std::runtime_error(path + ":" + std::to_string(id + 1) +
                                     ": " + e.what());
        }
    }
    if (input.bad() || !input.eof()) {
        throw std::runtime_error("cannot read " + path);
    }
    if (last_phase != Phase("measure")) {
        throw std::runtime_error(path + ": missing measure phase");
    }
    return requests;
}

}  // namespace mooncake::moonindex::bench
