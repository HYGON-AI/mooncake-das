#include "moonindex/server_cli.h"

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cstdlib>
#include <exception>
#include <map>
#include <optional>
#include <ostream>
#include <sstream>
#include <string>
#include <vector>

#include <asio/ip/address.hpp>
#include <json/json.h>
#include <ylt/coro_http/coro_http_client.hpp>

#include "moonindex/server_settings.h"

namespace mooncake::moonindex {
namespace {

using Args = std::map<std::string_view, std::string_view>;
using Row = std::array<std::string, 8>;
const std::string default_addr =
    "127.0.0.1:" + std::to_string(kDefaultHttpPort);

const std::string help = R"(Usage:
  moonindex_server cli --command=list_params [--addr=IP:PORT] [--pretty=true]
  moonindex_server cli --command=update_params --name=NAME [--value=VALUE]
                       [--addr=IP:PORT] [--pretty=true]

Common options:
  --addr     HTTP endpoint (default )" +
                         default_addr + R"()
  --help     Print this help without contacting a server
  --pretty   true or false (default false). Print a table for list_params
             and indented JSON for update_params.

Use a dynamic NAME from list_params. Omit --value to reset to the built-in
default. An explicit empty value is not a reset.
Changes last until restart. The server never rewrites the config file.
)";

int Fail(std::ostream& error, const std::string& message) {
    Json::Value result;
    result["error"] = message;
    Json::StreamWriterBuilder writer;
    writer["indentation"] = "";
    error << Json::writeString(writer, result) << '\n';
    return EXIT_FAILURE;
}

bool ValidEndpoint(std::string_view address) {
    const auto split = address.rfind(':');
    if (!split || split == address.npos || split + 1 == address.size()) {
        return false;
    }
    auto host = address.substr(0, split);
    const auto port = address.substr(split + 1);
    const bool bracketed = host.front() == '[' && host.back() == ']';
    if (bracketed) host = host.substr(1, host.size() - 2);
    asio::error_code ec;
    const auto ip = asio::ip::make_address(std::string(host), ec);
    if (ec || bracketed != ip.is_v6() || ip.is_unspecified() ||
        host.find('%') != host.npos) {
        return false;
    }
    uint16_t number = 0;
    const auto* end = port.data() + port.size();
    auto parsed = std::from_chars(port.data(), end, number);
    return parsed.ec == std::errc{} && parsed.ptr == end && number > 0;
}

std::string Cell(const Json::Value& v) {
    if (v.isNull()) return "unset";
    auto s = v.asString();
    if (s.empty()) return "\"\"";
    for (char& c : s) {
        if (static_cast<unsigned char>(c) < 32 || c == 127) c = '?';
    }
    return s;
}

void Table(const Json::Value& params, std::ostream& out) {
    std::vector<Row> rows{{"NAME", "VALUE", "DEFAULT", "FLAG/ENV", "DYNAMIC",
                           "UNIT", "TYPE", "DESCRIPTION"}};
    for (const auto& p : params) {
        rows.push_back({Cell(p["name"]), Cell(p["value"]), Cell(p["default"]),
                        Cell(p["flag"].isNull() ? p["env"] : p["flag"]),
                        p["dynamic"].asBool() ? "yes" : "no", Cell(p["unit"]),
                        Cell(p["type"]), Cell(p["description"])});
    }
    std::array<size_t, 8> widths{};
    for (const auto& row : rows) {
        for (size_t i = 0; i < row.size(); ++i) {
            widths[i] = std::max(widths[i], row[i].size());
        }
    }
    for (const auto& row : rows) {
        for (size_t i = 0; i < row.size(); ++i) {
            if (i) out << "  ";
            out << row[i];
            if (i + 1 < row.size()) {
                out << std::string(widths[i] - row[i].size(), ' ');
            }
        }
        out << '\n';
        if (&row == &rows.front()) {
            for (size_t i = 0; i < widths.size(); ++i) {
                if (i) out << "  ";
                out << std::string(widths[i], '-');
            }
            out << '\n';
        }
    }
}

int Execute(Args& args, std::ostream& out, std::ostream& error) {
    const bool update = args["command"] == "update_params";
    if (!update && args["command"] != "list_params") {
        return Fail(error, "expected --command=list_params or update_params");
    }
    if (args.contains("pretty") && args["pretty"] != "true" &&
        args["pretty"] != "false") {
        return Fail(error, "--pretty expects true or false");
    }
    const bool pretty = args["pretty"] == "true";
    const auto addr = args.contains("addr") ? args["addr"] : default_addr;
    if (!ValidEndpoint(addr)) {
        return Fail(error, "--addr expects IP:PORT or [IPv6]:PORT");
    }

    std::string body;
    if (update) {
        if (args["name"].empty()) return Fail(error, "missing --name");
        std::optional<std::string_view> value;
        if (args.contains("value")) value = args["value"];
        auto edit = EncodeParamEdit(args["name"], value);
        if (edit.status != 200) {
            error << edit.body << '\n';
            return EXIT_FAILURE;
        }
        body = std::move(edit.body);
    } else if (args.contains("name") || args.contains("value")) {
        return Fail(error, "--name and --value require update_params");
    }
    using namespace std::chrono_literals;
    const auto url = "http://" + std::string(addr);
    coro_http::coro_http_client client;
    client.set_conn_timeout(3s);
    client.set_req_timeout(5s);
    client.set_max_http_body_size(1024 * 1024);
    const auto reply =
        update ? client.post(url + "/update_params", std::move(body),
                             coro_http::req_content_type::json)
               : client.get(url + "/list_params");
    if (reply.net_err) {
        return Fail(error, "HTTP request failed: " + reply.net_err.message());
    }
    Json::Value result;
    std::istringstream input{std::string(reply.resp_body)};
    Json::CharReaderBuilder reader;
    reader["failIfExtra"] = true;
    if (!Json::parseFromStream(reader, input, &result, nullptr) ||
        !result.isObject()) {
        return Fail(error, "invalid response from server");
    }
    if (reply.status != 200) {
        return Fail(error, result.get("error", "request failed").asString());
    }
    if (!update && !result["parameters"].isArray()) {
        return Fail(error, "missing parameters in response");
    }
    if (pretty && !update) {
        Table(result["parameters"], out);
    } else {
        Json::StreamWriterBuilder writer;
        writer["indentation"] = pretty ? "  " : "";
        out << Json::writeString(writer, result) << '\n';
    }
    return EXIT_SUCCESS;
}

}  // namespace

int RunServerCli(int argc, char* argv[], std::ostream& out,
                 std::ostream& error) {
    Args args;
    for (int i = 0; i < argc; ++i) {
        const std::string_view arg(argv[i]);
        if (arg == "--help") {
            out << help;
            return EXIT_SUCCESS;
        }
        const auto sep = arg.find('=');
        if (!arg.starts_with("--") || sep == arg.npos) {
            return Fail(error, "expected --option=value or --help");
        }
        const auto key = arg.substr(2, sep - 2);
        if (key != "command" && key != "addr" && key != "pretty" &&
            key != "name" && key != "value") {
            return Fail(error, "unknown CLI option");
        }
        if (!args.emplace(key, arg.substr(sep + 1)).second) {
            return Fail(error, "duplicate CLI option");
        }
    }
    try {
        return Execute(args, out, error);
    } catch (const std::exception&) {
        return Fail(error, "parameter command failed");
    }
}

}  // namespace mooncake::moonindex
