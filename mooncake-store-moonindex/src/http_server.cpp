#include "moonindex/http_server.h"

#include <exception>
#include <utility>

#include <glog/logging.h>
#include <ylt/coro_http/coro_http_server.hpp>

namespace mooncake::moonindex {

struct HttpServer::Impl {
    coro_http::coro_http_server http;
    explicit Impl(const ServerOptions& options)
        : http(options.metrics_threads, options.metrics_port,
               options.metrics_host) {}

    void RegisterMetrics(Scrape scrape) {
        using namespace coro_http;
        const auto handler = [scrape = std::move(scrape)](bool summary) {
            return [scrape, summary](coro_http_request&,
                                     coro_http_response& resp) {
                resp.add_header("Content-Type", "text/plain; version=0.0.4");
                resp.set_status_and_content(status_type::ok, scrape(summary));
            };
        };
        http.set_http_handler<GET>("/metrics", handler(false));
        http.set_http_handler<GET>("/metrics/summary", handler(true));
    }

    void RegisterManagement(ServerSettings& settings, Healthy healthy) {
        using namespace coro_http;
        http.set_http_handler<GET>(
            "/health", [healthy](coro_http_request&, coro_http_response& r) {
                const bool ok = healthy();
                r.add_header("Content-Type", "text/plain; charset=utf-8");
                r.set_status_and_content(
                    ok ? status_type::ok : status_type::service_unavailable,
                    ok ? "OK\n" : "NOT READY\n");
            });
        auto handler = [&](bool write) {
            return [write, &settings, healthy](coro_http_request& req,
                                               coro_http_response& resp) {
                resp.add_header("Content-Type", "application/json");
                resp.add_header("Cache-Control", "no-store");
                if (write && !healthy()) {
                    resp.set_status_and_content(
                        status_type::service_unavailable,
                        R"({"error":"not ready"})");
                    return;
                }
                auto reply =
                    write
                        ? settings.UpdateParams(
                              req.get_body(), req.get_header_value("If-Match"))
                        : settings.ListParams(req.get_query_value("name"));
                if (!reply.etag.empty()) resp.add_header("ETag", reply.etag);
                resp.set_status_and_content(
                    static_cast<status_type>(reply.status),
                    std::move(reply.body));
            };
        };
        http.set_http_handler<GET>("/config", handler(false));
        http.set_http_handler<POST>("/config", handler(true));
        http.set_http_handler<GET>("/list_params", handler(false));
        http.set_http_handler<POST>("/update_params", handler(true));
    }
};

HttpServer::HttpServer() = default;
HttpServer::~HttpServer() { Stop(); }

bool HttpServer::Start(ServerSettings& settings, Scrape scrape,
                       Healthy healthy) {
    const auto& options = settings.Startup();
    if (impl_ || !healthy || (options.enable_metrics && !scrape)) {
        return false;
    }
    try {
        auto server = std::make_unique<Impl>(options);
        server->http.set_max_http_body_size(65536);
        server->RegisterManagement(settings, std::move(healthy));
        if (options.enable_metrics) {
            server->RegisterMetrics(std::move(scrape));
        }
        auto started = server->http.async_start();
        if (started.hasResult()) {
            LOG(ERROR) << "Cannot start MoonIndex HTTP on "
                       << options.metrics_host << ":" << options.metrics_port
                       << ": " << started.value().message();
            return false;
        }
        impl_ = std::move(server);
        settings.SetHttpPort(Port());
        return true;
    } catch (const std::exception& e) {
        LOG(ERROR) << "Cannot start MoonIndex HTTP: " << e.what();
        return false;
    }
}

void HttpServer::Stop() {
    if (impl_) {
        impl_->http.stop();
        impl_.reset();
    }
}

uint16_t HttpServer::Port() const { return impl_ ? impl_->http.port() : 0; }

}  // namespace mooncake::moonindex
