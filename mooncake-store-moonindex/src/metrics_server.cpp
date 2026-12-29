#include "moonindex/metrics_server.h"

#include <exception>
#include <utility>

#include <glog/logging.h>
#include <ylt/coro_http/coro_http_server.hpp>

namespace mooncake::moonindex {

struct MetricsServer::Impl {
    coro_http::coro_http_server http;
    Impl(const std::string& host, uint16_t port) : http(2, port, host) {}
};

MetricsServer::MetricsServer() = default;
MetricsServer::~MetricsServer() { Stop(); }

bool MetricsServer::Start(const std::string& host, uint16_t port, Scrape get,
                          Healthy healthy) {
    using namespace coro_http;
    if (impl_ || host.empty() || !get || !healthy) return false;
    try {
        auto server = std::make_unique<Impl>(host, port);
        const auto handler = [scrape = std::move(get)](bool summary) {
            return [scrape, summary](coro_http_request&,
                                     coro_http_response& resp) {
                resp.add_header("Content-Type", "text/plain; version=0.0.4");
                resp.set_status_and_content(status_type::ok, scrape(summary));
            };
        };
        auto& http = server->http;
        http.set_http_handler<GET>("/metrics", handler(false));
        http.set_http_handler<GET>("/metrics/summary", handler(true));
        http.set_http_handler<GET>(
            "/health", [healthy](coro_http_request&, coro_http_response& r) {
                const bool ok = healthy();
                r.add_header("Content-Type", "text/plain; charset=utf-8");
                r.set_status_and_content(
                    ok ? status_type::ok : status_type::service_unavailable,
                    ok ? "OK\n" : "NOT READY\n");
            });
        auto started = http.async_start();
        if (started.hasResult()) {
            LOG(ERROR) << "Cannot start MoonIndex metrics on " << host << ":"
                       << port << ": " << started.value().message();
            return false;
        }
        impl_ = std::move(server);
        return true;
    } catch (const std::exception& e) {
        LOG(ERROR) << "Cannot start MoonIndex metrics: " << e.what();
        return false;
    }
}

void MetricsServer::Stop() {
    if (impl_) {
        impl_->http.stop();
        impl_.reset();
    }
}

uint16_t MetricsServer::Port() const { return impl_ ? impl_->http.port() : 0; }

}  // namespace mooncake::moonindex
