#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string>

#include "moonindex/server_settings.h"

namespace mooncake::moonindex {

// One listener serves health, configuration and optional Prometheus routes.
class HttpServer {
   public:
    using Scrape = std::function<std::string(bool summary)>;
    using Healthy = std::function<bool()>;

    HttpServer();
    ~HttpServer();
    HttpServer(const HttpServer&) = delete;
    HttpServer& operator=(const HttpServer&) = delete;

    // Stop joins all handlers before their captured sources are destroyed.
    bool Start(ServerSettings& settings, Scrape scrape, Healthy healthy);
    void Stop();
    uint16_t Port() const;

   private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace mooncake::moonindex
