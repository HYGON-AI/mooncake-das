#pragma once

#include <cstdlib>
#include <filesystem>

namespace mooncake::moonindex {

class ScopedTempDir {
   public:
    ScopedTempDir() {
        char tmpl[] = "/tmp/moonindex-XXXXXX";
        char* created = ::mkdtemp(tmpl);
        if (created != nullptr) {
            path_ = created;
        }
    }
    ~ScopedTempDir() {
        if (!path_.empty()) {
            std::error_code ec;
            std::filesystem::remove_all(path_, ec);
        }
    }

    const std::filesystem::path& path() const { return path_; }

   private:
    std::filesystem::path path_;
};

}  // namespace mooncake::moonindex
