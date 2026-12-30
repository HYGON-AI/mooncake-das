#pragma once

#include <string>

namespace mooncake::ext {

/**
 * Minimal `dlopen` wrapper used by the extension loaders.
 *
 * The handle is never closed: a provider may own threads and static state, and
 * unloading it while any of that is alive would crash the process. Callers
 * therefore treat a successful load as permanent for the process lifetime.
 */
class SharedLibrary {
   public:
    SharedLibrary() = default;
    ~SharedLibrary();
    SharedLibrary(const SharedLibrary&) = delete;
    SharedLibrary& operator=(const SharedLibrary&) = delete;

    // `path` is used verbatim. Returns false and stores a short reason on
    // failure.
    bool Open(const std::string& path);

    void* Symbol(const char* name) const;

    bool is_open() const { return handle_ != nullptr; }
    const std::string& path() const { return path_; }
    const std::string& error() const { return error_; }

   private:
    void* handle_ = nullptr;
    std::string path_;
    std::string error_;
};

/**
 * Resolve `plugins/<file_name>` beside the loader's executable or shared
 * library. Returns an empty string when the bundled provider is unavailable.
 */
std::string ResolveProviderPath(const char* file_name);

/** True unless `MOONCAKE_ENABLE_EXT` is explicitly disabled. */
bool ExtensionsEnabled();

}  // namespace mooncake::ext
