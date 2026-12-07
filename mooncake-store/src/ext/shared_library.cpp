#include "ext/shared_library.h"

#include <cstdlib>

#ifndef _WIN32
#include <dlfcn.h>
#include <unistd.h>
#endif

#include "bool_parser.h"

namespace mooncake::ext {

SharedLibrary::~SharedLibrary() {
    // Deliberately no close: see the class comment.
    handle_ = nullptr;
}

bool SharedLibrary::Open(const std::string& path) {
    if (path.empty()) {
        error_ = "empty_path";
        return false;
    }
#ifdef _WIN32
    // The private providers are ELF shared objects; there is no Windows build.
    error_ = "unsupported_platform";
    return false;
#else
    void* handle = dlopen(path.c_str(), RTLD_NOW | RTLD_LOCAL
#ifdef RTLD_NODELETE
                                              | RTLD_NODELETE
#endif
    );
    if (handle == nullptr) {
        const char* detail = dlerror();
        error_ = detail != nullptr ? detail : "dlopen_failed";
        return false;
    }
    handle_ = handle;
    path_ = path;
    error_.clear();
    return true;
#endif
}

void* SharedLibrary::Symbol(const char* name) const {
    if (handle_ == nullptr || name == nullptr) return nullptr;
#ifdef _WIN32
    return nullptr;
#else
    return dlsym(handle_, name);
#endif
}

std::string ResolveProviderPath(const char* file_name) {
#ifdef _WIN32
    (void)file_name;
#else
    // The wheel places plugins beside the native executable and Store library.
    static int anchor = 0;
    Dl_info info{};
    if (dladdr(&anchor, &info) == 0 || info.dli_fname == nullptr) return {};

    const std::string image_path = info.dli_fname;
    const size_t slash = image_path.find_last_of('/');
    if (slash == std::string::npos) return {};

    const std::string candidate =
        image_path.substr(0, slash + 1) + "plugins/" + file_name;
    if (::access(candidate.c_str(), R_OK) == 0) return candidate;
#endif
    return {};
}

bool ExtensionsEnabled() {
    const char* value = std::getenv("MOONCAKE_ENABLE_EXT");
    if (value == nullptr || value[0] == '\0') return true;
    // Same rules as every other boolean in the tree: 0/false/no/off/disable
    // turn extensions off regardless of case or surrounding whitespace.
    return TryParseBool(value).value_or(true);
}

}  // namespace mooncake::ext
