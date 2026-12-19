#include <cstdlib>
#include <iostream>

#include <gflags/gflags.h>
#include <glog/logging.h>

#include "glog_compat.h"

DEFINE_bool(check, false, "Check MoonIndex server initialization and exit");

int main(int argc, char* argv[]) {
    gflags::ParseCommandLineFlags(&argc, &argv, true);
    mooncake::InitGoogleLoggingOnce(argv[0]);

    if (argc != 1) {
        LOG(ERROR) << "Unexpected positional argument: " << argv[1];
        return EXIT_FAILURE;
    }

    if (FLAGS_check) {
        std::cout << "MoonIndex server initialization check passed\n";
        return EXIT_SUCCESS;
    }

    LOG(ERROR) << "MoonIndex service is not implemented yet. "
                  "Use --check to verify initialization.";
    return EXIT_FAILURE;
}
