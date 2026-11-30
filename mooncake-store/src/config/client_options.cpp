#include "client_options.h"

#include "transfer_submitter_config.h"

namespace mooncake {

ClientOptions ClientOptions::FromEnvironment() {
    return {
        .memcpy_enabled =
            TransferSubmitterConfig::FromEnvironment().memcpy_enabled_override,
        .transfer_engine = TransferEngineOptions::FromEnvironment()};
}

}  // namespace mooncake
