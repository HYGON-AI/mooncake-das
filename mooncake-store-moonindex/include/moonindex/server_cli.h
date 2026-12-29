#pragma once

#include <iosfwd>
#include <string_view>

namespace mooncake::moonindex {

// Arguments start after "moonindex_server cli".
int RunServerCli(int argc, char* argv[], std::ostream& out,
                 std::ostream& error);

}  // namespace mooncake::moonindex
