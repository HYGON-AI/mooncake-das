#include "hip_topology.h"

#include <cstdio>
#include <cstdlib>

namespace {
struct Entry {
    std::vector<std::string> preferred_hca, avail_hca;
};

void check(bool ok, int line) {
    if (!ok) {
        std::fprintf(stderr, "OAM topology check failed at line %d\n", line);
        std::exit(1);
    }
}
#define EXPECT(expr) check((expr), __LINE__)
}  // namespace

int main() {
    using namespace mooncake::hip_oam;
    std::istringstream props("domain 2\nlocation_id 12563\n");
    EXPECT(pciAddress(props) == "0002:31:02.3");
    std::istringstream missing("location_id 12544\n");
    EXPECT(pciAddress(missing).empty());

    Entry tied{{"a", "b"}, {"c"}};
    EXPECT(!promote(tied, Entry{{"d"}, {}}));
    EXPECT(!promote(tied, Entry{{"a", "b"}, {}}));
    EXPECT(promote(tied, Entry{{"b"}, {}}));
    EXPECT(tied.preferred_hca == std::vector<std::string>{"b"});
    EXPECT(tied.avail_hca == std::vector<std::string>({"c", "a"}));
    EXPECT(!promote(tied, Entry{{"a"}, {}}));

    // GPU ordinals need not follow physical socket order.
    std::vector<Entry> entries{{{"a", "b"}, {}}, {{"b"}, {"a"}}};
    std::map<std::string, Gpu> visible{{"0000:71:00.0", {0, false}},
                                       {"0000:31:00.0", {1, true}}};
    std::map<uint32_t, std::string> sockets{{2, "0000:31:00.0"},
                                            {3, "0000:71:00.0"}};
    int changes = 0;
    auto report = [&](auto...) { ++changes; };
    complete(visible, {{3, "0000:71:00.0"}}, entries, report);
    EXPECT(!changes);
    visible.at("0000:31:00.0").same_numa = false;
    complete(visible, sockets, entries, report);
    EXPECT(!changes);
    visible.at("0000:31:00.0").same_numa = true;
    complete(visible, sockets, entries, report);
    EXPECT(changes == 1 && entries[0].preferred_hca.front() == "b");
    EXPECT(entries[0].avail_hca == std::vector<std::string>{"a"});
    std::puts("HIP OAM topology checks passed");
}
