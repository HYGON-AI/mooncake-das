#include "replay.h"

#include <gtest/gtest.h>
#include <unistd.h>

#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <stdexcept>
#include <utility>

namespace mooncake::moonindex::bench {
namespace {

const std::string kPlan =
    R"({"id":0,"phase":"prepare","client":0,"worker":0,"at_us":0,)"
    R"("op":"put","keys":["key-000000000001"],"hits":[true],)"
    R"("route_hints":[]})"
    "\n"
    R"({"id":1,"phase":"warmup","client":0,"worker":0,"at_us":0,)"
    R"("op":"revoke","keys":["key-000000000002"],"hits":[true],)"
    R"("route_hints":[]})"
    "\n"
    R"({"id":2,"phase":"measure","client":0,"worker":0,"at_us":0,)"
    R"("op":"get","keys":["key-000000000003","key-000000000001"],)"
    R"("hits":[false,true],"route_hints":[["head-00000000001",0,2]]})"
    "\n"
    R"({"id":3,"phase":"measure","client":1,"worker":0,"at_us":7,)"
    R"("op":"exist","keys":["key-000000000004"],"hits":[false],)"
    R"("route_hints":[]})"
    "\n"
    R"({"id":4,"phase":"measure","client":0,"worker":1,"at_us":14,)"
    R"("op":"put","keys":["key-000000000005"],"hits":[true],)"
    R"("route_hints":[]})";

class ReplayTest : public ::testing::Test {
   protected:
    std::string path = ::testing::TempDir() + "replay-XXXXXX";

    void SetUp() override {
        const int fd = mkstemp(path.data());
        ASSERT_GE(fd, 0);
        close(fd);
    }

    void TearDown() override { std::remove(path.c_str()); }

    auto Read(const std::string& plan, size_t client = 0) {
        std::ofstream(path) << plan;
        return ReadRequests(path, client, 2, 2);
    }
};

TEST_F(ReplayTest, KeepsOriginalIdsWorkersAndWindowHeads) {
    const auto rows = Read(kPlan);
    ASSERT_EQ(rows.size(), 4u);
    EXPECT_EQ(rows[0].phase, "prepare");
    EXPECT_EQ(rows[1].phase, "warmup");
    EXPECT_EQ(rows[1].op, "revoke");
    EXPECT_EQ(rows[2].phase, "measure");
    EXPECT_EQ(rows[2].keys.at(1), rows[0].keys.front());
    EXPECT_EQ(rows[2].hits, (std::vector<bool>{false, true}));
    ASSERT_EQ(rows[2].route_hints.size(), 1u);
    const auto& hint = rows[2].route_hints.front();
    EXPECT_EQ(hint.key, "head-00000000001");
    EXPECT_EQ(hint.start_idx, 0u);
    EXPECT_EQ(hint.end_idx, 2u);
    EXPECT_EQ(rows[3].id, 4u);
    EXPECT_EQ(rows[3].worker, 1u);
    EXPECT_EQ(rows[3].at_us, 14u);

    const auto other = ReadRequests(path, 1, 2, 2);
    ASSERT_EQ(other.size(), 1u);
    EXPECT_EQ(other.front().id, 3u);
    EXPECT_EQ(other.front().client, 1u);
    EXPECT_EQ(other.front().op, "exist");
    EXPECT_TRUE(other.front().route_hints.empty());
}

TEST_F(ReplayTest, RejectsMalformedRowsEvenForOtherClients) {
    const std::pair<std::string, std::string> edits[] = {
        {R"("id":3)", R"("id":2)"},
        {R"("id":3)", R"("id":3.0)"},
        {R"("id":3)", R"("id":3,"id":3)"},
        {"warmup", "unknown"},
        {"warmup", "prepare"},
        {"prepare", "measure"},
        {R"("client":1)", R"("client":2)"},
        {R"("worker":1)", R"("worker":-1)"},
        {R"("worker":1)", R"("worker":2)"},
        {R"("at_us":14)", R"("at_us":6)"},
        {R"("at_us":0)", R"("at_us":1)"},
        {R"("at_us":7)", R"("at_us":9223372036854775808)"},
        {"exist", "drop"},
        {"key-000000000004", ""},
        {"key-000000000004", std::string(65536, 'k')},
        {"[false,true]", "[false]"},
        {"[false,true]", "[0,true]"},
        {"[true]", "[false]"},
        {"route_hints", "hints"},
        {",0,2]", ",0]"},
        {",0,2]", ",0,3]"},
        {",0,2]", R"(,0,2],["head-00000000002",1,2])"},
    };
    for (const auto& [from, to] : edits) {
        SCOPED_TRACE(from);
        std::string plan = kPlan;
        const auto pos = plan.find(from);
        ASSERT_NE(pos, plan.npos);
        plan.replace(pos, from.size(), to);
        EXPECT_THROW(Read(plan), std::runtime_error);
    }
}

TEST_F(ReplayTest, RequiresMeasurementsAndValidReaderArguments) {
    EXPECT_THROW(Read(""), std::runtime_error);
    EXPECT_THROW(Read(kPlan.substr(0, kPlan.find('\n'))), std::runtime_error);
    EXPECT_THROW(Read(kPlan + " trailing"), std::runtime_error);
    EXPECT_THROW(Read(kPlan + "\n\n"), std::runtime_error);
    EXPECT_THROW(ReadRequests(path, 2, 2, 1), std::invalid_argument);
    EXPECT_THROW(ReadRequests(path, 0, 1, 0), std::invalid_argument);
    EXPECT_THROW(ReadRequests(path + ".missing", 0, 1, 1), std::runtime_error);
}

}  // namespace
}  // namespace mooncake::moonindex::bench
