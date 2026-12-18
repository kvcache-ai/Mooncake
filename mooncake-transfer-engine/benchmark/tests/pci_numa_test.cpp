// Copyright 2026 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "pci_numa.h"

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <string>
#include <system_error>
#include <vector>

#include <gtest/gtest.h>

namespace mooncake {
namespace tent {
namespace {

class PciNumaTest : public testing::Test {
   protected:
    void SetUp() override {
        const std::string pattern = (std::filesystem::path(testing::TempDir()) /
                                     "tebench-pci-numa-XXXXXX")
                                        .string();
        std::vector<char> path(pattern.begin(), pattern.end());
        path.push_back('\0');
        const char* root = mkdtemp(path.data());
        ASSERT_NE(root, nullptr);
        root_ = root;
        ASSERT_TRUE(std::filesystem::create_directory(root_ / kBdf));
    }

    void TearDown() override {
        if (root_.empty()) return;
        std::error_code ec;
        std::filesystem::remove_all(root_, ec);
        EXPECT_FALSE(ec);
    }

    void writeNode(const std::string& value) {
        std::ofstream out(root_ / kBdf / "numa_node");
        ASSERT_TRUE(out.is_open());
        out << value;
        out.close();
        ASSERT_FALSE(out.fail());
    }

    int lookup() const {
        return getNumaNodeFromPciDevice(kBdf, root_.string());
    }

    static constexpr const char* kBdf = "0000:12:34.0";
    std::filesystem::path root_;
};

TEST_F(PciNumaTest, ReturnsReportedNode) {
    writeNode("0\n");
    EXPECT_EQ(lookup(), 0);
    writeNode("2\n");
    EXPECT_EQ(lookup(), 2);
}

TEST_F(PciNumaTest, PreservesUnknownNode) {
    writeNode("-1\n");
    EXPECT_EQ(lookup(), -1);
}

TEST_F(PciNumaTest, MissingNodeFileReturnsUnknown) {
    EXPECT_EQ(lookup(), -1);
    EXPECT_EQ(getNumaNodeFromPciDevice("0000:00:00.0", root_.string()), -1);
}

TEST_F(PciNumaTest, InvalidNodeFileReturnsUnknown) {
    for (const char* value : {"", "not-a-node\n", "99999999999999999999\n"}) {
        writeNode(value);
        EXPECT_EQ(lookup(), -1);
    }
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
