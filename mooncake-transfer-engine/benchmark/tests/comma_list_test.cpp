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

#include "comma_list.h"

#include <gtest/gtest.h>

namespace mooncake::tent {
namespace {

TEST(CommaListTest, EmptyListsHaveNoEntries) {
    for (const char* input : {"", ",,,", " \t", ", \t, ,"}) {
        EXPECT_TRUE(splitCommaSeparated(input).empty()) << input;
        EXPECT_TRUE(parseSegTypeMix(input).empty()) << input;
    }
}

TEST(CommaListTest, TargetNamesKeepCaseOrderAndDuplicates) {
    const std::vector<std::string> expected{"NodeA", "node B", "NodeA"};
    EXPECT_EQ(splitCommaSeparated(" ,NodeA\t,, node B , NodeA,"), expected);
}

TEST(CommaListTest, SegmentTypesAreLowercasedAfterTrimming) {
    const std::vector<std::string> expected{"vram", "dram", "vram"};
    EXPECT_EQ(parseSegTypeMix(",\tVRAM , , dRaM\t,,vram,"), expected);
}

TEST(CommaListTest, OnlyGeneralListsTrimLineBreaks) {
    const std::string input = " \r\n, DRAM\r\n ";
    EXPECT_EQ(splitCommaSeparated(input), std::vector<std::string>{"DRAM"});
    EXPECT_EQ(parseSegTypeMix(input),
              (std::vector<std::string>{"\r\n", "dram\r\n"}));
}

}  // namespace
}  // namespace mooncake::tent
