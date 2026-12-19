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

#include "cold_path.h"

#include <gtest/gtest.h>

namespace mooncake::tent {
namespace {

TEST(ColdPathTest, FormatsPhasesInRecordedOrder) {
    ColdPhases phases;
    phases.add("register_us", 1234.56);
    phases.addNs("open_segment_us", 7000);
    EXPECT_EQ(phases.line("initiator"),
              "[cold] role=initiator register_us=1234.6 open_segment_us=7.0");
    phases.clear();
    EXPECT_EQ(phases.line("target"), "[cold] role=target");
}

}  // namespace
}  // namespace mooncake::tent
