// Copyright 2024 KVCache.AI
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

#include "transport/intranode_nvlink_transport/alias_tracker.h"

#include <gtest/gtest.h>

namespace mooncake {
namespace {

using RegisterAction = SubAllocationAliasTracker::RegisterAction;
using UnregisterAction = SubAllocationAliasTracker::UnregisterAction;

TEST(SubAllocationAliasTrackerTest, KeepsSharedBaseUntilLastAliasUnregisters) {
    SubAllocationAliasTracker tracker;
    constexpr uint64_t kBase = 0x7f0000000000ULL;
    constexpr uint64_t kAliasA = kBase;
    constexpr uint64_t kAliasB = kBase + (1ULL << 20);

    EXPECT_EQ(tracker.beginRegister(kAliasA, kBase),
              RegisterAction::kExportBase);
    tracker.commitExport(kBase);
    EXPECT_EQ(tracker.beginRegister(kAliasB, kBase),
              RegisterAction::kReuseBase);
    EXPECT_EQ(tracker.aliasCount(), 2U);
    EXPECT_EQ(tracker.baseCount(), 1U);

    // Unregistering alias A must keep the shared base live for alias B.
    uint64_t removed_base = 0;
    EXPECT_EQ(tracker.unregister(kAliasA, removed_base),
              UnregisterAction::kKeepBase);
    EXPECT_EQ(removed_base, kBase);
    EXPECT_EQ(tracker.aliasCount(), 1U);
    EXPECT_EQ(tracker.baseCount(), 1U);

    // Unregistering the last alias removes the shared base.
    removed_base = 0;
    EXPECT_EQ(tracker.unregister(kAliasB, removed_base),
              UnregisterAction::kRemoveBase);
    EXPECT_EQ(removed_base, kBase);
    EXPECT_EQ(tracker.aliasCount(), 0U);
    EXPECT_EQ(tracker.baseCount(), 0U);
}

TEST(SubAllocationAliasTrackerTest, DuplicateRegisterIsIdempotent) {
    SubAllocationAliasTracker tracker;
    constexpr uint64_t kBase = 0x7f0010000000ULL;
    constexpr uint64_t kAliasA = kBase;
    constexpr uint64_t kAliasB = kBase + 4096;

    EXPECT_EQ(tracker.beginRegister(kAliasA, kBase),
              RegisterAction::kExportBase);
    tracker.commitExport(kBase);
    EXPECT_EQ(tracker.beginRegister(kAliasA, kBase),
              RegisterAction::kDuplicateAlias);
    EXPECT_EQ(tracker.beginRegister(kAliasB, kBase),
              RegisterAction::kReuseBase);

    uint64_t base_out = 0;
    EXPECT_EQ(tracker.unregister(kAliasA, base_out),
              UnregisterAction::kKeepBase);
    // Re-registering A did not inflate the refcount, so unregistering B must
    // release the shared base immediately.
    EXPECT_EQ(tracker.unregister(kAliasB, base_out),
              UnregisterAction::kRemoveBase);
    EXPECT_EQ(base_out, kBase);
}

TEST(SubAllocationAliasTrackerTest,
     DoubleUnregisterDoesNotConsumeSiblingReference) {
    SubAllocationAliasTracker tracker;
    constexpr uint64_t kBase = 0x7f0020000000ULL;
    constexpr uint64_t kAliasA = kBase + 4096;
    constexpr uint64_t kAliasB = kBase + 8192;

    EXPECT_EQ(tracker.beginRegister(kAliasA, kBase),
              RegisterAction::kExportBase);
    tracker.commitExport(kBase);
    EXPECT_EQ(tracker.beginRegister(kAliasB, kBase),
              RegisterAction::kReuseBase);

    uint64_t base_out = 0;
    EXPECT_EQ(tracker.unregister(kAliasA, base_out),
              UnregisterAction::kKeepBase);
    EXPECT_EQ(tracker.unregister(kAliasA, base_out),
              UnregisterAction::kNotRegistered);
    EXPECT_EQ(tracker.aliasCount(), 1U);
    EXPECT_EQ(tracker.baseCount(), 1U);

    EXPECT_EQ(tracker.unregister(kAliasB, base_out),
              UnregisterAction::kRemoveBase);
    EXPECT_EQ(base_out, kBase);
    EXPECT_EQ(tracker.unregister(kAliasB, base_out),
              UnregisterAction::kNotRegistered);
}

TEST(SubAllocationAliasTrackerTest,
     UnregisteringUnregisteredBaseDoesNotDropOffsetAliases) {
    SubAllocationAliasTracker tracker;
    constexpr uint64_t kBase = 0x7f0030000000ULL;
    constexpr uint64_t kAliasA = kBase + (1ULL << 20);
    constexpr uint64_t kAliasB = kBase + (2ULL << 20);

    EXPECT_EQ(tracker.beginRegister(kAliasA, kBase),
              RegisterAction::kExportBase);
    tracker.commitExport(kBase);
    EXPECT_EQ(tracker.beginRegister(kAliasB, kBase),
              RegisterAction::kReuseBase);

    uint64_t base_out = 0;
    EXPECT_EQ(tracker.unregister(kBase, base_out),
              UnregisterAction::kNotRegistered);
    EXPECT_EQ(tracker.aliasCount(), 2U);
    EXPECT_EQ(tracker.baseCount(), 1U);

    EXPECT_EQ(tracker.unregister(kAliasA, base_out),
              UnregisterAction::kKeepBase);
    EXPECT_EQ(tracker.unregister(kAliasB, base_out),
              UnregisterAction::kRemoveBase);
    EXPECT_EQ(base_out, kBase);
}

TEST(SubAllocationAliasTrackerTest, RollbackExportAllowsSubsequentRetry) {
    SubAllocationAliasTracker tracker;
    constexpr uint64_t kBase = 0x7f0040000000ULL;
    constexpr uint64_t kAliasA = kBase + 4096;

    EXPECT_EQ(tracker.beginRegister(kAliasA, kBase),
              RegisterAction::kExportBase);
    tracker.rollbackExport(kAliasA);
    EXPECT_EQ(tracker.aliasCount(), 0U);
    EXPECT_EQ(tracker.baseCount(), 0U);

    EXPECT_EQ(tracker.beginRegister(kAliasA, kBase),
              RegisterAction::kExportBase);
    tracker.commitExport(kBase);

    uint64_t base_out = 0;
    EXPECT_EQ(tracker.unregister(kAliasA, base_out),
              UnregisterAction::kRemoveBase);
    EXPECT_EQ(base_out, kBase);
}

TEST(SubAllocationAliasTrackerTest, IndependentBasesDoNotInterfere) {
    SubAllocationAliasTracker tracker;
    constexpr uint64_t kBase1 = 0x7f0050000000ULL;
    constexpr uint64_t kBase2 = 0x7f0060000000ULL;

    EXPECT_EQ(tracker.beginRegister(kBase1, kBase1),
              RegisterAction::kExportBase);
    tracker.commitExport(kBase1);
    EXPECT_EQ(tracker.beginRegister(kBase2, kBase2),
              RegisterAction::kExportBase);
    tracker.commitExport(kBase2);

    uint64_t base_out = 0;
    EXPECT_EQ(tracker.unregister(kBase1, base_out),
              UnregisterAction::kRemoveBase);
    EXPECT_EQ(base_out, kBase1);
    EXPECT_EQ(tracker.baseCount(), 1U);

    EXPECT_EQ(tracker.unregister(kBase2, base_out),
              UnregisterAction::kRemoveBase);
    EXPECT_EQ(base_out, kBase2);
    EXPECT_EQ(tracker.baseCount(), 0U);
}

}  // namespace
}  // namespace mooncake
