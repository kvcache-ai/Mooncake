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

// Unit coverage for RdmaRegistrationLeases: mid-flight unregister must wait
// for Slice leases (#5481 / #5482), matching the per-MR inflight pattern used
// by classic TCP (#6006) and TENT TCP (#5253).
//
// These tests are hardware-free: they do not construct RdmaTransport (its
// constructor probes verbs and can fault when no RNIC is present).

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <thread>

#include "error.h"
#include "transport/rdma_transport/rdma_registration_leases.h"
#include "transport/transport.h"

namespace mooncake {
namespace {

TEST(RdmaRegistrationLeases, DrainWaitsForInflightThenKeepsDraining) {
    RdmaRegistrationLeases leases;
    alignas(64) unsigned char region[4096];
    const auto base = reinterpret_cast<uint64_t>(region);
    leases.add(base, sizeof(region));

    RdmaRegistrationLeases::Entry *entry = nullptr;
    ASSERT_TRUE(leases.tryAcquire(base + 128, 64, &entry));
    ASSERT_NE(entry, nullptr);
    EXPECT_EQ(leases.inflightForTest(base), 1);

    std::atomic<int> drain_rc{-1};
    std::thread drainer(
        [&] { drain_rc.store(leases.drain(base, /*timeout_ms=*/2000)); });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    EXPECT_TRUE(leases.drainingForTest(base));

    RdmaRegistrationLeases::Entry *rejected = nullptr;
    EXPECT_FALSE(leases.tryAcquire(base + 256, 32, &rejected));
    EXPECT_EQ(rejected, nullptr);

    RdmaRegistrationLeases::release(entry);
    drainer.join();
    EXPECT_EQ(drain_rc.load(), 0);
    EXPECT_TRUE(leases.drainingForTest(base));
    EXPECT_EQ(leases.inflightForTest(base), 0);

    RdmaRegistrationLeases::Entry *late = nullptr;
    EXPECT_FALSE(leases.tryAcquire(base + 64, 16, &late));

    leases.forget(base);
    EXPECT_EQ(leases.inflightForTest(base), -1);
}

TEST(RdmaRegistrationLeases, DrainTimeoutClearsDraining) {
    RdmaRegistrationLeases leases;
    alignas(64) unsigned char region[1024];
    const auto base = reinterpret_cast<uint64_t>(region);
    leases.add(base, sizeof(region));

    RdmaRegistrationLeases::Entry *entry = nullptr;
    ASSERT_TRUE(leases.tryAcquire(base, 16, &entry));
    ASSERT_NE(entry, nullptr);

    EXPECT_EQ(leases.drain(base, /*timeout_ms=*/20), ERR_BATCH_BUSY);
    EXPECT_FALSE(leases.drainingForTest(base));
    EXPECT_EQ(leases.inflightForTest(base), 1);

    RdmaRegistrationLeases::Entry *again = nullptr;
    EXPECT_TRUE(leases.tryAcquire(base + 32, 16, &again));
    ASSERT_NE(again, nullptr);
    RdmaRegistrationLeases::release(again);
    RdmaRegistrationLeases::release(entry);
    EXPECT_EQ(leases.drain(base, /*timeout_ms=*/100), 0);
    leases.forget(base);
    EXPECT_EQ(leases.inflightForTest(base), -1);
}

TEST(RdmaRegistrationLeases, AddKeepsInflightEntryAfterDrainTimeout) {
    RdmaRegistrationLeases leases;
    alignas(64) unsigned char region[1024];
    const auto base = reinterpret_cast<uint64_t>(region);
    leases.add(base, sizeof(region));

    RdmaRegistrationLeases::Entry *entry = nullptr;
    ASSERT_TRUE(leases.tryAcquire(base, 16, &entry));
    ASSERT_NE(entry, nullptr);
    EXPECT_EQ(leases.drain(base, /*timeout_ms=*/20), ERR_BATCH_BUSY);
    EXPECT_EQ(leases.inflightForTest(base), 1);

    leases.add(base, sizeof(region));
    EXPECT_EQ(leases.inflightForTest(base), 1);
    EXPECT_EQ(leases.drain(base, /*timeout_ms=*/20), ERR_BATCH_BUSY);

    RdmaRegistrationLeases::release(entry);
    EXPECT_EQ(leases.drain(base, /*timeout_ms=*/100), 0);
    leases.forget(base);
    EXPECT_EQ(leases.inflightForTest(base), -1);
}

// Mirrors RdmaTransport::releaseSliceRegistrationLease + markFailed cleanup
// without opening verbs (RdmaTransport ctor probes the RNIC).
TEST(RdmaRegistrationLeases, SliceTerminalPublishReleasesInflight) {
    RdmaRegistrationLeases leases;
    alignas(64) unsigned char region[2048];
    const auto base = reinterpret_cast<uint64_t>(region);
    leases.add(base, sizeof(region));

    Transport::TransferTask task;
    __atomic_store_n(&task.slice_count, 1, __ATOMIC_RELAXED);
    Transport::Slice slice{};
    slice.source_addr = region + 64;
    slice.length = 128;
    slice.task = &task;

    RdmaRegistrationLeases::Entry *entry = nullptr;
    ASSERT_TRUE(leases.tryAcquire(base + 64, 128, &entry));
    ASSERT_NE(entry, nullptr);
    slice.cleanup_arg = entry;
    slice.cleanup_callback = [](Transport::Slice *s) {
        auto *e = static_cast<RdmaRegistrationLeases::Entry *>(s->cleanup_arg);
        s->cleanup_arg = nullptr;
        RdmaRegistrationLeases::release(e);
    };
    EXPECT_EQ(leases.inflightForTest(base), 1);

    slice.markFailed();
    EXPECT_EQ(leases.inflightForTest(base), 0);
    EXPECT_EQ(slice.cleanup_callback, nullptr);
    EXPECT_EQ(slice.cleanup_arg, nullptr);
}

TEST(RdmaRegistrationLeases, LateAcquireRejectedUntilForget) {
    RdmaRegistrationLeases leases;
    alignas(64) unsigned char region[2048];
    const auto base = reinterpret_cast<uint64_t>(region);
    leases.add(base, sizeof(region));

    Transport::TransferTask task;
    __atomic_store_n(&task.slice_count, 1, __ATOMIC_RELAXED);
    Transport::Slice slice{};
    slice.source_addr = region;
    slice.length = 64;
    slice.task = &task;

    RdmaRegistrationLeases::Entry *entry = nullptr;
    ASSERT_TRUE(leases.tryAcquire(base, 64, &entry));
    slice.cleanup_arg = entry;
    slice.cleanup_callback = [](Transport::Slice *s) {
        auto *e = static_cast<RdmaRegistrationLeases::Entry *>(s->cleanup_arg);
        s->cleanup_arg = nullptr;
        RdmaRegistrationLeases::release(e);
    };

    EXPECT_EQ(leases.drain(base, /*timeout_ms=*/30), ERR_BATCH_BUSY);
    slice.markSuccess();
    EXPECT_EQ(leases.drain(base, /*timeout_ms=*/100), 0);
    EXPECT_TRUE(leases.drainingForTest(base));

    RdmaRegistrationLeases::Entry *late = nullptr;
    EXPECT_FALSE(leases.tryAcquire(base + 8, 16, &late));

    leases.forget(base);
    EXPECT_EQ(leases.inflightForTest(base), -1);
}

}  // namespace
}  // namespace mooncake
