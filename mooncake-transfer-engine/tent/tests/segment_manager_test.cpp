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

// Regression tests for issue #2477: concurrent registerLocalMemory /
// unregisterLocalMemory racing with lock-free readers of the local
// SegmentDesc. The local desc is published as immutable copy-on-write
// snapshots; these tests assert the snapshot semantics (readers never
// observe torn or unsorted buffer lists) and, when built with
// -fsanitize=thread, additionally prove the absence of data races between
// SegmentTracker writers and getLocal() / getLocalDumpedJson() readers.
// A port of ConcurrentWritersVsSnapshotReaders to the pre-fix in-place
// mutation API fails its invariants on stock builds and reports data races
// under TSAN.

#include <gtest/gtest.h>

#include <atomic>
#include <cstdlib>
#include <limits>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "tent/runtime/segment_manager.h"
#include "tent/runtime/segment_registry.h"
#include "tent/runtime/segment_tracker.h"

namespace mooncake {
namespace tent {

namespace {

std::unique_ptr<SegmentManager> makeManager() {
    // No registry: these tests never touch remote segments or
    // synchronizeLocal().
    auto manager = std::make_unique<SegmentManager>(nullptr);
    EXPECT_TRUE(manager
                    ->updateLocal([](SegmentDesc& desc) -> Status {
                        desc.name = "local_test_segment";
                        desc.type = SegmentType::Memory;
                        desc.machine_id = "test_machine";
                        return Status::OK();
                    })
                    .ok());
    return manager;
}

// Location derived from the buffer address; readers use it to detect
// partially-constructed or torn BufferDesc entries.
std::string locationFor(uint64_t addr) {
    return "cpu:" + std::to_string(addr % 4096);
}

BufferDesc makeBuffer(uint64_t addr, uint64_t length) {
    BufferDesc desc;
    desc.addr = addr;
    desc.length = length;
    desc.location = locationFor(addr);
    desc.ref_count = 1;
    return desc;
}

const std::vector<BufferDesc>& buffersOf(const SegmentDescRef& snapshot) {
    return std::get<MemorySegmentDesc>(snapshot->detail).buffers;
}

}  // namespace

TEST(SegmentManagerTest, UpdateLocalPublishesImmutableSnapshots) {
    auto manager = makeManager();
    auto before = manager->getLocal();
    ASSERT_EQ(before->name, "local_test_segment");
    ASSERT_TRUE(buffersOf(before).empty());

    ASSERT_TRUE(manager
                    ->updateLocal([](SegmentDesc& desc) -> Status {
                        auto& detail = std::get<MemorySegmentDesc>(desc.detail);
                        detail.buffers.push_back(makeBuffer(0x1000, 0x1000));
                        return Status::OK();
                    })
                    .ok());

    // The old snapshot is untouched; the new snapshot sees the mutation.
    EXPECT_TRUE(buffersOf(before).empty());
    auto after = manager->getLocal();
    ASSERT_EQ(buffersOf(after).size(), 1u);
    EXPECT_EQ(buffersOf(after)[0].addr, 0x1000u);
    EXPECT_NE(before.get(), after.get());
}

TEST(SegmentManagerTest, UpdateLocalFailureDoesNotPublish) {
    auto manager = makeManager();
    auto before = manager->getLocal();
    auto status = manager->updateLocal([](SegmentDesc& desc) -> Status {
        desc.name = "must_not_be_published";
        return Status::InvalidArgument("injected failure");
    });
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(manager->getLocal().get(), before.get());
    EXPECT_EQ(manager->getLocal()->name, "local_test_segment");
}

TEST(SegmentManagerTest, MluGenerationAdvancesWhenBufferRemoved) {
    auto manager = makeManager();
    ASSERT_TRUE(manager
                    ->updateLocal([](SegmentDesc& desc) -> Status {
                        auto& memory = std::get<MemorySegmentDesc>(desc.detail);
                        memory.transport_attrs.try_emplace(MLU);
                        memory.buffers.push_back(makeBuffer(0x1000, 0x1000));
                        return Status::OK();
                    })
                    .ok());
    auto before = manager->getLocal();
    ASSERT_EQ(before->getMemory().buffers.size(), 1u);
    const auto* before_text = before->getMemory().getTransportAttrs(MLU);
    ASSERT_NE(before_text, nullptr);
    const auto before_generation = std::stoull(*before_text);
    ASSERT_GT(before_generation, 0u);
    ASSERT_TRUE(
        manager
            ->updateLocal([](SegmentDesc& desc) -> Status {
                std::get<MemorySegmentDesc>(desc.detail).buffers.clear();
                return Status::OK();
            })
            .ok());
    auto removed = manager->getLocal();
    EXPECT_TRUE(removed->getMemory().buffers.empty());
    const auto* removed_text = removed->getMemory().getTransportAttrs(MLU);
    ASSERT_NE(removed_text, nullptr);
    const auto removed_generation = std::stoull(*removed_text);
    EXPECT_EQ(removed_generation, before_generation + 1);

    auto encoded = json::parse(*manager->getLocalDumpedJson());
    auto decoded = encoded.get<SegmentDesc>();
    const auto* decoded_text = decoded.getMemory().getTransportAttrs(MLU);
    ASSERT_NE(decoded_text, nullptr);
    EXPECT_EQ(*decoded_text, std::to_string(removed_generation));
}

TEST(SegmentManagerTest, JsonCacheInvalidatedOnPublication) {
    auto manager = makeManager();
    auto dump1 = manager->getLocalDumpedJson();
    auto dump2 = manager->getLocalDumpedJson();
    EXPECT_EQ(dump1.get(), dump2.get());  // served from cache

    ASSERT_TRUE(manager
                    ->updateLocal([](SegmentDesc& desc) -> Status {
                        auto& detail = std::get<MemorySegmentDesc>(desc.detail);
                        detail.buffers.push_back(makeBuffer(0x2000, 0x1000));
                        return Status::OK();
                    })
                    .ok());

    auto dump3 = manager->getLocalDumpedJson();
    EXPECT_NE(*dump1, *dump3);
    EXPECT_NE(dump3->find("8192"), std::string::npos);  // 0x2000 serialized
}

TEST(SegmentTrackerTest, SharedRangeRecordsRemoveTogether) {
    auto manager = makeManager();
    SegmentTracker tracker(*manager);
    auto append = [](std::vector<BufferDesc>& descriptors) -> Status {
        BufferDesc extra = descriptors.front();
        extra.transport_attrs[TransportType::AscendDirect] = "1";
        descriptors.push_back(extra);
        return Status::OK();
    };
    auto first = makeBuffer(0x21000, 0x1000);
    first.location = "*";
    first.transport_attrs[TransportType::AscendDirect] = "0";
    std::vector<BufferDesc> descriptors{first};
    ASSERT_TRUE(tracker.addInBatch(descriptors, append).ok());
    ASSERT_EQ(buffersOf(manager->getLocal()).size(), 2u);

    int remove_callbacks = 0;
    ASSERT_TRUE(tracker
                    .remove(0x21000, 0x1000,
                            [&](BufferDesc&) -> Status {
                                remove_callbacks++;
                                return Status::OK();
                            })
                    .ok());
    EXPECT_EQ(remove_callbacks, 1);
    EXPECT_TRUE(buffersOf(manager->getLocal()).empty());
}

TEST(SegmentTrackerTest, SharedRangeRemovalWithoutLengthKeepsOtherLengths) {
    auto manager = makeManager();
    SegmentTracker tracker(*manager);
    auto append = [](std::vector<BufferDesc>& descriptors) -> Status {
        auto extra = descriptors.front();
        extra.transport_attrs[TransportType::AscendDirect] = "1";
        descriptors.push_back(std::move(extra));
        return Status::OK();
    };
    auto first = makeBuffer(0x21100, 0x1000);
    first.transport_attrs[TransportType::AscendDirect] = "0";
    auto second = first;
    second.length = 0x2000;
    std::vector<BufferDesc> smaller{first};
    std::vector<BufferDesc> larger{second};
    ASSERT_TRUE(tracker.addInBatch(smaller, append).ok());
    ASSERT_TRUE(tracker.addInBatch(larger, append).ok());
    ASSERT_EQ(buffersOf(manager->getLocal()).size(), 4u);
    ASSERT_TRUE(tracker
                    .remove(first.addr, 0,
                            [&](BufferDesc& removed) {
                                EXPECT_EQ(removed.length, second.length);
                                return Status::OK();
                            })
                    .ok());
    const auto snapshot = manager->getLocal();
    ASSERT_EQ(buffersOf(snapshot).size(), 2u);
    for (const auto& buffer : buffersOf(snapshot)) {
        EXPECT_EQ(buffer.length, first.length);
    }
}

namespace {

auto AppendRangeAlias() {
    return [](std::vector<BufferDesc>& descriptors) -> Status {
        if (descriptors.empty()) {
            return Status::OK();
        }
        BufferDesc extra = descriptors.front();
        extra.transport_attrs[TransportType::AscendDirect] = "1";
        descriptors.push_back(std::move(extra));
        return Status::OK();
    };
}

BufferDesc SharedRangeBuffer(uint64_t addr) {
    auto buffer = makeBuffer(addr, 0x1000);
    buffer.location = "*";
    buffer.transport_attrs[TransportType::AscendDirect] = "0";
    return buffer;
}

}  // namespace

TEST(SegmentTrackerTest, SharedRangeDuplicateAddKeepsAliasesUntilLastRemove) {
    auto manager = makeManager();
    SegmentTracker tracker(*manager);
    int registrations = 0;
    auto append = [&](std::vector<BufferDesc>& descriptors) -> Status {
        if (!descriptors.empty()) {
            registrations++;
            EXPECT_EQ(descriptors.size(), 1u);
        }
        return AppendRangeAlias()(descriptors);
    };
    auto first = SharedRangeBuffer(0x22000);
    std::vector<BufferDesc> once{first};
    ASSERT_TRUE(tracker.addInBatch(once, append).ok());
    std::vector<BufferDesc> again{first};
    ASSERT_TRUE(tracker.addInBatch(again, append).ok());
    EXPECT_EQ(registrations, 1);
    auto snapshot = manager->getLocal();
    ASSERT_EQ(buffersOf(snapshot).size(), 2u);
    EXPECT_EQ(buffersOf(snapshot)[0].ref_count, 2);
    EXPECT_EQ(buffersOf(snapshot)[1].ref_count, 2);

    int remove_callbacks = 0;
    auto on_remove = [&](BufferDesc&) -> Status {
        remove_callbacks++;
        return Status::OK();
    };
    ASSERT_TRUE(tracker.remove(first.addr, first.length, on_remove).ok());
    EXPECT_EQ(remove_callbacks, 0);
    snapshot = manager->getLocal();
    ASSERT_EQ(buffersOf(snapshot).size(), 2u);
    EXPECT_EQ(buffersOf(snapshot)[0].ref_count, 1);
    EXPECT_EQ(buffersOf(snapshot)[1].ref_count, 1);

    ASSERT_TRUE(tracker.remove(first.addr, first.length, on_remove).ok());
    EXPECT_EQ(remove_callbacks, 1);
    EXPECT_TRUE(buffersOf(manager->getLocal()).empty());
}

TEST(SegmentTrackerTest, SharedRangeAddBumpsEveryAlias) {
    auto manager = makeManager();
    SegmentTracker tracker(*manager);
    auto first = SharedRangeBuffer(0x22100);
    std::vector<BufferDesc> once{first};
    ASSERT_TRUE(tracker.addInBatch(once, AppendRangeAlias()).ok());

    int add_callbacks = 0;
    ASSERT_TRUE(tracker
                    .add(first.addr, first.length,
                         [&](BufferDesc&) -> Status {
                             add_callbacks++;
                             return Status::OK();
                         })
                    .ok());
    EXPECT_EQ(add_callbacks, 0);
    auto snapshot = manager->getLocal();
    ASSERT_EQ(buffersOf(snapshot).size(), 2u);
    EXPECT_EQ(buffersOf(snapshot)[0].ref_count, 2);
    EXPECT_EQ(buffersOf(snapshot)[1].ref_count, 2);

    int remove_callbacks = 0;
    ASSERT_TRUE(tracker
                    .remove(first.addr, first.length,
                            [&](BufferDesc&) -> Status {
                                remove_callbacks++;
                                return Status::OK();
                            })
                    .ok());
    EXPECT_EQ(remove_callbacks, 0);
    ASSERT_EQ(buffersOf(manager->getLocal()).size(), 2u);
}

TEST(SegmentTrackerTest, SharedRangeBatchDuplicatesShareRefcount) {
    auto manager = makeManager();
    SegmentTracker tracker(*manager);
    auto buffer = SharedRangeBuffer(0x22200);
    std::vector<BufferDesc> batch{buffer, buffer};
    ASSERT_TRUE(
        tracker
            .addInBatch(batch,
                        [&](std::vector<BufferDesc>& descriptors) -> Status {
                            EXPECT_EQ(descriptors.size(), 1u);
                            EXPECT_EQ(descriptors.front().ref_count, 2);
                            return AppendRangeAlias()(descriptors);
                        })
            .ok());
    auto snapshot = manager->getLocal();
    ASSERT_EQ(buffersOf(snapshot).size(), 2u);
    EXPECT_EQ(buffersOf(snapshot)[0].ref_count, 2);
    EXPECT_EQ(buffersOf(snapshot)[1].ref_count, 2);

    int remove_callbacks = 0;
    auto on_remove = [&](BufferDesc&) -> Status {
        remove_callbacks++;
        return Status::OK();
    };
    ASSERT_TRUE(tracker.remove(buffer.addr, buffer.length, on_remove).ok());
    EXPECT_EQ(remove_callbacks, 0);
    snapshot = manager->getLocal();
    ASSERT_EQ(buffersOf(snapshot).size(), 2u);
    EXPECT_EQ(buffersOf(snapshot)[0].ref_count, 1);
    EXPECT_EQ(buffersOf(snapshot)[1].ref_count, 1);
    ASSERT_TRUE(tracker.remove(buffer.addr, buffer.length, on_remove).ok());
    EXPECT_EQ(remove_callbacks, 1);
    EXPECT_TRUE(buffersOf(manager->getLocal()).empty());
}

TEST(SegmentTrackerTest, SharedRangeDuplicateAddFailureRestoresEveryAlias) {
    auto manager = makeManager();
    SegmentTracker tracker(*manager);
    auto buffer = SharedRangeBuffer(0x22300);
    std::vector<BufferDesc> once{buffer};
    ASSERT_TRUE(tracker.addInBatch(once, AppendRangeAlias()).ok());

    std::vector<BufferDesc> again{buffer, buffer};
    EXPECT_FALSE(tracker
                     .addInBatch(again,
                                 [](std::vector<BufferDesc>&) -> Status {
                                     return Status::InternalError(
                                         "injected transport failure");
                                 })
                     .ok());
    auto snapshot = manager->getLocal();
    ASSERT_EQ(buffersOf(snapshot).size(), 2u);
    EXPECT_EQ(buffersOf(snapshot)[0].ref_count, 1);
    EXPECT_EQ(buffersOf(snapshot)[1].ref_count, 1);

    int remove_callbacks = 0;
    ASSERT_TRUE(tracker
                    .remove(buffer.addr, buffer.length,
                            [&](BufferDesc&) -> Status {
                                remove_callbacks++;
                                return Status::OK();
                            })
                    .ok());
    EXPECT_EQ(remove_callbacks, 1);
    EXPECT_TRUE(buffersOf(manager->getLocal()).empty());
}

TEST(SegmentTrackerTest, SharedRangeFailedRegistrationCanBeRetried) {
    auto manager = makeManager();
    SegmentTracker tracker(*manager);
    auto buffer = SharedRangeBuffer(0x22400);
    std::vector<BufferDesc> batch{buffer, buffer};
    EXPECT_FALSE(
        tracker
            .addInBatch(batch,
                        [](std::vector<BufferDesc>& descriptors) -> Status {
                            BufferDesc extra = descriptors.front();
                            descriptors.push_back(extra);
                            return Status::InternalError(
                                "injected transport failure");
                        })
            .ok());
    EXPECT_TRUE(buffersOf(manager->getLocal()).empty());

    ASSERT_TRUE(tracker.addInBatch(batch, AppendRangeAlias()).ok());
    auto snapshot = manager->getLocal();
    ASSERT_EQ(buffersOf(snapshot).size(), 2u);
    EXPECT_EQ(buffersOf(snapshot)[0].ref_count, 2);
    EXPECT_EQ(buffersOf(snapshot)[1].ref_count, 2);
}

TEST(SegmentTrackerTest, SharedRangeFailedRemoveRestoresAliasesForRetry) {
    auto manager = makeManager();
    SegmentTracker tracker(*manager);
    auto buffer = SharedRangeBuffer(0x22500);
    std::vector<BufferDesc> once{buffer};
    ASSERT_TRUE(tracker.addInBatch(once, AppendRangeAlias()).ok());

    int remove_callbacks = 0;
    EXPECT_FALSE(tracker
                     .remove(buffer.addr, buffer.length,
                             [&](BufferDesc&) -> Status {
                                 remove_callbacks++;
                                 return Status::InternalError(
                                     "injected drain failure");
                             })
                     .ok());
    EXPECT_EQ(remove_callbacks, 1);
    auto snapshot = manager->getLocal();
    ASSERT_EQ(buffersOf(snapshot).size(), 2u);
    EXPECT_EQ(buffersOf(snapshot)[0].ref_count, 1);
    EXPECT_EQ(buffersOf(snapshot)[1].ref_count, 1);
    EXPECT_EQ(buffersOf(snapshot)[0].location, "*");
    EXPECT_EQ(buffersOf(snapshot)[1].location, "*");

    ASSERT_TRUE(tracker
                    .remove(buffer.addr, buffer.length,
                            [&](BufferDesc&) -> Status {
                                remove_callbacks++;
                                return Status::OK();
                            })
                    .ok());
    EXPECT_EQ(remove_callbacks, 2);
    EXPECT_TRUE(buffersOf(manager->getLocal()).empty());
}

TEST(SegmentTrackerTest, SharedRangeFailedRemovePreservesCleanupProgress) {
    auto manager = makeManager();
    SegmentTracker tracker(*manager);
    auto buffer = SharedRangeBuffer(0x22600);
    buffer.transports = {RDMA, AscendDirect};
    buffer.rkey = {11, 22};
    buffer.lkey = {33, 44};
    buffer.transport_attrs[RDMA] = "rdma-tag";
    std::vector<BufferDesc> once{buffer};
    ASSERT_TRUE(tracker.addInBatch(once, AppendRangeAlias()).ok());

    EXPECT_FALSE(tracker
                     .remove(buffer.addr, buffer.length,
                             [](BufferDesc& desc) -> Status {
                                 desc.rkey.clear();
                                 desc.lkey.clear();
                                 desc.transports = {AscendDirect};
                                 return Status::InternalError(
                                     "injected ascend deregister failure");
                             })
                     .ok());
    auto snapshot = manager->getLocal();
    ASSERT_EQ(buffersOf(snapshot).size(), 2u);
    std::set<std::string> attrs;
    for (const auto& remaining : buffersOf(snapshot)) {
        EXPECT_EQ(remaining.ref_count, 1);
        EXPECT_EQ(remaining.transports,
                  std::vector<TransportType>{AscendDirect});
        EXPECT_TRUE(remaining.rkey.empty());
        EXPECT_TRUE(remaining.lkey.empty());
        EXPECT_EQ(remaining.transport_attrs.find(RDMA),
                  remaining.transport_attrs.end());
        auto it = remaining.transport_attrs.find(AscendDirect);
        ASSERT_NE(it, remaining.transport_attrs.end());
        attrs.insert(it->second);
    }
    EXPECT_EQ(attrs, (std::set<std::string>{"0", "1"}));

    EXPECT_TRUE(tracker
                    .remove(buffer.addr, buffer.length,
                            [](BufferDesc& desc) -> Status {
                                EXPECT_EQ(
                                    desc.transports,
                                    std::vector<TransportType>{AscendDirect});
                                EXPECT_TRUE(desc.rkey.empty());
                                EXPECT_TRUE(desc.lkey.empty());
                                return Status::OK();
                            })
                    .ok());
    EXPECT_TRUE(buffersOf(manager->getLocal()).empty());
}

TEST(SegmentTrackerTest, RefCountedAddRemove) {
    auto manager = makeManager();
    SegmentTracker tracker(*manager);

    auto noop = [](std::vector<BufferDesc>&) -> Status { return Status::OK(); };
    std::vector<BufferDesc> first{makeBuffer(0x10000, 0x1000)};
    ASSERT_TRUE(tracker.addInBatch(first, noop).ok());
    std::vector<BufferDesc> second{makeBuffer(0x10000, 0x1000)};
    ASSERT_TRUE(tracker.addInBatch(second, noop).ok());

    auto snapshot = manager->getLocal();
    ASSERT_EQ(buffersOf(snapshot).size(), 1u);
    EXPECT_EQ(buffersOf(snapshot)[0].ref_count, 2);

    int remove_callbacks = 0;
    auto on_remove = [&](BufferDesc&) -> Status {
        remove_callbacks++;
        return Status::OK();
    };
    ASSERT_TRUE(tracker.remove(0x10000, 0x1000, on_remove).ok());
    EXPECT_EQ(remove_callbacks, 0);  // still referenced
    ASSERT_EQ(buffersOf(manager->getLocal()).size(), 1u);

    ASSERT_TRUE(tracker.remove(0x10000, 0x1000, on_remove).ok());
    EXPECT_EQ(remove_callbacks, 1);
    EXPECT_TRUE(buffersOf(manager->getLocal()).empty());
}

TEST(SegmentTrackerTest, DuplicateOnlyBatchPublishesOnce) {
    auto manager = makeManager();
    SegmentTracker tracker(*manager);
    const auto desc = makeBuffer(0x20000, 0x1000);
    auto noop = [](auto&) { return Status::OK(); };
    std::vector<BufferDesc> initial{desc};
    ASSERT_TRUE(tracker.addInBatch(initial, noop).ok());

    const auto before = manager->getLocal();
    auto during_callback = before;
    std::vector<BufferDesc> dup{desc, desc};
    auto status = tracker.addInBatch(dup, [&](auto& added) {
        EXPECT_TRUE(added.empty());
        during_callback = manager->getLocal();
        EXPECT_EQ(buffersOf(during_callback)[0].ref_count, 3);
        return Status::OK();
    });
    ASSERT_TRUE(status.ok());
    EXPECT_NE(during_callback, before);
    EXPECT_EQ(manager->getLocal(), during_callback);
}

TEST(SegmentTrackerTest, MixedBatchMatchesTheExactAddressAndLength) {
    auto manager = makeManager();
    SegmentTracker tracker(*manager);
    auto noop = [](auto&) { return Status::OK(); };

    const auto left = makeBuffer(0x10000, 0x1000);
    const auto short_range = makeBuffer(0x20000, 0x1000);
    const auto long_range = makeBuffer(0x20000, 0x2000);
    const auto right = makeBuffer(0x30000, 0x1000);
    const auto middle = makeBuffer(0x20000, 0x1800);
    std::vector<BufferDesc> initial{right, short_range, left, long_range};
    ASSERT_TRUE(tracker.addInBatch(initial, noop).ok());

    std::vector<BufferDesc> mixed{middle, short_range, short_range, long_range};
    ASSERT_TRUE(tracker
                    .addInBatch(mixed,
                                [&](std::vector<BufferDesc>& added) {
                                    EXPECT_EQ(added.size(), 1u);
                                    if (!added.empty()) {
                                        EXPECT_EQ(added[0].length,
                                                  middle.length);
                                    }
                                    return Status::OK();
                                })
                    .ok());

    auto snapshot = manager->getLocal();
    const auto& buffers = buffersOf(snapshot);
    ASSERT_EQ(buffers.size(), 5u);
    EXPECT_EQ(buffers[0].addr, left.addr);
    EXPECT_EQ(buffers[1].length, long_range.length);
    EXPECT_EQ(buffers[1].ref_count, 2);
    EXPECT_EQ(buffers[2].length, middle.length);
    EXPECT_EQ(buffers[2].ref_count, 1);
    EXPECT_EQ(buffers[3].length, short_range.length);
    EXPECT_EQ(buffers[3].ref_count, 3);
    EXPECT_EQ(buffers[4].addr, right.addr);

    // Without a length, remove still releases the longest range first.
    std::vector<size_t> removed;
    auto on_remove = [&](BufferDesc& desc) {
        removed.push_back(desc.length);
        return Status::OK();
    };
    ASSERT_TRUE(tracker.remove(short_range.addr, 0, on_remove).ok());
    EXPECT_TRUE(removed.empty());
    ASSERT_TRUE(tracker.remove(short_range.addr, 0, on_remove).ok());
    ASSERT_TRUE(
        tracker.remove(short_range.addr, middle.length, on_remove).ok());
    EXPECT_EQ(removed, (std::vector<size_t>{long_range.length, middle.length}));
    auto remaining = manager->getLocal();
    ASSERT_EQ(buffersOf(remaining).size(), 3u);
    EXPECT_EQ(buffersOf(remaining)[1].length, short_range.length);
    EXPECT_EQ(buffersOf(remaining)[1].ref_count, 3);
}

TEST(SegmentTrackerTest, AddInBatchCoalescesDuplicateNewRanges) {
    auto manager = makeManager();
    SegmentTracker tracker(*manager);

    auto buffer = makeBuffer(0x18000, 0x1000);
    std::vector<BufferDesc> descriptors{buffer, buffer};
    int add_callbacks = 0;
    size_t callback_desc_count = 0;
    int callback_ref_count = 0;
    auto status = tracker.addInBatch(
        descriptors, [&](std::vector<BufferDesc>& new_descs) -> Status {
            add_callbacks++;
            callback_desc_count = new_descs.size();
            if (new_descs.size() == 1) {
                callback_ref_count = new_descs.front().ref_count;
            }
            return Status::OK();
        });

    ASSERT_TRUE(status.ok()) << status.ToString();
    EXPECT_EQ(add_callbacks, 1);
    EXPECT_EQ(callback_desc_count, 1u);
    EXPECT_EQ(callback_ref_count, 2);

    auto snapshot = manager->getLocal();
    ASSERT_EQ(buffersOf(snapshot).size(), 1u);
    EXPECT_EQ(buffersOf(snapshot)[0].addr, buffer.addr);
    EXPECT_EQ(buffersOf(snapshot)[0].length, buffer.length);
    EXPECT_EQ(buffersOf(snapshot)[0].ref_count, 2);

    int remove_callbacks = 0;
    auto on_remove = [&](BufferDesc&) -> Status {
        remove_callbacks++;
        return Status::OK();
    };
    ASSERT_TRUE(tracker.remove(buffer.addr, buffer.length, on_remove).ok());
    EXPECT_EQ(remove_callbacks, 0);
    ASSERT_EQ(buffersOf(manager->getLocal()).size(), 1u);
    ASSERT_TRUE(tracker.remove(buffer.addr, buffer.length, on_remove).ok());
    EXPECT_EQ(remove_callbacks, 1);
    EXPECT_TRUE(buffersOf(manager->getLocal()).empty());
}

TEST(SegmentTrackerTest,
     AddInBatchCoalescesNewDuplicatesAlongsideExistingRange) {
    auto manager = makeManager();
    SegmentTracker tracker(*manager);

    auto existing = makeBuffer(0x19000, 0x1000);
    auto new_buffer = makeBuffer(0x1a000, 0x1000);
    auto ok = [](std::vector<BufferDesc>&) -> Status { return Status::OK(); };
    std::vector<BufferDesc> first{existing};
    ASSERT_TRUE(tracker.addInBatch(first, ok).ok());

    const auto failure = Status::InternalError("injected transport failure");
    std::vector<BufferDesc> failed_batch{existing, new_buffer, new_buffer};
    auto failed_status = tracker.addInBatch(
        failed_batch, [&](std::vector<BufferDesc>& new_descs) -> Status {
            EXPECT_EQ(new_descs.size(), 1u);
            if (new_descs.size() == 1) {
                EXPECT_EQ(new_descs.front().addr, new_buffer.addr);
                EXPECT_EQ(new_descs.front().ref_count, 2);
            }
            return failure;
        });
    EXPECT_EQ(failed_status.code(), failure.code());
    auto snapshot = manager->getLocal();
    ASSERT_EQ(buffersOf(snapshot).size(), 1u);
    EXPECT_EQ(buffersOf(snapshot)[0].addr, existing.addr);
    EXPECT_EQ(buffersOf(snapshot)[0].ref_count, 1);

    std::vector<BufferDesc> successful_batch{existing, new_buffer, new_buffer};
    auto status = tracker.addInBatch(
        successful_batch, [&](std::vector<BufferDesc>& new_descs) -> Status {
            EXPECT_EQ(new_descs.size(), 1u);
            if (new_descs.size() == 1) {
                EXPECT_EQ(new_descs.front().addr, new_buffer.addr);
                EXPECT_EQ(new_descs.front().ref_count, 2);
            }
            return Status::OK();
        });
    ASSERT_TRUE(status.ok()) << status.ToString();

    snapshot = manager->getLocal();
    ASSERT_EQ(buffersOf(snapshot).size(), 2u);
    EXPECT_EQ(buffersOf(snapshot)[0].addr, existing.addr);
    EXPECT_EQ(buffersOf(snapshot)[0].ref_count, 2);
    EXPECT_EQ(buffersOf(snapshot)[1].addr, new_buffer.addr);
    EXPECT_EQ(buffersOf(snapshot)[1].ref_count, 2);
}

TEST(SegmentTrackerTest, AddInBatchCallbackFailureRollsBackRefCounts) {
    auto manager = makeManager();
    SegmentTracker tracker(*manager);

    auto ok = [](std::vector<BufferDesc>&) -> Status { return Status::OK(); };
    std::vector<BufferDesc> first{makeBuffer(0x20000, 0x1000)};
    ASSERT_TRUE(tracker.addInBatch(first, ok).ok());
    ASSERT_EQ(buffersOf(manager->getLocal())[0].ref_count, 1);

    // A duplicate registration whose transport callback fails must not leave
    // the ref-count bumped, or the buffer could never be deregistered.
    auto fail = [](std::vector<BufferDesc>&) -> Status {
        return Status::InternalError("injected transport failure");
    };
    std::vector<BufferDesc> dup{makeBuffer(0x20000, 0x1000)};
    EXPECT_FALSE(tracker.addInBatch(dup, fail).ok());
    ASSERT_EQ(buffersOf(manager->getLocal()).size(), 1u);
    EXPECT_EQ(buffersOf(manager->getLocal())[0].ref_count, 1);

    int remove_callbacks = 0;
    auto on_remove = [&](BufferDesc&) -> Status {
        remove_callbacks++;
        return Status::OK();
    };
    ASSERT_TRUE(tracker.remove(0x20000, 0x1000, on_remove).ok());
    EXPECT_EQ(remove_callbacks, 1);
    EXPECT_TRUE(buffersOf(manager->getLocal()).empty());
}

TEST(SegmentTrackerTest, FailedBatchHandsOffLastReferenceOutsideWriterLock) {
    auto manager = makeManager();
    SegmentTracker tracker(*manager);
    auto buffer = makeBuffer(0x30000, 0x1000);
    buffer.transports = {HP_TCP};
    buffer.transport_attrs[HP_TCP] = "old-registration";
    buffer.lkey = {7};
    auto ok = [](std::vector<BufferDesc>&) -> Status { return Status::OK(); };
    std::vector<BufferDesc> first{buffer};
    ASSERT_TRUE(tracker.addInBatch(first, ok).ok());

    int owner_removals = 0;
    int rollback_removals = 0;
    const auto failure = Status::InternalError("injected transport failure");
    // Both duplicate pins must be released; only the last one hands off.
    std::vector<BufferDesc> duplicates{buffer, buffer};
    auto status = tracker.addInBatch(
        duplicates,
        [&](std::vector<BufferDesc>&) -> Status {
            EXPECT_TRUE(tracker
                            .remove(buffer.addr, buffer.length,
                                    [&](BufferDesc&) -> Status {
                                        owner_removals++;
                                        return Status::OK();
                                    })
                            .ok());
            EXPECT_EQ(owner_removals, 0);
            return failure;
        },
        [&](BufferDesc& removed) {
            rollback_removals++;
            EXPECT_EQ(removed.addr, buffer.addr);
            EXPECT_EQ(removed.length, buffer.length);
            EXPECT_EQ(removed.location, buffer.location);
            EXPECT_EQ(removed.transports, buffer.transports);
            EXPECT_EQ(removed.transport_attrs, buffer.transport_attrs);
            EXPECT_EQ(removed.lkey, buffer.lkey);
            EXPECT_EQ(removed.ref_count, 0);
            EXPECT_TRUE(buffersOf(manager->getLocal()).empty());
            // A writer can publish from the callback: the lock is released.
            EXPECT_TRUE(manager
                            ->updateLocal([](SegmentDesc& desc) -> Status {
                                desc.name = "cleanup_callback";
                                return Status::OK();
                            })
                            .ok());
            return Status::OK();
        });
    EXPECT_EQ(status.code(), failure.code());
    EXPECT_EQ(status.message(), failure.message());
    EXPECT_EQ(rollback_removals, 1);
    EXPECT_TRUE(buffersOf(manager->getLocal()).empty());
    EXPECT_EQ(manager->getLocal()->name, "cleanup_callback");
}

TEST(SegmentTrackerTest,
     FailedRemovalPreservesRemainingTransportsAndReference) {
    auto manager = makeManager();
    SegmentTracker tracker(*manager);
    auto buffer = makeBuffer(0x40000, 0x1000);
    buffer.transports = {TCP, MLU};
    std::vector<BufferDesc> descriptors{buffer};
    ASSERT_TRUE(
        tracker.addInBatch(descriptors, [](auto&) { return Status::OK(); })
            .ok());
    EXPECT_FALSE(tracker
                     .remove(buffer.addr, buffer.length,
                             [](BufferDesc& desc) {
                                 desc.transports = {MLU};
                                 return Status::InternalError(
                                     "injected drain failure");
                             })
                     .ok());
    auto snapshot = manager->getLocal();
    ASSERT_EQ(buffersOf(snapshot).size(), 1u);
    EXPECT_EQ(buffersOf(snapshot)[0].ref_count, 1);
    EXPECT_EQ(buffersOf(snapshot)[0].transports,
              std::vector<TransportType>{MLU});
    EXPECT_TRUE(tracker
                    .remove(buffer.addr, buffer.length,
                            [](BufferDesc& desc) {
                                EXPECT_EQ(desc.transports,
                                          std::vector<TransportType>{MLU});
                                return Status::OK();
                            })
                    .ok());
    EXPECT_TRUE(buffersOf(manager->getLocal()).empty());
}

TEST(SegmentTrackerTest, FailedBatchRollbackRetainsFailedRemoval) {
    auto manager = makeManager();
    SegmentTracker tracker(*manager);
    auto buffer = makeBuffer(0x50000, 0x1000);
    auto ok = [](auto&) { return Status::OK(); };
    std::vector<BufferDesc> descriptors{buffer};
    ASSERT_TRUE(tracker.addInBatch(descriptors, ok).ok());
    std::vector<BufferDesc> duplicate{buffer};
    EXPECT_FALSE(
        tracker
            .addInBatch(
                duplicate,
                [&](auto&) {
                    EXPECT_TRUE(
                        tracker.remove(buffer.addr, buffer.length, ok).ok());
                    return Status::InternalError(
                        "injected registration failure");
                },
                [](BufferDesc&) {
                    return Status::InternalError("injected drain failure");
                })
            .ok());
    auto snapshot = manager->getLocal();
    ASSERT_EQ(buffersOf(snapshot).size(), 1u);
    EXPECT_EQ(buffersOf(snapshot)[0].ref_count, 1);
    EXPECT_TRUE(tracker.remove(buffer.addr, buffer.length, ok).ok());
}

TEST(SegmentTrackerTest, AddProbesRealMemoryAndRefCounts) {
    auto manager = makeManager();
    SegmentTracker tracker(*manager);

    constexpr size_t kSize = 1 << 20;
    void* mem = malloc(kSize);
    ASSERT_NE(mem, nullptr);
    auto base = reinterpret_cast<uint64_t>(mem);

    int add_callbacks = 0;
    auto on_add = [&](BufferDesc& desc) -> Status {
        add_callbacks++;
        EXPECT_EQ(desc.addr, base);
        EXPECT_FALSE(desc.location.empty());  // NUMA probe ran
        return Status::OK();
    };
    ASSERT_TRUE(tracker.add(base, kSize, on_add).ok());
    EXPECT_EQ(add_callbacks, 1);
    // Re-adding the same range takes the ref-count fast path: no new probe.
    ASSERT_TRUE(tracker.add(base, kSize, on_add).ok());
    EXPECT_EQ(add_callbacks, 1);
    ASSERT_EQ(buffersOf(manager->getLocal()).size(), 1u);
    EXPECT_EQ(buffersOf(manager->getLocal())[0].ref_count, 2);

    auto noop = [](BufferDesc&) -> Status { return Status::OK(); };
    ASSERT_TRUE(tracker.remove(base, kSize, noop).ok());
    ASSERT_TRUE(tracker.remove(base, kSize, noop).ok());
    EXPECT_TRUE(buffersOf(manager->getLocal()).empty());
    free(mem);
}

// The actual #2477 regression: register/unregister churn concurrent with
// lock-free snapshot readers. With in-place mutation this is a data race on
// MemorySegmentDesc::buffers (vector push_back/erase/sort vs. iteration):
// ThreadSanitizer reports it and the location invariant below can observe
// partially-constructed entries. With copy-on-write snapshots every reader
// observes a fully-consistent (possibly stale) buffer list.
TEST(SegmentTrackerTest, ConcurrentWritersVsSnapshotReaders) {
    auto manager = makeManager();
    SegmentTracker tracker(*manager);

    constexpr int kWriters = 4;
    constexpr int kReaders = 4;
    constexpr int kIterations = 300;
    constexpr int kBuffersPerBatch = 8;
    constexpr uint64_t kLength = 0x1000;

    std::atomic<bool> done{false};
    std::atomic<int> failures{0};

    auto noop = [](std::vector<BufferDesc>&) -> Status { return Status::OK(); };

    std::vector<std::thread> writers;
    writers.reserve(kWriters);
    for (int w = 0; w < kWriters; ++w) {
        writers.emplace_back([&, w] {
            // Writers 0 and 1 share an address range so ref-count bumps,
            // duplicate-registration races and erase-vs-bump interleavings
            // are exercised concurrently, not just disjoint inserts.
            const uint64_t base = (w < 2 ? 1 : w + 1) * 0x100000000ULL;
            for (int iter = 0; iter < kIterations; ++iter) {
                std::vector<BufferDesc> batch;
                batch.reserve(kBuffersPerBatch);
                for (int i = 0; i < kBuffersPerBatch; ++i) {
                    batch.push_back(
                        makeBuffer(base + i * kLength * 2, kLength));
                }
                if (!tracker.addInBatch(batch, noop).ok()) failures++;
                for (int i = 0; i < kBuffersPerBatch; ++i) {
                    auto on_remove = [](BufferDesc&) -> Status {
                        return Status::OK();
                    };
                    if (!tracker
                             .remove(base + i * kLength * 2, kLength, on_remove)
                             .ok())
                        failures++;
                }
            }
        });
    }

    std::vector<std::thread> readers;
    readers.reserve(kReaders);
    for (int r = 0; r < kReaders; ++r) {
        readers.emplace_back([&, r] {
            uint64_t rounds = 0;
            while (!done.load(std::memory_order_acquire)) {
                auto snapshot = manager->getLocal();
                const auto& buffers = buffersOf(snapshot);
                uint64_t prev_addr = 0;
                for (const auto& buf : buffers) {
                    // Entries must be fully constructed and sorted; a torn
                    // read of an in-place mutated vector violates these.
                    if (buf.length != kLength ||
                        buf.location != locationFor(buf.addr) ||
                        buf.addr < prev_addr) {
                        failures++;
                    }
                    prev_addr = buf.addr;
                }
                // Exercise findBuffer() through the snapshot as transports
                // do, and the JSON dump path peers hit via GetSegmentDesc.
                snapshot->findBuffer(0x100000000ULL, kLength);
                if (rounds++ % 64 == 0) {
                    auto dump = manager->getLocalDumpedJson();
                    if (!dump || dump->empty()) failures++;
                }
            }
        });
    }

    for (auto& t : writers) t.join();
    done.store(true, std::memory_order_release);
    for (auto& t : readers) t.join();

    EXPECT_EQ(failures.load(), 0);
    EXPECT_TRUE(buffersOf(manager->getLocal()).empty());
}

namespace {

SegmentDesc memoryDesc(std::vector<BufferDesc> buffers) {
    SegmentDesc desc;
    desc.type = SegmentType::Memory;
    auto& memory = std::get<MemorySegmentDesc>(desc.detail);
    memory.buffers = std::move(buffers);
    memory.buffer_range_index.rebuild(memory.buffers);
    return desc;
}

const BufferDesc* firstCovering(const SegmentDesc& desc, uint64_t base,
                                uint64_t length) {
    if (base + length < base) return nullptr;
    for (const auto& entry : desc.getMemory().buffers) {
        if (entry.addr + entry.length < entry.addr) continue;
        if (entry.addr <= base && base + length <= entry.addr + entry.length)
            return &entry;
    }
    return nullptr;
}

bool indexed(const SegmentDesc& desc) {
    const auto& memory = desc.getMemory();
    return memory.buffer_range_index.validFor(memory.buffers);
}

}  // namespace

TEST(SegmentFindBufferTest, ResolvesAdjacentUnsortedBuffers) {
    auto desc =
        memoryDesc({makeBuffer(0x3000, 0x1000), makeBuffer(0x1000, 0x1000),
                    makeBuffer(0x2000, 0x1000)});
    const auto& buffers = desc.getMemory().buffers;
    ASSERT_TRUE(indexed(desc));
    EXPECT_EQ(desc.findBuffer(0x1000, 0x1000), &buffers[1]);
    EXPECT_EQ(desc.findBuffer(0x1800, 0x800), &buffers[1]);
    EXPECT_EQ(desc.findBuffer(0x1800, 0x801), nullptr);
    EXPECT_EQ(desc.findBuffer(0x2000, 1), &buffers[2]);
    EXPECT_EQ(desc.findBuffer(0x3fff, 1), &buffers[0]);
    EXPECT_EQ(desc.findBuffer(0xfff, 1), nullptr);
    EXPECT_EQ(desc.findBuffer(0x4000, 1), nullptr);
    EXPECT_EQ(desc.findBuffer(0x2000, 0), &buffers[1]);
}

TEST(SegmentFindBufferTest, EmptyAndOverflowingRanges) {
    EXPECT_EQ(memoryDesc({}).findBuffer(0x1000, 1), nullptr);
    const uint64_t top = std::numeric_limits<uint64_t>::max();
    auto desc = memoryDesc(
        {makeBuffer(top - 0xfff, 0x1000), makeBuffer(top - 0x1fff, 0x1000)});
    const auto& buffers = desc.getMemory().buffers;
    ASSERT_TRUE(indexed(desc));
    EXPECT_EQ(desc.findBuffer(top - 0x10, 0x20), nullptr);
    EXPECT_EQ(desc.findBuffer(top - 0x10, 0x10), nullptr);
    EXPECT_EQ(desc.findBuffer(top - 0x1800, 0x800), &buffers[1]);
}

TEST(SegmentFindBufferTest, AliasesResolveToTheFirstListed) {
    auto desc =
        memoryDesc({makeBuffer(0x1000, 0x1000), makeBuffer(0x4000, 0x1000),
                    makeBuffer(0x4000, 0x1000)});
    const auto& buffers = desc.getMemory().buffers;
    ASSERT_TRUE(indexed(desc));
    EXPECT_EQ(desc.findBuffer(0x4100, 0x100), &buffers[1]);
}

TEST(SegmentFindBufferTest, OverlapsKeepTheFirstListedMatch) {
    auto outer_first =
        memoryDesc({makeBuffer(0x1000, 0x3000), makeBuffer(0x2000, 0x1000)});
    EXPECT_FALSE(indexed(outer_first));
    EXPECT_EQ(outer_first.findBuffer(0x2000, 0x100),
              &outer_first.getMemory().buffers[0]);
    auto inner_first =
        memoryDesc({makeBuffer(0x2000, 0x1000), makeBuffer(0x1000, 0x3000)});
    EXPECT_EQ(inner_first.findBuffer(0x2000, 0x100),
              &inner_first.getMemory().buffers[0]);
    EXPECT_EQ(inner_first.findBuffer(0x1000, 0x100),
              &inner_first.getMemory().buffers[1]);
}

TEST(SegmentFindBufferTest, ZeroLengthLookupsKeepTheFirstListedMatch) {
    auto upper_first =
        memoryDesc({makeBuffer(0x100, 0x100), makeBuffer(0x0, 0x100)});
    ASSERT_TRUE(indexed(upper_first));
    EXPECT_EQ(upper_first.findBuffer(0x100, 0),
              &upper_first.getMemory().buffers[0]);
    auto lower_first =
        memoryDesc({makeBuffer(0x0, 0x100), makeBuffer(0x100, 0x100)});
    ASSERT_TRUE(indexed(lower_first));
    EXPECT_EQ(lower_first.findBuffer(0x100, 0),
              &lower_first.getMemory().buffers[0]);
    auto empty_first =
        memoryDesc({makeBuffer(0x2000, 0), makeBuffer(0x1000, 0x1000),
                    makeBuffer(0x2000, 0)});
    ASSERT_TRUE(indexed(empty_first));
    EXPECT_EQ(empty_first.findBuffer(0x2000, 0),
              &empty_first.getMemory().buffers[0]);
    EXPECT_EQ(empty_first.findBuffer(0x2000, 1), nullptr);
    EXPECT_EQ(empty_first.findBuffer(0x3000, 0), nullptr);
}

TEST(SegmentFindBufferTest, MatchesFirstCoveringScan) {
    std::mt19937_64 rng(6157);
    const uint64_t top = std::numeric_limits<uint64_t>::max();
    int indexed_layouts = 0;
    for (int layout = 0; layout < 3000; ++layout) {
        std::vector<BufferDesc> buffers;
        const int count = static_cast<int>(rng() % 10);
        const bool sparse = rng() % 2;
        for (int i = 0; i < count; ++i) {
            const uint64_t slot = rng() % 32;
            const uint64_t addr = sparse ? slot * 0x400 : (rng() % 64) * 0x100;
            const uint64_t length =
                sparse ? 0x100 * (rng() % 5) + 0x100 : 0x100 * (rng() % 8);
            buffers.push_back(makeBuffer(addr, length));
            if (rng() % 8 == 0) buffers.push_back(makeBuffer(addr, length));
        }
        if (rng() % 16 == 0) buffers.push_back(makeBuffer(top - 0x7f, 0x100));
        auto desc = memoryDesc(std::move(buffers));
        indexed_layouts += indexed(desc);
        std::vector<uint64_t> bases{0};
        for (const auto& buffer : desc.getMemory().buffers) {
            const uint64_t end = buffer.addr + buffer.length;
            for (uint64_t edge :
                 {buffer.addr, buffer.addr + buffer.length / 2, end}) {
                bases.insert(bases.end(), {edge - 1, edge, edge + 1});
            }
        }
        for (uint64_t base : bases) {
            for (uint64_t length :
                 {0x0ul, 0x1ul, 0x80ul, 0x100ul, 0x180ul, 0x400ul, top}) {
                ASSERT_EQ(desc.findBuffer(base, length),
                          firstCovering(desc, base, length))
                    << "layout " << layout << " base " << base << " length "
                    << length;
            }
        }
    }
    EXPECT_GT(indexed_layouts, 500);
}

TEST(SegmentFindBufferTest, PublishedAndFetchedSnapshotsStayCurrent) {
    auto manager = makeManager();
    ASSERT_TRUE(manager
                    ->updateLocal([](SegmentDesc& desc) -> Status {
                        auto& detail = std::get<MemorySegmentDesc>(desc.detail);
                        for (uint64_t i = 0; i < 256; ++i)
                            detail.buffers.push_back(
                                makeBuffer(0x100000 + i * 0x2000, 0x1000));
                        return Status::OK();
                    })
                    .ok());
    auto before = manager->getLocal();
    ASSERT_TRUE(indexed(*before));
    ASSERT_NE(before->findBuffer(0x100000 + 200 * 0x2000, 0x1000), nullptr);

    const BufferDesc* erased_in_mutator = &buffersOf(before)[0];
    bool appended_found_in_mutator = false;
    ASSERT_TRUE(manager
                    ->updateLocal([&](SegmentDesc& desc) -> Status {
                        auto& buffers =
                            std::get<MemorySegmentDesc>(desc.detail).buffers;
                        buffers.erase(buffers.begin() + 200);
                        buffers.push_back(makeBuffer(0x1000, 0x1000));
                        erased_in_mutator =
                            desc.findBuffer(0x100000 + 200 * 0x2000, 0x1000);
                        appended_found_in_mutator =
                            desc.findBuffer(0x1000, 0x800) == &buffers.back();
                        return Status::OK();
                    })
                    .ok());
    EXPECT_EQ(erased_in_mutator, nullptr);
    EXPECT_TRUE(appended_found_in_mutator);
    auto after = manager->getLocal();
    ASSERT_TRUE(indexed(*after));
    EXPECT_EQ(after->findBuffer(0x100000 + 200 * 0x2000, 0x1000), nullptr);
    EXPECT_NE(before->findBuffer(0x100000 + 200 * 0x2000, 0x1000), nullptr);
    EXPECT_EQ(after->findBuffer(0x1000, 0x800), &buffersOf(after).back());
    EXPECT_EQ(after->findBuffer(0x100000 + 201 * 0x2000, 0x1000),
              &buffersOf(after)[200]);

    json encoded = *after;
    SegmentDesc fetched;
    fetched = encoded.get<SegmentDesc>();
    ASSERT_TRUE(indexed(fetched));
    EXPECT_EQ(fetched.findBuffer(0x100000 + 201 * 0x2000, 0x1000),
              &fetched.getMemory().buffers[200]);

    SegmentDesc copied = *after;
    EXPECT_FALSE(indexed(copied));
    EXPECT_EQ(copied.findBuffer(0x100000 + 201 * 0x2000, 0x1000),
              &copied.getMemory().buffers[200]);
}

}  // namespace tent
}  // namespace mooncake
