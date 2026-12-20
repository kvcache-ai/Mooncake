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
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "tent/common/utils/os.h"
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

// Registry whose lookups block until released, standing in for a peer that
// has stopped answering GetSegmentDesc.
class GatedRegistry : public SegmentRegistry {
   public:
    Status getSegmentDesc(SegmentDescRef& desc,
                          const std::string& segment_name) override {
        calls.fetch_add(1);
        std::unique_lock<std::mutex> lock(mu_);
        cv_.wait(lock, [this] { return open_; });
        if (fail) return Status::RpcServiceError("peer unavailable");
        auto result = std::make_shared<SegmentDesc>();
        result->name = segment_name;
        result->type = SegmentType::Memory;
        result->detail = MemorySegmentDesc{};
        desc = result;
        return Status::OK();
    }
    Status putSegmentDesc(SegmentDescRef&) override { return Status::OK(); }
    Status deleteSegmentDesc(const std::string&) override {
        return Status::OK();
    }

    void open() {
        std::lock_guard<std::mutex> lock(mu_);
        open_ = true;
        cv_.notify_all();
    }

    std::atomic<int> calls{0};
    std::atomic<bool> fail{false};

   private:
    std::mutex mu_;
    std::condition_variable cv_;
    bool open_ = false;
};

// Calls withCachedSegmentNoWait until the background fetch has finished.
Status waitNoWait(SegmentManager& manager, SegmentID id, std::string& name) {
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (true) {
        SegmentDescRef pin;
        bool pending = false;
        auto status = manager.withCachedSegmentNoWait(id, pin, pending, 0,
                                                      [&](SegmentDesc* desc) {
                                                          name = desc->name;
                                                          return Status::OK();
                                                      });
        if (!pending) return status;
        if (std::chrono::steady_clock::now() > deadline)
            return Status::InternalError("fetch did not finish");
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}

}  // namespace

TEST(SegmentManagerTest, NoWaitLookupDoesNotBlockOnUnresponsivePeer) {
    auto owned = std::make_unique<GatedRegistry>();
    auto* registry = owned.get();
    SegmentManager manager(std::move(owned));
    SegmentID id;
    ASSERT_TRUE(manager.openRemote(id, "peer").ok());

    for (int i = 0; i < 3; ++i) {
        SegmentDescRef pin;
        bool pending = false;
        auto start = std::chrono::steady_clock::now();
        auto status = manager.withCachedSegmentNoWait(
            id, pin, pending, 0, [](SegmentDesc*) { return Status::OK(); });
        EXPECT_LT(std::chrono::steady_clock::now() - start,
                  std::chrono::milliseconds(100));
        EXPECT_TRUE(pending);
        EXPECT_FALSE(status.ok());
    }
    // Repeated misses share one background fetch.
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (registry->calls.load() == 0 &&
           std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    EXPECT_EQ(registry->calls.load(), 1);

    registry->open();
    std::string name;
    ASSERT_TRUE(waitNoWait(manager, id, name).ok());
    EXPECT_EQ(name, "peer");

    // Another thread finds the descriptor in the shared cache.
    std::thread other([&] {
        std::string other_name;
        SegmentDescRef pin;
        bool pending = true;
        auto status = manager.withCachedSegmentNoWait(
            id, pin, pending, 0, [&](SegmentDesc* desc) {
                other_name = desc->name;
                return Status::OK();
            });
        EXPECT_TRUE(status.ok());
        EXPECT_FALSE(pending);
        EXPECT_EQ(other_name, "peer");
    });
    other.join();
    EXPECT_EQ(registry->calls.load(), 1);
}

TEST(SegmentManagerTest, BlockingLookupFillsSharedCache) {
    auto owned = std::make_unique<GatedRegistry>();
    auto* registry = owned.get();
    registry->open();
    SegmentManager manager(std::move(owned));
    SegmentID id;
    ASSERT_TRUE(manager.openRemote(id, "peer").ok());

    std::thread fetcher([&] {
        SegmentDescRef pin;
        EXPECT_TRUE(manager
                        .withCachedSegment(
                            id, pin, [](SegmentDesc*) { return Status::OK(); })
                        .ok());
    });
    fetcher.join();
    SegmentDescRef pin;
    bool pending = true;
    EXPECT_TRUE(
        manager
            .withCachedSegmentNoWait(id, pin, pending, 0,
                                     [](SegmentDesc*) { return Status::OK(); })
            .ok());
    EXPECT_FALSE(pending);
    EXPECT_EQ(registry->calls.load(), 1);

    // invalidateRemote drops the shared copy too.
    ASSERT_TRUE(manager.invalidateRemote(id).ok());
    std::string name;
    ASSERT_TRUE(waitNoWait(manager, id, name).ok());
    EXPECT_EQ(registry->calls.load(), 2);
}

TEST(SegmentManagerTest, FailedBackgroundFetchIsHeldBeforeRetry) {
    auto owned = std::make_unique<GatedRegistry>();
    auto* registry = owned.get();
    registry->fail = true;
    registry->open();
    SegmentManager manager(std::move(owned));
    SegmentID id;
    ASSERT_TRUE(manager.openRemote(id, "peer").ok());

    std::string name;
    auto status = waitNoWait(manager, id, name);
    EXPECT_TRUE(status.IsRpcServiceError()) << status.ToString();
    // During the hold the error is returned without another lookup.
    status = waitNoWait(manager, id, name);
    EXPECT_TRUE(status.IsRpcServiceError()) << status.ToString();
    EXPECT_EQ(registry->calls.load(), 1);

    // After the hold one new lookup is made, and it succeeds.
    registry->fail = false;
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    do {
        status = waitNoWait(manager, id, name);
        if (status.ok()) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    } while (std::chrono::steady_clock::now() < deadline);
    ASSERT_TRUE(status.ok()) << status.ToString();
    EXPECT_EQ(name, "peer");
    EXPECT_EQ(registry->calls.load(), 2);
}

namespace {

// Registry whose n-th lookup returns a descriptor named "v<n>"; with
// gate_first, the first lookup waits until open() is called.
class SequenceRegistry : public SegmentRegistry {
   public:
    explicit SequenceRegistry(bool gate_first) : gated_(gate_first) {}

    Status getSegmentDesc(SegmentDescRef& desc, const std::string&) override {
        const int n = calls.fetch_add(1) + 1;
        if (n == 1) {
            std::unique_lock<std::mutex> lock(mu_);
            cv_.wait(lock, [this] { return !gated_; });
        }
        auto result = std::make_shared<SegmentDesc>();
        result->name = "v" + std::to_string(n);
        result->type = SegmentType::Memory;
        result->detail = MemorySegmentDesc{};
        desc = result;
        return Status::OK();
    }
    Status putSegmentDesc(SegmentDescRef&) override { return Status::OK(); }
    Status deleteSegmentDesc(const std::string&) override {
        return Status::OK();
    }

    void open() {
        std::lock_guard<std::mutex> lock(mu_);
        gated_ = false;
        cv_.notify_all();
    }

    std::atomic<int> calls{0};

   private:
    std::mutex mu_;
    std::condition_variable cv_;
    bool gated_;
};

std::string cachedName(SegmentManager& manager, SegmentID id) {
    SegmentDescRef desc;
    EXPECT_TRUE(manager.getRemoteCached(desc, id).ok());
    return desc ? desc->name : "";
}

}  // namespace

// The descriptor that failed was dropped and another thread had already
// published a newer one: the operation must run again on that one.
TEST(SegmentManagerTest, NoWaitLookupRerunsOperationOnNewerSnapshot) {
    auto owned = std::make_unique<SequenceRegistry>(false);
    auto* registry = owned.get();
    SegmentManager manager(std::move(owned));
    SegmentID id;
    ASSERT_TRUE(manager.openRemote(id, "peer").ok());
    ASSERT_EQ(cachedName(manager, id), "v1");  // this thread caches v1

    std::thread other([&] {
        ASSERT_TRUE(manager.invalidateRemote(id).ok());
        EXPECT_EQ(cachedName(manager, id), "v2");  // publishes v2
    });
    other.join();
    ASSERT_EQ(registry->calls.load(), 2);

    int runs = 0;
    std::string seen;
    SegmentDescRef pin;
    bool pending = true;
    auto status = manager.withCachedSegmentNoWait(
        id, pin, pending, getCurrentTimeInNano(), [&](SegmentDesc* desc) {
            ++runs;
            if (desc->name == "v1")
                return Status::NeedsRefreshCache("no such buffer in v1");
            seen = desc->name;
            return Status::OK();
        });
    EXPECT_TRUE(status.ok()) << status.ToString();
    EXPECT_FALSE(pending);
    EXPECT_EQ(runs, 2);
    EXPECT_EQ(seen, "v2");
    ASSERT_TRUE(pin);
    EXPECT_EQ(pin->name, "v2");
    EXPECT_EQ(registry->calls.load(), 2);
}

// A descriptor fetched after the request was submitted that still fails is
// final, as withCachedSegment()'s single refetch is.
TEST(SegmentManagerTest, NoWaitLookupFailsWhenFreshFetchStillInvalid) {
    auto owned = std::make_unique<SequenceRegistry>(false);
    auto* registry = owned.get();
    SegmentManager manager(std::move(owned));
    SegmentID id;
    ASSERT_TRUE(manager.openRemote(id, "peer").ok());
    ASSERT_EQ(cachedName(manager, id), "v1");
    const uint64_t submitted = getCurrentTimeInNano();

    std::vector<std::string> seen;
    auto stale = [&](SegmentDesc* desc) {
        seen.push_back(desc->name);
        return Status::NeedsRefreshCache("no such buffer");
    };
    SegmentDescRef pin;
    bool pending = false;
    auto status =
        manager.withCachedSegmentNoWait(id, pin, pending, submitted, stale);
    EXPECT_TRUE(pending) << status.ToString();

    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (pending && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        status =
            manager.withCachedSegmentNoWait(id, pin, pending, submitted, stale);
    }
    EXPECT_FALSE(pending);
    EXPECT_TRUE(status.IsInvalidEntry()) << status.ToString();
    EXPECT_EQ(seen, (std::vector<std::string>{"v1", "v2"}));
    EXPECT_EQ(registry->calls.load(), 2);
}

// A fetch that started earlier but returned later must not replace the
// shared entry; and a thread taking the entry gets its own copy.
TEST(SegmentManagerTest, OlderFetchDoesNotReplaceNewerSharedEntry) {
    auto owned = std::make_unique<SequenceRegistry>(true);
    auto* registry = owned.get();
    SegmentManager manager(std::move(owned));
    SegmentID id;
    ASSERT_TRUE(manager.openRemote(id, "peer").ok());

    std::thread slow([&] { EXPECT_EQ(cachedName(manager, id), "v1"); });
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (registry->calls.load() == 0 &&
           std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    ASSERT_EQ(registry->calls.load(), 1);

    SegmentDescRef mine;
    ASSERT_TRUE(manager.getRemoteCached(mine, id).ok());
    EXPECT_EQ(mine->name, "v2");
    registry->open();
    slow.join();

    // Two threads taking the shared entry each get their own copy, so they
    // never contend on one reference count.
    SegmentDescRef first, second;
    for (auto* out : {&first, &second}) {
        std::thread reader([&manager, id, out] {
            bool pending = true;
            ASSERT_TRUE(manager.tryGetRemoteCached(*out, id, pending).ok());
            EXPECT_FALSE(pending);
        });
        reader.join();
    }
    ASSERT_TRUE(first && second);
    EXPECT_EQ(first->name, "v2");
    EXPECT_EQ(second->name, "v2");
    EXPECT_NE(first.get(), second.get());
    EXPECT_NE(first.get(), mine.get());
    EXPECT_EQ(registry->calls.load(), 2);
}

namespace {

class FakeSegmentRegistry : public SegmentRegistry {
   public:
    void setDesc(const std::string& name, SegmentDescRef desc) {
        std::lock_guard<std::mutex> guard(mu_);
        descs_[name] = std::move(desc);
    }

    void setFailNext(bool fail) {
        std::lock_guard<std::mutex> guard(mu_);
        fail_next_ = fail;
    }

    int getCount() const {
        std::lock_guard<std::mutex> guard(mu_);
        return get_count_;
    }

    Status getSegmentDesc(SegmentDescRef& desc,
                          const std::string& segment_name) override {
        std::lock_guard<std::mutex> guard(mu_);
        ++get_count_;
        if (fail_next_) {
            fail_next_ = false;
            return Status::RpcServiceError("injected registry error");
        }
        auto it = descs_.find(segment_name);
        if (it == descs_.end()) {
            return Status::InvalidArgument("unknown segment");
        }
        desc = it->second;
        return Status::OK();
    }

    Status putSegmentDesc(SegmentDescRef&) override { return Status::OK(); }

    Status deleteSegmentDesc(const std::string&) override {
        return Status::OK();
    }

   private:
    mutable std::mutex mu_;
    std::unordered_map<std::string, SegmentDescRef> descs_;
    bool fail_next_ = false;
    int get_count_ = 0;
};

SegmentDescRef makeRemoteDesc(const std::string& name, uint64_t addr,
                              uint64_t length) {
    auto desc = std::make_shared<SegmentDesc>();
    desc->name = name;
    desc->type = SegmentType::Memory;
    desc->machine_id = "remote_machine";
    MemorySegmentDesc detail;
    detail.buffers.push_back(makeBuffer(addr, length));
    desc->detail = std::move(detail);
    return desc;
}

}  // namespace

TEST(SegmentManagerTest, RefreshRemoteRejectsEmptyAndUncached) {
    auto registry = std::make_unique<FakeSegmentRegistry>();
    auto* registry_ptr = registry.get();
    SegmentManager manager(std::move(registry));

    EXPECT_FALSE(manager.refreshRemote("").ok());
    EXPECT_FALSE(manager.refreshRemote("127.0.0.1:19999").ok());
    EXPECT_EQ(registry_ptr->getCount(), 0);
}

TEST(SegmentManagerTest, RefreshRemoteInvalidatesCachedDescAcrossThreads) {
    auto registry = std::make_unique<FakeSegmentRegistry>();
    auto* registry_ptr = registry.get();
    const std::string peer = "127.0.0.1:20001";
    registry_ptr->setDesc(peer, makeRemoteDesc(peer, 0x10000, 0x1000));

    SegmentManager manager(std::move(registry));
    SegmentID handle = 0;
    ASSERT_TRUE(manager.openRemote(handle, peer).ok());

    SegmentDescRef initial_main;
    ASSERT_TRUE(manager.getRemoteCached(initial_main, handle).ok());
    ASSERT_EQ(buffersOf(initial_main).size(), 1u);
    EXPECT_EQ(buffersOf(initial_main)[0].addr, 0x10000u);

    std::atomic<bool> worker_primed{false};
    std::atomic<bool> start_recheck{false};
    bool worker_timed_out = false;
    uint64_t worker_before = 0;
    uint64_t worker_after = 0;
    std::thread worker([&] {
        SegmentDescRef ref;
        const bool initial_ok = manager.getRemoteCached(ref, handle).ok();
        EXPECT_TRUE(initial_ok);
        if (initial_ok && !buffersOf(ref).empty()) {
            worker_before = buffersOf(ref)[0].addr;
        }
        worker_primed.store(true, std::memory_order_release);
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (!start_recheck.load(std::memory_order_acquire)) {
            if (std::chrono::steady_clock::now() >= deadline) {
                worker_timed_out = true;
                return;
            }
            std::this_thread::yield();
        }
        SegmentDescRef refreshed;
        const bool refreshed_ok =
            manager.getRemoteCached(refreshed, handle).ok();
        EXPECT_TRUE(refreshed_ok);
        if (refreshed_ok && !buffersOf(refreshed).empty()) {
            worker_after = buffersOf(refreshed)[0].addr;
        }
    });
    struct WorkerJoinGuard {
        std::atomic<bool>& release;
        std::thread& thread;
        ~WorkerJoinGuard() {
            release.store(true, std::memory_order_release);
            if (thread.joinable()) thread.join();
        }
    } join_guard{start_recheck, worker};

    const auto prime_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!worker_primed.load(std::memory_order_acquire)) {
        ASSERT_LT(std::chrono::steady_clock::now(), prime_deadline);
        std::this_thread::yield();
    }

    registry_ptr->setDesc(peer, makeRemoteDesc(peer, 0x20000, 0x2000));
    ASSERT_TRUE(manager.refreshRemote(peer).ok());

    SegmentID handle_after = 0;
    ASSERT_TRUE(manager.openRemote(handle_after, peer).ok());
    EXPECT_EQ(handle_after, handle);
    SegmentDescRef refreshed_main;
    ASSERT_TRUE(manager.getRemoteCached(refreshed_main, handle).ok());
    EXPECT_EQ(buffersOf(refreshed_main)[0].addr, 0x20000u);

    start_recheck.store(true, std::memory_order_release);
    worker.join();
    EXPECT_FALSE(worker_timed_out);
    EXPECT_EQ(worker_before, 0x10000u);
    EXPECT_EQ(worker_after, 0x20000u);

    const int calls_before_failed_refresh = registry_ptr->getCount();
    registry_ptr->setFailNext(true);
    EXPECT_FALSE(manager.refreshRemote(peer).ok());
    EXPECT_EQ(registry_ptr->getCount(), calls_before_failed_refresh + 1);
    SegmentDescRef still_cached;
    ASSERT_TRUE(manager.getRemoteCached(still_cached, handle).ok());
    EXPECT_EQ(buffersOf(still_cached)[0].addr, 0x20000u);
    EXPECT_EQ(registry_ptr->getCount(), calls_before_failed_refresh + 1);
}

TEST(SegmentManagerTest, RefreshRemoteClearsFailedBackgroundFetchHold) {
    auto owned = std::make_unique<GatedRegistry>();
    auto* registry = owned.get();
    registry->fail = true;
    registry->open();
    SegmentManager manager(std::move(owned));
    SegmentID id = 0;
    ASSERT_TRUE(manager.openRemote(id, "peer").ok());

    std::string name;
    auto status = waitNoWait(manager, id, name);
    EXPECT_TRUE(status.IsRpcServiceError()) << status.ToString();

    // Recovery followed by explicit refreshRemote() should clear the held
    // background fetch failure immediately instead of waiting
    // kFailedFetchHoldNs.
    registry->fail = false;
    ASSERT_TRUE(manager.refreshRemote("peer").ok());
    status = waitNoWait(manager, id, name);
    EXPECT_TRUE(status.ok()) << status.ToString();
    EXPECT_EQ(name, "peer");
}

TEST(SegmentManagerTest, RefreshRemoteIgnoresStaleInflightBackgroundFetch) {
    class StagedFetchRegistry : public SegmentRegistry {
       public:
        struct CallSpec {
            bool gated = false;
            bool fail = false;
            std::string name;
        };

        void addCall(CallSpec spec) {
            std::lock_guard<std::mutex> lock(mu_);
            specs_.push_back(std::move(spec));
        }

        void releaseCall(int index) {
            std::lock_guard<std::mutex> lock(mu_);
            released_.insert(index);
            cv_.notify_all();
        }

        void releaseAll() {
            std::lock_guard<std::mutex> lock(mu_);
            release_all_ = true;
            cv_.notify_all();
        }

        bool waitEntered(int index) {
            std::unique_lock<std::mutex> lock(mu_);
            return cv_.wait_for(lock, std::chrono::seconds(5), [this, index] {
                return entered_.count(index) > 0;
            });
        }

        bool waitExited(int index) {
            std::unique_lock<std::mutex> lock(mu_);
            return cv_.wait_for(lock, std::chrono::seconds(5), [this, index] {
                return exited_.count(index) > 0;
            });
        }

        Status getSegmentDesc(SegmentDescRef& desc,
                              const std::string& segment_name) override {
            int idx = 0;
            CallSpec spec;
            {
                std::unique_lock<std::mutex> lock(mu_);
                idx = next_call_++;
                if (idx < static_cast<int>(specs_.size())) {
                    spec = specs_[idx];
                } else {
                    spec.name = segment_name;
                }
                entered_.insert(idx);
                cv_.notify_all();
                if (spec.gated) {
                    cv_.wait(lock, [this, idx] {
                        return release_all_ || released_.count(idx) > 0;
                    });
                }
            }
            struct ExitNotifier {
                std::mutex& mu;
                std::condition_variable& cv;
                std::unordered_set<int>& exited;
                int index;
                ~ExitNotifier() {
                    std::lock_guard<std::mutex> lock(mu);
                    exited.insert(index);
                    cv.notify_all();
                }
            } notifier{mu_, cv_, exited_, idx};
            if (spec.fail) {
                return Status::RpcServiceError("stale fetch failure");
            }
            auto result = std::make_shared<SegmentDesc>();
            result->name = spec.name.empty() ? segment_name : spec.name;
            result->type = SegmentType::Memory;
            result->detail = MemorySegmentDesc{};
            desc = result;
            return Status::OK();
        }

        Status putSegmentDesc(SegmentDescRef&) override { return Status::OK(); }
        Status deleteSegmentDesc(const std::string&) override {
            return Status::OK();
        }

        int callCount() const {
            std::lock_guard<std::mutex> lock(mu_);
            return next_call_;
        }

       private:
        mutable std::mutex mu_;
        std::condition_variable cv_;
        std::vector<CallSpec> specs_;
        std::unordered_set<int> entered_;
        std::unordered_set<int> released_;
        std::unordered_set<int> exited_;
        bool release_all_ = false;
        int next_call_ = 0;
    };

    struct ReleaseAllGuard {
        StagedFetchRegistry* registry;
        ~ReleaseAllGuard() { registry->releaseAll(); }
    };

    // Case 1: stale in-flight background fetch fails after refreshRemote() and
    // a new background fetch B is already in flight. A's late failure must not
    // overwrite B or install a failure hold.
    {
        auto owned = std::make_unique<StagedFetchRegistry>();
        auto* registry = owned.get();
        registry->addCall({true, true, "stale_fail"});
        registry->addCall({false, false, "refreshed"});
        registry->addCall({true, false, "fresh_b"});
        SegmentManager manager(std::move(owned));
        ReleaseAllGuard release_guard{registry};
        SegmentID id = 0;
        ASSERT_TRUE(manager.openRemote(id, "peer").ok());

        SegmentDescRef desc;
        bool pending = false;
        EXPECT_FALSE(manager.tryGetRemoteCached(desc, id, pending).ok());
        EXPECT_TRUE(pending);
        ASSERT_TRUE(registry->waitEntered(0));

        ASSERT_TRUE(manager.refreshRemote("peer").ok());

        pending = false;
        EXPECT_FALSE(manager.tryGetRemoteCached(desc, id, pending).ok());
        EXPECT_TRUE(pending);
        ASSERT_TRUE(registry->waitEntered(2));

        registry->releaseCall(0);
        ASSERT_TRUE(registry->waitExited(0));
        std::this_thread::sleep_for(std::chrono::milliseconds(20));

        // B is still in flight; stale A's error must not have replaced it.
        pending = false;
        EXPECT_FALSE(manager.tryGetRemoteCached(desc, id, pending).ok());
        EXPECT_TRUE(pending);
        EXPECT_EQ(registry->callCount(), 3);

        registry->releaseCall(2);
        std::string name;
        ASSERT_TRUE(waitNoWait(manager, id, name).ok());
        EXPECT_EQ(name, "fresh_b");
    }

    // Case 2: stale in-flight background fetch succeeds late after
    // refreshRemote() and B is in flight. A's late success must neither
    // publish the stale descriptor nor erase B's inflight state.
    {
        auto owned = std::make_unique<StagedFetchRegistry>();
        auto* registry = owned.get();
        registry->addCall({true, false, "stale_ok"});
        registry->addCall({false, false, "refreshed"});
        registry->addCall({true, false, "fresh_b"});
        SegmentManager manager(std::move(owned));
        ReleaseAllGuard release_guard{registry};
        SegmentID id = 0;
        ASSERT_TRUE(manager.openRemote(id, "peer").ok());

        SegmentDescRef desc;
        bool pending = false;
        EXPECT_FALSE(manager.tryGetRemoteCached(desc, id, pending).ok());
        EXPECT_TRUE(pending);
        ASSERT_TRUE(registry->waitEntered(0));

        ASSERT_TRUE(manager.refreshRemote("peer").ok());

        pending = false;
        EXPECT_FALSE(manager.tryGetRemoteCached(desc, id, pending).ok());
        EXPECT_TRUE(pending);
        ASSERT_TRUE(registry->waitEntered(2));

        registry->releaseCall(0);
        ASSERT_TRUE(registry->waitExited(0));
        std::this_thread::sleep_for(std::chrono::milliseconds(20));

        // Must stay pending on B without launching a duplicate 4th fetch.
        pending = false;
        EXPECT_FALSE(manager.tryGetRemoteCached(desc, id, pending).ok());
        EXPECT_TRUE(pending);
        EXPECT_EQ(registry->callCount(), 3);

        registry->releaseCall(2);
        std::string name;
        ASSERT_TRUE(waitNoWait(manager, id, name).ok());
        EXPECT_EQ(name, "fresh_b");
    }
}

TEST(SegmentManagerTest, RefreshRemoteFailsIfSegmentClosedConcurrently) {
    auto owned = std::make_unique<GatedRegistry>();
    auto* registry = owned.get();
    SegmentManager manager(std::move(owned));
    SegmentID id = 0;
    ASSERT_TRUE(manager.openRemote(id, "peer").ok());

    Status refresh_status = Status::OK();
    std::thread refresher(
        [&] { refresh_status = manager.refreshRemote("peer"); });
    struct RefresherGuard {
        GatedRegistry* registry;
        std::thread& thread;
        ~RefresherGuard() {
            registry->open();
            if (thread.joinable()) thread.join();
        }
    } refresher_guard{registry, refresher};

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (registry->calls.load() == 0 &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(registry->calls.load(), 1);

    ASSERT_TRUE(manager.closeRemote(id).ok());
    registry->open();
    refresher.join();
    EXPECT_FALSE(refresh_status.ok());
}

}  // namespace tent
}  // namespace mooncake
