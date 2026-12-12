#include "rpc_service.h"
#include "placement/candidate.h"
#include "offset_allocator/offset_allocator.h"
#include <gtest/gtest.h>
#include <atomic>
#include <barrier>
#include <future>
#include <functional>
#include <limits>
#include <map>
#include <mutex>
#include <thread>

namespace mooncake {
namespace {

class BatchContract : public testing::Test {
   protected:
    void SetUp() override {
        WrappedMasterServiceConfig c;
        c.default_kv_lease_ttl = 100;
        c.enable_metric_reporting = false;
        c.memory_allocator = BufferAllocatorType::OFFSET;
        c.allocation_strategy_type = AllocationStrategyType::RANDOM;
        c.eviction_ratio = 0;
        c.client_active_ttl_sec = 600;
        service = std::make_unique<WrappedMasterService>(c);
        owner = generate_uuid();
        segment.id = generate_uuid();
        segment.name = "127.0.0.1:17814";
        segment.te_endpoint = segment.name;
        segment.base = 0x100000000;
        segment.size = 2 * 1024 * 1024;
        ASSERT_TRUE(service->MountSegment(segment, owner));
    }
    auto put(const std::vector<std::string>& keys,
             const std::vector<uint64_t>& sizes,
             const ReplicateConfig& config = {}) {
        return service->BatchPutStart(owner, keys, sizes, config);
    }
    void revoke(const std::vector<std::string>& keys) {
        auto r = service->BatchPutRevoke(owner, keys);
        ASSERT_EQ(r.size(), keys.size());
        for (auto& x : r) ASSERT_TRUE(x);
    }
    std::unique_ptr<WrappedMasterService> service;
    UUID owner;
    Segment segment;
};

TEST_F(BatchContract, IndependentRegionsReleaseAcrossChunkBoundary) {
    std::vector<std::string> keys;
    for (int i = 0; i < 65; ++i)
        keys.push_back("independent-" + std::to_string(i));
    auto r = put(keys, std::vector<uint64_t>(keys.size(), 4096));
    ASSERT_EQ(r.size(), keys.size());
    std::map<uint64_t, uint64_t> ranges;
    for (auto& x : r) {
        ASSERT_TRUE(x);
        ASSERT_EQ(x->size(), 1);
        auto d = x->front().get_memory_descriptor().buffer_descriptor;
        EXPECT_EQ(d.size_, 4096);
        EXPECT_TRUE(ranges.emplace(d.buffer_address_, d.size_).second);
    }
    uint64_t end = 0;
    for (auto [address, size] : ranges) {
        EXPECT_GE(address, end);
        end = address + size;
    }
    revoke({keys[1], keys[33]});
    auto replacements = put({"replace-a", "replace-b"}, {4096, 4096});
    for (auto& x : replacements) ASSERT_TRUE(x);
    std::vector<std::string> remaining;
    for (size_t i = 0; i < keys.size(); ++i)
        if (i != 1 && i != 33) remaining.push_back(keys[i]);
    revoke(remaining);
    revoke({"replace-a", "replace-b"});
    auto full = put({"entire-segment"}, {segment.size});
    ASSERT_TRUE(full[0]);
    revoke({"entire-segment"});
}

TEST_F(BatchContract, DuplicatesExistingAndInvalidKeysKeepInputOrder) {
    auto r =
        put({"", "dup", "dup", "zero", "tail"}, {4096, 4096, 4096, 0, 4096});
    ASSERT_EQ(r.size(), 5);
    EXPECT_EQ(r[0].error(), ErrorCode::INVALID_PARAMS);
    ASSERT_TRUE(r[1]);
    EXPECT_EQ(r[2].error(), ErrorCode::OBJECT_ALREADY_EXISTS);
    EXPECT_EQ(r[3].error(), ErrorCode::INVALID_PARAMS);
    ASSERT_TRUE(r[4]);
    auto again = put({"dup", "other"}, {4096, 4096});
    EXPECT_EQ(again[0].error(), ErrorCode::OBJECT_ALREADY_EXISTS);
    ASSERT_TRUE(again[1]);
    revoke({"dup", "tail", "other"});
    ASSERT_TRUE(put({"full"}, {segment.size})[0]);
}

TEST_F(BatchContract,
       PartialCapacityFailureReleasesTrialsBeforeOrderedFallback) {
    auto r = put({"a", "b", "c"},
                 {segment.size / 2, segment.size / 2, segment.size / 2});
    ASSERT_EQ(r.size(), 3);
    ASSERT_TRUE(r[0]);
    ASSERT_TRUE(r[1]);
    ASSERT_FALSE(r[2]);
    EXPECT_EQ(r[2].error(), ErrorCode::NO_AVAILABLE_HANDLE);
    revoke({"a"});
    auto retry = put({"b", "c"}, {segment.size / 2, segment.size / 2});
    EXPECT_EQ(retry[0].error(), ErrorCode::OBJECT_ALREADY_EXISTS);
    ASSERT_TRUE(retry[1]);
    revoke({"b", "c"});
    ASSERT_TRUE(put({"full"}, {segment.size})[0]);
}

TEST_F(BatchContract, MismatchedAndInvalidHintsAllocateNothing) {
    auto r = put({"a", "b"}, {4096});
    for (auto& x : r) EXPECT_EQ(x.error(), ErrorCode::INVALID_PARAMS);
    ReplicateConfig c;
    c.session_ids = std::vector<std::string>{"one"};
    r = put({"a", "b"}, {4096, 4096}, c);
    for (auto& x : r) EXPECT_EQ(x.error(), ErrorCode::INVALID_PARAMS);
    c = {};
    c.group_ids = std::vector<std::string>{"one"};
    r = put({"a", "b"}, {4096, 4096}, c);
    for (auto& x : r) EXPECT_EQ(x.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_TRUE(put({}, {}).empty());
    ASSERT_TRUE(put({"full"}, {segment.size})[0]);
}

TEST_F(BatchContract, PlacementHintsAndSameNodeUseOrdinarySemantics) {
    ReplicateConfig c;
    c.preferred_segment = segment.name;
    for (auto& x : put({"preferred-a", "preferred-b"}, {4096, 4096}, c))
        ASSERT_TRUE(x);
    c = {};
    c.prefer_alloc_in_same_node = true;
    auto r = put({"same-a", "same-b"}, {4096, 4096}, c);
    for (auto& x : r) ASSERT_TRUE(x);
    EXPECT_EQ(r[0]->front()
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              r[1]->front()
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_);
    c = {};
    c.group_ids = std::vector<std::string>{"group", "group"};
    for (auto& x : put({"group-a", "group-b"}, {4096, 4096}, c)) ASSERT_TRUE(x);
    c = {};
    c.replica_num = 2;
    // Memory-only allocation is best effort: one replica may satisfy a
    // request for two. This behavior is intentionally preserved on fallback.
    for (auto& x : put({"two-a", "two-b"}, {4096, 4096}, c)) {
        ASSERT_TRUE(x);
        EXPECT_EQ(x->size(), 1);
    }
}

TEST_F(BatchContract, UnmountAndRemountNeverReturnOldAddress) {
    auto r = put({"old-a", "old-b"}, {4096, 4096});
    for (auto& x : r) ASSERT_TRUE(x);
    ASSERT_TRUE(service->UnmountSegment(segment.id, owner));
    r = put({"none-a", "none-b"}, {4096, 4096});
    for (auto& x : r) EXPECT_FALSE(x);
    segment.id = generate_uuid();
    segment.base += 16 * 1024 * 1024;
    ASSERT_TRUE(service->MountSegment(segment, owner));
    r = put({"new-a", "new-b"}, {4096, 4096});
    for (auto& x : r) {
        ASSERT_TRUE(x);
        EXPECT_GE(x->front()
                      .get_memory_descriptor()
                      .buffer_descriptor.buffer_address_,
                  segment.base);
    }
}

TEST_F(BatchContract, ConcurrentOverlappingBatchesPublishEachKeyOnce) {
    std::barrier gate(4);
    std::atomic<int> successes{0}, exists{0}, errors{0};
    std::vector<std::thread> workers;
    for (int rank = 0; rank < 4; ++rank)
        workers.emplace_back([&] {
            gate.arrive_and_wait();
            std::vector<std::string> keys;
            for (int i = 0; i < 64; ++i)
                keys.push_back("shared-" + std::to_string(i));
            auto r = put(keys, std::vector<uint64_t>(64, 4096));
            for (auto& x : r) {
                if (x)
                    ++successes;
                else if (x.error() == ErrorCode::OBJECT_ALREADY_EXISTS)
                    ++exists;
                else
                    ++errors;
            }
        });
    for (auto& t : workers) t.join();
    EXPECT_EQ(successes, 64);
    EXPECT_EQ(exists, 192);
    EXPECT_EQ(errors, 0);
    std::vector<std::string> keys;
    for (int i = 0; i < 64; ++i) keys.push_back("shared-" + std::to_string(i));
    revoke(keys);
    ASSERT_TRUE(put({"full"}, {segment.size})[0]);
}

TEST_F(BatchContract, UnhintedBatchExcludesMnnvlAndExplicitFabricFallsBack) {
    Segment foreign = segment;
    foreign.id = generate_uuid();
    foreign.name = "foreign";
    foreign.te_endpoint = "foreign:17815";
    foreign.base += 64 * 1024 * 1024;
    foreign.protocol = "mnnvl";
    foreign.physical_placement =
        PhysicalPlacement{"fabric-b", "rack1", "foreign", 3, 0};
    ASSERT_TRUE(service->MountSegment(foreign, owner));
    std::vector<std::string> keys;
    for (int i = 0; i < 65; ++i)
        keys.push_back("fabric-unhinted-" + std::to_string(i));
    auto r = put(keys, std::vector<uint64_t>(keys.size(), 4096));
    for (auto& x : r) {
        ASSERT_TRUE(x);
        EXPECT_EQ(x->front()
                      .get_memory_descriptor()
                      .buffer_descriptor.transport_endpoint_,
                  segment.te_endpoint);
    }
    revoke(keys);
    ASSERT_TRUE(service->UnmountSegment(segment.id, owner));
    r = put({"without-fabric-a", "without-fabric-b"}, {4096, 4096});
    for (auto& x : r) EXPECT_FALSE(x);
    ReplicateConfig c;
    c.fabric_domain = "fabric-b";
    c.requester_self_id = "rack1.foreign#g3";
    r = put({"explicit-fabric-a", "explicit-fabric-b"}, {4096, 4096}, c);
    for (auto& x : r) {
        ASSERT_TRUE(x);
        EXPECT_EQ(x->front()
                      .get_memory_descriptor()
                      .buffer_descriptor.transport_endpoint_,
                  foreign.te_endpoint);
    }
}

TEST(OffsetBatch, MixedInvalidSizesPartialCapacityAndReuse) {
    auto a =
        offset_allocator::OffsetAllocator::create(0x100000000, 4096, 4, 128);
    std::vector<size_t> sizes = {0,    1024, std::numeric_limits<size_t>::max(),
                                 2048, 2048, 512};
    auto h = a->allocateBatch(sizes);
    ASSERT_EQ(h.size(), sizes.size());
    EXPECT_FALSE(h[0]);
    ASSERT_TRUE(h[1]);
    EXPECT_FALSE(h[2]);
    ASSERT_TRUE(h[3]);
    EXPECT_FALSE(h[4]);
    ASSERT_TRUE(h[5]);
    EXPECT_EQ(a->get_metrics().allocated_num_, 3);
    h[1].reset();
    EXPECT_EQ(a->get_metrics().allocated_num_, 2);
    h.clear();
    EXPECT_EQ(a->get_metrics().allocated_num_, 0);
    ASSERT_TRUE(a->allocate(4096));
}

TEST(OffsetBatch, ConcurrentSingleBatchAndReleaseNeverOverlap) {
    auto a = offset_allocator::OffsetAllocator::create(0x100000000, 1024 * 1024,
                                                       4, 1024);
    std::mutex mutex;
    std::map<uint64_t, uint64_t> active;
    std::atomic<int> overlaps{0};
    std::vector<std::thread> workers;
    for (int rank = 0; rank < 4; ++rank)
        workers.emplace_back([&, rank] {
            for (int iteration = 0; iteration < 200; ++iteration) {
                std::vector<
                    std::optional<offset_allocator::OffsetAllocationHandle>>
                    handles;
                if (rank % 2)
                    handles = a->allocateBatch(std::vector<size_t>(37, 256));
                else
                    handles.push_back(a->allocate(256));
                {
                    std::lock_guard lock(mutex);
                    for (auto& h : handles) {
                        if (!h) continue;
                        auto next = active.lower_bound(h->address());
                        if (next != active.end() &&
                            h->address() + 256 > next->first)
                            ++overlaps;
                        if (next != active.begin() &&
                            std::prev(next)->first + 256 > h->address())
                            ++overlaps;
                        if (!active.emplace(h->address(), 256).second)
                            ++overlaps;
                    }
                }
                {
                    std::lock_guard lock(mutex);
                    for (auto& h : handles)
                        if (h) {
                            active.erase(h->address());
                            h.reset();
                        }
                }
            }
        });
    for (auto& t : workers) t.join();
    EXPECT_EQ(overlaps, 0);
    EXPECT_TRUE(active.empty());
    EXPECT_EQ(a->get_metrics().allocated_num_, 0);
    EXPECT_TRUE(a->allocate(1024 * 1024));
}

class CountingAllocator : public OffsetBufferAllocator {
   public:
    CountingAllocator()
        : OffsetBufferAllocator("test", 0x100000000, 1024 * 1024, "test",
                                "tcp") {}
    int batch_calls = 0;
    std::function<void()> on_allocate;
    std::vector<std::unique_ptr<AllocatedBuffer>> allocateBatch(
        std::span<const size_t> sizes) override {
        ++batch_calls;
        auto r = OffsetBufferAllocator::allocateBatch(sizes);
        if (on_allocate) on_allocate();
        return r;
    }
};

class BatchNativeCandidate final : public AllocationCandidate {
   public:
    BatchNativeCandidate(std::shared_ptr<BufferAllocatorBase> allocator,
                         SegmentLifetime lifetime)
        : AllocationCandidate(std::move(allocator), std::move(lifetime)) {}
    AllocationCandidateKind Kind() const noexcept override {
        return AllocationCandidateKind::NATIVE;
    }

   protected:
    std::unique_ptr<AllocatedBuffer> DoAllocate(size_t size) const override {
        return allocator().allocate(size);
    }
    std::vector<std::unique_ptr<AllocatedBuffer>> DoAllocateBatch(
        std::span<const size_t> sizes) const override {
        return allocator().allocateBatch(sizes);
    }
};

TEST(CandidateBatch, PathHitAndLivenessPostcheckReleaseEveryHandle) {
    auto a = std::make_shared<CountingAllocator>();
    const auto now = ClientLivenessRecord::Clock::now();
    auto session = std::make_shared<ClientLivenessRecord>(generate_uuid(), now);
    BatchNativeCandidate candidate(a, SegmentLifetime(session));
    auto r = candidate.AllocateBatch(std::vector<size_t>(16, 4096));
    ASSERT_EQ(r.size(), 16);
    EXPECT_EQ(a->batch_calls, 1);
    for (auto& b : r) ASSERT_TRUE(b && b->isAvailable());
    r.clear();
    EXPECT_EQ(a->size(), 0);
    a->on_allocate = [&] {
        (void)session->Evaluate(now + std::chrono::seconds(2),
                                std::chrono::seconds(1),
                                std::chrono::seconds(1));
    };
    r = candidate.AllocateBatch(std::vector<size_t>(16, 4096));
    EXPECT_TRUE(r.empty());
    EXPECT_EQ(a->batch_calls, 2);
    EXPECT_EQ(a->size(), 0);
    auto denied = candidate.AllocateBatch(std::vector<size_t>(2, 4096));
    EXPECT_TRUE(denied.empty());
    EXPECT_EQ(a->batch_calls, 2);
}
}  // namespace
}  // namespace mooncake
