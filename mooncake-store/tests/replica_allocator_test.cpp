#include "placement/replica_allocator.h"

#include <gtest/gtest.h>
#include <ylt/struct_pack.hpp>

#include <chrono>
#include <memory>
#include <set>
#include <shared_mutex>
#include <string>
#include <vector>

#include "client_liveness.h"
#include "local_ssd/manager.h"
#include "placement/index.h"
#include "test_buffer_allocator.h"

namespace mooncake::test {
namespace {

constexpr size_t kCapacity = 1U << 20;

class TestAllocationCandidate final : public AllocationCandidate {
   public:
    TestAllocationCandidate(
        std::shared_ptr<TestBufferAllocator> allocator, bool is_cxl,
        std::string cxl_binding, ClientSessionSharedPtr owner_session = nullptr,
        AllocationCandidateKind kind = AllocationCandidateKind::NATIVE)
        : AllocationCandidate(std::move(allocator),
                              SegmentLifetime(std::move(owner_session))),
          is_cxl_(is_cxl),
          cxl_binding_(std::move(cxl_binding)),
          kind_(is_cxl_ ? AllocationCandidateKind::CXL : kind) {}

    AllocationCandidateKind Kind() const noexcept override { return kind_; }

   protected:
    std::unique_ptr<AllocatedBuffer> DoAllocate(size_t size) const override {
        auto buffer = allocator().allocate(size);
        if (buffer && is_cxl_) {
            buffer->change_to_cxl(cxl_binding_);
        }
        return buffer;
    }

   private:
    bool is_cxl_;
    std::string cxl_binding_;
    AllocationCandidateKind kind_;
};

class PlacementState {
   public:
    TestBufferAllocator* Add(
        std::string name, std::string endpoint, size_t used = 0,
        bool is_cxl = false, std::string cxl_binding = {},
        std::string host = {}, ClientSessionSharedPtr owner_session = nullptr,
        AllocationCandidateKind kind = AllocationCandidateKind::NATIVE,
        PlacementFabricMetadata fabric = {},
        std::optional<SegmentLocality> locality = std::nullopt) {
        auto allocator = std::make_shared<TestBufferAllocator>(
            name, std::move(endpoint), kCapacity,
            is_cxl ? DEFAULT_CXL_BASE : next_base_,
            kind == AllocationCandidateKind::NOF ? "nvmeof" : "tcp");
        next_base_ += kCapacity + 4096;
        allocator->SetUsed(used);
        allocator->SetLocality(std::move(locality));
        auto candidate = std::make_unique<TestAllocationCandidate>(
            allocator, is_cxl, std::move(cxl_binding), std::move(owner_session),
            kind);
        EXPECT_TRUE(
            index.AddCandidate(name, *candidate, host, std::move(fabric)));
        auto* result = allocator.get();
        allocators.push_back(std::move(allocator));
        candidates.push_back(std::move(candidate));
        return result;
    }

    ScopedPlacementReadAccess Access() { return {index, mutex}; }

    PlacementIndex index;
    LocalSsdManager local_ssd;
    std::vector<std::shared_ptr<TestBufferAllocator>> allocators;
    std::vector<std::unique_ptr<AllocationCandidate>> candidates;
    std::shared_mutex mutex;

   private:
    uintptr_t next_base_{0x100000000ULL};
};

ReplicaAllocationRequest Request(size_t replica_count = 1) {
    ReplicaAllocationRequest request;
    request.replicas.size = 4096;
    request.replicas.count = replica_count;
    return request;
}

std::set<std::string> Endpoints(const std::vector<Replica>& replicas) {
    std::set<std::string> result;
    for (const auto& replica : replicas) {
        result.insert(ReplicaEndpoint(replica));
    }
    return result;
}

}  // namespace

TEST(PlacementIndexTest,
     KeepsPointersStableAndRemovesCandidateSetsWithSwapPop) {
    PlacementState state;
    state.Add("a", "a");
    state.Add("b", "b");
    state.Add("c", "c");
    auto* a = state.index.Find("a", AllocationCandidateKind::NATIVE);
    auto* c = state.index.Find("c", AllocationCandidateKind::NATIVE);

    for (size_t i = 0; i < 64; ++i) {
        state.Add("extra-" + std::to_string(i),
                  "endpoint-" + std::to_string(i));
    }
    ASSERT_TRUE(state.index.RemoveCandidate("b", *state.candidates[1], {}));
    EXPECT_EQ(state.index.Find("a", AllocationCandidateKind::NATIVE), a);
    EXPECT_EQ(state.index.Find("c", AllocationCandidateKind::NATIVE), c);
    EXPECT_EQ(state.index.Find("b", AllocationCandidateKind::NATIVE), nullptr);
}

TEST(PlacementIndexTest, UpdatesCandidatesWithoutReplacingEntry) {
    PlacementState state;
    state.Add("shared", "first");
    state.Add("shared", "second");
    const auto* entry =
        state.index.Find("shared", AllocationCandidateKind::NATIVE);
    ASSERT_NE(entry, nullptr);
    EXPECT_FALSE(state.index.AddCandidate("shared", *state.candidates[0], {}));
    EXPECT_EQ(entry->candidates.size(), 2U);

    ASSERT_TRUE(
        state.index.RemoveCandidate("shared", *state.candidates[0], {}));
    EXPECT_EQ(state.index.Find("shared", AllocationCandidateKind::NATIVE),
              entry);
    EXPECT_FALSE(
        state.index.RemoveCandidate("shared", *state.candidates[0], {}));
    ASSERT_TRUE(
        state.index.RemoveCandidate("shared", *state.candidates[1], {}));
    EXPECT_EQ(state.index.Find("shared", AllocationCandidateKind::NATIVE),
              nullptr);
    EXPECT_TRUE(
        state.index.active_entries(AllocationCandidateKind::NATIVE).empty());
}

TEST(ReplicaAllocatorTest, SameNameFallbackStaysWithinOneCandidateSet) {
    PlacementState state;
    auto* failing = state.Add("shared", "bad");
    failing->SetAlwaysFail();
    state.Add("shared", "good");
    state.Add("other", "other");

    for (size_t i = 0; i < 64; ++i) {
        auto access = state.Access();
        auto result = ReplicaAllocator(RandomPlacementPolicy{})
                          .Allocate(access, Request(2));
        ASSERT_TRUE(result.has_value());
        EXPECT_EQ(Endpoints(*result), (std::set<std::string>{"good", "other"}));
    }
    EXPECT_GT(failing->allocation_calls(), 0U);
}

TEST(ReplicaAllocatorTest, StrictNamesBoundFallbackAndEvictionDiagnostics) {
    PlacementState state;
    auto* other = state.Add("other", "endpoint-B");
    std::vector<std::string> names{"missing", "endpoint-B"};
    auto request = Request();
    request.placement.allowed_segment_names = names;
    PlacementDiagnostics diag;
    ReplicaAllocator allocator(FreeRatioFirstPlacementPolicy{});
    {
        auto access = state.Access();
        auto miss = allocator.Allocate(access, request, &diag);
        ASSERT_FALSE(miss);
        EXPECT_EQ(miss.error(), ErrorCode::INVALID_PARAMS);
        EXPECT_FALSE(diag.has_sufficient_active_entry_count);
        EXPECT_FALSE(diag.has_serving_capacity_for_size);
    }

    auto* home = state.Add("home", "endpoint-A");
    names = {"home", "home", "missing"};
    request.placement.allowed_segment_names = names;
    request.replicas.count = 2;
    auto access = state.Access();
    auto partial = allocator.Allocate(access, request, &diag);
    ASSERT_TRUE(partial);
    ASSERT_EQ(partial->size(), 1U);
    EXPECT_EQ(ReplicaEndpoint(partial->front()), "endpoint-A");
    EXPECT_FALSE(diag.has_sufficient_active_entry_count);
    EXPECT_TRUE(diag.has_serving_capacity_for_size);

    home->SetAlwaysFail();
    request.replicas.count = 1;
    auto full = allocator.Allocate(access, request, &diag);
    ASSERT_FALSE(full);
    EXPECT_EQ(full.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_TRUE(diag.has_sufficient_active_entry_count);
    EXPECT_EQ(other->allocation_calls(), 0U);

    request.placement.allowed_segment_names.reset();
    request.placement.preferred_segment_names = names;
    auto soft = allocator.Allocate(access, request);
    ASSERT_TRUE(soft);
    EXPECT_EQ(ReplicaEndpoint(soft->front()), "endpoint-B");
}

TEST(ReplicaAllocatorTest, StrictNamesKeepCandidateKindAndExclusions) {
    PlacementState state;
    state.Add("native", "native");
    state.Add("cxl", "cxl", 0, true, "binding");
    std::vector<std::string> names{"native", "cxl"};
    std::vector<std::string> excluded{"cxl"};
    auto request = Request();
    request.placement.allowed_segment_names = names;
    request.placement.excluded_segment_names = excluded;
    auto access = state.Access();
    ReplicaAllocator allocator(
        PreferredOnlyPlacementPolicy{AllocationCandidateKind::CXL});
    auto blocked = allocator.Allocate(access, request);
    ASSERT_FALSE(blocked);
    EXPECT_EQ(blocked.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    request.placement.excluded_segment_names = {};
    auto result = allocator.Allocate(access, request);
    ASSERT_TRUE(result);
    EXPECT_EQ(ReplicaEndpoint(result->front()), "binding");
}

TEST(ReplicaAllocatorTest, FailedPreferencesFallBackBestEffort) {
    PlacementState state;
    state.Add("failed", "failed")->SetAlwaysFail();
    state.Add("preferred", "preferred");
    state.Add("fallback", "fallback");
    auto* excluded_allocator = state.Add("excluded", "excluded");
    std::vector<std::string> preferred{"failed", "excluded", "preferred",
                                       "preferred"};
    std::vector<std::string> excluded{"unused", "excluded", "excluded"};

    auto request = Request(3);
    request.placement.preferred_segment_names = preferred;
    request.placement.excluded_segment_names = excluded;
    auto access = state.Access();
    auto result =
        ReplicaAllocator(RandomPlacementPolicy{}).Allocate(access, request);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result->size(), 2U);
    EXPECT_EQ(excluded_allocator->allocation_calls(), 0U);
    EXPECT_EQ(Endpoints(*result),
              (std::set<std::string>{"fallback", "preferred"}));
}

TEST(ReplicaAllocatorTest, MembershipIsResetBetweenOrderedRequests) {
    PlacementState state;
    state.Add("a", "a", 0, false, {}, "writer");
    state.Add("b", "b", 0, false, {}, "writer");
    auto access = state.Access();
    ReplicaAllocator allocator(RandomPlacementPolicy{});
    std::vector<std::string> preferred{"b", "b", "a"};
    std::vector<std::string> excluded{"a"};
    auto request = Request(2);
    request.placement.preferred_segment_names = preferred;
    request.placement.excluded_segment_names = excluded;
    {
        auto first = allocator.Allocate(access, request);
        ASSERT_TRUE(first.has_value());
        ASSERT_EQ(first->size(), 1U);
        EXPECT_EQ(ReplicaEndpoint(first->front()), "b");
    }
    preferred = {"a", "a", "b"};
    request.placement.preferred_segment_names = preferred;
    request.placement.excluded_segment_names = {};
    auto second = allocator.Allocate(access, request);
    ASSERT_TRUE(second.has_value());
    ASSERT_EQ(second->size(), 2U);
    EXPECT_EQ(ReplicaEndpoint((*second)[0]), "a");
    EXPECT_EQ(ReplicaEndpoint((*second)[1]), "b");
    preferred = {"b", "b"};
    request.placement.preferred_segment_names = preferred;
    request.host_affinity = {"writer", "key"};
    auto local =
        ReplicaAllocator(RandomPlacementPolicy{}).Allocate(access, request);
    ASSERT_TRUE(local.has_value());
    ASSERT_EQ(local->size(), 2U);
    EXPECT_EQ(ReplicaEndpoint((*local)[0]), "b");
    EXPECT_EQ(ReplicaEndpoint((*local)[1]), "a");
}

TEST(ReplicaAllocatorTest, RankedPoliciesUseFreeCapacityFeedback) {
    PlacementState state;
    state.Add("full", "full", kCapacity - 4096);
    auto* best = state.Add("best", "best", 0);
    state.Add("second", "second", kCapacity / 2);
    best->SetAlwaysFail();

    auto access = state.Access();
    auto result = ReplicaAllocator(FreeRatioFirstPlacementPolicy{})
                      .Allocate(access, Request());
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(ReplicaEndpoint(result->front()), "second");
    EXPECT_GT(best->allocation_calls(), 0U);
}

TEST(ReplicaAllocatorTest, SsdPolicyUsesSegmentNameOwner) {
    PlacementState state;
    const UUID low{1, 1};
    const UUID high{2, 2};
    const auto now = ClientLivenessRecord::Clock::now();
    state.Add("low", "low", 0, false, {}, {},
              std::make_shared<ClientLivenessRecord>(low, now));
    state.Add("high", "high", 0, false, {}, {},
              std::make_shared<ClientLivenessRecord>(high, now));
    ASSERT_FALSE(state.local_ssd.RegisterClient(low).has_value());
    ASSERT_FALSE(state.local_ssd.RegisterClient(high).has_value());
    ASSERT_TRUE(state.local_ssd.ReportCapacity(low, 1000).has_value());
    ASSERT_TRUE(state.local_ssd.ReportCapacity(high, 1000).has_value());
    ASSERT_TRUE(state.local_ssd.AdjustUsedBytes(low, 900));
    ASSERT_TRUE(state.local_ssd.AdjustUsedBytes(high, 100));

    auto access = state.Access();
    auto result = ReplicaAllocator(SsdFreeRatioFirstPlacementPolicy{
                                       LocalSSDMetricsView(state.local_ssd)})
                      .Allocate(access, Request());
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(ReplicaEndpoint(result->front()), "high");
}

TEST(ReplicaAllocatorTest, LocalPolicyConsumesHostOrdering) {
    PlacementState state;
    state.Add("remote", "remote");
    state.Add("local-a", "local-a", 0, false, {}, "writer");
    state.Add("local-b", "local-b", 0, false, {}, "writer");

    auto request = Request(2);
    request.host_affinity.writer_host_id = "writer";
    request.host_affinity.object_key = "key";
    auto access = state.Access();
    std::vector<std::string_view> expected;
    access.GetView().VisitHostOrderedSegmentNames("writer", "key",
                                                  [&](auto name) {
                                                      expected.push_back(name);
                                                      return false;
                                                  });
    auto result =
        ReplicaAllocator(RandomPlacementPolicy{}).Allocate(access, request);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result->size(), 2U);
    EXPECT_EQ(ReplicaEndpoint((*result)[0]), expected[0]);
    EXPECT_EQ(ReplicaEndpoint((*result)[1]), expected[1]);
}

TEST(ReplicaAllocatorTest, LocalPlacementSkipsUnavailableKindsAndFallsBack) {
    PlacementState state;
    state.Add("cxl-only", "cxl-only", 0, true, {}, "writer");
    auto* full = state.Add("full", "full", 0, false, {}, "writer");
    full->SetAlwaysFail();
    state.Add("local", "local", 0, false, {}, "writer");
    state.Add("remote", "remote");
    auto access = state.Access();
    auto request = Request(2);
    request.host_affinity = {"writer", "key"};
    auto result =
        ReplicaAllocator(RandomPlacementPolicy{}).Allocate(access, request);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result->size(), 2U);
    EXPECT_EQ(Endpoints(*result), (std::set<std::string>{"local", "remote"}));
}

TEST(ReplicaAllocatorTest, NamedAllocationSelectsKindWithoutFallback) {
    PlacementState state;
    auto* native = state.Add("mixed", "native");
    auto* cxl = state.Add("mixed", "global-cxl", 0, true, "client-binding");
    cxl->SetAlwaysFail();
    auto access = state.Access();
    auto failed = ReplicaAllocator(PreferredOnlyPlacementPolicy(
                                       AllocationCandidateKind::CXL))
                      .AllocateFrom(access, 4096, "mixed");
    ASSERT_FALSE(failed.has_value());
    EXPECT_EQ(failed.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_EQ(native->allocation_calls(), 0U);
    EXPECT_GT(cxl->allocation_calls(), 0U);
    cxl->SetAlwaysFail(false);
    auto result = ReplicaAllocator(PreferredOnlyPlacementPolicy(
                                       AllocationCandidateKind::CXL))
                      .AllocateFrom(access, 4096, "mixed");
    ASSERT_TRUE(result.has_value());
    auto descriptor =
        result->get_descriptor().get_memory_descriptor().buffer_descriptor;
    EXPECT_EQ(descriptor.protocol_, "cxl");
    EXPECT_EQ(descriptor.transport_endpoint_, "client-binding");
    auto native_result = ReplicaAllocator(RandomPlacementPolicy{})
                             .AllocateFrom(access, 4096, "mixed");
    ASSERT_TRUE(native_result.has_value());
    EXPECT_EQ(ReplicaEndpoint(*native_result), "native");
}

TEST(ReplicaAllocatorTest,
     NamedAllocationValidatesRequestAndRetriesSameSegment) {
    PlacementState state;
    state.Add("logical", "bad")->SetAlwaysFail();
    state.Add("logical", "good");
    auto access = state.Access();
    auto result = ReplicaAllocator(PreferredOnlyPlacementPolicy(
                                       AllocationCandidateKind::NATIVE))
                      .AllocateFrom(access, 4096, "logical");
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(ReplicaEndpoint(*result), "good");
    EXPECT_EQ(ReplicaAllocator(
                  PreferredOnlyPlacementPolicy(AllocationCandidateKind::NATIVE))
                  .AllocateFrom(access, 4096, "missing")
                  .error(),
              ErrorCode::SEGMENT_NOT_FOUND);
    EXPECT_EQ(ReplicaAllocator(
                  PreferredOnlyPlacementPolicy(AllocationCandidateKind::NATIVE))
                  .AllocateFrom(access, 4096, "")
                  .error(),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(ReplicaAllocator(
                  PreferredOnlyPlacementPolicy(AllocationCandidateKind::NATIVE))
                  .AllocateFrom(access, 0, "logical")
                  .error(),
              ErrorCode::INVALID_PARAMS);
}

TEST(ReplicaAllocatorTest, PreferredOnlyRequiresSegmentName) {
    PlacementState state;
    ReplicaAllocator allocator(
        PreferredOnlyPlacementPolicy{AllocationCandidateKind::CXL});
    {
        auto access = state.Access();
        EXPECT_EQ(allocator.Allocate(access, Request()).error(),
                  ErrorCode::INVALID_PARAMS);
    }

    state.Add("cxl", "global-cxl", 0, true, "client-binding");
    {
        auto access = state.Access();
        EXPECT_EQ(allocator.Allocate(access, Request()).error(),
                  ErrorCode::INVALID_PARAMS);
    }

    auto request = Request();
    request.placement.preferred_segment_name = "cxl";
    auto access = state.Access();
    auto result = allocator.Allocate(access, request);
    ASSERT_TRUE(result.has_value());
    auto descriptor = result->front()
                          .get_descriptor()
                          .get_memory_descriptor()
                          .buffer_descriptor;
    EXPECT_EQ(descriptor.protocol_, "cxl");
    EXPECT_EQ(descriptor.transport_endpoint_, "client-binding");
}

TEST(ReplicaAllocatorTest, PreferredOnlySelectsKindWithoutFallback) {
    PlacementState state;
    auto* native = state.Add("mixed", "native");
    auto* cxl = state.Add("mixed", "global-cxl", 0, true, "client-binding");
    cxl->SetAlwaysFail();
    EXPECT_NE(state.index.Find("mixed", AllocationCandidateKind::NATIVE),
              state.index.Find("mixed", AllocationCandidateKind::CXL));

    auto request = Request();
    request.placement.preferred_segment_name = "mixed";
    {
        ReplicaAllocator allocator(
            PreferredOnlyPlacementPolicy{AllocationCandidateKind::CXL});
        auto access = state.Access();
        auto result = allocator.Allocate(access, request);
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::NO_AVAILABLE_HANDLE);
        EXPECT_EQ(native->allocation_calls(), 0U);
        EXPECT_GT(cxl->allocation_calls(), 0U);
    }
    {
        ReplicaAllocator allocator(
            PreferredOnlyPlacementPolicy{AllocationCandidateKind::NATIVE});
        auto access = state.Access();
        auto result = allocator.Allocate(access, request);
        ASSERT_TRUE(result.has_value());
        EXPECT_EQ(ReplicaEndpoint(result->front()), "native");
    }
}

TEST(PlacementIndexTest, HostNamesCountAcrossKindsAndIgnoreFailedMutations) {
    PlacementState state;
    state.Add("shared", "native", 0, false, {}, "host");
    state.Add("shared", "cxl", 0, true, {}, "host");
    auto names = [&] {
        std::vector<std::string> result;
        state.index.VisitHostOrderedSegmentNames("host", "key", [&](auto name) {
            result.emplace_back(name);
            return false;
        });
        return result;
    };
    EXPECT_FALSE(
        state.index.AddCandidate("shared", *state.candidates[0], "host"));
    EXPECT_EQ(names(), (std::vector<std::string>{"shared"}));
    ASSERT_TRUE(
        state.index.RemoveCandidate("shared", *state.candidates[0], "host"));
    EXPECT_EQ(names(), (std::vector<std::string>{"shared"}));
    ASSERT_TRUE(
        state.index.RemoveCandidate("shared", *state.candidates[1], "host"));
    EXPECT_TRUE(names().empty());
    EXPECT_FALSE(
        state.index.RemoveCandidate("shared", *state.candidates[1], "host"));
    EXPECT_TRUE(names().empty());
}

TEST(ReplicaAllocatorTest, HostOrderingWrapsAndDeduplicatesCatalogRecords) {
    PlacementState state;
    state.Add("unbound", "unbound");
    state.Add("a", "a", 0, false, {}, "host-b");
    state.Add("a", "a-duplicate", 0, false, {}, "host-b");
    state.Add("b", "b", 0, false, {}, "host-b");
    state.Add("a", "a-other-host", 0, false, {}, "host-d");
    state.Add("c", "c", 0, false, {}, "host-d");
    std::string key;
    while (std::hash<std::string_view>{}(key) % 2 != 0) key += 'x';
    auto names = [&](std::string_view host) {
        auto access = state.Access();
        std::vector<std::string_view> names;
        access.GetView().VisitHostOrderedSegmentNames(host, key,
                                                      [&](auto name) {
                                                          names.push_back(name);
                                                          return false;
                                                      });
        return std::vector<std::string>(names.begin(), names.end());
    };
    EXPECT_EQ(names("host-c"), (std::vector<std::string>{"a", "c", "b"}));
    EXPECT_EQ(names("host-z"), (std::vector<std::string>{"a", "b", "c"}));
    EXPECT_TRUE(names("").empty());
    {
        auto access = state.Access();
        std::vector<std::string> visited;
        access.GetView().VisitHostOrderedSegmentNames(
            "host-c", key, [&](auto name) {
                visited.emplace_back(name);
                return true;
            });
        EXPECT_EQ(visited, (std::vector<std::string>{"a"}));
    }
    ASSERT_TRUE(
        state.index.RemoveCandidate("a", *state.candidates[1], "host-b"));
    EXPECT_EQ(names("host-z"), (std::vector<std::string>{"a", "b", "c"}));
    ASSERT_TRUE(
        state.index.RemoveCandidate("a", *state.candidates[2], "host-b"));
    EXPECT_EQ(names("host-z"), (std::vector<std::string>{"b", "a", "c"}));
    ASSERT_TRUE(
        state.index.RemoveCandidate("a", *state.candidates[4], "host-d"));
    EXPECT_EQ(names("host-c"), (std::vector<std::string>{"c", "b"}));
}

TEST(ReplicaAllocatorTest,
     SuspectedSessionGatingRecoversAndExcludesNonServingInDiagnostics) {
    PlacementState state;
    const auto t0 = ClientLivenessRecord::Clock::now();
    auto s1 = std::make_shared<ClientLivenessRecord>(generate_uuid(), t0);
    auto s2 = std::make_shared<ClientLivenessRecord>(generate_uuid(), t0);
    state.Add("seg-1", "ep-1", 0, false, {}, "h1", s1);
    state.Add("seg-2", "ep-2", 0, false, {}, "h2", s2);

    // Transition s1 -> SUSPECTED: s1 must not receive new allocations.
    ASSERT_EQ(s1->Evaluate(t0 + std::chrono::seconds(2),
                           std::chrono::seconds(1), std::chrono::seconds(5)),
              ClientLivenessTransition::BECAME_SUSPECTED);
    EXPECT_FALSE(s1->IsServing());

    auto access = state.Access();
    ReplicaAllocator<RandomPlacementPolicy> allocator({});
    PlacementDiagnostics diag;
    auto two = allocator.Allocate(access, Request(2), &diag);
    ASSERT_TRUE(two.has_value());
    EXPECT_EQ(Endpoints(*two), (std::set<std::string>{"ep-2"}));
    EXPECT_FALSE(diag.has_sufficient_active_entry_count);
    EXPECT_TRUE(diag.has_serving_capacity_for_size);

    std::vector<std::string> names{"missing", "seg-1"};
    auto strict = Request();
    strict.placement.allowed_segment_names = names;
    auto unavailable = allocator.Allocate(access, strict, &diag);
    ASSERT_FALSE(unavailable);
    EXPECT_EQ(unavailable.error(), ErrorCode::NO_AVAILABLE_HANDLE);

    // Transition s2 -> SUSPECTED too: no serving candidate exists.
    ASSERT_EQ(s2->Evaluate(t0 + std::chrono::seconds(2),
                           std::chrono::seconds(1), std::chrono::seconds(5)),
              ClientLivenessTransition::BECAME_SUSPECTED);
    auto none = allocator.Allocate(access, Request(1), &diag);
    ASSERT_FALSE(none.has_value());
    EXPECT_EQ(none.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_FALSE(diag.has_sufficient_active_entry_count);
    EXPECT_FALSE(diag.has_serving_capacity_for_size);

    // Recover s1 -> ACTIVE: s1 serves again immediately.
    ASSERT_EQ(s1->Observe(t0 + std::chrono::seconds(3)),
              ClientLivenessObservation::RECOVERED_ACTIVE);
    auto recovered = allocator.Allocate(access, Request(1), &diag);
    ASSERT_TRUE(recovered.has_value());
    EXPECT_EQ(Endpoints(*recovered), (std::set<std::string>{"ep-1"}));
    EXPECT_TRUE(diag.has_sufficient_active_entry_count);
    EXPECT_TRUE(diag.has_serving_capacity_for_size);
}

TEST(ReplicaAllocatorTest, ThreeTierHcaAffinityOrdersLocalCandidates) {
    PlacementState state;
    state.Add("shared", "ep-miss", 0, false, {}, "h", nullptr,
              AllocationCandidateKind::NATIVE, {},
              SegmentLocality{0, {"mlx5_9"}});
    state.Add("shared", "ep-unknown", 0, false, {}, "h", nullptr,
              AllocationCandidateKind::NATIVE, {}, std::nullopt);
    state.Add("shared", "ep-exact", 0, false, {}, "h", nullptr,
              AllocationCandidateKind::NATIVE, {},
              SegmentLocality{0, {"mlx5_0", "mlx5_1"}});

    auto access = state.Access();
    ReplicaAllocator<RandomPlacementPolicy> allocator({});
    std::vector<std::string> exact_prefs{"mlx5_0", "mlx5_1"};
    auto req = Request(1);
    req.placement.preferred_segment_name = "shared";
    req.placement.preferred_hca_names = exact_prefs;
    auto exact = allocator.Allocate(access, req);
    ASSERT_TRUE(exact.has_value());
    EXPECT_EQ(ReplicaEndpoint(exact->front()), "ep-exact");

    // Exhaust ep-exact to verify tier-1 unknown locality beats tier-2 mismatch.
    state.allocators[2]->SetUsed(kCapacity);
    auto unknown = allocator.Allocate(access, req);
    ASSERT_TRUE(unknown.has_value());
    EXPECT_EQ(ReplicaEndpoint(unknown->front()), "ep-unknown");

    state.allocators[1]->SetUsed(kCapacity);
    auto miss = allocator.Allocate(access, req);
    ASSERT_TRUE(miss.has_value());
    EXPECT_EQ(ReplicaEndpoint(miss->front()), "ep-miss");
}

TEST(ReplicaAllocatorTest, MnnvlPlacementOrdersFourTiersAndIsolatesDomains) {
    PlacementState state;
    auto add_mnnvl = [&](std::string name, std::string domain, std::string rack,
                         std::string tray, int gpu) {
        state.Add(
            name, name, 0, false, {}, name, nullptr,
            AllocationCandidateKind::NATIVE,
            PlacementFabricMetadata{
                true, PhysicalPlacement{std::move(domain), std::move(rack),
                                        std::move(tray), gpu}});
    };
    add_mnnvl("tier0", "dom-a", "r1", "t1", 1);
    add_mnnvl("tier1", "dom-a", "r1", "t2", 1);
    add_mnnvl("tier2", "dom-a", "r2", "t9", 1);
    add_mnnvl("tier3", "dom-a", "r3", "t9", 9);
    add_mnnvl("other-dom", "dom-b", "r1", "t1", 1);

    auto access = state.Access();
    ReplicaAllocator<RandomPlacementPolicy> allocator({});
    ReplicaAllocationRequest req = Request(4);
    req.placement.fabric_domain = "dom-a";
    req.placement.requester = PhysicalPlacement{"dom-a", "r1", "t1", 1};

    auto res = allocator.Allocate(access, req);
    ASSERT_TRUE(res.has_value());
    ASSERT_EQ(res->size(), 4U);
    EXPECT_EQ(ReplicaEndpoint((*res)[0]), "tier0");
    EXPECT_EQ(ReplicaEndpoint((*res)[1]), "tier1");
    EXPECT_EQ(ReplicaEndpoint((*res)[2]), "tier2");
    EXPECT_EQ(ReplicaEndpoint((*res)[3]), "tier3");
    EXPECT_FALSE(Endpoints(*res).contains("other-dom"));

    // Cross-domain explicit preference is rejected with INVALID_PARAMS.
    ReplicaAllocationRequest cross_domain = Request(1);
    cross_domain.placement.fabric_domain = "dom-a";
    cross_domain.placement.preferred_segment_name = "other-dom";
    auto rejected = allocator.Allocate(access, cross_domain);
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(rejected.error(), ErrorCode::INVALID_PARAMS);
}

TEST(ReplicaAllocatorTest, ResolvePlacementRequestValidatesMnnvlConfig) {
    ReplicateConfig empty;
    auto empty_res = ResolvePlacementRequest(empty);
    ASSERT_TRUE(empty_res.has_value());
    EXPECT_TRUE(empty_res->fabric_domain.empty());
    EXPECT_FALSE(empty_res->requester.has_value());

    ReplicateConfig domain_only;
    domain_only.fabric_domain = "dom-1";
    auto dom_res = ResolvePlacementRequest(domain_only);
    ASSERT_TRUE(dom_res.has_value());
    EXPECT_EQ(dom_res->fabric_domain, "dom-1");
    EXPECT_FALSE(dom_res->requester.has_value());

    ReplicateConfig invalid_requester;
    invalid_requester.requester_placement =
        PhysicalPlacement{"dom-1", "r1", "t1", -1};
    auto err = ResolvePlacementRequest(invalid_requester);
    ASSERT_FALSE(err.has_value());
    EXPECT_EQ(err.error(), ErrorCode::INVALID_PARAMS);

    ReplicateConfig conflict;
    conflict.fabric_domain = "dom-1";
    conflict.requester_placement = PhysicalPlacement{"dom-2", "r1", "t1", 1};
    auto mismatch = ResolvePlacementRequest(conflict);
    ASSERT_FALSE(mismatch.has_value());
    EXPECT_EQ(mismatch.error(), ErrorCode::INVALID_PARAMS);

    ReplicateConfig derived;
    derived.requester_placement = PhysicalPlacement{"dom-1", "r1", "t1", 1};
    auto ok = ResolvePlacementRequest(derived);
    ASSERT_TRUE(ok.has_value());
    EXPECT_EQ(ok->fabric_domain, "dom-1");
    ASSERT_TRUE(ok->requester.has_value());
}

TEST(ReplicaAllocatorTest, NoFCandidateKindRemainsIsolatedFromNative) {
    PlacementState state;
    state.Add("native-seg", "ep-native", 0, false, {}, "h");
    state.Add("nof-seg", "ep-nof", 0, false, {}, "h", nullptr,
              AllocationCandidateKind::NOF);

    auto access = state.Access();
    ReplicaAllocator<RandomPlacementPolicy> allocator({});

    ReplicaAllocationRequest native_req = Request(2);
    auto native_res = allocator.Allocate(access, native_req);
    ASSERT_TRUE(native_res.has_value());
    EXPECT_EQ(Endpoints(*native_res), (std::set<std::string>{"ep-native"}));

    ReplicaAllocationRequest nof_req = Request(2);
    nof_req.replicas.type = ReplicaType::NOF_SSD;
    nof_req.replicas.candidate_kind = AllocationCandidateKind::NOF;
    auto nof_res = allocator.Allocate(access, nof_req);
    ASSERT_TRUE(nof_res.has_value());
    EXPECT_EQ(Endpoints(*nof_res), (std::set<std::string>{"ep-nof"}));
}

TEST(ReplicaAllocatorTest, LocalPolicyCapsHostAffinityRetriesAtMaxRetryLimit) {
    PlacementState state;
    std::vector<TestBufferAllocator*> local_allocs;
    local_allocs.reserve(120);
    for (int i = 0; i < 120; ++i) {
        auto* alloc =
            state.Add("local-" + std::to_string(i), "ep-" + std::to_string(i),
                      0, false, {}, "writer");
        // Mark full so every candidate fails allocation.
        alloc->SetUsed(kCapacity);
        local_allocs.push_back(alloc);
    }

    auto request = Request(1);
    request.host_affinity.writer_host_id = "writer";
    request.host_affinity.object_key = "key";
    auto access = state.Access();
    auto result =
        ReplicaAllocator(RandomPlacementPolicy{}).Allocate(access, request);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::NO_AVAILABLE_HANDLE);

    // Host-affinity pass stops at kMaxRetryLimit (100), then fallback also caps
    // at kMaxRetryLimit (100), so total attempts remain bounded at 200 rather
    // than 2 * 120 = 240.
    size_t total_calls = 0;
    for (const auto* alloc : local_allocs) {
        total_calls += alloc->allocation_calls();
    }
    EXPECT_LE(total_calls, 200U);
}

// RPC layouts before physical placement was added. Keep the upstream HCA
// versions unchanged so older readers never interpret placement as HCA data.
struct LegacyReplicateConfig {
    size_t replica_num{1};
    size_t nof_replica_num{0};
    size_t dfs_replica_num{0};
    size_t shared_nvme_kv_replica_num{0};
    SoftPinAction soft_pin_action{SoftPinAction::PRESERVE};
    std::optional<uint64_t> soft_pin_ttl_ms{};
    bool with_hard_pin{false};
    std::vector<std::string> preferred_segments{};
    std::string preferred_segment{};
    std::vector<std::string> preferred_nof_segments{};
    bool prefer_alloc_in_same_node{false};
    ObjectDataType data_type{ObjectDataType::UNKNOWN};
    std::string host_id{};
    std::optional<std::vector<std::string>> group_ids{};
    struct_pack::compatible<std::vector<std::string>, 1> session_ids;
};

struct HcaReplicateConfig {
    size_t replica_num{1};
    size_t nof_replica_num{0};
    size_t dfs_replica_num{0};
    size_t shared_nvme_kv_replica_num{0};
    SoftPinAction soft_pin_action{SoftPinAction::PRESERVE};
    std::optional<uint64_t> soft_pin_ttl_ms{};
    bool with_hard_pin{false};
    std::vector<std::string> preferred_segments{};
    std::string preferred_segment{};
    std::vector<std::string> preferred_nof_segments{};
    bool prefer_alloc_in_same_node{false};
    ObjectDataType data_type{ObjectDataType::UNKNOWN};
    std::string host_id{};
    std::optional<std::vector<std::string>> group_ids{};
    struct_pack::compatible<std::vector<std::string>, 1> session_ids;
    struct_pack::compatible<std::vector<std::string>, 2> preferred_hca_names;
    struct_pack::compatible<std::vector<std::vector<std::string>>, 3>
        per_key_preferred_hca_names;
};

// Current upstream RPC layout, before this branch's physical placement fields.
struct ResidencyReplicateConfig {
    size_t replica_num{1};
    size_t nof_replica_num{0};
    size_t dfs_replica_num{0};
    size_t shared_nvme_kv_replica_num{0};
    SoftPinAction soft_pin_action{SoftPinAction::PRESERVE};
    std::optional<uint64_t> soft_pin_ttl_ms{};
    bool with_hard_pin{false};
    std::vector<std::string> preferred_segments{};
    std::string preferred_segment{};
    std::vector<std::string> preferred_nof_segments{};
    bool prefer_alloc_in_same_node{false};
    ObjectDataType data_type{ObjectDataType::UNKNOWN};
    std::string host_id{};
    std::optional<std::vector<std::string>> group_ids{};
    struct_pack::compatible<std::vector<std::string>, 1> session_ids;
    struct_pack::compatible<std::vector<std::string>, 2> preferred_hca_names;
    struct_pack::compatible<std::vector<std::vector<std::string>>, 3>
        per_key_preferred_hca_names;
    struct_pack::compatible<std::vector<std::string>, 4> residency_affinity_ids;
};

struct LegacySegment {
    UUID id{0, 0};
    std::string name{};
    uintptr_t base{0};
    size_t size{0};
    std::string te_endpoint{};
    std::string protocol;
    std::string host_id{};
};

struct HcaSegment {
    UUID id{0, 0};
    std::string name{};
    uintptr_t base{0};
    size_t size{0};
    std::string te_endpoint{};
    std::string protocol;
    std::string host_id{};
    struct_pack::compatible<SegmentLocality, 1> locality;
};

TEST(PlacementRpcTest, LegacyLayoutsRemainCompatibleInBothDirections) {
    LegacyReplicateConfig legacy;
    legacy.host_id = "host1";
    legacy.session_ids = std::vector<std::string>{"session1"};
    auto decoded = struct_pack::deserialize<ReplicateConfig>(
        struct_pack::serialize(legacy));
    ASSERT_TRUE(decoded);
    EXPECT_EQ(decoded->host_id, "host1");
    EXPECT_EQ(decoded->SessionId(), "session1");
    EXPECT_FALSE(decoded->requester_placement);
    EXPECT_FALSE(decoded->fabric_domain);
    decoded->requester_self_id = "rack1.host1#g3";
    decoded->fabric_domain = "fabric1";
    decoded->requester_placement =
        PhysicalPlacement{"fabric1", "rack1", "host1", 3, 2};
    const auto bytes = struct_pack::serialize(*decoded);
    auto restored = struct_pack::deserialize<ReplicateConfig>(bytes);
    ASSERT_TRUE(restored);
    ASSERT_TRUE(restored->requester_placement);
    EXPECT_EQ(*restored->requester_placement, *decoded->requester_placement);
    EXPECT_EQ(*restored->requester_self_id, "rack1.host1#g3");
    auto old_reader = struct_pack::deserialize<LegacyReplicateConfig>(bytes);
    ASSERT_TRUE(old_reader);
    EXPECT_EQ(old_reader->host_id, "host1");
    ASSERT_TRUE(old_reader->session_ids);
    EXPECT_EQ(old_reader->session_ids->front(), "session1");

    LegacySegment old_segment;
    old_segment.name = "rack1.host1#g3/numa2";
    old_segment.te_endpoint = "10.0.0.1:18060";
    old_segment.protocol = "mnnvl";
    auto segment =
        struct_pack::deserialize<Segment>(struct_pack::serialize(old_segment));
    ASSERT_TRUE(segment);
    EXPECT_FALSE(segment->physical_placement);
    segment->physical_placement = *decoded->requester_placement;
    const auto segment_bytes = struct_pack::serialize(*segment);
    auto new_segment = struct_pack::deserialize<Segment>(segment_bytes);
    ASSERT_TRUE(new_segment);
    EXPECT_EQ(*new_segment, *segment);
    auto old_segment_reader =
        struct_pack::deserialize<LegacySegment>(segment_bytes);
    ASSERT_TRUE(old_segment_reader);
    EXPECT_EQ(old_segment_reader->te_endpoint, "10.0.0.1:18060");
}

TEST(PlacementRpcTest, HcaAndPlacementExtensionsRemainIndependent) {
    HcaReplicateConfig upstream;
    upstream.session_ids = std::vector<std::string>{"session1"};
    upstream.preferred_hca_names = std::vector<std::string>{"mlx5_0"};
    upstream.per_key_preferred_hca_names =
        std::vector<std::vector<std::string>>{{"mlx5_1"}};
    auto decoded = struct_pack::deserialize<ReplicateConfig>(
        struct_pack::serialize(upstream));
    ASSERT_TRUE(decoded);
    ASSERT_TRUE(decoded->preferred_hca_names);
    EXPECT_EQ(*decoded->preferred_hca_names, *upstream.preferred_hca_names);
    ASSERT_TRUE(decoded->per_key_preferred_hca_names);
    EXPECT_EQ(*decoded->per_key_preferred_hca_names,
              *upstream.per_key_preferred_hca_names);
    EXPECT_FALSE(decoded->requester_placement);
    decoded->requester_self_id = "rack1.host1#g3";
    decoded->fabric_domain = "fabric1";
    decoded->requester_placement =
        PhysicalPlacement{"fabric1", "rack1", "host1", 3, 2};
    auto reader = struct_pack::deserialize<HcaReplicateConfig>(
        struct_pack::serialize(*decoded));
    ASSERT_TRUE(reader);
    ASSERT_TRUE(reader->preferred_hca_names);
    ASSERT_TRUE(reader->per_key_preferred_hca_names);
    EXPECT_EQ(*reader->preferred_hca_names, *upstream.preferred_hca_names);
    EXPECT_EQ(*reader->per_key_preferred_hca_names,
              *upstream.per_key_preferred_hca_names);

    HcaSegment upstream_segment;
    upstream_segment.locality = SegmentLocality{2, {"mlx5_0"}};
    auto segment = struct_pack::deserialize<Segment>(
        struct_pack::serialize(upstream_segment));
    ASSERT_TRUE(segment);
    ASSERT_TRUE(segment->locality);
    EXPECT_FALSE(segment->physical_placement);
    segment->physical_placement = *decoded->requester_placement;
    const auto bytes = struct_pack::serialize(*segment);
    auto restored = struct_pack::deserialize<Segment>(bytes);
    ASSERT_TRUE(restored);
    EXPECT_EQ(*restored, *segment);
    auto old_reader = struct_pack::deserialize<HcaSegment>(bytes);
    ASSERT_TRUE(old_reader);
    ASSERT_TRUE(old_reader->locality);
    EXPECT_EQ(*old_reader->locality, *upstream_segment.locality);
}

TEST(PlacementRpcTest, ResidencyAndPlacementExtensionsRemainIndependent) {
    ResidencyReplicateConfig upstream;
    upstream.session_ids = std::vector<std::string>{"session1"};
    upstream.preferred_hca_names = std::vector<std::string>{"mlx5_0"};
    upstream.per_key_preferred_hca_names =
        std::vector<std::vector<std::string>>{{"mlx5_1"}};
    upstream.residency_affinity_ids = std::vector<std::string>{"affinity1"};
    EXPECT_EQ(struct_pack::get_type_code<ReplicateConfig>(),
              struct_pack::get_type_code<ResidencyReplicateConfig>());
    auto decoded = struct_pack::deserialize<ReplicateConfig>(
        struct_pack::serialize(upstream));
    ASSERT_TRUE(decoded);
    ASSERT_TRUE(decoded->residency_affinity_ids);
    EXPECT_EQ(*decoded->residency_affinity_ids,
              *upstream.residency_affinity_ids);
    EXPECT_FALSE(decoded->requester_self_id);
    EXPECT_FALSE(decoded->fabric_domain);
    EXPECT_FALSE(decoded->requester_placement);

    decoded->requester_self_id = "rack1.host1#g3";
    decoded->fabric_domain = "fabric1";
    decoded->requester_placement =
        PhysicalPlacement{"fabric1", "rack1", "host1", 3, 2};
    const auto bytes = struct_pack::serialize(*decoded);
    auto reader = struct_pack::deserialize<ResidencyReplicateConfig>(bytes);
    ASSERT_TRUE(reader);
    EXPECT_EQ(reader->session_ids, upstream.session_ids);
    EXPECT_EQ(reader->preferred_hca_names, upstream.preferred_hca_names);
    EXPECT_EQ(reader->per_key_preferred_hca_names,
              upstream.per_key_preferred_hca_names);
    EXPECT_EQ(reader->residency_affinity_ids, upstream.residency_affinity_ids);

    auto restored = struct_pack::deserialize<ReplicateConfig>(bytes);
    ASSERT_TRUE(restored);
    EXPECT_EQ(restored->residency_affinity_ids,
              upstream.residency_affinity_ids);
    EXPECT_EQ(restored->requester_self_id, decoded->requester_self_id);
    EXPECT_EQ(restored->fabric_domain, decoded->fabric_domain);
    EXPECT_EQ(restored->requester_placement, decoded->requester_placement);
}

}  // namespace mooncake::test
