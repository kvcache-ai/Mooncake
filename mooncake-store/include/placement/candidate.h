#pragma once

#include <cstddef>
#include <memory>
#include <utility>

#include "allocator.h"

namespace mooncake {

enum class AllocationCandidateKind {
    NATIVE = 0,
    CXL,
    NOF,
};

inline constexpr size_t kAllocationCandidateKindCount =
    static_cast<size_t>(AllocationCandidateKind::NOF) + 1;

// A stable allocation endpoint published to PlacementIndex. RegionResource
// owns the candidate and must outlive every placement reference to it.
class AllocationCandidate {
   public:
    virtual ~AllocationCandidate() = default;

    std::unique_ptr<AllocatedBuffer> Allocate(size_t size) const {
        if (!IsServing()) {
            return nullptr;
        }
        auto buffer = DoAllocate(size);
        if (!buffer || !IsServing()) {
            return nullptr;
        }
        buffer->bindSegmentLifetime(lifetime_);
        return buffer;
    }

    virtual AllocationCandidateKind Kind() const noexcept = 0;

    bool IsServing() const noexcept { return lifetime_.isServing(); }
    const ClientSessionSharedPtr& owner_session() const noexcept {
        return lifetime_.getClientSession();
    }
    void BindBuffer(AllocatedBuffer& buffer) const {
        buffer.bindSegmentLifetime(lifetime_);
    }
    void InvalidateLifetime() noexcept { lifetime_.Invalidate(); }
    void ReplaceClientSession(ClientSessionSharedPtr session) {
        const bool was_valid = lifetime_.isValid();
        const uint64_t generation = lifetime_.segment_generation();
        lifetime_.Invalidate();
        lifetime_ = SegmentLifetime(std::move(session), generation);
        if (!was_valid) {
            lifetime_.Invalidate();
        }
    }

    size_t Capacity() const { return allocator_->capacity(); }
    size_t Used() const { return allocator_->size(); }

    const std::shared_ptr<BufferAllocatorBase>& allocator_handle()
        const noexcept {
        return allocator_;
    }

   protected:
    explicit AllocationCandidate(
        std::shared_ptr<BufferAllocatorBase> allocator,
        SegmentLifetime lifetime = SegmentLifetime(nullptr))
        : allocator_(std::move(allocator)), lifetime_(std::move(lifetime)) {}

    virtual std::unique_ptr<AllocatedBuffer> DoAllocate(size_t size) const = 0;

    BufferAllocatorBase& allocator() const noexcept { return *allocator_; }

   private:
    std::shared_ptr<BufferAllocatorBase> allocator_;
    SegmentLifetime lifetime_;
};

}  // namespace mooncake
