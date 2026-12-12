#pragma once

#include <cstddef>
#include <memory>
#include <span>
#include <utility>
#include <vector>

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

    std::vector<std::unique_ptr<AllocatedBuffer>> AllocateBatch(
        std::span<const size_t> sizes) const {
        if (!IsServing()) return {};
        auto buffers = DoAllocateBatch(sizes);
        if (buffers.size() != sizes.size() || !IsServing()) return {};
        for (auto& buffer : buffers) {
            if (buffer) buffer->bindSegmentLifetime(lifetime_);
        }
        return buffers;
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
        lifetime_.Invalidate();
        lifetime_ = SegmentLifetime(std::move(session));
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
    virtual std::vector<std::unique_ptr<AllocatedBuffer>> DoAllocateBatch(
        std::span<const size_t> sizes) const {
        std::vector<std::unique_ptr<AllocatedBuffer>> result;
        result.reserve(sizes.size());
        for (size_t size : sizes) result.push_back(DoAllocate(size));
        return result;
    }

    BufferAllocatorBase& allocator() const noexcept { return *allocator_; }

   private:
    std::shared_ptr<BufferAllocatorBase> allocator_;
    SegmentLifetime lifetime_;
};

}  // namespace mooncake
