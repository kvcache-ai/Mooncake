#pragma once

#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <unordered_map>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "allocator.h"
#include "placement/candidate.h"
#include "segment/region.h"

namespace mooncake {

struct RegionResource final {
    explicit RegionResource(
        std::unique_ptr<AllocationCandidate> allocation_candidate);
    ~RegionResource();

    RegionResource(const RegionResource&) = delete;
    RegionResource& operator=(const RegionResource&) = delete;

    // Resource inspection is separate from the placement-only candidate API.
    const std::shared_ptr<BufferAllocatorBase>& allocator() const noexcept {
        return candidate->allocator_handle();
    }

    void SetServing(bool serving) noexcept { candidate->SetServing(serving); }
    void InvalidateLifetime() noexcept;
    void ReplaceClientSession(ClientSessionSharedPtr session);

    std::unique_ptr<AllocationCandidate> candidate;
};

class RegionDriver {
   public:
    virtual ~RegionDriver() = default;

    std::optional<BufferAllocatorType> allocator_type() const noexcept {
        return allocator_type_;
    }

    virtual tl::expected<RegionResource*, ErrorCode> Open(
        const RegionResourceSpec& spec) = 0;
    virtual tl::expected<RegionResource*, ErrorCode> Adopt(
        const RegionResourceSpec& spec,
        std::shared_ptr<BufferAllocatorBase> allocator) = 0;

    virtual std::shared_ptr<BufferAllocatorBase> GetSharedAllocator() const {
        return nullptr;
    }

    RegionResource* GetResource(const UUID& id);
    const RegionResource* GetResource(const UUID& id) const;
    bool Erase(const UUID& id);

   protected:
    explicit RegionDriver(
        std::optional<BufferAllocatorType> allocator_type = std::nullopt)
        : allocator_type_(allocator_type) {}

    tl::expected<RegionResource*, ErrorCode> Insert(
        const UUID& id, std::unique_ptr<RegionResource> resource);

   private:
    using ResourceMap = std::map<UUID, std::unique_ptr<RegionResource>>;

    const std::optional<BufferAllocatorType> allocator_type_;

    ResourceMap resources_;
};

using RegionDriverRegistry =
    std::unordered_map<RegionKind, std::unique_ptr<RegionDriver>>;

struct CxlRegionDriverConfig {
    std::string path;
    size_t size{0};
};

struct RegionDriverConfig {
    BufferAllocatorType memory_allocator{BufferAllocatorType::CACHELIB};
    std::optional<CxlRegionDriverConfig> cxl;
    bool enable_nof{false};
};

tl::expected<RegionDriverRegistry, ErrorCode> CreateRegionDrivers(
    const RegionDriverConfig& config);

// Converts descriptors that have already been canonicalized to
// spec.transport_endpoint. Segment-name aliases must be resolved by the
// recovery layer that owns the segment/catalog context before calling this
// helper.
tl::expected<std::vector<LiveAllocation>, ErrorCode> BuildRegionLiveAllocations(
    const RegionResourceSpec& spec,
    std::span<const AllocatedBuffer::Descriptor> descriptors);

}  // namespace mooncake
