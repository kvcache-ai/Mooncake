#include "segment/region_driver.h"

#include <limits>
#include <map>
#include <utility>

#include "master_metric_manager.h"

namespace mooncake {
namespace {

bool IsValidSpec(const RegionResourceSpec& spec) {
    return spec.id != UUID{0, 0} && !spec.name.empty() && spec.base != 0 &&
           spec.size != 0 &&
           spec.base <= std::numeric_limits<uintptr_t>::max() - spec.size;
}

bool IsValidNoFSpec(const RegionResourceSpec& spec) {
    // NoF segment base is an NVMe namespace offset, so 0 is valid.
    return spec.id != UUID{0, 0} && !spec.name.empty() && spec.size != 0 &&
           spec.base <= std::numeric_limits<uintptr_t>::max() - spec.size;
}

class NativeAllocationCandidate final : public AllocationCandidate {
   public:
    NativeAllocationCandidate(std::shared_ptr<BufferAllocatorBase> allocator,
                              SegmentLifetime lifetime)
        : AllocationCandidate(std::move(allocator), std::move(lifetime)) {}

    AllocationCandidateKind Kind() const noexcept override {
        return AllocationCandidateKind::NATIVE;
    }

   protected:
    std::unique_ptr<AllocatedBuffer> DoAllocate(size_t size) const override {
        return allocator().allocate(size);
    }
};

class CxlAllocationCandidate final : public AllocationCandidate {
   public:
    CxlAllocationCandidate(std::shared_ptr<BufferAllocatorBase> allocator,
                           std::string binding_name, SegmentLifetime lifetime)
        : AllocationCandidate(std::move(allocator), std::move(lifetime)),
          cxl_binding_name_(std::move(binding_name)) {}

    AllocationCandidateKind Kind() const noexcept override {
        return AllocationCandidateKind::CXL;
    }

   protected:
    std::unique_ptr<AllocatedBuffer> DoAllocate(size_t size) const override {
        auto buffer = allocator().allocate(size);
        if (buffer) {
            buffer->change_to_cxl(cxl_binding_name_);
        }
        return buffer;
    }

   private:
    std::string cxl_binding_name_;
};

class NoFAllocationCandidate final : public AllocationCandidate {
   public:
    explicit NoFAllocationCandidate(
        std::shared_ptr<BufferAllocatorBase> allocator)
        : AllocationCandidate(std::move(allocator), SegmentLifetime(nullptr)) {}

    AllocationCandidateKind Kind() const noexcept override {
        return AllocationCandidateKind::NOF;
    }

   protected:
    std::unique_ptr<AllocatedBuffer> DoAllocate(size_t size) const override {
        return allocator().allocate(size);
    }
};

std::unique_ptr<RegionResource> MakeNativeResource(
    const RegionResourceSpec& spec,
    std::shared_ptr<BufferAllocatorBase> allocator) {
    auto candidate = std::make_unique<NativeAllocationCandidate>(
        std::move(allocator), SegmentLifetime(spec.owner_session));
    return std::make_unique<RegionResource>(std::move(candidate));
}

std::unique_ptr<RegionResource> MakeCxlResource(
    const RegionResourceSpec& spec,
    std::shared_ptr<BufferAllocatorBase> allocator) {
    auto candidate = std::make_unique<CxlAllocationCandidate>(
        std::move(allocator), spec.name, SegmentLifetime(spec.owner_session));
    return std::make_unique<RegionResource>(std::move(candidate));
}

std::unique_ptr<RegionResource> MakeNoFResource(
    std::shared_ptr<BufferAllocatorBase> allocator) {
    auto candidate =
        std::make_unique<NoFAllocationCandidate>(std::move(allocator));
    return std::make_unique<RegionResource>(std::move(candidate));
}

class MemoryRegionDriver final : public RegionDriver {
   public:
    explicit MemoryRegionDriver(BufferAllocatorType allocator_type)
        : RegionDriver(allocator_type) {}

    tl::expected<PreparedRegionResource, ErrorCode> PrepareOpen(
        const RegionResourceSpec& spec,
        const std::vector<LiveAllocation>& live_allocations) override;
    tl::expected<PreparedRegionResource, ErrorCode> PrepareAdopt(
        const RegionResourceSpec& spec,
        std::shared_ptr<BufferAllocatorBase> allocator) override;
};

class CxlRegionDriver final : public RegionDriver {
   public:
    explicit CxlRegionDriver(
        std::shared_ptr<BufferAllocatorBase> global_allocator);
    ~CxlRegionDriver() override;

    tl::expected<PreparedRegionResource, ErrorCode> PrepareOpen(
        const RegionResourceSpec& spec,
        const std::vector<LiveAllocation>& live_allocations) override;
    tl::expected<PreparedRegionResource, ErrorCode> PrepareAdopt(
        const RegionResourceSpec& spec,
        std::shared_ptr<BufferAllocatorBase> allocator) override;
    std::shared_ptr<BufferAllocatorBase> GetSharedAllocator() const override {
        return global_allocator_;
    }

   private:
    std::shared_ptr<BufferAllocatorBase> global_allocator_;
};

class NoFRegionDriver final : public RegionDriver {
   public:
    explicit NoFRegionDriver(BufferAllocatorType allocator_type)
        : RegionDriver(allocator_type) {}

    tl::expected<PreparedRegionResource, ErrorCode> PrepareOpen(
        const RegionResourceSpec& spec,
        const std::vector<LiveAllocation>& live_allocations) override;
    tl::expected<PreparedRegionResource, ErrorCode> PrepareAdopt(
        const RegionResourceSpec& spec,
        std::shared_ptr<BufferAllocatorBase> allocator) override;
};

}  // namespace

RegionResource::RegionResource(
    std::unique_ptr<AllocationCandidate> allocation_candidate)
    : candidate(std::move(allocation_candidate)) {}

RegionResource::~RegionResource() { InvalidateLifetime(); }

void RegionResource::InvalidateLifetime() noexcept {
    if (candidate) {
        candidate->InvalidateLifetime();
    }
}

void RegionResource::ReArmLifetime(ClientSessionSharedPtr session) {
    if (candidate) {
        candidate->ReArmLifetime(std::move(session));
    }
}

void RegionResource::ReplaceClientSession(ClientSessionSharedPtr session) {
    if (candidate) {
        candidate->ReplaceClientSession(std::move(session));
    }
}

struct PreparedRegionResource::State {
    State(RegionDriver& resource_driver, const UUID& id,
          std::unique_ptr<RegionResource> staged_resource,
          std::vector<std::unique_ptr<AllocatedBuffer>> buffers)
        : driver(resource_driver), imported_buffers(std::move(buffers)) {
        ResourceMap staged;
        auto inserted = staged.emplace(id, std::move(staged_resource));
        resource = staged.extract(inserted.first);
    }

    RegionDriver& driver;
    ResourceMap::node_type resource;
    std::vector<std::unique_ptr<AllocatedBuffer>> imported_buffers;
    std::unique_ptr<RegionResource> replaced_resource;
};

PreparedRegionResource::PreparedRegionResource(
    StageKey, RegionDriver& driver, const UUID& id,
    std::unique_ptr<RegionResource> resource,
    std::vector<std::unique_ptr<AllocatedBuffer>> imported_buffers)
    : state_(std::make_unique<State>(driver, id, std::move(resource),
                                     std::move(imported_buffers))) {}

PreparedRegionResource::~PreparedRegionResource() = default;
PreparedRegionResource::PreparedRegionResource(
    PreparedRegionResource&& other) noexcept = default;
PreparedRegionResource& PreparedRegionResource::operator=(
    PreparedRegionResource&& other) noexcept = default;

RegionResource& PreparedRegionResource::resource() const noexcept {
    return *state_->resource.mapped();
}

const std::vector<std::unique_ptr<AllocatedBuffer>>&
PreparedRegionResource::imported_buffers() const noexcept {
    static const std::vector<std::unique_ptr<AllocatedBuffer>> empty;
    return state_ ? state_->imported_buffers : empty;
}

std::vector<std::unique_ptr<AllocatedBuffer>>
PreparedRegionResource::TakeImportedBuffers() {
    return state_ ? std::move(state_->imported_buffers)
                  : std::vector<std::unique_ptr<AllocatedBuffer>>{};
}

void PreparedRegionResource::Commit() noexcept {
    if (!state_ || state_->resource.empty()) {
        return;
    }
    state_->replaced_resource = state_->driver.CommitPrepared(state_->resource);
}

std::unique_ptr<RegionResource> RegionDriver::CommitPrepared(
    ResourceMap::node_type& resource) noexcept {
    auto existing = resources_.extract(resource.key());
    std::unique_ptr<RegionResource> replaced;
    if (!existing.empty()) {
        replaced = std::move(existing.mapped());
        replaced->InvalidateLifetime();
    }
    resource.mapped()->active = true;
    resources_.insert(std::move(resource));
    return replaced;
}

RegionResource* RegionDriver::GetResource(const UUID& id) {
    auto it = resources_.find(id);
    return it == resources_.end() ? nullptr : it->second.get();
}

const RegionResource* RegionDriver::GetResource(const UUID& id) const {
    auto it = resources_.find(id);
    return it == resources_.end() ? nullptr : it->second.get();
}

bool RegionDriver::Deactivate(const UUID& id) {
    auto* resource = GetResource(id);
    if (!resource || !resource->active) {
        return false;
    }
    resource->active = false;
    return true;
}

bool RegionDriver::Reactivate(const UUID& id) {
    auto* resource = GetResource(id);
    if (!resource || resource->active) {
        return false;
    }
    resource->active = true;
    return true;
}

bool RegionDriver::Erase(const UUID& id) { return resources_.erase(id) != 0; }

PreparedRegionResource RegionDriver::Stage(
    const UUID& id, std::unique_ptr<RegionResource> resource,
    std::vector<std::unique_ptr<AllocatedBuffer>> imported_buffers) {
    return PreparedRegionResource(StageKey{}, *this, id, std::move(resource),
                                  std::move(imported_buffers));
}

namespace {

tl::expected<PreparedRegionResource, ErrorCode> MemoryRegionDriver::PrepareOpen(
    const RegionResourceSpec& spec,
    const std::vector<LiveAllocation>& live_allocations) {
    if (!IsValidSpec(spec)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    if (live_allocations.empty()) {
        auto allocator = CreateBufferAllocator(
            *allocator_type(), spec.name, spec.base, spec.size,
            spec.transport_endpoint, spec.transport_protocol);
        if (!allocator) {
            return tl::make_unexpected(allocator.error());
        }
        return Stage(spec.id, MakeNativeResource(spec, std::move(*allocator)));
    }

    if (*allocator_type() == BufferAllocatorType::CACHELIB) {
        auto restored = ImportCachelibBufferAllocator(
            spec.name, spec.base, spec.size, spec.transport_endpoint,
            spec.transport_protocol, live_allocations);
        if (!restored) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        auto resource =
            MakeNativeResource(spec, std::move(restored->allocator));
        for (const auto& buffer : restored->buffers) {
            if (buffer) {
                resource->candidate->BindBuffer(*buffer);
            }
        }
        return Stage(spec.id, std::move(resource),
                     std::move(restored->buffers));
    }
    if (*allocator_type() == BufferAllocatorType::OFFSET) {
        auto restored = ImportOffsetBufferAllocator(
            spec.name, spec.base, spec.size, spec.transport_endpoint,
            spec.transport_protocol, live_allocations);
        if (!restored) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        auto resource =
            MakeNativeResource(spec, std::move(restored->allocator));
        for (const auto& buffer : restored->buffers) {
            if (buffer) {
                resource->candidate->BindBuffer(*buffer);
            }
        }
        return Stage(spec.id, std::move(resource),
                     std::move(restored->buffers));
    }
    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
}

tl::expected<PreparedRegionResource, ErrorCode>
MemoryRegionDriver::PrepareAdopt(
    const RegionResourceSpec& spec,
    std::shared_ptr<BufferAllocatorBase> allocator) {
    if (!IsValidSpec(spec) || !allocator ||
        allocator->getSegmentName() != spec.name ||
        allocator->getTransportEndpoint() != spec.transport_endpoint ||
        allocator->getTransportProtocol() != spec.transport_protocol ||
        allocator->base() != spec.base || allocator->capacity() != spec.size) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return Stage(spec.id, MakeNativeResource(spec, std::move(allocator)));
}

CxlRegionDriver::CxlRegionDriver(
    std::shared_ptr<BufferAllocatorBase> global_allocator)
    : global_allocator_(std::move(global_allocator)) {
    MasterMetricManager::instance().inc_total_mem_capacity(
        global_allocator_->getSegmentName(), global_allocator_->capacity());
}

CxlRegionDriver::~CxlRegionDriver() {
    const std::string name = global_allocator_->getSegmentName();
    auto& metrics = MasterMetricManager::instance();
    metrics.dec_total_mem_capacity(name, global_allocator_->capacity());
    if (metrics.get_segment_total_mem_capacity(name) == 0) {
        metrics.remove_segment_metrics(name);
    }
}

tl::expected<PreparedRegionResource, ErrorCode> CxlRegionDriver::PrepareOpen(
    const RegionResourceSpec& spec,
    const std::vector<LiveAllocation>& live_allocations) {
    if (!live_allocations.empty()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    if (spec.id == UUID{0, 0} || spec.name.empty() || spec.size == 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return Stage(spec.id, MakeCxlResource(spec, global_allocator_));
}

tl::expected<PreparedRegionResource, ErrorCode> CxlRegionDriver::PrepareAdopt(
    const RegionResourceSpec& spec,
    std::shared_ptr<BufferAllocatorBase> allocator) {
    (void)spec;
    (void)allocator;
    return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
}

tl::expected<PreparedRegionResource, ErrorCode> NoFRegionDriver::PrepareOpen(
    const RegionResourceSpec& spec,
    const std::vector<LiveAllocation>& live_allocations) {
    if (!live_allocations.empty()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    if (!IsValidNoFSpec(spec)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto allocator = CreateBufferAllocator(
        *allocator_type(), spec.name, spec.base, spec.size,
        spec.transport_endpoint, "nvmeof", ReplicaType::NOF_SSD);
    if (!allocator) {
        return tl::make_unexpected(allocator.error());
    }
    return Stage(spec.id, MakeNoFResource(std::move(*allocator)));
}

tl::expected<PreparedRegionResource, ErrorCode> NoFRegionDriver::PrepareAdopt(
    const RegionResourceSpec& spec,
    std::shared_ptr<BufferAllocatorBase> allocator) {
    if (!IsValidNoFSpec(spec) || !allocator ||
        allocator->getSegmentName() != spec.name ||
        allocator->getTransportEndpoint() != spec.transport_endpoint ||
        allocator->getTransportProtocol() != spec.transport_protocol ||
        allocator->base() != spec.base || allocator->capacity() != spec.size) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return Stage(spec.id, MakeNoFResource(std::move(allocator)));
}

}  // namespace

tl::expected<RegionDriverRegistry, ErrorCode> CreateRegionDrivers(
    const RegionDriverConfig& config) {
    RegionDriverRegistry drivers;
    drivers.emplace(
        RegionKind::HOST_MEMORY,
        std::make_unique<MemoryRegionDriver>(config.memory_allocator));
    if (config.cxl) {
        auto allocator = CreateBufferAllocator(
            BufferAllocatorType::CACHELIB, config.cxl->path, DEFAULT_CXL_BASE,
            config.cxl->size, config.cxl->path, "cxl");
        if (!allocator) {
            return tl::make_unexpected(allocator.error());
        }
        drivers.emplace(RegionKind::CXL, std::make_unique<CxlRegionDriver>(
                                             std::move(*allocator)));
    }
    if (config.enable_nof) {
        drivers.emplace(RegionKind::NOF, std::make_unique<NoFRegionDriver>(
                                             config.memory_allocator));
    }
    return drivers;
}

tl::expected<std::vector<LiveAllocation>, ErrorCode> BuildRegionLiveAllocations(
    const RegionResourceSpec& spec,
    std::span<const AllocatedBuffer::Descriptor> descriptors) {
    if (spec.id == UUID{0, 0} || spec.name.empty() || spec.base == 0 ||
        spec.size == 0 ||
        spec.base > std::numeric_limits<uintptr_t>::max() - spec.size) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const uintptr_t end = spec.base + spec.size;
    std::vector<LiveAllocation> allocations;
    allocations.reserve(descriptors.size());
    for (const auto& descriptor : descriptors) {
        if (descriptor.transport_endpoint_ != spec.transport_endpoint ||
            descriptor.size_ == 0 || descriptor.buffer_address_ < spec.base ||
            descriptor.buffer_address_ >= end ||
            descriptor.size_ > end - descriptor.buffer_address_) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        allocations.push_back(
            {descriptor.buffer_address_ - spec.base, descriptor.size_});
    }
    return allocations;
}

}  // namespace mooncake
