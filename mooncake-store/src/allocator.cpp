// buffer_allocator.cpp
#include "allocator.h"

#include <glog/logging.h>

#include <algorithm>
#include <limits>
#include <memory>
#include <numeric>
#include <stdexcept>

#include "master_metric_manager.h"

namespace mooncake {
namespace {

// 校验 segment 布局能否交给 CacheLib 使用。CacheLib 用 32 位 slab id 索引
// slab，并直接根据这里给出的地址区间推导所有 slab 元数据，布局一旦出错无法
// 事后修复，只能提前拒绝。会被拒绝的情况：base 为 0、base/size 未按 slab 对齐、
// size 小于一个 slab、slab 数量超出 32 位索引范围、base + size 地址回绕。
bool IsValidCachelibLayout(size_t base, size_t size) noexcept {
    const size_t slab_count = size / sizeof(facebook::cachelib::Slab);
    return base != 0 && base % facebook::cachelib::Slab::kSize == 0 &&
           size >= facebook::cachelib::Slab::kSize &&
           size % facebook::cachelib::Slab::kSize == 0 &&
           slab_count <= std::numeric_limits<unsigned int>::max() &&
           base <= std::numeric_limits<size_t>::max() - size;
}

// 恢复 segment 时校验一条持久化的分配记录。offset 相对 segment 基址，因此只要
// 非空块完整落在剩余容量内就是合法的；写成减法形式是为了避免
// offset_from_base + requested_size 溢出。
bool IsValidAllocation(const LiveAllocation& allocation,
                       size_t capacity) noexcept {
    return allocation.requested_size != 0 &&
           allocation.offset_from_base < capacity &&
           allocation.requested_size <= capacity - allocation.offset_from_base;
}

}  // namespace

// 幂等：只在 allocator 发布给使用者之前挂接一次。registration 会持有 tracker
// 的生命周期，并在最后一个 shared_ptr 释放时通过 RAII 自动解绑，因此卸载后
// 域级总量会自动回落。
void BufferAllocatorBase::AttachUsageTracker(
    const std::shared_ptr<StorageUsageTracker>& usage_tracker) {
    if (!usage_tracker || usage_registration_) {
        return;
    }
    usage_registration_ = std::make_unique<StorageUsageRegistration>(
        usage_tracker, cur_size_, capacity());
}

// 每次分配成功都要记两笔账：cur_size_ 是本 allocator 自己的已用字节
// （即 size()/GetUsageBytes() 返回的值）；域级 tracker 则汇总整个存储域
// （DRAM、NoF SSD 等）的已用字节，供驱逐与放置决策使用。两者都只是单调递增/
// 递减的 gauge，没有通过它们发布其它状态，因此 relaxed 顺序足够。
// 注意记账用的是“请求大小”，而不是底层分配器实际占用的 padding 后大小。
void BufferAllocatorBase::RecordAllocation(size_t bytes) noexcept {
    cur_size_.fetch_add(bytes, std::memory_order_relaxed);
    if (usage_registration_) {
        usage_registration_->AddUsedBytes(bytes);
    }
}

void BufferAllocatorBase::RecordDeallocation(size_t bytes) noexcept {
    cur_size_.fetch_sub(bytes, std::memory_order_relaxed);
    if (usage_registration_) {
        usage_registration_->RemoveUsedBytes(bytes);
    }
}

std::string AllocatedBuffer::getSegmentName() const noexcept {
    auto alloc = allocator_.lock();
    if (alloc) {
        return alloc->getSegmentName();
    }
    return std::string();
}

// 所有分配的唯一致放点。buffer 本身不持有内存，只记录地址与大小，并通过
// deallocate() 把块还给 allocator：CacheLib 释放 slab，OffsetAllocator 重置
// offset handle。这里刻意用 weak_ptr 持有 allocator，避免 buffer 让已卸载的
// segment 继续存活。
AllocatedBuffer::~AllocatedBuffer() {
    // 注意：这是边界情况。若 weak_ptr 已失效，说明 segment 早已销毁，此时
    // 它的用量信息（capacity/allocated）也不再需要维护。
    auto alloc = allocator_.lock();
    if (alloc) {
        alloc->deallocate(this);
        VLOG(1) << "buf_handle_deallocated size=" << size_;
    }
}

AllocatedBuffer::AllocatedBuffer(std::shared_ptr<BufferAllocatorBase> allocator,
                                 const AllocatedBuffer::Descriptor& descriptor)
    : allocator_(std::move(allocator)),
      buffer_ptr_(reinterpret_cast<void*>(descriptor.buffer_address_)),
      size_(descriptor.size_),
      protocol(descriptor.protocol_) {
    if (protocol == "cxl") {
        segment_name_ = descriptor.transport_endpoint_;
    }
}

bool AllocatedBuffer::copyTransferProtocolFrom(const AllocatedBuffer& source) {
    if (protocol == "cxl" || source.protocol == "cxl") {
        return false;
    }
    protocol = source.protocol;
    return true;
}

// 对端读取该 buffer 时应使用的传输端点。
// 普通副本取所属 allocator 的端点（通过 weak_ptr 解析，segment 已卸载时返回
// 空串）；CXL 副本特殊：change_to_cxl() 已把地址中的映射基址去掉，并把客户端
// 可见的 segment 名存在这里，读取方需要的正是这个名字。
std::string AllocatedBuffer::getTransportEndpoint(
    std::optional<SegmentLocality>* locality) const {
    auto alloc = allocator_.lock();
    std::string endpoint;
    if (alloc) {
        endpoint = alloc->getTransportEndpoint();
        if (locality) *locality = alloc->GetLocality();
    } else {
        LOG(ERROR) << "allocator=expired_or_null in getTransportEndpoint";
    }

    if (this->protocol == "cxl") {
        endpoint = this->segment_name_;
    }
    return endpoint;
}

// get_descriptor 实现：把句柄序列化为可跨进程传输的描述符
AllocatedBuffer::Descriptor AllocatedBuffer::get_descriptor(
    std::optional<SegmentLocality>* locality) const {
    return {static_cast<uint64_t>(size()),
            reinterpret_cast<uintptr_t>(buffer_ptr_), this->protocol,
            getTransportEndpoint(locality)};
}

// CXL 地址约定：master 在自己的映射窗口中分配 CXL 内存，基址为
// DEFAULT_CXL_BASE，该绝对地址对其他进程没有意义。因此句柄被归一化成纯
// offset（address - DEFAULT_CXL_BASE），并改带共享 segment 名；使用方再用
// get_vaddr_from_cxl() 加上自己的映射基址还原。
void AllocatedBuffer::change_to_cxl(std::string client_segment_name) {
    uint64_t offset_raw = reinterpret_cast<uintptr_t>(buffer_ptr_);
    buffer_ptr_ = reinterpret_cast<void*>(offset_raw - DEFAULT_CXL_BASE);
    protocol = "cxl";
    segment_name_ = client_segment_name;
}

void* AllocatedBuffer::get_vaddr_from_cxl() {
    uint64_t offset_raw = reinterpret_cast<uintptr_t>(buffer_ptr_);
    return reinterpret_cast<void*>(offset_raw + DEFAULT_CXL_BASE);
}

// operator<< 实现，便于日志打印句柄内容
std::ostream& operator<<(std::ostream& os, const AllocatedBuffer& buffer) {
    return os << "AllocatedBuffer: { "
              << "segment_name: "
              << (buffer.allocator_.lock()
                      ? buffer.allocator_.lock()->getSegmentName()
                      : std::string("<expired>"))
              << ", "
              << "size: " << buffer.size() << ", "
              << "buffer_ptr: " << static_cast<void*>(buffer.data()) << " }";
}

// CacheLib 只会因布局非法而失败（构造函数不会因参数抛异常），所以这里唯一的
// 失败出口就是布局校验。元数据耗尽遵循进程级 fail-fast 策略（见下方注释）。
tl::expected<std::shared_ptr<CachelibBufferAllocator>, ErrorCode>
CachelibBufferAllocator::Create(std::string segment_name, size_t base,
                                size_t size, std::string transport_endpoint,
                                ReplicaType replica_type) {
    if (!IsValidCachelibLayout(base, size)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    // CacheLib 构造函数中依赖参数的失败场景已被上面的布局校验覆盖。这里不要
    // 捕获分配失败：元数据耗尽遵循进程级 fail-fast 策略。
    return std::shared_ptr<CachelibBufferAllocator>(new CachelibBufferAllocator(
        std::move(segment_name), base, size, std::move(transport_endpoint),
        replica_type));
}

// MountSegment / HA 恢复 / 测试的统一入口。调用方用 BufferAllocatorType 选择
// 具体实现，返回对象始终按 BufferAllocatorBase 使用，因此分配策略不关心拿到
// 的是哪一种。非法参数或未知类型返回 INVALID_PARAMS 而不是 nullptr，让调用方
// 能区分“请求非法”和“空间不足”。
tl::expected<std::shared_ptr<BufferAllocatorBase>, ErrorCode>
CreateBufferAllocator(BufferAllocatorType allocator_type,
                      std::string segment_name, size_t base, size_t size,
                      std::string transport_endpoint,
                      ReplicaType replica_type) {
    switch (allocator_type) {
        case BufferAllocatorType::CACHELIB: {
            auto allocator = CachelibBufferAllocator::Create(
                std::move(segment_name), base, size,
                std::move(transport_endpoint), replica_type);
            if (!allocator) {
                return tl::make_unexpected(allocator.error());
            }
            return std::shared_ptr<BufferAllocatorBase>(std::move(*allocator));
        }
        case BufferAllocatorType::OFFSET:
            // Offset 的构造没有依赖参数抛异常的路径；元数据分配失败同样
            // 遵循 fail-fast。
            return std::shared_ptr<BufferAllocatorBase>(
                std::make_shared<OffsetBufferAllocator>(
                    std::move(segment_name), base, size,
                    std::move(transport_endpoint), replica_type));
        default:
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
}

// 在调用方拥有的地址区间上构建 CacheLib 状态（客户端挂载的共享内存或 CXL），
// 即本类只负责“切分”这段地址，从不负责映射。初始化的内容有两项：
//   1. header region：每个 slab 一个 SlabHeader，放在 segment 之外，
//      保证 segment 本身可以整块用于数据；
//   2. CacheLib MemoryAllocator，以及一个覆盖整个 segment 的 "main" pool。
CachelibBufferAllocator::CachelibBufferAllocator(std::string segment_name,
                                                 size_t base, size_t size,
                                                 std::string transport_endpoint,
                                                 ReplicaType replica_type)
    : segment_name_(segment_name),
      base_(base),
      total_size_(size),
      transport_endpoint_(std::move(transport_endpoint)),
      replica_type_(replica_type) {
    VLOG(1) << "initializing_buffer_allocator segment_name=" << segment_name
            << " base_address=" << reinterpret_cast<void*>(base)
            << " size=" << size;

    // 计算 header region 大小。
    header_region_size_ =
        sizeof(facebook::cachelib::SlabHeader) *
            static_cast<unsigned int>(size / sizeof(facebook::cachelib::Slab)) +
        1;
    header_region_start_ = std::make_unique<char[]>(header_region_size_);

    LOG_ASSERT(header_region_start_);

    // 初始化 CacheLib MemoryAllocator。
    memory_allocator_ = std::make_unique<facebook::cachelib::MemoryAllocator>(
        facebook::cachelib::MemoryAllocator::Config(
            facebook::cachelib::MemoryAllocator::generateAllocSizes()),
        reinterpret_cast<void*>(header_region_start_.get()),
        header_region_size_, reinterpret_cast<void*>(base), size);

    if (!memory_allocator_) {
        LOG(ERROR) << "status=failed_to_init_facebook_memory_allocator";
    }

    // 向 allocator 添加 main pool。
    pool_id_ = memory_allocator_->addPool("main", size);
    VLOG(1) << "buffer_allocator_initialized pool_id="
            << static_cast<int>(pool_id_);
}

// 指标按 (segment 名, 副本类型) 区分：MEMORY 副本计入 DRAM gauge，NoF SSD
// 副本计入 NoF gauge。size() 仍包含挂在本 allocator 上的字节，其中可能有句柄
// 存活时间长于 segment 的分配（句柄只持 weak_ptr，不会阻止销毁）；在这里扣掉
// 可以让 segment 的 gauge 在对应指标项被移除前保持一致。
CachelibBufferAllocator::~CachelibBufferAllocator() {
    if (replica_type_ == ReplicaType::MEMORY) {
        MasterMetricManager::instance().dec_allocated_mem_size(segment_name_,
                                                               size());
        MasterMetricManager::instance().remove_segment_metrics(segment_name_);
    } else if (replica_type_ == ReplicaType::NOF_SSD) {
        MasterMetricManager::instance().dec_allocated_nof_size(segment_name_,
                                                               size());
    }
};

// CacheLib 按 size class 分配，最小 class 为 kMinSliceSize，因此极小的请求会
// 被向上取整到该值。但句柄对外仍报告请求大小：调用方看到的 size 不能大于自己
// 申请的（它用于传输长度和记账），而 padding 会在 slab 释放时由 CacheLib 收回。
std::unique_ptr<AllocatedBuffer> CachelibBufferAllocator::allocate(
    size_t size) {
    void* buffer = nullptr;
    try {
        // 使用 CacheLib 分配内存。
        size_t padding_size = std::max<size_t>(size, kMinSliceSize);
        buffer = memory_allocator_->allocate(pool_id_, padding_size);
        if (!buffer) {
            VLOG(1) << "allocation_failed size=" << size
                    << " segment=" << segment_name_
                    << " current_size=" << GetUsageBytes();
            return nullptr;
        }
    } catch (const std::exception& e) {
        LOG(ERROR) << "allocation_exception error=" << e.what();
        return nullptr;
    } catch (...) {
        LOG(ERROR) << "allocation_unknown_exception";
        return nullptr;
    }
    VLOG(1) << "allocation_succeeded size=" << size
            << " segment=" << segment_name_ << " address=" << buffer;
    RecordAllocation(size);
    if (replica_type_ == ReplicaType::MEMORY) {
        MasterMetricManager::instance().inc_allocated_mem_size(segment_name_,
                                                               size);
    } else if (replica_type_ == ReplicaType::NOF_SSD) {
        MasterMetricManager::instance().inc_allocated_nof_size(segment_name_,
                                                               size);
    }
    return std::make_unique<AllocatedBuffer>(shared_from_this(), buffer, size);
}

// 每个 buffer 只会调用一次，来自 ~AllocatedBuffer()。CXL 句柄存的是 offset
// 而不是映射指针，所以需要先还原映射基址再交回 CacheLib。
void CachelibBufferAllocator::deallocate(AllocatedBuffer* handle) {
    try {
        void* buffer = handle->get_descriptor().protocol_ == "cxl"
                           ? handle->get_vaddr_from_cxl()
                           : handle->buffer_ptr_;
        // 使用 CacheLib 释放内存。
        memory_allocator_->free(buffer);
        size_t freed_size =
            handle->size_;  // Store size before handle might become invalid
        RecordDeallocation(freed_size);
        if (replica_type_ == ReplicaType::MEMORY) {
            MasterMetricManager::instance().dec_allocated_mem_size(
                segment_name_, freed_size);
        } else if (replica_type_ == ReplicaType::NOF_SSD) {
            MasterMetricManager::instance().dec_allocated_nof_size(
                segment_name_, freed_size);
        }
        VLOG(1) << "deallocation_succeeded address=" << handle->buffer_ptr_
                << " size=" << freed_size << " segment=" << segment_name_;
    } catch (const std::exception& e) {
        LOG(ERROR) << "deallocation_exception error=" << e.what();
    } catch (...) {
        LOG(ERROR) << "deallocation_unknown_exception";
    }
}

// 恢复路径：slab 已由 importAllocations() 在 CacheLib 内部登记好，这里只需重建
// 句柄，并把该导入分配对应的字节数计入账目。
std::unique_ptr<AllocatedBuffer> CachelibBufferAllocator::adoptImportedBuffer(
    const LiveAllocation& allocation) {
    RecordAllocation(allocation.requested_size);
    if (replica_type_ == ReplicaType::MEMORY) {
        MasterMetricManager::instance().inc_allocated_mem_size(
            segment_name_, allocation.requested_size);
    } else if (replica_type_ == ReplicaType::NOF_SSD) {
        MasterMetricManager::instance().inc_allocated_nof_size(
            segment_name_, allocation.requested_size);
    }
    return std::make_unique<AllocatedBuffer>(
        shared_from_this(),
        reinterpret_cast<void*>(base_ + allocation.offset_from_base),
        allocation.requested_size);
}

// HA 接管 / 重启后，在原始 allocator 状态已丢失的情况下，用持久化的分配记录
// 重建 CacheLib allocator。CacheLib 原生支持这件事：importAllocations() 能根据
// (地址, 大小) 重建内部 slab 记账。只有 MEMORY 副本允许导入；任何一条记录非法
// 都会让整个恢复失败（nullopt），这样调用方可以整体丢弃该 segment，而不会暴露
// 一个只恢复了一半的段。
// 注意 size 要像 allocate() 当初那样用 kMinSliceSize 补齐，因为 CacheLib
// 当时就是按补齐后的大小记录的。
std::optional<RestoredCachelibBufferAllocator> ImportCachelibBufferAllocator(
    std::string segment_name, size_t base, size_t size,
    std::string transport_endpoint,
    const std::vector<LiveAllocation>& allocations, ReplicaType replica_type) {
    if (replica_type != ReplicaType::MEMORY ||
        !IsValidCachelibLayout(base, size)) {
        return std::nullopt;
    }
    std::vector<MemoryAllocator::ImportedAllocation> imports;
    imports.reserve(allocations.size());
    for (const auto& allocation : allocations) {
        if (!IsValidAllocation(allocation, size) ||
            allocation.requested_size > UINT32_MAX) {
            return std::nullopt;
        }
        imports.push_back(
            {reinterpret_cast<void*>(base + allocation.offset_from_base),
             static_cast<uint32_t>(std::max<uint64_t>(allocation.requested_size,
                                                      kMinSliceSize))});
    }

    auto created = CachelibBufferAllocator::Create(
        std::move(segment_name), base, size, transport_endpoint, replica_type);
    if (!created) {
        return std::nullopt;
    }
    auto allocator = std::move(*created);
    if (!allocator->memory_allocator_->importAllocations(allocator->pool_id_,
                                                         imports)) {
        return std::nullopt;
    }

    std::vector<std::unique_ptr<AllocatedBuffer>> buffers;
    buffers.reserve(allocations.size());
    for (const auto& allocation : allocations) {
        buffers.push_back(allocator->adoptImportedBuffer(allocation));
    }
    return RestoredCachelibBufferAllocator{std::move(allocator),
                                           std::move(buffers)};
}

// OffsetBufferAllocator 实现
//
// CacheLib 的替代方案：基于 bin 的分配器，只跟踪 [base, base + size) 内的
// offset。更轻量，碎片情况相对难预测，但能给出真实的最大空闲块
// （见 getLargestFreeRegion），调用方可以在尝试前就放弃无望的分配。
OffsetBufferAllocator::OffsetBufferAllocator(std::string segment_name,
                                             size_t base, size_t size,
                                             std::string transport_endpoint,
                                             ReplicaType replica_type)
    : segment_name_(segment_name),
      base_(base),
      total_size_(size),
      transport_endpoint_(std::move(transport_endpoint)),
      replica_type_(replica_type) {
    VLOG(1) << "initializing_offset_buffer_allocator segment_name="
            << segment_name << " base_address=" << reinterpret_cast<void*>(base)
            << " size=" << size;

    try {
        // bin 数量由 segment 大小推导后再夹取：
        //   init_capacity：初始 bin 数，范围 1K..64K
        //   max_capacity ：可增长到的 bin 数上限，范围 1M..64M
        // 夹取是为了避免极小 segment 建出无用的超宽表，也避免超大 segment
        // 让 bin 索引本身吃掉过多内存。
        // 初始 bin 数：1k <= init_capacity <= 64k
        uint64_t init_capacity = size / 4096;
        init_capacity = std::max(init_capacity, static_cast<uint64_t>(1024));
        init_capacity =
            std::min(init_capacity, static_cast<uint64_t>(64 * 1024));
        // bin 数上限：1M <= max_capacity <= 64G / 1K = 64M
        uint64_t max_capacity = size / 1024;
        max_capacity =
            std::max(max_capacity, static_cast<uint64_t>(1024 * 1024));
        max_capacity =
            std::min(max_capacity, static_cast<uint64_t>(64 * 1024 * 1024));
        // 创建 offset allocator
        offset_allocator_ = offset_allocator::OffsetAllocator::create(
            base, size, static_cast<uint32_t>(init_capacity),
            static_cast<uint32_t>(max_capacity));
        if (!offset_allocator_) {
            LOG(ERROR) << "status=failed_to_create_offset_allocator";
            throw std::runtime_error("Failed to create offset allocator");
        }

        VLOG(1) << "offset_buffer_allocator_initialized segment_name="
                << segment_name;
    } catch (const std::exception& e) {
        LOG(ERROR) << "offset_allocator_init_exception error=" << e.what();
        throw;
    }
}

OffsetBufferAllocator::~OffsetBufferAllocator() {
    if (replica_type_ == ReplicaType::MEMORY) {
        MasterMetricManager::instance().dec_allocated_mem_size(segment_name_,
                                                               size());
        MasterMetricManager::instance().remove_segment_metrics(segment_name_);
    } else if (replica_type_ == ReplicaType::NOF_SSD) {
        MasterMetricManager::instance().dec_allocated_nof_size(segment_name_,
                                                               size());
    }
};

// 返回的 buffer 由 OffsetAllocationHandle 持有该块。块的所有权在 handle 上，
// 因此 ~AllocatedBuffer() -> deallocate() 只需 reset 它，不存在“忘记 free”。
std::unique_ptr<AllocatedBuffer> OffsetBufferAllocator::allocate(size_t size) {
    if (!offset_allocator_) {
        LOG(ERROR) << "allocator_status=not_initialized";
        return nullptr;
    }

    std::unique_ptr<AllocatedBuffer> allocated_buffer = nullptr;
    try {
        // 使用 OffsetAllocator 分配内存
        auto allocation_handle = offset_allocator_->allocate(size);
        if (!allocation_handle) {
            VLOG(1) << "allocation_failed size=" << size
                    << " segment=" << segment_name_
                    << " current_size=" << GetUsageBytes();
            return nullptr;
        }

        // 取出分配到的地址
        void* buffer_ptr = allocation_handle->ptr();

        // 由 AllocatedBuffer 接管 OffsetAllocationHandle 的生命周期
        allocated_buffer = std::make_unique<AllocatedBuffer>(
            shared_from_this(), buffer_ptr, size, std::move(allocation_handle));
        VLOG(1) << "allocation_succeeded size=" << size
                << " segment=" << segment_name_ << " address=" << buffer_ptr;
    } catch (const std::exception& e) {
        LOG(ERROR) << "allocation_exception error=" << e.what();
        return nullptr;
    } catch (...) {
        LOG(ERROR) << "allocation_unknown_exception";
        return nullptr;
    }

    RecordAllocation(size);
    if (replica_type_ == ReplicaType::MEMORY) {
        MasterMetricManager::instance().inc_allocated_mem_size(segment_name_,
                                                               size);
    } else if (replica_type_ == ReplicaType::NOF_SSD) {
        MasterMetricManager::instance().inc_allocated_nof_size(segment_name_,
                                                               size);
    }
    return allocated_buffer;
}

// reset handle 即把块还给 bin 分配器；freed_size 必须提前读取，因为 reset 之后
// handle（以及 buffer 的 size）就失效了。
void OffsetBufferAllocator::deallocate(AllocatedBuffer* handle) {
    try {
        // OffsetAllocator 靠 RAII 释放：OffsetAllocationHandle
        // 出作用域即自动归还
        size_t freed_size = handle->size();
        handle->offset_handle_.reset();
        RecordDeallocation(freed_size);
        if (replica_type_ == ReplicaType::MEMORY) {
            MasterMetricManager::instance().dec_allocated_mem_size(
                segment_name_, freed_size);
        } else if (replica_type_ == ReplicaType::NOF_SSD) {
            MasterMetricManager::instance().dec_allocated_nof_size(
                segment_name_, freed_size);
        }
        VLOG(1) << "deallocation_succeeded address=" << handle->data()
                << " size=" << freed_size << " segment=" << segment_name_;
    } catch (const std::exception& e) {
        LOG(ERROR) << "deallocation_exception error=" << e.what();
    } catch (...) {
        LOG(ERROR) << "deallocation_unknown_exception";
    }
}

// 与 CacheLib 不同，bin 分配器知道准确的最大空闲块，所以这里是真实值（不是
// kAllocatorUnknownFreeSpace），调用方可以据此跳过无望的分配尝试。失败时退化
// 为 0，语义只是“不知道”，本身不会阻止分配。
size_t OffsetBufferAllocator::getLargestFreeRegion() const {
    if (!offset_allocator_) {
        return 0;
    }

    try {
        auto report = offset_allocator_->storageReport();
        return report.largestFreeRegion;
    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to get storage report: " << e.what()
                   << " segment=" << segment_name_;
        return 0;
    } catch (...) {
        LOG(ERROR) << "Unknown error getting storage report"
                   << " segment=" << segment_name_;
        return 0;
    }
}

// 根据持久化的存活分配，重建 OffsetBufferAllocator。
//
// bin 分配器没有 import 接口，因此必须按地址升序回放分配来复现原始布局。难点
// 在于空洞：要让后面的块落回原地址，必须先吃掉相邻活分配之间的每个空洞（以及
// segment 基址到第一个活分配之间的空洞）。fill_gap() 用“能放得下且实际占用不
// 超过空洞”的最大请求反复填充，然后才放置真正的活分配。所有填充句柄最后统一
// 释放，于是空洞重新变回空闲空间——布局与重启前完全一致，且不会泄漏。
// 任何不匹配（地址、大小、对齐或空洞填充失败）都返回 nullopt，调用方应视该
// segment 为不可恢复。
std::optional<RestoredOffsetBufferAllocator> ImportOffsetBufferAllocator(
    std::string segment_name, size_t base, size_t size,
    std::string transport_endpoint,
    const std::vector<LiveAllocation>& allocations, ReplicaType replica_type) {
    if (base > std::numeric_limits<size_t>::max() - size) {
        return std::nullopt;
    }
    const size_t end = base + size;
    auto allocator = std::make_shared<OffsetBufferAllocator>(
        std::move(segment_name), base, size, transport_endpoint, replica_type);
    const auto offset_allocator = allocator->getOffsetAllocator();

    std::vector<size_t> order(allocations.size());
    std::iota(order.begin(), order.end(), 0);
    std::sort(order.begin(), order.end(), [&](size_t lhs, size_t rhs) {
        return allocations[lhs].offset_from_base <
               allocations[rhs].offset_from_base;
    });

    std::vector<std::unique_ptr<AllocatedBuffer>> buffers(allocations.size());
    std::vector<std::unique_ptr<AllocatedBuffer>> gaps;
    size_t cursor = base;

    auto fill_gap = [&](size_t gap) {
        while (gap != 0) {
            size_t low = 1;
            size_t high = gap;
            size_t request = 0;
            while (low <= high) {
                const size_t mid = low + (high - low) / 2;
                const uint64_t normalized =
                    offset_allocator->normalizedAllocationSize(mid);
                if (normalized != 0 && normalized <= gap) {
                    request = mid;
                    low = mid + 1;
                } else {
                    high = mid - 1;
                }
            }
            if (request == 0) {
                return false;
            }
            const size_t occupied =
                offset_allocator->normalizedAllocationSize(request);
            if (occupied == 0 || occupied > gap) {
                return false;
            }
            auto filler = allocator->allocate(request);
            if (!filler || reinterpret_cast<size_t>(filler->data()) != cursor) {
                return false;
            }
            cursor += occupied;
            gap -= occupied;
            gaps.push_back(std::move(filler));
        }
        return true;
    };

    for (const size_t index : order) {
        const auto& allocation = allocations[index];
        if (!IsValidAllocation(allocation, size)) {
            return std::nullopt;
        }
        const size_t address = base + allocation.offset_from_base;
        if (address < cursor) {
            return std::nullopt;
        }
        const uint64_t occupied = offset_allocator->normalizedAllocationSize(
            allocation.requested_size);
        if (occupied == 0 || occupied > end - address ||
            !fill_gap(address - cursor)) {
            return std::nullopt;
        }
        auto buffer = allocator->allocate(allocation.requested_size);
        if (!buffer || reinterpret_cast<size_t>(buffer->data()) != address) {
            return std::nullopt;
        }
        cursor = address + occupied;
        buffers[index] = std::move(buffer);
    }

    gaps.clear();
    return RestoredOffsetBufferAllocator{std::move(allocator),
                                         std::move(buffers)};
}

// 段分配器的客户端版本：这一个真正分配雷主内存（base_），并把裸指针交给传输
// 引擎做 staging buffer，而不是切分 master 持有的地址区间。它没有 segment 名、
// 指标和用量统计；分配失败只记 warning，因为调用方可以重试或降级。
SimpleAllocator::SimpleAllocator(size_t size) {
    LOG(INFO) << "initializing_simple_allocator size=" << size;

    try {
        // 分配底层内存区域
        base_ = std::aligned_alloc(facebook::cachelib::Slab::kSize, size);
        if (!base_) {
            LOG(ERROR) << "base_memory_allocation_failed size=" << size;
            throw std::bad_alloc();
        }

        // 计算 header region 大小（与段分配器相同）
        header_region_size_ = sizeof(facebook::cachelib::SlabHeader) *
                                  static_cast<unsigned int>(
                                      size / sizeof(facebook::cachelib::Slab)) +
                              1;

        header_region_start_ = std::make_unique<char[]>(header_region_size_);
        if (!header_region_start_) {
            std::free(base_);
            LOG(ERROR) << "header_region_allocation_failed size="
                       << header_region_size_;
            throw std::bad_alloc();
        }

        // 初始化 CacheLib 内存分配器
        memory_allocator_ =
            std::make_unique<facebook::cachelib::MemoryAllocator>(
                facebook::cachelib::MemoryAllocator::Config(
                    facebook::cachelib::MemoryAllocator::generateAllocSizes()),
                header_region_start_.get(), header_region_size_, base_, size);

        if (!memory_allocator_) {
            std::free(base_);
            LOG(ERROR) << "cachelib_memory_allocator_init_failed";
            throw std::runtime_error("Failed to initialize memory allocator");
        }

        // 添加 main 内存池
        pool_id_ = memory_allocator_->addPool("main", size);
        LOG(INFO) << "simple_allocator_initialized pool_id="
                  << static_cast<int>(pool_id_);

    } catch (const std::exception& e) {
        if (base_) {
            std::free(base_);
            base_ = nullptr;
        }
        LOG(ERROR) << "simple_allocator_init_exception error=" << e.what();
        throw;
    }
}

SimpleAllocator::~SimpleAllocator() {
    try {
        if (memory_allocator_) {
            memory_allocator_.reset();
        }
        if (base_) {
            std::free(base_);
            base_ = nullptr;
        }
        LOG(INFO) << "simple_allocator_destroyed status=success";
    } catch (const std::exception& e) {
        LOG(ERROR) << "simple_allocator_destruction_exception error="
                   << e.what();
    }
}

// 这里的 OOM 是预期内的可恢复结果（本地 staging 池不够大），所以返回 nullptr
// 而不是抛异常。padding 规则与段分配器一致，同样按 kMinSliceSize 补齐。
void* SimpleAllocator::allocate(size_t size) {
    if (!memory_allocator_) {
        LOG(ERROR) << "allocator_status=not_initialized";
        return nullptr;
    }

    try {
        size_t padding_size = std::max<size_t>(size, kMinSliceSize);
        void* ptr = memory_allocator_->allocate(pool_id_, padding_size);
        if (!ptr) {
            // 该 allocator 用在客户端：失败本身不会造成严重问题，但通常说明
            // 本地 buffer 不够大，因此记为 warning。
            LOG(WARNING) << "allocation_failed size=" << size;
            return nullptr;
        }
        VLOG(1) << "allocation_succeeded size=" << size << " address=" << ptr;
        return ptr;
    } catch (const std::exception& e) {
        LOG(ERROR) << "allocation_exception error=" << e.what();
        return nullptr;
    } catch (...) {
        LOG(ERROR) << "allocation_unknown_exception";
        return nullptr;
    }
}

void SimpleAllocator::deallocate(void* ptr, size_t size) {
    if (!memory_allocator_ || !ptr) {
        LOG(WARNING) << "invalid_deallocation_request allocator="
                     << (memory_allocator_ ? "valid" : "null")
                     << " ptr=" << (ptr ? "valid" : "null");
        return;
    }

    try {
        memory_allocator_->free(ptr);
        VLOG(1) << "deallocation_succeeded size=" << size << " address=" << ptr;
    } catch (const std::exception& e) {
        LOG(ERROR) << "deallocation_exception error=" << e.what();
    } catch (...) {
        LOG(ERROR) << "deallocation_unknown_exception";
    }
}

}  // namespace mooncake
