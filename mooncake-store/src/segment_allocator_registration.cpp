#include "segment_allocator_registration.h"

#include <utility>

namespace mooncake {

// 将底层 allocator 与所属客户端的存活记录绑定为一个 Segment 的分配入口。
// 每个 registration 独立持有分配和 buffer 生命周期；共享 CXL allocator 时，
// 不同挂载仍可分别停止新分配或使各自的 buffer 失效。
SegmentAllocatorRegistration::SegmentAllocatorRegistration(
    std::shared_ptr<BufferAllocatorBase> allocator,
    std::shared_ptr<ClientLivenessRecord> client_liveness)
    : allocator_(std::move(allocator)),
      client_liveness_(std::move(client_liveness)) {}

// 同时检查分配开关和客户端服务状态；未绑定存活记录时只受分配开关约束。
// 结果是当前时刻的判断，不保证后续 Allocate 一定成功。
bool SegmentAllocatorRegistration::IsServing() const {
    if (!allocation_lifetime_.isAvailable()) {
        return false;
    }
    const auto record =
        std::atomic_load_explicit(&client_liveness_, std::memory_order_acquire);
    return !record || record->IsServing();
}

// 相当于包了一层关于 segment 对应 client 生命/存活性的判断
// 分配前检查入口和客户端状态，成功后为 buffer 绑定其所属 Segment 的生命周期。
// 分配后再次检查开关、存活记录身份及状态，拦截分配期间发生的卸载或客户端变化；
// 检查失败时返回空，局部 unique_ptr 析构会归还刚分配的 buffer。
std::unique_ptr<AllocatedBuffer> SegmentAllocatorRegistration::Allocate(
    size_t size) const {
    if (!allocation_lifetime_.isAvailable()) {
        return nullptr;
    }
    const auto record =
        std::atomic_load_explicit(&client_liveness_, std::memory_order_acquire);
    if (record && !record->IsServing()) {
        return nullptr;
    }
    auto buffer = GetAllocator()->allocate(size);
    if (!buffer) {
        return nullptr;
    }
    buffer->bindSegmentLifetime(buffer_lifetime_);
    buffer->bindClientLiveness(record);
    if (!allocation_lifetime_.isAvailable() ||
        record != std::atomic_load_explicit(&client_liveness_,
                                            std::memory_order_acquire) ||
        (record && !record->IsServing())) {
        return nullptr;
    }
    return buffer;
}

// 原子读取当前 allocator 的强引用，仅保证对象存续，不代表仍允许分配。
std::shared_ptr<BufferAllocatorBase>
SegmentAllocatorRegistration::GetAllocator() const {
    return std::atomic_load_explicit(&allocator_, std::memory_order_acquire);
}

// 原子替换后续访问使用的 allocator；已有 buffer 的关联不会随之自动迁移。
void SegmentAllocatorRegistration::BindAllocator(
    std::shared_ptr<BufferAllocatorBase> replacement) {
    std::atomic_store_explicit(&allocator_, std::move(replacement),
                               std::memory_order_release);
}

// 原子更新分配入口的客户端存活记录；已有 buffer 需另行 BindBuffer
// 才能刷新绑定。
void SegmentAllocatorRegistration::BindClientLiveness(
    std::shared_ptr<ClientLivenessRecord> record) {
    std::atomic_store_explicit(&client_liveness_, std::move(record),
                               std::memory_order_release);
}

// 为已有 buffer 绑定本 registration 的 buffer 生命周期及当前客户端记录。
// 用于发布前或恢复时重新绑定；buffer 字段本身不是原子更新，需由调用方同步访问。
void SegmentAllocatorRegistration::BindBuffer(AllocatedBuffer& buffer) const {
    buffer.bindSegmentLifetime(buffer_lifetime_);
    buffer.bindClientLiveness(std::atomic_load_explicit(
        &client_liveness_, std::memory_order_acquire));
}

// 根据共享的 buffer 生命周期标识判断归属，不根据地址、名称或 allocator
// 指针推断。 因此多个挂载即使共用一个 CXL allocator，也能区分各自分配的
// buffer。
bool SegmentAllocatorRegistration::OwnsBuffer(
    const AllocatedBuffer& buffer) const {
    return buffer.segment_lifetime_ == buffer_lifetime_;
}

// 仅切换新分配入口的可用性，不改变已有 buffer
// 的生命周期，供优雅卸载等路径使用。
void SegmentAllocatorRegistration::SetAllocatable(bool allocatable) {
    allocation_lifetime_.setAvailable(allocatable);
}

// 同时关闭新分配并使已绑定的 buffer 失效，旧快照也会观察到共享标识的变化。
// 此处不直接释放 buffer 或销毁底层 allocator，实际回收仍由各自的所有权管理。
void SegmentAllocatorRegistration::Invalidate() {
    allocation_lifetime_.setAvailable(false);
    buffer_lifetime_.setAvailable(false);
}

}  // namespace mooncake
