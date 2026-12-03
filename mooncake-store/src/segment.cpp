#include "segment.h"

#include "master_metric_manager.h"

#include <functional>

// SegmentManager 保存资源台账，ScopedSegmentAccess 在独占锁下修改台账，
// ScopedAllocatorAccess 在共享锁下查询候选或取得分配快照。
// 本文件同时实现普通内存、共享 CXL 和 NoF 资源的登记、状态切换与用量查询。
namespace mooncake {
namespace {

// 检查指定 registration 是否仍在该逻辑名称的分配候选中。
// 比较注册对象本身，避免误操作同名 Segment 的其他 allocator。
bool HasAllocatorRegistration(
    const AllocatorManager& allocator_manager, const std::string& segment_name,
    const std::shared_ptr<SegmentAllocatorRegistration>& registration) {
    const auto* allocators = allocator_manager.getAllocators(segment_name);
    if (allocators == nullptr) {
        return false;
    }
    return std::find(allocators->begin(), allocators->end(), registration) !=
           allocators->end();
}

// 将具体 Segment ID 加入 host -> name -> IDs 索引；未知 host 不参与索引。
void AddHostSegment(HostSegmentIndex& index, const Segment& segment) {
    if (!segment.host_id.empty()) {
        index[segment.host_id][segment.name].insert(segment.id);
    }
}

// 移除该 Segment 的 host 索引，并逐级清理空集合；同名兄弟资源仍然保留。
void RemoveHostSegment(HostSegmentIndex& index, const Segment& segment) {
    if (segment.host_id.empty()) {
        return;
    }
    auto host_it = index.find(segment.host_id);
    if (host_it == index.end()) {
        return;
    }
    auto name_it = host_it->second.find(segment.name);
    if (name_it == host_it->second.end()) {
        return;
    }
    name_it->second.erase(segment.id);
    if (name_it->second.empty()) {
        host_it->second.erase(name_it);
    }
    if (host_it->second.empty()) {
        index.erase(host_it);
    }
}

// 生成分配用的名称顺序：从写入者所在 host 开始环形遍历其他 host，
// 每个 host 内按 key 哈希旋转名称起点，使相同 key 的偏好稳定。
// 写入者 host 未登记时，从有序索引的 lower_bound 开始；缺少输入则返回空。
std::vector<std::string> BuildHostOrderedSegments(
    const HostSegmentIndex& segments_by_host, const std::string& writer_host_id,
    const std::string& key) {
    std::vector<std::string> ordered_segments;
    if (writer_host_id.empty() || segments_by_host.empty()) {
        return ordered_segments;
    }

    auto start_it = segments_by_host.find(writer_host_id);
    if (start_it == segments_by_host.end()) {
        start_it = segments_by_host.lower_bound(writer_host_id);
        if (start_it == segments_by_host.end()) {
            start_it = segments_by_host.begin();
        }
    }

    const size_t host_count = segments_by_host.size();
    auto host_it = start_it;
    for (size_t host_idx = 0; host_idx < host_count; ++host_idx) {
        const auto& segments_by_name = host_it->second;
        if (!segments_by_name.empty()) {
            std::vector<std::string> host_segments;
            host_segments.reserve(segments_by_name.size());
            for (const auto& [name, segment_ids] : segments_by_name) {
                if (!segment_ids.empty()) {
                    host_segments.push_back(name);
                }
            }
            const size_t start =
                std::hash<std::string>{}(key) % host_segments.size();
            for (size_t i = 0; i < host_segments.size(); ++i) {
                ordered_segments.push_back(
                    host_segments[(start + i) % host_segments.size()]);
            }
        }

        ++host_it;
        if (host_it == segments_by_host.end()) {
            host_it = segments_by_host.begin();
        }
    }

    return ordered_segments;
}

// 将 allocator 的当前用量累加到全局及名称维度的快照。
// 按 allocator 地址去重，避免多个 CXL 挂载记录重复计算同一共享容量。
void AddAllocatorUsage(
    StorageUsageSnapshot& snapshot,
    const std::shared_ptr<BufferAllocatorBase>& allocator,
    std::unordered_set<const BufferAllocatorBase*>& counted_allocators) {
    if (!allocator || !counted_allocators.insert(allocator.get()).second) {
        return;
    }

    const size_t used_bytes = allocator->size();
    const size_t capacity_bytes = allocator->capacity();
    snapshot.used_bytes += used_bytes;
    snapshot.capacity_bytes += capacity_bytes;

    const std::string segment_name = allocator->getSegmentName();
    if (!segment_name.empty()) {
        auto& segment = snapshot.segments[segment_name];
        segment.used_bytes += used_bytes;
        segment.capacity_bytes += capacity_bytes;
    }
}

}  // namespace

// 在当前共享访问锁下生成 host 亲和性的候选顺序；无 host 索引则不提供偏好。
std::vector<std::string> ScopedAllocatorAccess::GetHostOrderedSegments(
    const std::string& writer_host_id, const std::string& key) const {
    if (segments_by_host_ == nullptr) {
        return {};
    }
    return BuildHostOrderedSegments(*segments_by_host_, writer_host_id, key);
}

// 自行取得共享锁，汇总全局 CXL allocator 和挂载记录中的内存用量。
// 包含仍被台账持有的 allocator，不只统计允许新分配的候选，并按地址去重。
StorageUsageSnapshot SegmentManager::GetMemoryUsageSnapshot() const {
    std::shared_lock<std::shared_mutex> lock(segment_mutex_);
    StorageUsageSnapshot snapshot;
    std::unordered_set<const BufferAllocatorBase*> counted_allocators;

    // The CXL allocator is owned by SegmentManager independently of client
    // mounts and may be shared by multiple mounted segment records.
    AddAllocatorUsage(snapshot, cxl_global_allocator_, counted_allocators);

    for (const auto& [segment_id, mounted_segment] : mounted_segments_) {
        (void)segment_id;
        AddAllocatorUsage(snapshot, mounted_segment.buf_allocator,
                          counted_allocators);
    }
    return snapshot;
}

// 将现有 allocator 接入本 manager 的用量跟踪器，供恢复等重建路径使用。
// 共享 allocator 只绑定一次；本函数不自行加锁，调用方需保证台账访问安全。
void SegmentManager::AttachMountedUsageTrackers() {
    std::unordered_set<const BufferAllocatorBase*> attached_allocators;
    if (cxl_global_allocator_) {
        cxl_global_allocator_->AttachUsageTracker(usage_tracker_);
        attached_allocators.insert(cxl_global_allocator_.get());
    }
    for (auto& [segment_id, mounted_segment] : mounted_segments_) {
        (void)segment_id;
        auto& allocator = mounted_segment.buf_allocator;
        if (allocator && attached_allocators.insert(allocator.get()).second) {
            allocator->AttachUsageTracker(usage_tracker_);
        }
    }
}

// 通过当前访问对象关联的名称索引查询 owner；无索引或名称不存在时返回空。
// 名称可能对应多个实际 Segment，精确归属查询应使用具体 ID 的台账关系。
std::optional<UUID> ScopedAllocatorAccess::GetOwnerClientId(
    const std::string& segment_name) const {
    if (client_by_name_ == nullptr) {
        return std::nullopt;
    }
    auto it = client_by_name_->find(segment_name);
    if (it == client_by_name_->end()) {
        return std::nullopt;
    }
    return it->second;
}

// 往 segmentManager 上注册
<<<<<<< HEAD
=======
// 在已持有的独占锁下校验挂载身份，创建普通 allocator 或复用全局 CXL，
// 再同步资源、客户端、名称、host 和分配候选索引。
// 已存在 ID 只有与原归属、描述匹配且状态为 OK 时才视为重复挂载。
>>>>>>> e1587361 (add commit on mooncake store)
ErrorCode ScopedSegmentAccess::MountSegment(
    const Segment& segment, const UUID& client_id,
    std::shared_ptr<ClientLivenessRecord> client_liveness) {
    if (segment.locality && segment.locality->numa_node < 0) {
        return ErrorCode::INVALID_PARAMS;
    }
    const auto indexed_name =
        segment_manager_->segment_id_by_name_.find(segment.name);
    if (indexed_name != segment_manager_->segment_id_by_name_.end()) {
        const auto indexed_segment =
            segment_manager_->mounted_segments_.find(indexed_name->second);
        if (indexed_segment == segment_manager_->mounted_segments_.end()) {
            // Offboarding retains this name until its durable unmount record
            // has been accepted. Live same-name Segments remain supported.
            return ErrorCode::INVALID_PARAMS;
        }
        if (indexed_segment->second.status == SegmentStatus::UNMOUNTING) {
            return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        }
    }
    // SEGMENT_ALREADY_EXISTS is a liveness signal only for a confirmed replay
    // of the same mount. Keep this common to every memory protocol, including
    // CXL, instead of letting protocol-specific branches bypass it.
    auto existing = segment_manager_->mounted_segments_.find(segment.id);
    if (existing != segment_manager_->mounted_segments_.end()) {
        if (existing->second.status != SegmentStatus::OK) {
            return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        }
        const auto owner = segment_manager_->client_segments_.find(client_id);
        const bool owned = owner != segment_manager_->client_segments_.end() &&
                           std::find(owner->second.begin(), owner->second.end(),
                                     segment.id) != owner->second.end();
        auto& mounted = existing->second.segment;
        if (!owned || mounted.name != segment.name ||
            mounted.base != segment.base || mounted.size != segment.size ||
            mounted.te_endpoint != segment.te_endpoint ||
            mounted.protocol != segment.protocol ||
            (mounted.locality && segment.locality &&
             *mounted.locality != *segment.locality)) {
            return ErrorCode::INVALID_PARAMS;
        }
        if (!mounted.locality && segment.locality) {
            mounted.locality = segment.locality;
            if (existing->second.buf_allocator) {
                existing->second.buf_allocator->SetLocality(segment.locality);
            }
        }
        return ErrorCode::SEGMENT_ALREADY_EXISTS;
    }
    const uintptr_t buffer = segment.base;
    const size_t size = segment.size;

    // Check if cxl storage is enable
    if (segment_manager_->enable_cxl_ && segment.protocol == "cxl") {
        LOG(INFO) << "Start Mounting CXL Segment.";
        if (segment_manager_->memory_allocator_ ==
            BufferAllocatorType::CACHELIB) {
            auto allocator = segment_manager_->cxl_global_allocator_;
            if (segment_manager_->cxl_global_allocator_ == nullptr) {
                LOG(ERROR) << "Cxl global allocator has not been initialized.";
                return ErrorCode::INTERNAL_ERROR;
            }
            auto registration =
                segment_manager_->allocator_manager_.addAllocator(
                    segment.name, allocator, std::move(client_liveness));
            segment_manager_->client_segments_[client_id].push_back(segment.id);
            segment_manager_->mounted_segments_[segment.id] = {
                segment, SegmentStatus::OK, allocator, registration};
            segment_manager_->client_by_name_[segment.name] = client_id;
            segment_manager_->segment_id_by_name_[segment.name] = segment.id;
            AddHostSegment(segment_manager_->segments_by_host_, segment);

            LOG(INFO) << "[CXL Segment Mounted Successfully] Segment name: "
                      << segment.name
                      << ", Mount size: " << (size / 1024 / 1024 / 1024)
                      << " GB";
            return ErrorCode::OK;
        }
        return ErrorCode::INTERNAL_ERROR;
    }
    // Check if parameters are valid before allocating memory.
    if (buffer == 0 || size == 0) {
        LOG(ERROR) << "buffer=" << buffer << " or size=" << size
                   << " is invalid";
        return ErrorCode::INVALID_PARAMS;
    }

    if (segment_manager_->memory_allocator_ == BufferAllocatorType::CACHELIB &&
        (buffer % facebook::cachelib::Slab::kSize ||
         size % facebook::cachelib::Slab::kSize)) {
        LOG(ERROR) << "buffer=" << buffer << " or size=" << size
                   << " is not aligned to " << facebook::cachelib::Slab::kSize
                   << " as required by Cachelib";
        return ErrorCode::INVALID_PARAMS;
    }

    // 针对这个 segment 再创建内部使用的 bufferallocator
    auto created =
        CreateBufferAllocator(segment_manager_->memory_allocator_, segment.name,
                              buffer, size, segment.te_endpoint);
    if (!created) {
        return created.error();
    }
    auto allocator = std::move(*created);
    allocator->SetLocality(segment.locality);

    allocator->AttachUsageTracker(segment_manager_->usage_tracker_);
    auto registration = segment_manager_->allocator_manager_.addAllocator(
        segment.name, allocator, std::move(client_liveness));
    segment_manager_->client_segments_[client_id].push_back(segment.id);
    segment_manager_->mounted_segments_[segment.id] = {
        segment, SegmentStatus::OK, std::move(allocator), registration};
    segment_manager_->client_by_name_[segment.name] = client_id;
    segment_manager_->segment_id_by_name_[segment.name] = segment.id;
    AddHostSegment(segment_manager_->segments_by_host_, segment);
    MasterMetricManager::instance().inc_total_mem_capacity(segment.name, size);

    return ErrorCode::OK;
}

// 将该客户端现存 registration 重新绑定到指定存活记录。
// 只修改后续分配入口的绑定，已发布 buffer 的重新绑定由恢复流程另行完成。
void ScopedSegmentAccess::BindClientLiveness(
    const UUID& client_id,
    const std::shared_ptr<ClientLivenessRecord>& client_liveness) {
    const auto client_segments_it =
        segment_manager_->client_segments_.find(client_id);
    if (client_segments_it != segment_manager_->client_segments_.end()) {
        for (const auto& segment_id : client_segments_it->second) {
            auto mounted_it =
                segment_manager_->mounted_segments_.find(segment_id);
            if (mounted_it != segment_manager_->mounted_segments_.end() &&
                mounted_it->second.allocator_registration) {
                mounted_it->second.allocator_registration->BindClientLiveness(
                    client_liveness);
            }
        }
    }
}

// 将重建的 buffer 绑定到指定 Segment 的生命周期及客户端记录。
// 调用方须保证该 ID 和 registration 存在，并在发布 buffer 前或恢复窗口调用。
void ScopedSegmentAccess::BindBufferToSegment(const UUID& segment_id,
                                              AllocatedBuffer& buffer) {
    segment_manager_->mounted_segments_.at(segment_id)
        .allocator_registration->BindBuffer(buffer);
}

// 按共享生命周期标识寻找 buffer 所属 registration，再刷新其绑定。
// 不靠名称或地址推断归属；找不到仍挂载的所属资源时返回 false。
bool ScopedSegmentAccess::RebindBufferToOwningSegment(AllocatedBuffer& buffer) {
    for (auto& [segment_id, mounted] : segment_manager_->mounted_segments_) {
        (void)segment_id;
        if (mounted.allocator_registration &&
            mounted.allocator_registration->OwnsBuffer(buffer)) {
            mounted.allocator_registration->BindBuffer(buffer);
            return true;
        }
    }
    return false;
}

// 逐个验证并重新登记资源，不负责恢复对象数据或重建已占用的分配区间。
// 身份校验失败及状态/内部错误会中止；部分挂载错误只记录后继续，
// 因而最终 OK 不等价于列表中每个 Segment 都是新挂载成功。
ErrorCode ScopedSegmentAccess::ReMountSegment(
    const std::vector<Segment>& segments, const UUID& client_id,
    std::shared_ptr<ClientLivenessRecord> client_liveness) {
    for (const auto& segment : segments) {
        auto validation = ValidateRemountSegment(segment, client_id);
        if (validation != ErrorCode::OK) {
            return validation;
        }
        ErrorCode err = MountSegment(segment, client_id, client_liveness);
        if (err == ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS ||
            err == ErrorCode::INTERNAL_ERROR) {
            LOG(ERROR) << "segment_name=" << segment.name
                       << ", error=fail_to_remount_segment";
            return err;
        } else if (err == ErrorCode::INVALID_PARAMS) {
            // Ignore INVALID_PARAMS. This error cannot be solved by a new
            // remount request.
            LOG(WARNING) << "segment_name=" << segment.name
                         << ", warn=invalid_params";
        } else if (err == ErrorCode::SEGMENT_ALREADY_EXISTS) {
            // Segment already exists, no need to remount.
            LOG(WARNING) << "segment_name=" << segment.name
                         << ", warn=segment_already_exists";
        } else if (err != ErrorCode::OK) {
            // Ignore other errors. The error may not be solvable by a new
            // remount request.
            LOG(ERROR) << "segment_name=" << segment.name
                       << ", error=unexpected_error (" << err << ")";
        }
    }

    return ErrorCode::OK;
}

// 已登记 ID 必须与原客户端、地址范围、端点、协议及 host 等身份信息一致。
// 未登记 ID 留给 MountSegment 校验；本函数不验证生命周期是否允许重挂载。
ErrorCode ScopedSegmentAccess::ValidateRemountSegment(
    const Segment& segment, const UUID& client_id) const {
    auto mounted = segment_manager_->mounted_segments_.find(segment.id);
    if (mounted == segment_manager_->mounted_segments_.end()) {
        return ErrorCode::OK;
    }
    const auto owner = segment_manager_->client_segments_.find(client_id);
    const bool owned = owner != segment_manager_->client_segments_.end() &&
                       std::find(owner->second.begin(), owner->second.end(),
                                 segment.id) != owner->second.end();
    const auto& authoritative = mounted->second.segment;
    if (!owned || authoritative.id != segment.id ||
        authoritative.name != segment.name ||
        authoritative.base != segment.base ||
        authoritative.size != segment.size ||
        authoritative.te_endpoint != segment.te_endpoint ||
        authoritative.protocol != segment.protocol ||
        authoritative.host_id != segment.host_id ||
        (authoritative.locality && segment.locality &&
         *authoritative.locality != *segment.locality)) {
        return ErrorCode::INVALID_PARAMS;
    }
    return ErrorCode::OK;
}

// 按具体 ID 复制资源描述，不筛选状态；不存在时返回 false 且不改输出。
bool ScopedSegmentAccess::GetSegment(const UUID& segment_id,
                                     Segment& segment) const {
    auto mounted = segment_manager_->mounted_segments_.find(segment_id);
    if (mounted == segment_manager_->mounted_segments_.end()) {
        return false;
    }
    segment = mounted->second.segment;
    return true;
}

// 为恢复路径批量替换 allocator：核对 expected 指针及 registration，
// 通过候选管理器替换分配入口，并同步 locality、用量跟踪器和挂载引用。
// 依赖外层独占访问，避免其他请求看到替换过程中的中间台账状态。
bool ScopedSegmentAccess::ReplaceAllocators(
    const std::vector<AllocatorReplacement>& replacements) {
    std::vector<AllocatorManager::Replacement> manager_replacements;
    manager_replacements.reserve(replacements.size());
    for (const auto& replacement : replacements) {
        auto mounted =
            segment_manager_->mounted_segments_.find(replacement.segment_id);
        if (mounted == segment_manager_->mounted_segments_.end() ||
            !mounted->second.allocator_registration ||
            mounted->second.allocator_registration->GetAllocator() !=
                replacement.expected ||
            !replacement.replacement) {
            return false;
        }
        manager_replacements.push_back({mounted->second.segment.name,
                                        replacement.expected,
                                        replacement.replacement});
        if (replacement.expected != replacement.replacement) {
            replacement.replacement->SetLocality(
                mounted->second.segment.locality);
        }
    }
    if (!segment_manager_->allocator_manager_.replaceAllocators(
            manager_replacements)) {
        return false;
    }
    for (const auto& replacement : replacements) {
        if (replacement.expected != replacement.replacement) {
            replacement.replacement->AttachUsageTracker(
                segment_manager_->usage_tracker_);
        }
        segment_manager_->mounted_segments_.at(replacement.segment_id)
            .buf_allocator = replacement.replacement;
    }
    return true;
}

// 获取具体 ID 当前持有的 allocator 强引用；未登记或已放开引用时返回空。
// 获得引用只保证对象寿命，不保证 Segment 仍允许分配或已有 buffer 仍可读。
std::shared_ptr<BufferAllocatorBase> ScopedSegmentAccess::GetAllocator(
    const UUID& segment_id) const {
    auto mounted = segment_manager_->mounted_segments_.find(segment_id);
    return mounted == segment_manager_->mounted_segments_.end()
               ? nullptr
               : mounted->second.buf_allocator;
}

// 最终卸载的准备阶段：移出分配/host 索引，并让旧快照和已有 buffer 失效。
// 放开台账的 allocator 引用但保留 UNMOUNTING 记录，供锁外副本清理后提交。
// metrics_dec_capacity 输出后续提交需扣减的容量，本阶段不立即扣减该指标。
ErrorCode ScopedSegmentAccess::PrepareUnmountSegment(
    const UUID& segment_id, size_t& metrics_dec_capacity) {
    auto it = segment_manager_->mounted_segments_.find(segment_id);
    if (it == segment_manager_->mounted_segments_.end()) {
        LOG(WARNING) << "segment_id=" << segment_id
                     << ", warn=segment_not_found";
        return ErrorCode::SEGMENT_NOT_FOUND;
    }
    if (it->second.status == SegmentStatus::UNMOUNTING) {
        LOG(ERROR) << "segment_id=" << segment_id
                   << ", error=segment_is_unmounting";
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }

    auto& mounted_segment = it->second;
    auto& segment = mounted_segment.segment;
    metrics_dec_capacity = segment.size;

    // Remove the allocator from the segment manager
    auto registration = mounted_segment.allocator_registration;

    // 1. Remove from allocators if the segment is still allocatable.
    if (HasAllocatorRegistration(segment_manager_->allocator_manager_,
                                 segment.name, registration)) {
        segment_manager_->allocator_manager_.removeAllocator(segment.name,
                                                             registration);
    }
    RemoveHostSegment(segment_manager_->segments_by_host_, segment);

    // 2. Invalidate detached allocation snapshots and existing buffers, then
    // remove the registration from mounted_segment. Do not detach usage here:
    // in-flight deallocate calls hold a local shared_ptr and must finish first.
    // The allocator destructor RAII-detaches when the last shared_ptr is
    // dropped.
    registration->Invalidate();
    mounted_segment.allocator_registration.reset();
    mounted_segment.buf_allocator.reset();

    // Set the segment status to UNMOUNTING
    mounted_segment.status = SegmentStatus::UNMOUNTING;
    return ErrorCode::OK;
}

// 进入宽限卸载：停止新分配并移出 host 候选，但保留 allocator 和已有 buffer。
// 已在 graceful 状态时幂等成功；最终失效和台账删除仍需后续普通卸载完成。
ErrorCode ScopedSegmentAccess::PrepareGracefulUnmountSegment(
    const UUID& segment_id) {
    auto it = segment_manager_->mounted_segments_.find(segment_id);
    if (it == segment_manager_->mounted_segments_.end()) {
        LOG(WARNING) << "segment_id=" << segment_id
                     << ", warn=segment_not_found";
        return ErrorCode::SEGMENT_NOT_FOUND;
    }
    auto status = it->second.status;
    if (status == SegmentStatus::UNMOUNTING) {
        LOG(ERROR) << "segment_id=" << segment_id
                   << ", error=segment_is_unmounting";
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    if (status == SegmentStatus::GRACEFULLY_UNMOUNTING) {
        // Idempotent: already in graceful unmount state
        return ErrorCode::OK;
    }
    if (status != SegmentStatus::OK && status != SegmentStatus::DRAINING) {
        LOG(ERROR) << "segment_id=" << segment_id
                   << ", error=unavailable_in_current_status, status="
                   << status;
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }

    auto& mounted_segment = it->second;
    auto& segment = mounted_segment.segment;

    // Remove the allocator from the segment manager
    auto registration = mounted_segment.allocator_registration;
    if (HasAllocatorRegistration(segment_manager_->allocator_manager_,
                                 segment.name, registration)) {
        segment_manager_->allocator_manager_.removeAllocator(segment.name,
                                                             registration);
    }
    registration->SetAllocatable(false);
    RemoveHostSegment(segment_manager_->segments_by_host_, segment);
    // Set the segment status to GRACEFULLY_UNMOUNTING
    mounted_segment.status = SegmentStatus::GRACEFULLY_UNMOUNTING;
    return ErrorCode::OK;
}

// 名称代表恰好指向被删除 ID 时，为它重选同名 Segment 及精确 owner。
// 优先选择 OK 记录，再回退到其他状态；若原索引已指向兄弟记录则不改动。
void ScopedSegmentAccess::ReindexSegmentNameAfterRemoval(
    const UUID& removed_segment_id, const std::string& segment_name) {
    const auto indexed =
        segment_manager_->segment_id_by_name_.find(segment_name);
    if (indexed == segment_manager_->segment_id_by_name_.end() ||
        indexed->second != removed_segment_id) {
        return;
    }

    segment_manager_->segment_id_by_name_.erase(indexed);
    segment_manager_->client_by_name_.erase(segment_name);

    // 从仍挂载的同名资源中选择代表，并通过 client -> IDs 关系解析归属。
    const auto bind_remaining = [&](bool require_ok) {
        for (const auto& [candidate_id, mounted] :
             segment_manager_->mounted_segments_) {
            if (candidate_id == removed_segment_id ||
                mounted.segment.name != segment_name ||
                (require_ok && mounted.status != SegmentStatus::OK)) {
                continue;
            }
            for (const auto& [owner, segment_ids] :
                 segment_manager_->client_segments_) {
                if (std::find(segment_ids.begin(), segment_ids.end(),
                              candidate_id) != segment_ids.end()) {
                    segment_manager_->segment_id_by_name_[segment_name] =
                        candidate_id;
                    segment_manager_->client_by_name_[segment_name] = owner;
                    return true;
                }
            }
        }
        return false;
    };

    if (!bind_remaining(/*require_ok=*/true)) {
        (void)bind_remaining(/*require_ok=*/false);
    }
}

// 卸载提交阶段：删除客户端归属和挂载记录，维护同名资源索引并扣减容量。
// retain_name_registration 为离线日志流程暂留名称占位，之后需显式释放；
// CXL 容量属于全局 allocator，不随单个挂载记录在这里扣减。
ErrorCode ScopedSegmentAccess::CommitUnmountSegment(
    const UUID& segment_id, const UUID& client_id,
    const size_t& metrics_dec_capacity, bool retain_name_registration) {
    auto mounted = segment_manager_->mounted_segments_.find(segment_id);
    if (mounted == segment_manager_->mounted_segments_.end()) {
        return ErrorCode::SEGMENT_NOT_FOUND;
    }

    // Remove from client_segments_
    bool found_in_client_segments = false;
    auto client_it = segment_manager_->client_segments_.find(client_id);
    if (client_it != segment_manager_->client_segments_.end()) {
        auto& segments = client_it->second;
        auto segment_it =
            std::find(segments.begin(), segments.end(), segment_id);
        if (segment_it != segments.end()) {
            segments.erase(segment_it);
            found_in_client_segments = true;
        }
        if (segments.empty()) {
            segment_manager_->client_segments_.erase(client_it);
        }
    }
    if (!found_in_client_segments) {
        LOG(ERROR) << "segment_id=" << segment_id
                   << ", error=segment_not_found_in_client_segments";
    }

    // segment_id -> segment_name
    const std::string segment_name = mounted->second.segment.name;
    const bool is_cxl = mounted->second.segment.protocol == "cxl";
    RemoveHostSegment(segment_manager_->segments_by_host_,
                      mounted->second.segment);
    if (!retain_name_registration) {
        ReindexSegmentNameAfterRemoval(segment_id, segment_name);
    }
    // Remove from mounted_segments_
    segment_manager_->mounted_segments_.erase(mounted);

    // Decrease the total capacity
    if (!is_cxl) {
        MasterMetricManager::instance().dec_total_mem_capacity(
            segment_name, metrics_dec_capacity);
        // Remove per-segment metric labels entirely to avoid stale 0-value
        // entries persisting in Prometheus output (e.g. after snapshot
        // restore followed by client expiry / reaper cleanup).
        MasterMetricManager::instance().remove_segment_metrics(segment_name);
    }

    return ErrorCode::OK;
}

// 释放离线清理期间保留的名称占位；存在同名兄弟资源时重新绑定到它。
void ScopedSegmentAccess::ReleaseUnmountedSegmentName(
    const UUID& segment_id, const std::string& segment_name) {
    ReindexSegmentNameAfterRemoval(segment_id, segment_name);
}

// 按 client -> IDs 关系返回仍存在的全部 Segment 描述，不筛选资源状态。
// 客户端无登记时返回 SEGMENT_NOT_FOUND，保留调用方原有输出。
ErrorCode ScopedSegmentAccess::GetClientSegments(
    const UUID& client_id, std::vector<Segment>& segments) const {
    auto it = segment_manager_->client_segments_.find(client_id);
    if (it == segment_manager_->client_segments_.end()) {
        return ErrorCode::SEGMENT_NOT_FOUND;
    }
    segments.clear();
    for (auto& segment_id : it->second) {
        auto segment_it = segment_manager_->mounted_segments_.find(segment_id);
        if (segment_it != segment_manager_->mounted_segments_.end()) {
            segments.emplace_back(segment_it->second.segment);
        }
    }
    return ErrorCode::OK;
}

// 返回状态为 OK 的挂载名称，先清空输出；同名资源可能产生重复名称。
// 此处仅检查台账状态，不额外检查 registration 的客户端存活性。
ErrorCode ScopedSegmentAccess::GetAllSegments(
    std::vector<std::string>& all_segments) {
    all_segments.clear();
    for (auto& segment : segment_manager_->mounted_segments_) {
        if (segment.second.status == SegmentStatus::OK) {
            all_segments.push_back(segment.second.segment.name);
        }
    }
    return ErrorCode::OK;
}

// 返回所有状态的资源描述及精确 owner，供恢复或管理路径遍历。
// owner 从 client -> IDs 关系解析；缺失时使用零 UUID，不依赖名称代表索引。
ErrorCode ScopedSegmentAccess::GetAllSegments(
    std::vector<std::pair<Segment, UUID>>& all_segments) {
    all_segments.clear();

    for (auto& segment_pair : segment_manager_->mounted_segments_) {
        UUID client_id{0, 0};
        // client_by_name_ is intentionally lossy because several Clients may
        // mount Segments with the same hostname. Resolve exact ownership from
        // the canonical client_id -> segment_ids relation.
        for (const auto& [owner, segment_ids] :
             segment_manager_->client_segments_) {
            if (std::find(segment_ids.begin(), segment_ids.end(),
                          segment_pair.first) != segment_ids.end()) {
                client_id = owner;
                break;
            }
        }

        all_segments.emplace_back(segment_pair.second.segment, client_id);
    }
    return ErrorCode::OK;
}

// 在当前独占访问锁保护下，按写入者 host 和 key 生成分配候选名称顺序。
std::vector<std::string> ScopedSegmentAccess::GetHostOrderedSegments(
    const std::string& writer_host_id, const std::string& key) const {
    return BuildHostOrderedSegments(segment_manager_->segments_by_host_,
                                    writer_host_id, key);
}

// 返回全部挂载记录的名称，包含非 OK 状态，且不对同名资源去重。
ErrorCode ScopedSegmentAccess::GetAllSegmentNames(
    std::vector<std::string>& all_segment_names) {
    all_segment_names.clear();
    for (auto& segment : segment_manager_->mounted_segments_) {
        all_segment_names.push_back(segment.second.segment.name);
    }
    return ErrorCode::OK;
}

// 按名称累加分配候选中各 registration 对应 allocator 的用量和容量。
// 不遍历全部挂载记录，也不按 allocator 指针去重；容量为零时保持输出并报错。
ErrorCode ScopedSegmentAccess::QuerySegments(const std::string& segment,
                                             size_t& used, size_t& capacity) {
    size_t total_used = 0, total_capacity = 0;
    const auto& allocator_manager = segment_manager_->allocator_manager_;
    const auto& allocators = allocator_manager.getAllocators(segment);
    if (allocators != nullptr) {
        for (const auto& registration : *allocators) {
            const auto allocator = registration->GetAllocator();
            total_used += allocator->size();
            total_capacity += allocator->capacity();
        }
    }

    if (total_capacity == 0) {
        VLOG(1) << "### DEBUG ### MasterService::QuerySegments(" << segment
                << ") not found!";
        return ErrorCode::SEGMENT_NOT_FOUND;
    }

    used = total_used;
    capacity = total_capacity;

    return ErrorCode::OK;
}

// 收集非 OK 状态的挂载资源，并附上名称索引中的 owner；未找到则用零 UUID。
// 同名资源可能属于不同客户端，因此这里的 owner 不保证是该 ID 的精确归属。
ErrorCode ScopedSegmentAccess::GetUnreadySegments(
    std::vector<std::pair<Segment, UUID>>& unready_segments) const {
    unready_segments.clear();

    for (const auto& pair : segment_manager_->mounted_segments_) {
        const auto& mounted_segment = pair.second;
        if (mounted_segment.status == SegmentStatus::OK) {
            continue;
        }

        UUID client_id{0, 0};
        auto client_it = segment_manager_->client_by_name_.find(
            mounted_segment.segment.name);
        if (client_it != segment_manager_->client_by_name_.end()) {
            client_id = client_it->second;
        }

        unready_segments.emplace_back(mounted_segment.segment, client_id);
    }

    return ErrorCode::OK;
}

// 查询名称代表对应的客户端；名称不存在时报错且不修改输出。
// 多个客户端挂载同名资源时，该索引只保留一个代表。
ErrorCode ScopedSegmentAccess::GetClientIdBySegmentName(
    const std::string& segment_name, UUID& client_id) const {
    auto it = segment_manager_->client_by_name_.find(segment_name);
    if (it == segment_manager_->client_by_name_.end()) {
        LOG(ERROR) << "segment_name=" << segment_name
                   << ", error=segment_not_found";
        return ErrorCode::SEGMENT_NOT_FOUND;
    }
    client_id = it->second;
    return ErrorCode::OK;
}

// 检查名称是否仍有客户端登记，包含卸载日志尚未完成时保留的名称占位。
// 名称存在并不代表仍有实际挂载记录或可以分配。
bool ScopedSegmentAccess::ExistsSegmentName(
    const std::string& segment_name) const {
    auto it = segment_manager_->client_by_name_.find(segment_name);
    return it != segment_manager_->client_by_name_.end();
}

// 仅检查名称索引所指向的代表 ID：必须仍挂载、状态为 OK 且 registration 可服务。
// 不扫描其他同名资源；客户端存活性检查由 IsServing 完成。
bool ScopedSegmentAccess::IsSegmentAllocatable(
    const std::string& segment_name) const {
    auto segment_id_it =
        segment_manager_->segment_id_by_name_.find(segment_name);
    if (segment_id_it == segment_manager_->segment_id_by_name_.end()) {
        return false;
    }
    auto mounted_segment_it =
        segment_manager_->mounted_segments_.find(segment_id_it->second);
    return mounted_segment_it != segment_manager_->mounted_segments_.end() &&
           mounted_segment_it->second.status == SegmentStatus::OK &&
           mounted_segment_it->second.allocator_registration->IsServing();
}

// 返回名称代表 ID 的状态，不聚合同名资源；名称或挂载记录缺失时保留输出并报错。
ErrorCode ScopedSegmentAccess::GetSegmentStatusByName(
    const std::string& segment_name, SegmentStatus& status) const {
    auto segment_id_it =
        segment_manager_->segment_id_by_name_.find(segment_name);
    if (segment_id_it == segment_manager_->segment_id_by_name_.end()) {
        return ErrorCode::SEGMENT_NOT_FOUND;
    }
    auto mounted_segment_it =
        segment_manager_->mounted_segments_.find(segment_id_it->second);
    if (mounted_segment_it == segment_manager_->mounted_segments_.end()) {
        return ErrorCode::SEGMENT_NOT_FOUND;
    }
    status = mounted_segment_it->second.status;
    return ErrorCode::OK;
}

// 按具体 ID 查询台账状态；找不到时返回 SEGMENT_NOT_FOUND 且不修改输出。
ErrorCode ScopedSegmentAccess::GetSegmentStatusById(
    const UUID& segment_id, SegmentStatus& status) const {
    auto mounted_segment_it =
        segment_manager_->mounted_segments_.find(segment_id);
    if (mounted_segment_it == segment_manager_->mounted_segments_.end()) {
        return ErrorCode::SEGMENT_NOT_FOUND;
    }
    status = mounted_segment_it->second.status;
    return ErrorCode::OK;
}

// 切换名称代表 ID 的状态：进入 OK 时加入分配/host 索引，离开时移除并停止新分配。
// 不使已有 buffer 失效；已处于 UNMOUNTING 的记录拒绝再次切换。
ErrorCode ScopedSegmentAccess::SetSegmentStatusByName(
    const std::string& segment_name, SegmentStatus status) {
    auto segment_id_it =
        segment_manager_->segment_id_by_name_.find(segment_name);
    if (segment_id_it == segment_manager_->segment_id_by_name_.end()) {
        return ErrorCode::SEGMENT_NOT_FOUND;
    }
    auto mounted_segment_it =
        segment_manager_->mounted_segments_.find(segment_id_it->second);
    if (mounted_segment_it == segment_manager_->mounted_segments_.end()) {
        return ErrorCode::SEGMENT_NOT_FOUND;
    }

    auto& mounted_segment = mounted_segment_it->second;
    if (mounted_segment.status == SegmentStatus::UNMOUNTING) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    if (mounted_segment.status == status) {
        return ErrorCode::OK;
    }

    auto& allocator_manager = segment_manager_->allocator_manager_;
    const auto& registration = mounted_segment.allocator_registration;
    const auto& name = mounted_segment.segment.name;
    const bool should_be_allocatable = status == SegmentStatus::OK;
    const bool is_allocatable =
        HasAllocatorRegistration(allocator_manager, name, registration);
    if (should_be_allocatable && !is_allocatable && registration) {
        registration->SetAllocatable(true);
        allocator_manager.addRegistration(name, registration);
        AddHostSegment(segment_manager_->segments_by_host_,
                       mounted_segment.segment);
    } else if (!should_be_allocatable && is_allocatable) {
        allocator_manager.removeAllocator(name, registration);
        registration->SetAllocatable(false);
        RemoveHostSegment(segment_manager_->segments_by_host_,
                          mounted_segment.segment);
    }

    mounted_segment.status = status;
    return ErrorCode::OK;
}

/* ScopedNoFSegmentAccess Implementation */
// 登记远端 NoF SSD 命名空间，以 NOF_SSD 类型的 allocator 管理其偏移区间。
// base 为零合法；校验容量及对齐，并按 ID、处于 OK 状态的端点防止重复挂载。
// 成功后同步分配候选、客户端归属和容量指标；此路径未绑定客户端存活记录。
ErrorCode ScopedNoFSegmentAccess::MountSegment(const NoFSegment& segment,
                                               const UUID& client_id) {
    const uintptr_t buffer = segment.base;
    const size_t size = segment.size;

    // NoF segment base is an NVMe namespace offset, so 0 is valid.
    if (size == 0) {
        LOG(ERROR) << "NoF segment mount: buffer=" << buffer
                   << " or size=" << size << " is invalid";
        return ErrorCode::INVALID_PARAMS;
    }

    if (nof_segment_manager_->memory_allocator_ ==
            BufferAllocatorType::CACHELIB &&
        (buffer % facebook::cachelib::Slab::kSize ||
         size % facebook::cachelib::Slab::kSize)) {
        LOG(ERROR) << "NoF segment mount: buffer=" << buffer
                   << " or size=" << size << " is not aligned to "
                   << facebook::cachelib::Slab::kSize
                   << " as required by Cachelib";
        return ErrorCode::INVALID_PARAMS;
    }

    auto exist_segment_it =
        nof_segment_manager_->mounted_segments_.find(segment.id);
    if (exist_segment_it != nof_segment_manager_->mounted_segments_.end()) {
        auto& exist_segment = exist_segment_it->second;
        if (exist_segment.status == SegmentStatus::OK) {
            LOG(WARNING) << "NoF segment mount: segment_name=" << segment.name
                         << ", warn=segment_already_exists_by_id";
            return ErrorCode::SEGMENT_ALREADY_EXISTS;
        }
        LOG(ERROR) << "NoF segment mount: segment_name=" << segment.name
                   << ", error=segment_already_exists_but_not_ok"
                   << ", status=" << exist_segment.status;
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }

    // Treat the same transport endpoint as the same remote SSD namespace even
    // if a retry arrives with a different generated UUID.
    for (const auto& [existing_id, existing_segment] :
         nof_segment_manager_->mounted_segments_) {
        if (existing_segment.status == SegmentStatus::OK &&
            existing_segment.segment.te_endpoint == segment.te_endpoint) {
            LOG(WARNING) << "NoF segment mount: segment_name=" << segment.name
                         << ", endpoint=" << segment.te_endpoint
                         << ", warn=segment_already_exists_with_different_id";
            return ErrorCode::SEGMENT_ALREADY_EXISTS;
        }
    }

    auto created = CreateBufferAllocator(
        nof_segment_manager_->memory_allocator_, segment.name, buffer, size,
        segment.te_endpoint, ReplicaType::NOF_SSD);
    if (!created) {
        return created.error();
    }
    auto allocator = std::move(*created);

    allocator->AttachUsageTracker(nof_segment_manager_->usage_tracker_);
    auto registration = nof_segment_manager_->allocator_manager_.addAllocator(
        segment.name, allocator);
    nof_segment_manager_->client_segments_[client_id].push_back(segment.id);
    nof_segment_manager_->mounted_segments_[segment.id] = {
        segment, client_id, SegmentStatus::OK, std::move(allocator),
        registration};
    nof_segment_manager_->client_by_name_[segment.name] = client_id;
    MasterMetricManager::instance().inc_total_nof_capacity(segment.name, size);

    return ErrorCode::OK;
}

// 逐项调用 NoF 挂载用于重新登记；状态不可用或内部错误会立即中止。
// 重复、参数等其他错误仅记录后继续，因此最终 OK 不表示每项均挂载成功。
ErrorCode ScopedNoFSegmentAccess::ReMountSegment(
    const std::vector<NoFSegment>& segments, const UUID& client_id) {
    for (const auto& segment : segments) {
        ErrorCode err = MountSegment(segment, client_id);
        if (err == ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS ||
            err == ErrorCode::INTERNAL_ERROR) {
            LOG(ERROR) << "NoF segment remount: segment_name=" << segment.name
                       << ", error=fail_to_remount_segment";
            return err;
        }
        if (err == ErrorCode::INVALID_PARAMS) {
            LOG(WARNING) << "NoF segment remount: segment_name=" << segment.name
                         << ", warn=invalid_params";
        } else if (err == ErrorCode::SEGMENT_ALREADY_EXISTS) {
            LOG(WARNING) << "NoF segment remount: segment_name=" << segment.name
                         << ", warn=segment_already_exists";
        } else if (err != ErrorCode::OK) {
            LOG(ERROR) << "NoF segment remount: segment_name=" << segment.name
                       << ", error=unexpected_error (" << err << ")";
        }
    }

    return ErrorCode::OK;
}

// NoF 最终卸载的准备阶段：移除分配候选，使旧分配入口和已有 buffer 失效，
// 放开 allocator 引用并标记 UNMOUNTING；输出容量留待提交阶段扣减指标。
ErrorCode ScopedNoFSegmentAccess::PrepareUnmountSegment(
    const UUID& segment_id, size_t& metrics_dec_capacity) {
    auto it = nof_segment_manager_->mounted_segments_.find(segment_id);
    if (it == nof_segment_manager_->mounted_segments_.end()) {
        LOG(WARNING) << "NoF segment unmount: segment_id=" << segment_id
                     << ", warn=segment_not_found";
        return ErrorCode::SEGMENT_NOT_FOUND;
    }
    if (it->second.status == SegmentStatus::UNMOUNTING) {
        LOG(ERROR) << "NoF segment unmount: segment_id=" << segment_id
                   << ", error=segment_is_unmounting";
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }

    auto& mounted_segment = it->second;
    auto& segment = mounted_segment.segment;
    metrics_dec_capacity = segment.size;

    auto registration = mounted_segment.allocator_registration;
    if (HasAllocatorRegistration(nof_segment_manager_->allocator_manager_,
                                 segment.name, registration)) {
        nof_segment_manager_->allocator_manager_.removeAllocator(segment.name,
                                                                 registration);
    }

    registration->Invalidate();
    mounted_segment.allocator_registration.reset();
    mounted_segment.buf_allocator.reset();
    mounted_segment.status = SegmentStatus::UNMOUNTING;
    return ErrorCode::OK;
}

// 接续准备阶段，删除客户端归属、名称索引及挂载记录，再扣减 NoF 容量指标。
// 本函数不负责使 buffer 失效；归属缺失仅记录错误，不中止其余清理步骤。
ErrorCode ScopedNoFSegmentAccess::CommitUnmountSegment(
    const UUID& segment_id, const UUID& client_id,
    const size_t& metrics_dec_capacity) {
    bool found_in_client_segments = false;
    auto client_it = nof_segment_manager_->client_segments_.find(client_id);
    if (client_it != nof_segment_manager_->client_segments_.end()) {
        auto& segments = client_it->second;
        auto segment_it =
            std::find(segments.begin(), segments.end(), segment_id);
        if (segment_it != segments.end()) {
            segments.erase(segment_it);
            found_in_client_segments = true;
        }
        if (segments.empty()) {
            nof_segment_manager_->client_segments_.erase(client_it);
        }
    }
    if (!found_in_client_segments) {
        LOG(ERROR) << "NoF segment unmount: segment_id=" << segment_id
                   << ", error=segment_not_found_in_client_segments";
    }

    std::string segment_name;
    auto segment_it = nof_segment_manager_->mounted_segments_.find(segment_id);
    if (segment_it != nof_segment_manager_->mounted_segments_.end()) {
        segment_name = segment_it->second.segment.name;
        nof_segment_manager_->client_by_name_.erase(segment_name);
    }

    nof_segment_manager_->mounted_segments_.erase(segment_id);
    MasterMetricManager::instance().dec_total_nof_capacity(
        segment_name, metrics_dec_capacity);
    MasterMetricManager::instance().remove_nof_segment_metrics(segment_name);

    return ErrorCode::OK;
}

// 按 client -> IDs 返回仍在台账中的 NoF 资源，包含所有状态。
// 客户端未登记时返回 SEGMENT_NOT_FOUND 且保留输出，否则先清空再填充。
ErrorCode ScopedNoFSegmentAccess::GetClientSegments(
    const UUID& client_id, std::vector<NoFSegment>& segments) const {
    auto it = nof_segment_manager_->client_segments_.find(client_id);
    if (it == nof_segment_manager_->client_segments_.end()) {
        return ErrorCode::SEGMENT_NOT_FOUND;
    }
    segments.clear();
    for (auto& segment_id : it->second) {
        auto segment_it =
            nof_segment_manager_->mounted_segments_.find(segment_id);
        if (segment_it != nof_segment_manager_->mounted_segments_.end()) {
            segments.emplace_back(segment_it->second.segment);
        }
    }
    return ErrorCode::OK;
}

// 在当前访问锁下复制全部 NoF 挂载快照，包含 ID、精确 owner、描述及状态。
// 快照不携带 allocator，调用方可在访问对象释放锁后继续使用这些值。
ErrorCode ScopedNoFSegmentAccess::GetMountedSegments(
    std::vector<MountedNoFSegmentSnapshot>& segments) const {
    segments.clear();
    segments.reserve(nof_segment_manager_->mounted_segments_.size());
    for (const auto& it : nof_segment_manager_->mounted_segments_) {
        segments.push_back(MountedNoFSegmentSnapshot{
            .segment_id = it.first,
            .client_id = it.second.client_id,
            .segment = it.second.segment,
            .status = it.second.status,
        });
    }
    return ErrorCode::OK;
}

// 清空输出并收集状态为 OK 的 NoF 资源名称，不对同名记录去重。
ErrorCode ScopedNoFSegmentAccess::GetAllSegments(
    std::vector<std::string>& all_segments) {
    all_segments.clear();
    for (auto& segment : nof_segment_manager_->mounted_segments_) {
        if (segment.second.status == SegmentStatus::OK) {
            all_segments.push_back(segment.second.segment.name);
        }
    }
    return ErrorCode::OK;
}

// 汇总指定名称下分配候选 allocator 的已用空间和容量，不统计已移出的候选。
// 总容量为零时返回 SEGMENT_NOT_FOUND，保留调用方原有输出。
ErrorCode ScopedNoFSegmentAccess::QuerySegments(const std::string& segment,
                                                size_t& used,
                                                size_t& capacity) {
    size_t total_used = 0, total_capacity = 0;
    const auto& allocator_manager = nof_segment_manager_->allocator_manager_;
    const auto& allocators = allocator_manager.getAllocators(segment);
    if (allocators != nullptr) {
        for (const auto& registration : *allocators) {
            const auto allocator = registration->GetAllocator();
            total_used += allocator->size();
            total_capacity += allocator->capacity();
        }
    }

    if (total_capacity == 0) {
        VLOG(1) << "NoF segment query: segment=" << segment
                << ", error=segment_not_found";
        return ErrorCode::SEGMENT_NOT_FOUND;
    }

    used = total_used;
    capacity = total_capacity;
    return ErrorCode::OK;
}

// 自行取得共享锁并复制全部 NoF 挂载快照，供无需持有访问对象的调用方使用。
void NoFSegmentManager::GetMountedSegmentsSnapshot(
    std::vector<MountedNoFSegmentSnapshot>& segments) const {
    std::shared_lock<std::shared_mutex> lock(segment_mutex_);
    segments.clear();
    segments.reserve(mounted_segments_.size());
    for (const auto& [segment_id, mounted_segment] : mounted_segments_) {
        segments.push_back(MountedNoFSegmentSnapshot{
            segment_id, mounted_segment.client_id, mounted_segment.segment,
            mounted_segment.status});
    }
}

// 自行取得共享锁，汇总台账仍持有的 NoF allocator 用量，并按 allocator 地址去重。
// 与按分配候选查询不同，此处不以资源是否允许新分配为筛选条件。
StorageUsageSnapshot NoFSegmentManager::GetUsageSnapshot() const {
    std::shared_lock<std::shared_mutex> lock(segment_mutex_);
    StorageUsageSnapshot snapshot;
    std::unordered_set<const BufferAllocatorBase*> counted_allocators;
    for (const auto& [segment_id, mounted_segment] : mounted_segments_) {
        (void)segment_id;
        AddAllocatorUsage(snapshot, mounted_segment.buf_allocator,
                          counted_allocators);
    }
    return snapshot;
}

// 服务实例退出时，撤销尚未完成卸载的普通内存资源对全局容量指标的贡献。
// 仅清理指标，不卸载资源；跳过共享 CXL，且调用方需保证台账稳定并避免重复扣减。
void SegmentManager::releaseCapacityMetrics() {
    // Segments that are still mounted here never went through
    // CommitUnmountSegment, so their contribution to the capacity metrics
    // has not been released. MasterMetricManager outlives MasterService
    // instances (a new one is constructed per HA leadership term), so the
    // serving instance releases it at teardown to keep the gauges
    // consistent with the segments that are actually mounted.
    for (const auto& [segment_id, mounted_segment] : mounted_segments_) {
        const auto& segment = mounted_segment.segment;
        if (segment.protocol == "cxl") {
            // CXL mounts do not contribute to total_mem_capacity.
            continue;
        }
        MasterMetricManager::instance().dec_total_mem_capacity(segment.name,
                                                               segment.size);
        MasterMetricManager::instance().remove_segment_metrics(segment.name);
    }
}

// 创建管理固定基址共享区间的全局 CacheLib allocator，挂载 CXL 时复用它。
// 接入用量跟踪器后，在独占锁下发布引用，并按共享区间整体登记容量指标。
ErrorCode SegmentManager::initializeCxlAllocator(const std::string& cxl_path,
                                                 size_t cxl_size) {
    LOG(INFO) << "Init CXL global allocator.";
    LOG(INFO) << "[CXL] create allocator with "
              << "path=" << cxl_path << " base=0x" << std::hex
              << DEFAULT_CXL_BASE << std::dec << " size=" << cxl_size << " ("
              << std::fixed << std::setprecision(2)
              << cxl_size / (1024.0 * 1024 * 1024) << " GB)";

    auto created =
        CreateBufferAllocator(BufferAllocatorType::CACHELIB, cxl_path,
                              DEFAULT_CXL_BASE, cxl_size, cxl_path);
    if (!created) {
        return created.error();
    }
    auto allocator = std::move(*created);
    allocator->AttachUsageTracker(usage_tracker_);
    {
        std::unique_lock<std::shared_mutex> lock(segment_mutex_);
        cxl_global_allocator_ = std::move(allocator);
    }
    MasterMetricManager::instance().inc_total_mem_capacity(cxl_path, cxl_size);
    return ErrorCode::OK;
}

// 自行取得共享锁，检查是否有任意状态的挂载记录使用该传输端点。
// 只判断登记是否存在，不保证资源当前可分配或可读。
bool SegmentManager::HasSegmentByEndpoint(const std::string& endpoint) const {
    std::shared_lock<std::shared_mutex> lock(segment_mutex_);
    for (const auto& [segment_id, mounted_segment] : mounted_segments_) {
        if (mounted_segment.segment.te_endpoint == endpoint) {
            return true;
        }
    }
    return false;
}

// 自行取得共享锁，按 ID 复制资源名称和传输端点，不筛选状态。
// 未找到时返回 false，并保持两个输出参数原值。
bool SegmentManager::GetSegmentBasicInfo(const UUID& segment_id,
                                         std::string& segment_name,
                                         std::string& te_endpoint) const {
    std::shared_lock<std::shared_mutex> lock(segment_mutex_);
    auto it = mounted_segments_.find(segment_id);
    if (it == mounted_segments_.end()) {
        return false;
    }
    const Segment& seg = it->second.segment;
    segment_name = seg.name;
    te_endpoint = seg.te_endpoint;
    return true;
}
}  // namespace mooncake
