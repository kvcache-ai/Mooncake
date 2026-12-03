#include "ha/oplog/oplog_applier.h"

#include <glog/logging.h>

#include "ha_metric_manager.h"
#include "metadata_store.h"
#include "ha/oplog/oplog_types.h"

namespace mooncake {
namespace {

// 权重更新须保持版本身份和创建时间；IMPORTING 只固定分组、数量和逻辑大小，
// 后续状态则要求整个 manifest 不变，供更新代次检查使用。
bool SameImmutableWeightReference(const WeightRevisionMetadata& lhs,
                                  const WeightRevisionMetadata& rhs) {
    if (lhs.identity != rhs.identity ||
        lhs.created_at_ms != rhs.created_at_ms) {
        return false;
    }
    if (lhs.availability == WeightAvailabilityState::IMPORTING) {
        return lhs.manifest.payload_group_id == rhs.manifest.payload_group_id &&
               lhs.manifest.payload_count == rhs.manifest.payload_count &&
               lhs.manifest.logical_bytes == rhs.manifest.logical_bytes;
    }
    return lhs.manifest == rhs.manifest;
}

// 将日志头部的 tenant/key 与 payload 中的权重身份交叉检查，拒绝错租户或错 key。
bool MatchesWeightTenantAndKey(const OpLogEntry& entry,
                               const WeightRevisionIdentity& identity) {
    return NormalizeTenantId(entry.tenant_id) == identity.tenant_id &&
           entry.object_key == MakeWeightRevisionMetadataKey(identity);
}

}  // namespace

/**
 * @brief 绑定外部元数据容器，将下一条期望序号初始化为 1，并校验集群标识。
 * 不持有 store 所有权、不读后端、不启动线程；调用方保证 store 生命周期和
 * Apply/Recover/LoadSegmentRegistry 的串行执行，非法参数会触发 LOG(FATAL)。
 */
OpLogApplier::OpLogApplier(MetadataStore* metadata_store,
                           const std::string& cluster_id)
    : metadata_store_(metadata_store),
      cluster_id_(cluster_id),
      expected_sequence_id_(1) {
    if (metadata_store_ == nullptr) {
        LOG(FATAL) << "OpLogApplier: metadata_store cannot be null";
    }
    if (!NormalizeAndValidateClusterId(cluster_id_)) {
        LOG(FATAL) << "Invalid cluster_id for OpLogApplier: '" << cluster_id_
                   << "'. Allowed chars: [A-Za-z0-9_.-], max_len=128.";
    }
}

/**
 * @brief 单条日志重放入口，由批量 reader 在稳态复制、快照后缀或升主追赶时调用。
 * 先检查大小和 checksum，再按全局期望序号去重/拒绝跳号，随后按操作类型分发。
 * 新日志被接受后推进 expected_sequence_id_ 并更新指标；已应用日志返回 true，
 * 但不重复修改元数据或推进序号；跳号不缓存、不主动补读，由上层决定如何处理。
 * 权重处理失败会返回 false；对象/segment 的 void 处理器只记录部分错误，
 * 这些错误不会阻止入口推进序号，故返回 true 不等于所有业务效果均已成功。
 */
bool OpLogApplier::ApplyOpLogEntry(const OpLogEntry& entry) {
    // Basic DoS protection: validate key/payload sizes before parsing/applying.
    std::string size_reason;
    if (!ValidateOpLogEntrySize(entry, &size_reason)) {
        LOG(ERROR) << "OpLogApplier: entry size rejected, sequence_id="
                   << entry.sequence_id << ", key=" << entry.object_key
                   << ", reason=" << size_reason;
        return false;
    }

    // Verify checksum to detect data corruption or tampering.
    if (!VerifyOpLogChecksum(entry)) {
        LOG(ERROR)
            << "OpLogApplier: checksum mismatch, sequence_id="
            << entry.sequence_id << ", key=" << entry.object_key
            << ". Possible data corruption or tampering. Discarding entry.";
        HAMetricManager::instance().inc_oplog_checksum_failures();
        return false;
    }

    // 只维护全局序号，无独立 per-key 序号表；比较使用回绕安全的辅助函数。
    // 已应用日志也先经过大小/checksum 检查，通过后才按序号视为重复。
    const uint64_t expected = expected_sequence_id_.load();
    if (IsSequenceOlder(entry.sequence_id, expected)) {
        VLOG(2) << "OpLogApplier: skip already-applied entry, sequence_id="
                << entry.sequence_id << ", expected=" << expected
                << ", key=" << entry.object_key;
        return true;
    }
    if (IsSequenceNewer(entry.sequence_id, expected)) {
        LOG(ERROR) << "OpLogApplier: future entry rejected, sequence_id="
                   << entry.sequence_id << ", expected=" << expected
                   << ", key=" << entry.object_key;
        return false;
    }

    // 对象/segment 分支无错误返回值，权重分支可显式拒绝应用；未列出的类型拒绝。
    bool applied = true;
    switch (entry.op_type) {
        case OpType::PUT_END:
            ApplyPutEnd(entry);
            break;
        case OpType::PUT_REVOKE:
            ApplyPutRevoke(entry);
            break;
        case OpType::REMOVE:
            ApplyRemove(entry);
            break;
        case OpType::SEGMENT_MOUNT:
            ApplySegmentMount(entry);
            break;
        case OpType::SEGMENT_UNMOUNT:
            ApplySegmentUnmount(entry);
            break;
        case OpType::SEGMENT_UPDATE:
            ApplySegmentUpdate(entry);
            break;
        case OpType::WEIGHT_METADATA_UPSERT:
            applied = ApplyWeightMetadataUpsert(entry);
            break;
        case OpType::WEIGHT_METADATA_DELETE:
            applied = ApplyWeightMetadataDelete(entry);
            break;
        case OpType::WEIGHT_LEASE_UPSERT:
            applied = ApplyWeightLeaseUpsert(entry);
            break;
        case OpType::WEIGHT_LEASE_DELETE:
            applied = ApplyWeightLeaseDelete(entry);
            break;
        default:
            LOG(ERROR) << "OpLogApplier: unsupported op_type="
                       << static_cast<int>(entry.op_type)
                       << ", sequence_id=" << entry.sequence_id
                       << ", key=" << entry.object_key;
            return false;
    }
    if (!applied) {
        return false;
    }

    // Update expected sequence ID
    expected_sequence_id_.store(entry.sequence_id + 1);

    // Update metrics
    HAMetricManager::instance().inc_oplog_applied_entries();
    HAMetricManager::instance().set_oplog_applied_sequence_id(
        static_cast<int64_t>(entry.sequence_id));

    return true;
}

/**
 * @brief 按输入顺序逐条尝试，统计返回 true 的记录；重复序号也计入该数量。
 * 遇到失败仍继续后面的记录，不排序、不缓冲、不回滚，不提供批次原子性。
 * 生产批量 reader 使用逐条 ApplyOpLogEntry 并在失败时停止，不经此辅助接口。
 */
size_t OpLogApplier::ApplyOpLogEntries(const std::vector<OpLogEntry>& entries) {
    size_t applied_count = 0;
    for (const auto& entry : entries) {
        if (ApplyOpLogEntry(entry)) {
            applied_count++;
        }
    }
    return applied_count;
}

// 原子读取下一条期望序号，供顺序检查和进度查询；通常已应用值为其减一。
uint64_t OpLogApplier::GetExpectedSequenceId() const {
    return expected_sequence_id_.load();
}

/**
 * @brief 仅将下一条期望序号设为 last_applied_sequence_id + 1。
 * 不读取快照、不恢复对象或 segments，也不更新应用指标；调用方须先保证基线
 * 数据与该边界匹配，恢复流程再配合 LoadSegmentRegistry 和 reader 游标定位。
 */
void OpLogApplier::Recover(uint64_t last_applied_sequence_id) {
    expected_sequence_id_.store(last_applied_sequence_id + 1);
    LOG(INFO) << "OpLogApplier: recovered from sequence_id="
              << last_applied_sequence_id << ", expected_sequence_id set to="
              << expected_sequence_id_.load();
}

/**
 * @brief 重放对象完成/元数据更新：解码 MetadataPayload，转换并覆盖 tenant/key。
 * payload 是 struct_pack 二进制，包含副本描述等元数据，不包含对象实际数据。
 * 空 payload 或解码失败会尝试写入空元数据；store 写入失败只记日志，本函数
 * 返回 void，上层入口仍会推进序号，不能据此假定对象恢复完整。
 */
void OpLogApplier::ApplyPutEnd(const OpLogEntry& entry) {
    if (entry.payload.empty()) {
        // No payload - create empty metadata (legacy compatibility)
        LOG(WARNING) << "OpLogApplier: PUT_END without payload, key="
                     << entry.object_key
                     << ", sequence_id=" << entry.sequence_id;
        StandbyObjectMetadata empty_metadata;
        if (!metadata_store_->PutMetadata(entry.tenant_id, entry.object_key,
                                          empty_metadata)) {
            LOG(ERROR) << "OpLogApplier: failed to PutMetadata key="
                       << entry.object_key
                       << ", sequence_id=" << entry.sequence_id;
        }
        return;
    }

    // struct_pack 解码主端元数据；ToStandbyMetadata 保留热备所需字段。
    MetadataPayload payload;
    auto result = struct_pack::deserialize_to(payload, entry.payload);
    if (result != struct_pack::errc::ok) {
        LOG(ERROR) << "OpLogApplier: failed to deserialize payload for key="
                   << entry.object_key << ", sequence_id=" << entry.sequence_id
                   << ", payload_size=" << entry.payload.size()
                   << ", error_code=" << static_cast<int>(result);
        // Fallback to empty metadata if parsing fails
        StandbyObjectMetadata empty_metadata;
        metadata_store_->PutMetadata(entry.tenant_id, entry.object_key,
                                     empty_metadata);
        return;
    }

    // Convert to StandbyObjectMetadata and store
    StandbyObjectMetadata metadata = payload.ToStandbyMetadata();

    if (!metadata_store_->PutMetadata(entry.tenant_id, entry.object_key,
                                      metadata)) {
        LOG(ERROR) << "OpLogApplier: failed to PutMetadata key="
                   << entry.object_key << ", sequence_id=" << entry.sequence_id;
    } else {
        VLOG(1) << "OpLogApplier: applied PUT_END, key=" << entry.object_key
                << ", sequence_id=" << entry.sequence_id
                << ", replicas=" << metadata.replicas.size()
                << ", size=" << metadata.size;
    }
}

/**
 * @brief 重放写入撤销，当前直接删除指定 tenant 下的整个对象 key。
 * 不区分单个副本撤销，也不删除实际对象数据；key 不存在时仅告警，入口仍推进。
 */
void OpLogApplier::ApplyPutRevoke(const OpLogEntry& entry) {
    if (!metadata_store_->Remove(entry.tenant_id, entry.object_key)) {
        LOG(WARNING) << "OpLogApplier: failed to Remove key="
                     << entry.object_key
                     << " in PUT_REVOKE, sequence_id=" << entry.sequence_id
                     << " (key may not exist)";
    } else {
        VLOG(1) << "OpLogApplier: applied PUT_REVOKE, key=" << entry.object_key
                << ", sequence_id=" << entry.sequence_id;
    }
}

// 重放对象删除，仅移除 tenant/key 的元数据；不存在时告警，不阻止入口推进序号。
void OpLogApplier::ApplyRemove(const OpLogEntry& entry) {
    if (!metadata_store_->Remove(entry.tenant_id, entry.object_key)) {
        LOG(WARNING) << "OpLogApplier: failed to Remove key="
                     << entry.object_key
                     << ", sequence_id=" << entry.sequence_id
                     << " (key may not exist)";
    } else {
        VLOG(1) << "OpLogApplier: applied REMOVE, key=" << entry.object_key
                << ", sequence_id=" << entry.sequence_id;
    }
}

/**
 * @brief 重放权重版本及可选 residency 操作状态，不执行实际权重搬移任务。
 * 校验 payload 格式、租户/key、操作关联和删除墓碑；首次写入须 generation=1，
 * 相同状态按幂等路径处理，更新须代次加一、时间不回退且不可变引用保持一致。
 * 取消操作还要求与既有操作的来源、目标和进度一致，防止取消覆盖其他操作。
 * 最终通过 store 一次发布元数据与操作记录；返回 false 时入口不推进全局序号。
 */
bool OpLogApplier::ApplyWeightMetadataUpsert(const OpLogEntry& entry) {
    static_assert(struct_pack::get_type_code<WeightMetadataUpsertOp>() !=
                  struct_pack::get_type_code<WeightRevisionMetadata>());
    WeightMetadataUpsertOp upsert;
    bool decoded = struct_pack::deserialize_to(upsert, entry.payload) ==
                   struct_pack::errc::ok;
    if (!decoded) {
        // Before residency operations, this op type carried metadata directly.
        // struct_pack checks the distinct type hashes before decoding either
        // shape. Legacy records could only contain idle metadata.
        WeightRevisionMetadata legacy;
        decoded = struct_pack::deserialize_to(legacy, entry.payload) ==
                      struct_pack::errc::ok &&
                  legacy.operation == WeightOperationState::NONE;
        if (decoded) {
            upsert = {.metadata = std::move(legacy), .operation = std::nullopt};
        }
    }
    if (!decoded || !ValidateWeightRevisionMetadata(upsert.metadata).ok() ||
        !MatchesWeightTenantAndKey(entry, upsert.metadata.identity)) {
        LOG(ERROR) << "OpLogApplier: invalid weight metadata upsert, key="
                   << entry.object_key << ", sequence_id=" << entry.sequence_id;
        return false;
    }
    // 活跃操作必须携带匹配记录；结束/取消记录须符合终态、代次和目标状态约束。
    const auto& next = upsert.metadata;
    if ((next.operation != WeightOperationState::NONE &&
         (!upsert.operation.has_value() ||
          upsert.operation->identity != next.identity ||
          upsert.operation->operation_id != next.operation_id ||
          upsert.operation->operation != next.operation ||
          upsert.operation->fenced_metadata_generation !=
              next.metadata_generation ||
          upsert.operation->processed_members >
              upsert.operation->total_members ||
          (!upsert.operation->cursor.empty() &&
           !IsValidWeightComponent(upsert.operation->cursor)))) ||
        (next.operation == WeightOperationState::NONE &&
         upsert.operation.has_value() &&
         (upsert.operation->identity != next.identity ||
          !IsWeightOperationTerminal(upsert.operation->message) ||
          upsert.operation->fenced_metadata_generation >=
              next.metadata_generation ||
          (upsert.operation->message == kWeightOperationCompletedMessage &&
           upsert.operation->target_residency != next.residency) ||
          (upsert.operation->message == kWeightOperationCancelledMessage &&
           next.availability != WeightAvailabilityState::DELETING)))) {
        LOG(ERROR) << "OpLogApplier: inconsistent weight operation payload, "
                      "key="
                   << entry.object_key << ", sequence_id=" << entry.sequence_id;
        return false;
    }
    // 将两个关联状态交给同一个 store 接口发布，避免快照只读到一半更新。
    auto publish = [&]() {
        return metadata_store_->PutWeightMetadataAndOperation(next,
                                                              upsert.operation);
    };
    const auto tombstone =
        metadata_store_->GetWeightMetadataTombstoneGeneration(next.identity);
    if (tombstone.has_value()) {
        LOG(ERROR) << "OpLogApplier: weight metadata is fenced by tombstone, "
                   << "key=" << entry.object_key
                   << ", sequence_id=" << entry.sequence_id;
        return false;
    }

    const auto current = metadata_store_->GetWeightMetadata(next.identity);
    // 首次出现的权重身份从代次 1 建立；已有墓碑的身份已在上方被拒绝重建。
    if (!current.has_value()) {
        if (upsert.operation.has_value() &&
            upsert.operation->message == kWeightOperationCancelledMessage) {
            LOG(ERROR) << "OpLogApplier: cancellation has no current metadata, "
                       << "key=" << entry.object_key
                       << ", sequence_id=" << entry.sequence_id
                       << ", operation_id=" << upsert.operation->operation_id;
            return false;
        }
        if (next.metadata_generation != 1) {
            LOG(ERROR) << "OpLogApplier: initial weight metadata generation "
                          "must be one, key="
                       << entry.object_key
                       << ", generation=" << next.metadata_generation;
            return false;
        }
        return publish();
    }
    // 元数据相同时仍检查操作；普通记录可补齐操作，取消记录须与既有记录一致。
    if (*current == next) {
        if (upsert.operation.has_value() &&
            upsert.operation->message == kWeightOperationCancelledMessage) {
            if (metadata_store_->GetWeightOperation(
                    upsert.operation->operation_id) != upsert.operation) {
                LOG(ERROR) << "OpLogApplier: cancellation duplicate operation "
                              "mismatch, "
                           << "key=" << entry.object_key
                           << ", sequence_id=" << entry.sequence_id
                           << ", operation_id="
                           << upsert.operation->operation_id;
                return false;
            }
            return true;
        }
        return !upsert.operation.has_value() ||
               metadata_store_->GetWeightOperation(
                   upsert.operation->operation_id) == upsert.operation ||
               publish();
    }
    // 非重复的取消必须对应本地仍未结束的同一操作，并保留原操作的字段与进度。
    if (upsert.operation.has_value() &&
        upsert.operation->message == kWeightOperationCancelledMessage) {
        const auto previous =
            metadata_store_->GetWeightOperation(upsert.operation->operation_id);
        if (!previous ||
            current->operation_id != upsert.operation->operation_id ||
            current->operation != previous->operation ||
            current->metadata_generation !=
                previous->fenced_metadata_generation ||
            IsWeightOperationTerminal(previous->message) ||
            upsert.operation->updated_at_ms < previous->updated_at_ms) {
            LOG(ERROR) << "OpLogApplier: cancellation prior lineage mismatch, "
                       << "key=" << entry.object_key
                       << ", sequence_id=" << entry.sequence_id
                       << ", operation_id=" << upsert.operation->operation_id;
            return false;
        }
        // Cancellation changes only the terminal message and update time.
        // Preserve the exact operation lineage, target and progress on replay.
        auto unchanged = *upsert.operation;
        unchanged.message = previous->message;
        unchanged.updated_at_ms = previous->updated_at_ms;
        if (unchanged != *previous) {
            LOG(ERROR)
                << "OpLogApplier: cancellation changes operation fields, "
                << "key=" << entry.object_key
                << ", sequence_id=" << entry.sequence_id
                << ", operation_id=" << upsert.operation->operation_id;
            return false;
        }
    }
    // 业务代次与全局日志序号是两层约束：顺序正确的日志仍可能携带冲突业务状态。
    if (!CanAdvanceWeightMetadataGeneration(current->metadata_generation) ||
        next.metadata_generation != current->metadata_generation + 1 ||
        next.updated_at_ms < current->updated_at_ms ||
        !SameImmutableWeightReference(*current, next) ||
        (current->availability != next.availability &&
         !IsValidWeightAvailabilityTransition(current->availability,
                                              next.availability))) {
        LOG(ERROR) << "OpLogApplier: stale or conflicting weight metadata, "
                   << "key=" << entry.object_key
                   << ", current_generation=" << current->metadata_generation
                   << ", incoming_generation=" << next.metadata_generation;
        return false;
    }
    return publish();
}

/**
 * @brief 按权重身份和精确代次删除元数据，并由 store 保留删除墓碑。
 * 当前记录不存在时，仅接受相同代次墓碑对应的重复删除；未知身份或代次不符
 * 返回 false。墓碑用于拒绝后续对同一身份的 upsert，避免已删除状态被重建。
 */
bool OpLogApplier::ApplyWeightMetadataDelete(const OpLogEntry& entry) {
    WeightMetadataDeleteOp deletion;
    if (struct_pack::deserialize_to(deletion, entry.payload) !=
            struct_pack::errc::ok ||
        !ValidateWeightRevisionIdentity(deletion.identity).ok() ||
        deletion.metadata_generation == 0 ||
        !MatchesWeightTenantAndKey(entry, deletion.identity)) {
        LOG(ERROR) << "OpLogApplier: invalid weight metadata delete, key="
                   << entry.object_key << ", sequence_id=" << entry.sequence_id;
        return false;
    }

    const auto current = metadata_store_->GetWeightMetadata(deletion.identity);
    if (!current.has_value()) {
        const auto tombstone =
            metadata_store_->GetWeightMetadataTombstoneGeneration(
                deletion.identity);
        return tombstone.has_value() &&
               *tombstone == deletion.metadata_generation;
    }
    if (current->metadata_generation != deletion.metadata_generation) {
        LOG(ERROR) << "OpLogApplier: stale weight metadata delete, key="
                   << entry.object_key
                   << ", current_generation=" << current->metadata_generation
                   << ", delete_generation=" << deletion.metadata_generation;
        return false;
    }
    return metadata_store_->RemoveWeightMetadata(deletion.identity,
                                                 deletion.metadata_generation);
}

/**
 * @brief 重放权重使用租约的创建/续期，此租约与选主、快照维护租约无关。
 * 新租约须精确引用当前元数据代次；已有租约的身份、holder 和绑定代次不可变，
 * 到期时间不能缩短，当前元数据代次可已向前推进；已删除租约不可复活。
 * 这里只复制到期时间，不按本机时钟判断是否过期，也不执行主动续约 RPC。
 */
bool OpLogApplier::ApplyWeightLeaseUpsert(const OpLogEntry& entry) {
    WeightRevisionLease next;
    if (struct_pack::deserialize_to(next, entry.payload) !=
            struct_pack::errc::ok ||
        next.lease_id == 0 ||
        !ValidateWeightRevisionIdentity(next.identity).ok() ||
        !IsValidWeightComponent(next.holder) || next.expires_at_ms == 0 ||
        next.fenced_metadata_generation == 0 ||
        NormalizeTenantId(entry.tenant_id) != next.identity.tenant_id ||
        entry.object_key != MakeWeightLeaseMetadataKey(next.lease_id)) {
        LOG(ERROR) << "OpLogApplier: invalid weight lease upsert, key="
                   << entry.object_key << ", sequence_id=" << entry.sequence_id;
        return false;
    }
    if (metadata_store_->GetWeightLeaseTombstone(next.lease_id).has_value()) {
        LOG(ERROR) << "OpLogApplier: weight lease is fenced by tombstone, id="
                   << next.lease_id;
        return false;
    }
    const auto current = metadata_store_->GetWeightLease(next.lease_id);
    if (!current.has_value()) {
        const auto revision = metadata_store_->GetWeightMetadata(next.identity);
        if (!revision.has_value() ||
            revision->metadata_generation != next.fenced_metadata_generation) {
            LOG(ERROR)
                << "OpLogApplier: new weight lease references stale revision, "
                << "id=" << next.lease_id;
            return false;
        }
        return metadata_store_->PutWeightLease(next);
    }
    if (*current == next) {
        return true;
    }
    if (current->identity != next.identity || current->holder != next.holder ||
        current->fenced_metadata_generation !=
            next.fenced_metadata_generation ||
        next.expires_at_ms < current->expires_at_ms) {
        LOG(ERROR) << "OpLogApplier: conflicting weight lease upsert, id="
                   << next.lease_id;
        return false;
    }
    const auto revision = metadata_store_->GetWeightMetadata(next.identity);
    if (!revision.has_value() ||
        revision->metadata_generation < next.fenced_metadata_generation) {
        LOG(ERROR) << "OpLogApplier: renewed weight lease references missing "
                      "revision, id="
                   << next.lease_id;
        return false;
    }
    return metadata_store_->PutWeightLease(next);
}

/**
 * @brief 按 lease_id、权重身份和绑定代次删除使用租约，并由 store 保存墓碑。
 * 租约不存在时，三者匹配的墓碑才视为幂等成功；不匹配则拒绝推进日志序号，
 * 防止错误的删除记录作用于另一个权重版本或租约代次。
 */
bool OpLogApplier::ApplyWeightLeaseDelete(const OpLogEntry& entry) {
    WeightLeaseDeleteOp deletion;
    if (struct_pack::deserialize_to(deletion, entry.payload) !=
            struct_pack::errc::ok ||
        deletion.lease_id == 0 ||
        !ValidateWeightRevisionIdentity(deletion.identity).ok() ||
        deletion.fenced_metadata_generation == 0 ||
        NormalizeTenantId(entry.tenant_id) != deletion.identity.tenant_id ||
        entry.object_key != MakeWeightLeaseMetadataKey(deletion.lease_id)) {
        LOG(ERROR) << "OpLogApplier: invalid weight lease delete, key="
                   << entry.object_key << ", sequence_id=" << entry.sequence_id;
        return false;
    }
    const auto current = metadata_store_->GetWeightLease(deletion.lease_id);
    if (!current.has_value()) {
        const auto tombstone =
            metadata_store_->GetWeightLeaseTombstone(deletion.lease_id);
        return tombstone.has_value() &&
               tombstone->identity == deletion.identity &&
               tombstone->fenced_metadata_generation ==
                   deletion.fenced_metadata_generation;
    }
    if (current->identity != deletion.identity ||
        current->fenced_metadata_generation !=
            deletion.fenced_metadata_generation) {
        LOG(ERROR) << "OpLogApplier: stale weight lease delete, id="
                   << deletion.lease_id;
        return false;
    }
    return metadata_store_->RemoveWeightLease(
        deletion.lease_id, deletion.identity,
        deletion.fenced_metadata_generation);
}

/**
 * @brief Segment 操作相关
 *
 * @return const StandbySegmentRegistry&
 */
// 暴露只读注册表，供 capture、升主导出及恢复流程收集 segments；自身不复制数据。
const StandbySegmentRegistry& OpLogApplier::GetSegmentRegistry() const {
    return segment_registry_;
}

/**
 * @brief 清空并重建 segment 注册表，供快照基线或保留的升主基线恢复使用。
 * 按 transport_endpoint 登记，不更新日志序号；调用方须在恢复阶段串行执行，
 * 多次挂载调用不构成对外原子替换，也不建立实际网络连接或分配 segment 内存。
 */
void OpLogApplier::LoadSegmentRegistry(
    const std::vector<StandbySegmentInfo>& segments) {
    segment_registry_.Clear();
    for (const auto& seg : segments) {
        segment_registry_.OnSegmentMount(seg);
    }
}

/**
 * @brief 解码 SegmentMountOp，按 endpoint 插入或覆盖本地 segment 登记。
 * 仅记录路由、容量等元数据；解码失败只记日志，正常入口仍会推进序号。
 * 直接调用本处理器不会执行入口校验，也不会推进全局序号。
 */
void OpLogApplier::ApplySegmentMount(const OpLogEntry& entry) {
    SegmentMountOp op;
    if (struct_pack::deserialize_to(op, entry.payload) !=
        struct_pack::errc::ok) {
        LOG(ERROR) << "Failed to deserialize SEGMENT_MOUNT payload for key "
                   << entry.object_key;
        return;
    }
    StandbySegmentInfo info;
    info.segment_name = op.segment_name;
    info.transport_endpoint = op.transport_endpoint;
    info.capacity = op.capacity;
    info.is_memory_segment = op.is_memory_segment;
    info.file_path = op.file_path;
    segment_registry_.OnSegmentMount(info);
}

/**
 * @brief 解码卸载记录，按 transport_endpoint 移除本地 segment 登记。
 * 不扫描清理对象副本；不存在的 endpoint 删除无效果，解码失败只记日志。
 * 此处理器本身不检查全局序号，生产重放应通过 ApplyOpLogEntry 调用。
 */
void OpLogApplier::ApplySegmentUnmount(const OpLogEntry& entry) {
    SegmentUnmountOp op;
    if (struct_pack::deserialize_to(op, entry.payload) !=
        struct_pack::errc::ok) {
        LOG(ERROR) << "Failed to deserialize SEGMENT_UNMOUNT payload for key "
                   << entry.object_key;
        return;
    }
    segment_registry_.OnSegmentUnmount(op.transport_endpoint);
}

/**
 * @brief 解码 SegmentUpdateOp，按 endpoint 覆盖登记的完整 segment 信息。
 * 注册表使用赋值写入，因此不存在时也会插入；不执行实际存储扩容或网络操作。
 * 解码失败只记日志，入口仍推进；直接调用时不做入口校验或序号推进。
 */
void OpLogApplier::ApplySegmentUpdate(const OpLogEntry& entry) {
    SegmentUpdateOp op;
    if (struct_pack::deserialize_to(op, entry.payload) !=
        struct_pack::errc::ok) {
        LOG(ERROR) << "Failed to deserialize SEGMENT_UPDATE payload for key "
                   << entry.object_key;
        return;
    }
    StandbySegmentInfo info;
    info.segment_name = op.segment_name;
    info.transport_endpoint = op.transport_endpoint;
    info.capacity = op.capacity;
    info.is_memory_segment = op.is_memory_segment;
    info.file_path = op.file_path;
    segment_registry_.OnSegmentUpdate(info);
}

}  // namespace mooncake
