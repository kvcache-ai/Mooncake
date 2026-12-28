#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "replica.h"
#include "rpc_types.h"
#include "types.h"

// Pure MasterService (config/item/finish) and Client (capability/replica)
// validation helpers for PiecePut. Kept in an internal header so these rules
// stay decoupled from MasterService and transfer orchestration and can be unit
// tested directly.
namespace mooncake::detail {

inline ErrorCode ValidatePiecePutStartItem(std::string_view key, uint64_t size,
                                           const PieceTarget& target) noexcept {
    if (key.empty() || target.ValidateBounds(size) != ErrorCode::OK) {
        return ErrorCode::INVALID_PARAMS;
    }
    return ErrorCode::OK;
}

inline ErrorCode ValidatePiecePutStartItem(
    const PiecePutStartItem& item) noexcept {
    return ValidatePiecePutStartItem(item.key, item.size, item.target);
}

inline ErrorCode ValidatePiecePutFinishRequest(
    const PiecePutFinishRequest& request) noexcept {
    const auto& token = request.token;
    const auto& target = token.target;
    if (token.key.empty() || target.write_id.empty() ||
        target.write_id.size() > kMaxPieceWriteIdLength ||
        target.total_size == 0 || target.offset >= target.total_size ||
        token.replica_ids.empty()) {
        return ErrorCode::INVALID_PARAMS;
    }
    return ErrorCode::OK;
}

struct PiecePutConfigValidation {
    ErrorCode error{ErrorCode::OK};
    std::string_view reason;

    [[nodiscard]] bool ok() const noexcept { return error == ErrorCode::OK; }
};

[[nodiscard]] inline PiecePutConfigValidation ValidatePiecePutConfig(
    const ReplicateConfig& config) noexcept {
    if (config.replica_num == 0) {
        return {ErrorCode::INVALID_PARAMS,
                "replica_num must be greater than 0"};
    }
    if (config.allowed_memory_segments) {
        return {ErrorCode::NOT_SUPPORTED,
                "allowed_memory_segments is not supported"};
    }
    if (config.prefer_alloc_in_same_node) {
        return {ErrorCode::NOT_SUPPORTED,
                "prefer_alloc_in_same_node is not supported"};
    }
    if (config.nof_replica_num != 0) {
        return {ErrorCode::NOT_SUPPORTED,
                "nof_replica_num > 0 is not supported"};
    }
    if (config.dfs_replica_num != 0) {
        return {ErrorCode::NOT_SUPPORTED,
                "dfs_replica_num > 0 is not supported"};
    }
    if (config.shared_nvme_kv_replica_num != 0) {
        return {ErrorCode::NOT_SUPPORTED,
                "shared_nvme_kv_replica_num > 0 is not supported"};
    }
    return {};
}

struct PiecePutClientCaps {
    bool has_transfer_engine{false};
    std::string_view protocol;
    bool is_using_tent{false};
    bool uses_kvcs{false};
    bool object_checksum_enabled{false};
    bool legacy_tcp_proto_forced{false};
};

inline std::optional<std::string_view> CheckClientPiecePutSupport(
    const PiecePutClientCaps& caps) noexcept {
    if (caps.protocol == "rpc_only") {
        return "rpc_only protocol is not supported";
    }
    if (caps.protocol == "cxl") {
        return "cxl protocol is not supported";
    }
    if (caps.uses_kvcs) {
        return "KVCS DFS backend is not supported";
    }
    if (caps.object_checksum_enabled) {
        return "object checksum validation is enabled";
    }
    if (caps.protocol == "tcp" && caps.legacy_tcp_proto_forced) {
        return "legacy TCP protocol v1 is forced (MC_TCP_PROTO=1)";
    }
    if (!caps.has_transfer_engine) {
        return "transfer engine is not initialized";
    }
    if (caps.is_using_tent) {
        return "TENT transport is not supported";
    }
    return std::nullopt;
}

// Validates Master-allocated memory replicas before issuing piece data
// transfers. PiecePut over TCP requires TCP protocol v2 on the target segment
// so pre-sliced writes have completion visibility semantics.
template <typename LookupTcpProtoVersion>
inline ErrorCode ValidateAllocatedWriteReplicas(
    const std::vector<Replica::Descriptor>& replicas, uint64_t expected_length,
    LookupTcpProtoVersion&& lookup_tcp_proto_version,
    bool legacy_tcp_proto_forced = false) {
    if (replicas.empty()) {
        return ErrorCode::INVALID_REPLICA;
    }
    for (const auto& replica : replicas) {
        if (!replica.is_memory_replica()) {
            return ErrorCode::INVALID_REPLICA;
        }
        const auto& buffer = replica.get_memory_descriptor().buffer_descriptor;
        if (buffer.size_ != expected_length ||
            buffer.transport_endpoint_.empty()) {
            return ErrorCode::INVALID_REPLICA;
        }
        if (buffer.protocol_ == "tcp") {
            if (legacy_tcp_proto_forced) {
                return ErrorCode::NOT_SUPPORTED;
            }
            const std::optional<int> proto_version =
                lookup_tcp_proto_version(buffer.transport_endpoint_);
            if (!proto_version || *proto_version < 2) {
                return ErrorCode::NOT_SUPPORTED;
            }
        }
    }
    return ErrorCode::OK;
}

}  // namespace mooncake::detail
