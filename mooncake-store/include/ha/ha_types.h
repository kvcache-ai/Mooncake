#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "types.h"

namespace mooncake {
namespace ha {

using ClusterNamespace = std::string;
using OwnerToken = std::string;
using OpLogSequenceId = uint64_t;

enum class HABackendType {
    UNKNOWN = 0,
    ETCD = 1,
    REDIS = 2,
    K8S = 3,
};

inline std::string HABackendTypeToString(HABackendType type) {
    switch (type) {
        case HABackendType::UNKNOWN:
            return "unknown";
        case HABackendType::ETCD:
            return "etcd";
        case HABackendType::REDIS:
            return "redis";
        case HABackendType::K8S:
            return "k8s";
    }
    return "unknown";
}

inline bool HaBackendSupportsOpLog(HABackendType type) {
    switch (type) {
        case HABackendType::ETCD:
        case HABackendType::REDIS:
            return true;
        case HABackendType::UNKNOWN:
        case HABackendType::K8S:
            return false;
    }
    return false;
}

inline std::optional<HABackendType> ParseHABackendType(std::string_view type) {
    if (type == "etcd") {
        return HABackendType::ETCD;
    }
    if (type == "redis") {
        return HABackendType::REDIS;
    }
    if (type == "k8s") {
        return HABackendType::K8S;
    }
    return std::nullopt;
}

inline bool HaBackendSupportsOpLog(std::string_view type) {
    const auto parsed = ParseHABackendType(type);
    return parsed.has_value() && HaBackendSupportsOpLog(parsed.value());
}

inline ErrorCode ValidateHABackendAvailability(HABackendType type) {
    switch (type) {
        case HABackendType::UNKNOWN:
            return ErrorCode::INVALID_PARAMS;
        case HABackendType::ETCD:
#ifdef STORE_USE_ETCD
            return ErrorCode::OK;
#else
            return ErrorCode::UNAVAILABLE_IN_CURRENT_MODE;
#endif
        case HABackendType::REDIS:
#ifdef STORE_USE_REDIS
            return ErrorCode::OK;
#else
            return ErrorCode::UNAVAILABLE_IN_CURRENT_MODE;
#endif
        case HABackendType::K8S:
#ifdef STORE_USE_K8S_LEASE
            return ErrorCode::OK;
#else
            return ErrorCode::UNAVAILABLE_IN_CURRENT_MODE;
#endif
    }

    return ErrorCode::INVALID_PARAMS;
}

inline bool IsValidRedisReplicaCount(size_t count) {
    return count > 0 &&
           count <= static_cast<size_t>(std::numeric_limits<int>::max());
}

struct HABackendSpec {
    HABackendType type = HABackendType::UNKNOWN;
    std::string connstring;
    ClusterNamespace cluster_namespace;
    // Leadership lease TTL in seconds, honored by etcd and Redis. Redis
    // requires the configured acknowledgement budget to be strictly below half
    // this TTL.
    int64_t leader_lease_ttl_sec = DEFAULT_MASTER_VIEW_LEASE_TTL_SEC;
    // All shards must have this positive replica count; zero is invalid for HA.
    size_t ha_redis_expected_replicas_per_shard = 0;
    // Client discovery reads topology without imposing a write policy.
    bool redis_read_only = false;
};

struct MasterView {
    std::string leader_address;
    ViewVersionId view_version = 0;
};

struct LeadershipSession {
    MasterView view;
    // Backend-issued opaque ownership token. Only the backend that created
    // this session is responsible for minting and interpreting it.
    OwnerToken owner_token;
    std::chrono::milliseconds lease_ttl{0};
};

enum class AcquireLeadershipStatus {
    ACQUIRED,
    CONTENDED,
};

struct AcquireLeadershipResult {
    AcquireLeadershipStatus status = AcquireLeadershipStatus::CONTENDED;
    std::optional<LeadershipSession> session;
    std::optional<MasterView> observed_view;
};

struct ViewChangeResult {
    bool changed = false;
    bool timed_out = false;
    std::optional<MasterView> current_view;
};

enum class MasterRuntimeState {
    kStarting,
    kStandby,
    kCandidate,
    kRecovering,
    kCatchingUp,
    kLeaderWarmup,
    kServing,
};

inline const char* MasterRuntimeStateToString(MasterRuntimeState state) {
    switch (state) {
        case MasterRuntimeState::kStarting:
            return "starting";
        case MasterRuntimeState::kStandby:
            return "standby";
        case MasterRuntimeState::kCandidate:
            return "candidate";
        case MasterRuntimeState::kRecovering:
            return "recovering";
        case MasterRuntimeState::kCatchingUp:
            return "catching_up";
        case MasterRuntimeState::kLeaderWarmup:
            return "leader_warmup";
        case MasterRuntimeState::kServing:
            return "serving";
    }
    return "unknown";
}

inline const char* MasterRuntimeRoleToString(MasterRuntimeState state) {
    switch (state) {
        case MasterRuntimeState::kLeaderWarmup:
        case MasterRuntimeState::kServing:
            return "leader";
        case MasterRuntimeState::kStarting:
        case MasterRuntimeState::kStandby:
        case MasterRuntimeState::kCandidate:
        case MasterRuntimeState::kRecovering:
        case MasterRuntimeState::kCatchingUp:
            return "standby";
    }
    return "unknown";
}

// Single source of truth for standby lifecycle state.
// Numeric values preserve legacy StandbyState metric slots for dashboards and
// alerting rules.
enum class StandbyPhase : uint8_t {
    kStopped = 0,
    kBootstrapping = 2,
    kFollowing = 3,
    kRebootstrapping = 4,
    kPromoting = 6,
    kFailed = 8,
};

inline const char* StandbyPhaseToString(StandbyPhase phase) {
    switch (phase) {
        case StandbyPhase::kStopped:
            return "STOPPED";
        case StandbyPhase::kBootstrapping:
            return "BOOTSTRAPPING";
        case StandbyPhase::kFollowing:
            return "FOLLOWING";
        case StandbyPhase::kRebootstrapping:
            return "REBOOTSTRAPPING";
        case StandbyPhase::kPromoting:
            return "PROMOTING";
        case StandbyPhase::kFailed:
            return "FAILED";
    }
    return "UNKNOWN";
}

inline bool IsStandbyPhaseActive(StandbyPhase phase) {
    return phase == StandbyPhase::kBootstrapping ||
           phase == StandbyPhase::kFollowing ||
           phase == StandbyPhase::kRebootstrapping;
}

inline bool IsStandbyPhaseRunning(StandbyPhase phase) {
    return IsStandbyPhaseActive(phase) || phase == StandbyPhase::kPromoting;
}

inline MasterRuntimeState MapStandbyPhaseToRuntimeState(
    StandbyPhase phase, bool has_lag, bool has_observed_leader,
    bool has_oplog_following) {
    switch (phase) {
        case StandbyPhase::kStopped:
            return MasterRuntimeState::kStandby;
        case StandbyPhase::kBootstrapping:
        case StandbyPhase::kRebootstrapping:
        case StandbyPhase::kFailed:
            return MasterRuntimeState::kRecovering;
        case StandbyPhase::kFollowing:
            if (has_oplog_following && has_observed_leader && has_lag) {
                return MasterRuntimeState::kCatchingUp;
            }
            return MasterRuntimeState::kStandby;
        case StandbyPhase::kPromoting:
            return MasterRuntimeState::kLeaderWarmup;
    }
    return MasterRuntimeState::kStandby;
}

enum class LeadershipLossReason {
    kRenewError,
    kLostLeadership,
};

inline const char* LeadershipLossReasonToString(LeadershipLossReason reason) {
    switch (reason) {
        case LeadershipLossReason::kRenewError:
            return "renew_error";
        case LeadershipLossReason::kLostLeadership:
            return "lost_leadership";
    }
    return "unknown";
}

using LeadershipLostCallback = std::function<void(LeadershipLossReason reason)>;

struct OpLogRecord {
    OpLogSequenceId seq = 0;
    ViewVersionId producer_view_version = 0;
    std::string payload;
};

struct OpLogAppendRequest {
    OpLogSequenceId expected_next_seq = 0;
    ViewVersionId producer_view_version = 0;
    std::string payload;
};

struct OpLogPollResult {
    std::vector<OpLogRecord> records;
    OpLogSequenceId next_seq = 0;
    bool timed_out = false;
};

}  // namespace ha
}  // namespace mooncake
