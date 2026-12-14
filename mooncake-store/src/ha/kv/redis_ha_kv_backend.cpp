#include "ha/kv/redis_ha_kv_backend.h"

#include <algorithm>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <glog/logging.h>

#include "config/redis_connection_config.h"
#include "ha/kv/redis_write_ack.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "types.h"

#ifdef STORE_USE_REDIS
#include <hiredis/hiredis.h>
#endif

namespace mooncake {
namespace {

constexpr char kPutScript[] = R"LUA(
if #KEYS ~= 4 or #ARGV ~= 2 then return {-1} end
local reset = redis.call('GET', KEYS[3])
local marker = redis.call('GET', KEYS[4])
if (reset ~= 'initialized' and (reset or marker)) or
   (marker and string.sub(marker, 1, 10) == 'resetting:') then return {0} end
local index_type = redis.call('TYPE', KEYS[1]).ok
if index_type ~= 'none' and index_type ~= 'zset' then return {-2} end
redis.call('SET', KEYS[2], ARGV[1])
redis.call('ZADD', KEYS[1], 0, ARGV[2])
return {1}
)LUA";

constexpr char kTxnScript[] = R"LUA(
if #KEYS < 2 or #ARGV < 2 then return {-1} end
local ncomp = tonumber(ARGV[1])
local nputs = tonumber(ARGV[2])
if not ncomp or not nputs or ncomp < 0 or nputs < 0 or
   ncomp ~= math.floor(ncomp) or nputs ~= math.floor(nputs) or
   #ARGV ~= 2 + 3 * (ncomp + nputs) then return {-1} end
-- Validate every argument before performing any mutation. Redis scripts do
-- not roll back writes if a later command raises an error.
for j = 3, #ARGV, 3 do
  local slot = tonumber(ARGV[j])
  if not slot or slot ~= math.floor(slot) or slot < 2 or slot > #KEYS then
    return {-1}
  end
  if j < 3 + 3 * ncomp then
    local kind = ARGV[j + 1]
    if kind ~= 'not_exists' and kind ~= 'value_equals' then return {-1} end
  end
end
local index_type = redis.call('TYPE', KEYS[1]).ok
if index_type ~= 'none' and index_type ~= 'zset' then return {-2} end
local reset = redis.call('GET', KEYS[#KEYS - 1])
local marker = redis.call('GET', KEYS[#KEYS])
if (reset ~= 'initialized' and (reset or marker)) or
   (marker and string.sub(marker, 1, 10) == 'resetting:') then return {0} end
local i = 3
for _ = 1, ncomp do
  local slot = tonumber(ARGV[i])
  i = i + 1
  local kind = ARGV[i]
  i = i + 1
  local expected = ARGV[i]
  i = i + 1
  local current = redis.call('GET', KEYS[slot])
  if kind == 'not_exists' then
    if current then
      return {0}
    end
  elseif kind == 'value_equals' then
    if (not current) or current ~= expected then
      return {0}
    end
  else
    return {-1}
  end
end
for _ = 1, nputs do
  local slot = tonumber(ARGV[i])
  i = i + 1
  local value = ARGV[i]
  i = i + 1
  local logical = ARGV[i]
  i = i + 1
  redis.call('SET', KEYS[slot], value)
  redis.call('ZADD', KEYS[1], 0, logical)
end
return {1}
)LUA";

constexpr char kRangeScript[] = R"LUA(
if #KEYS ~= 1 or #ARGV ~= 5 then return {-1} end
local index_type = redis.call('TYPE', KEYS[1]).ok
if index_type ~= 'none' and index_type ~= 'zset' then return {-2} end
local limit = tonumber(ARGV[3])
local members
if limit == 0 then
  members = redis.call('ZRANGEBYLEX', KEYS[1], ARGV[1], ARGV[2])
else
  members = redis.call('ZRANGEBYLEX', KEYS[1], ARGV[1], ARGV[2],
                       'LIMIT', '0', ARGV[3])
end
local logical_prefix = ARGV[4]
local redis_prefix = ARGV[5]
local out = {}
for _, logical in ipairs(members) do
  if string.sub(logical, 1, #logical_prefix) == logical_prefix then
    local rest = string.sub(logical, #logical_prefix + 1)
    local value = redis.call('GET', redis_prefix .. rest)
    if not value then return {-3} end
    table.insert(out, logical)
    table.insert(out, value)
  end
end
return out
)LUA";

// Declares the index and namespace gate keys, deriving the record keys from the
// index (redis_prefix .. rest). Declaring every record key would follow the
// scripting guidance, but a script cannot be redirected, so a derived key that
// is mid-migration aborts the EVAL mid-way and Lua cannot roll back what the
// delete already removed.
//
// The alternative costs one extra round trip (scan members, then EVAL with the
// index plus every record key), adds ~70 B of request and ~27 B of reply per
// record with the extra cost dominated by client side key construction, and
// caps one call at 16381 records because RedisClusterClient::Execute bounds an
// EVAL to 16384 declared keys.
constexpr char kDeleteRangeScript[] = R"LUA(
if #KEYS ~= 3 or #ARGV ~= 4 then return {-1} end
local reset = redis.call('GET', KEYS[2])
local marker = redis.call('GET', KEYS[3])
if (reset ~= 'initialized' and (reset or marker)) or
   (marker and string.sub(marker, 1, 10) == 'resetting:') then return {0} end
local index_type = redis.call('TYPE', KEYS[1]).ok
if index_type ~= 'none' and index_type ~= 'zset' then return {-2} end
local members = redis.call('ZRANGEBYLEX', KEYS[1], ARGV[1], ARGV[2])
local logical_prefix = ARGV[3]
local redis_prefix = ARGV[4]
for _, logical in ipairs(members) do
  if string.sub(logical, 1, #logical_prefix) ~= logical_prefix then
    return {-2}
  end
end
for _, logical in ipairs(members) do
  if string.sub(logical, 1, #logical_prefix) == logical_prefix then
    local rest = string.sub(logical, #logical_prefix + 1)
    redis.call('DEL', redis_prefix .. rest)
  end
  redis.call('ZREM', KEYS[1], logical)
end
return {1}
)LUA";

// The sentinel invalidates every cached initialized marker before any delete.
// Expiration is entirely server-side: a new owner must freshly CAS the marker,
// and an old owner cannot renew or finish after its lease has expired.
// Prepare publishes the final marker before Publish opens admission, so the
// claim also CASes the reset gate observed by the caller; otherwise an observer
// from the Prepare window could claim after the winner published.
// A SCAN cursor belongs to one Redis server lifetime, not just an endpoint.
// Binding the owner to run_id also fences the last delete/finalization if its
// command redirects after the final scan. A copied owner on another server (or
// after restart at the same address) must expire before a fresh full scan.
constexpr char kResetClaimScript[] = R"LUA(
if #KEYS ~= 2 or #ARGV ~= 7 then return {-1} end
local marker_type = redis.call('TYPE', KEYS[2]).ok
if ARGV[1] == 'absent' then
  if marker_type ~= 'none' then return {0} end
elseif ARGV[1] == 'wrong_type' then
  if marker_type == 'none' or marker_type == 'string' then return {0} end
elseif ARGV[1] == 'value' then
  if marker_type ~= 'string' or redis.call('GET', KEYS[2]) ~= ARGV[2] then
    return {0}
  end
else return {-1} end
local reset_type = redis.call('TYPE', KEYS[1]).ok
if ARGV[3] == 'absent' then
  if reset_type ~= 'none' then return {0} end
elseif ARGV[3] == 'wrong_type' then
  if reset_type == 'none' or reset_type == 'string' then return {0} end
elseif ARGV[3] == 'value' then
  if reset_type ~= 'string' or redis.call('GET', KEYS[1]) ~= ARGV[4] then
    return {0}
  end
else return {-1} end
local owner_type = redis.call('TYPE', KEYS[1]).ok
local owner = owner_type == 'string' and redis.call('GET', KEYS[1])
if owner and owner ~= 'initialized' and redis.call('PTTL', KEYS[1]) > 0 then
  return {0}
end
local run_id = string.match(redis.call('INFO', 'server'), '\r\nrun_id:([^\r\n]+)')
if not run_id then return {-3} end
redis.call('SET', KEYS[1], ARGV[5] .. ':' .. run_id, 'PX', ARGV[7])
redis.call('SET', KEYS[2], ARGV[6])
return {1}
)LUA";

// SCAN, not the sorted-set index, is authoritative during recovery from partial
// Redis loss. Routing this read through the owner key keeps it on the namespace
// slot's primary. Declare returned keys in the delete script so migrated keys
// are subject to Redis's normal multi-key routing checks.
constexpr char kResetScanScript[] = R"LUA(
if #KEYS ~= 2 or #ARGV ~= 5 then return {-1} end
local run_id = string.match(redis.call('INFO', 'server'), '\r\nrun_id:([^\r\n]+)')
if not run_id then return {-3} end
if redis.call('GET', KEYS[1]) ~= ARGV[1] .. ':' .. run_id or
   redis.call('PTTL', KEYS[1]) <= 0 or
   redis.call('GET', KEYS[2]) ~= ARGV[2] then return {0} end
return redis.call('SCAN', ARGV[3], 'MATCH', ARGV[4], 'COUNT', ARGV[5])
)LUA";

constexpr char kResetDeleteScript[] = R"LUA(
if #KEYS < 2 or #ARGV ~= 4 then return {-1} end
local run_id = string.match(redis.call('INFO', 'server'), '\r\nrun_id:([^\r\n]+)')
if not run_id then return {-3} end
if redis.call('GET', KEYS[1]) ~= ARGV[1] .. ':' .. run_id or
   redis.call('PTTL', KEYS[1]) <= 0 or
   redis.call('GET', KEYS[2]) ~= ARGV[2] then return {0} end
for i = 3, #KEYS do
  if KEYS[i] == KEYS[1] or KEYS[i] == KEYS[2] or
     string.sub(KEYS[i], 1, #ARGV[4]) ~= ARGV[4] then return {-1} end
end
for i = 3, #KEYS do redis.call('DEL', KEYS[i]) end
redis.call('PEXPIRE', KEYS[1], ARGV[3])
return {1}
)LUA";

// Preparation includes the final marker bytes, but never opens admission.
// Even after owner expiry a marker without an initialized gate stays closed.
constexpr char kResetPrepareScript[] = R"LUA(
if #KEYS ~= 6 or #ARGV ~= 10 then return {-1} end
local run_id = string.match(redis.call('INFO', 'server'), '\r\nrun_id:([^\r\n]+)')
if not run_id then return {-3} end
if redis.call('GET', KEYS[1]) ~= ARGV[1] .. ':' .. run_id or
   redis.call('PTTL', KEYS[1]) <= 0 or
   redis.call('GET', KEYS[2]) ~= ARGV[2] then return {0} end
-- Rebuild even an absent/corrupt index. Latest and fallback remain absent.
redis.call('DEL', KEYS[3])
redis.call('SET', KEYS[4], ARGV[4])
redis.call('SET', KEYS[5], '0')
redis.call('SET', KEYS[6], '0')
redis.call('ZADD', KEYS[3], 0, ARGV[5], 0, ARGV[6], 0, ARGV[7],
           0, ARGV[8], 0, ARGV[9])
redis.call('SET', KEYS[2], ARGV[3])
redis.call('PEXPIRE', KEYS[1], ARGV[10])
return {1}
)LUA";

// Issued ONLY after the entire baseline, including final marker incarnation,
// meets WAIT/WAITAOF policy. Observing marker + initialized gate proves that
// prior ACK, even if this gate publication's own ACK was lost. Losing the gate
// conservatively requires a new full reset; the initiating caller still
// reports an unknown publication ACK rather than reconciling it into success.
constexpr char kResetPublishScript[] = R"LUA(
if #KEYS ~= 2 or #ARGV ~= 2 then return {-1} end
local run_id = string.match(redis.call('INFO', 'server'), '\r\nrun_id:([^\r\n]+)')
if not run_id then return {-3} end
if redis.call('GET', KEYS[1]) ~= ARGV[1] .. ':' .. run_id or
   redis.call('PTTL', KEYS[1]) <= 0 or
   redis.call('GET', KEYS[2]) ~= ARGV[2] then return {0} end
redis.call('SET', KEYS[1], 'initialized')
return {1}
)LUA";

constexpr size_t kResetPageSize = 128;
constexpr char kResetLeaseMs[] = "30000";

struct MappedOpLogKey {
    std::string cluster_id;
    std::string logical_prefix;
    std::string redis_prefix;
    std::string redis_key;
    std::string index_key;
};

bool IsFiniteBound(std::string_view key) {
    return !key.empty() && key != std::string_view("\0", 1);
}

tl::expected<MappedOpLogKey, ErrorCode> MapOpLogKey(std::string_view logical) {
    constexpr std::string_view kRoot = "/oplog/";
    if (logical.size() <= kRoot.size() ||
        logical.substr(0, kRoot.size()) != kRoot) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const auto body = logical.substr(kRoot.size());
    const auto slash = body.find('/');
    if (slash == std::string_view::npos || slash == 0 ||
        slash + 1 >= body.size()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const std::string cluster_id(body.substr(0, slash));
    if (!IsValidClusterIdComponent(cluster_id)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const auto rest = body.substr(slash + 1);
    const auto tag = ha::common::redis::SanitizeHashTagComponent(cluster_id);
    MappedOpLogKey mapped;
    mapped.cluster_id = cluster_id;
    mapped.logical_prefix = "/oplog/" + cluster_id + "/";
    mapped.redis_prefix = "mooncake-store/{" + tag + "}/oplog/";
    mapped.redis_key = mapped.redis_prefix + std::string(rest);
    mapped.index_key = "mooncake-store/{" + tag + "}/oplog-index";
    return mapped;
}

ErrorCode ValidateRangeBounds(std::string_view begin_key,
                              std::string_view end_key) {
    if (!IsFiniteBound(begin_key) || !IsFiniteBound(end_key) ||
        begin_key > end_key) {
        return ErrorCode::INVALID_PARAMS;
    }
    return ErrorCode::OK;
}

#ifdef STORE_USE_REDIS

using ha::common::redis::RedisReplyPtr;

std::string ReplyBytes(const redisReply* reply) {
    if (reply == nullptr || reply->str == nullptr) {
        return {};
    }
    return std::string(reply->str, static_cast<size_t>(reply->len));
}

ErrorCode RedisReadError(const redisReply* reply) {
    if (reply == nullptr || reply->str == nullptr) {
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
    const std::string_view error(reply->str, reply->len);
    return error.find("WRONGTYPE ") != std::string_view::npos
               ? ErrorCode::INCOMPLETE_OPLOG_CATCH_UP
               : ErrorCode::ETCD_OPERATION_ERROR;
}

bool ScriptWasNotExecuted(std::string_view error) {
    // Only top-level routing/admission errors prove Lua did not execute.
    // Runtime errors, including errors after partial writes, remain unknown.
    for (const auto prefix :
         {"MOVED ", "ASK ", "CROSSSLOT ", "READONLY ", "CLUSTERDOWN ",
          "NOSCRIPT ", "NOAUTH ", "NOPERM ", "BUSY ", "LOADING ",
          "ERR Error compiling script"}) {
        if (error.substr(0, std::char_traits<char>::length(prefix)) == prefix) {
            return true;
        }
    }
    return false;
}

uint16_t NamespaceSlot(std::string_view cluster_id) {
    // Validated cluster IDs are the hash tag, so CRC16/XMODEM hashes only
    // this component, regardless of the logical key's suffix.
    return ha::common::redis::Crc16Xmodem(cluster_id) % 16384;
}

#endif

}  // namespace

ErrorCode RedisHaKvBackend::Connect(std::string connstring) {
    std::lock_guard<std::mutex> lock(mu_);
    connstring_ = std::move(connstring);
    client_.reset();
    const auto validation = ValidateRedisWriteDurabilityPolicy(write_policy_);
    if (validation != ErrorCode::OK) {
        return validation;
    }
    return EnsureConnectedLocked();
}

KvWriteResult RedisHaKvBackend::ExecuteWriteLocked(
    const std::vector<std::string>& command, const char* operation,
    const std::string& cluster_id) {
    const auto validation = ValidateRedisWriteDurabilityPolicy(write_policy_);
    if (validation != ErrorCode::OK) {
        auto result = KvWriteResult::FromError(validation);
        result.replicas_required = write_policy_.replicas_required;
        return result;
    }
    const auto connected = EnsureConnectedLocked();
    if (connected != ErrorCode::OK) {
        auto result = KvWriteResult::FromError(connected);
        if (result.status == KvWriteStatus::kOutcomeUnknown) {
            result.status = KvWriteStatus::kFailedBeforeCommit;
        }
        result.replicas_required = write_policy_.replicas_required;
        return result;
    }
#ifdef STORE_USE_REDIS
    auto lease = client_->Execute(command, command.at(3), true);
    const auto result = ExecuteRedisWriteWithAck(
        write_policy_,
        [&]() -> KvWriteResult {
            auto& reply = lease.reply;
            if (lease.error != ErrorCode::OK) {
                return {.status = lease.may_have_executed
                                      ? KvWriteStatus::kOutcomeUnknown
                                      : KvWriteStatus::kFailedBeforeCommit,
                        .error = lease.error};
            }
            if (reply == nullptr) {
                return KvWriteResult::FromError(
                    ErrorCode::ETCD_OPERATION_ERROR);
            }
            if (reply->type == REDIS_REPLY_ERROR) {
                const auto error = RedisReadError(reply.get());
                // All write scripts perform their GET/type checks before the
                // first mutation. WRONGTYPE therefore proves no write occurred,
                // unlike arbitrary Lua runtime errors after partial mutation.
                return {
                    .status = error == ErrorCode::INCOMPLETE_OPLOG_CATCH_UP ||
                                      ScriptWasNotExecuted(std::string_view(
                                          reply->str, reply->len))
                                  ? KvWriteStatus::kFailedBeforeCommit
                                  : KvWriteStatus::kOutcomeUnknown,
                    .error = error};
            }
            if (reply->type != REDIS_REPLY_ARRAY || reply->elements != 1 ||
                reply->element == nullptr || reply->element[0] == nullptr ||
                reply->element[0]->type != REDIS_REPLY_INTEGER) {
                return KvWriteResult::FromError(
                    ErrorCode::ETCD_OPERATION_ERROR);
            }
            switch (reply->element[0]->integer) {
                case 1:
                    return KvWriteResult::Committed();
                case 0:
                    return KvWriteResult::FromError(
                        ErrorCode::ETCD_TRANSACTION_FAIL);
                case -1:
                    return KvWriteResult::FromError(ErrorCode::INVALID_PARAMS);
                case -2:
                    return {.status = KvWriteStatus::kFailedBeforeCommit,
                            .error = ErrorCode::INCOMPLETE_OPLOG_CATCH_UP};
                default:
                    return KvWriteResult::FromError(
                        ErrorCode::ETCD_OPERATION_ERROR);
            }
        },
        [&](size_t replicas, std::chrono::milliseconds wait_timeout)
            -> tl::expected<size_t, ErrorCode> {
            return client_->Wait(lease, replicas, wait_timeout);
        },
        [&](size_t replicas, std::chrono::milliseconds wait_timeout) {
            return client_->WaitAof(lease, replicas, wait_timeout);
        });
    if (result.status == KvWriteStatus::kOutcomeUnknown ||
        lease.routing_error !=
            ha::common::redis::RedisClusterClient::RoutingError::None) {
        LOG(WARNING) << "Redis " << operation
                     << " unconfirmed: cluster=" << cluster_id
                     << " slot=" << NamespaceSlot(cluster_id)
                     << " required=" << result.replicas_required
                     << " acked=" << result.replicas_acked
                     << " local_aof_acked=" << result.local_aof_acked
                     << " replica_aof_acked=" << result.replica_aof_acked
                     << " routing_error="
                     << ha::common::redis::RedisClusterClient::RoutingErrorName(
                            lease.routing_error);
    }
    return result;
#else
    (void)command;
    (void)operation;
    (void)cluster_id;
    return KvWriteResult::FromError(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
#endif
}

ErrorCode RedisHaKvBackend::EnsureConnectedLocked() {
#ifndef STORE_USE_REDIS
    return ErrorCode::UNAVAILABLE_IN_CURRENT_MODE;
#else
    if (connstring_.empty()) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (client_) return ErrorCode::OK;
    const auto config = RedisConnectionConfig::FromEnvironment();
    if (!config) return config.error();
    // The policy is fixed at construction. A persistent profile may require a
    // stronger policy, but connecting must not silently rewrite it; reject the
    // conflict instead. Enforce the invariant here too: a backend retained
    // after Connect() failed must not reconnect through a lazy path and then
    // confirm writes with WAIT alone.
    if (config->durability_profile == RedisDurabilityProfile::kPersistent &&
        !write_policy_.require_local_aof) {
        LOG(ERROR) << "Redis persistent profile requires a write policy with "
                      "require_local_aof enabled";
        return ErrorCode::INVALID_PARAMS;
    }
    auto client = std::make_unique<ha::common::redis::RedisClusterClient>();
    const auto result =
        client->ConnectDetailed(connstring_, write_policy_.replicas_required,
                                false, write_policy_.require_local_aof);
    if (result.error != ErrorCode::OK) {
        LOG(ERROR) << "Redis KV startup failed: error="
                   << toString(result.error) << " routing_error="
                   << ha::common::redis::RedisClusterClient::RoutingErrorName(
                          result.routing_error);
        return result.error;
    }
    client_ = std::move(client);
    return ErrorCode::OK;
#endif
}

bool RedisHaKvBackend::SupportsTxn() const { return true; }

ErrorCode RedisHaKvBackend::Get(std::string_view key, std::string& value) {
    auto mapped = MapOpLogKey(key);
    if (!mapped) {
        return mapped.error();
    }
    std::lock_guard<std::mutex> lock(mu_);
    const ErrorCode connected = EnsureConnectedLocked();
    if (connected != ErrorCode::OK) {
        return connected;
    }
#ifdef STORE_USE_REDIS
    auto lease =
        client_->Execute({"GET", mapped->redis_key}, mapped->redis_key, false);
    auto& reply = lease.reply;
    if (reply == nullptr) {
        LOG(WARNING) << "Redis GET failed for OpLog key";
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
    if (reply->type == REDIS_REPLY_NIL) {
        return ErrorCode::ETCD_KEY_NOT_EXIST;
    }
    if (reply->type == REDIS_REPLY_ERROR) {
        LOG(WARNING) << "Redis GET returned an error";
        return RedisReadError(reply.get());
    }
    if (reply->type != REDIS_REPLY_STRING || reply->str == nullptr) {
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
    value = ReplyBytes(reply.get());
    return ErrorCode::OK;
#else
    (void)value;
    return ErrorCode::UNAVAILABLE_IN_CURRENT_MODE;
#endif
}

ErrorCode RedisHaKvBackend::Put(std::string_view key, std::string_view value) {
    return PutWithResult(key, value).ToLegacyError();
}

KvWriteResult RedisHaKvBackend::PutWithResult(std::string_view key,
                                              std::string_view value) {
    auto mapped = MapOpLogKey(key);
    if (!mapped) {
        return KvWriteResult::FromError(mapped.error());
    }
    std::lock_guard<std::mutex> lock(mu_);
    return ExecuteWriteLocked(
        {"EVAL", kPutScript, "4", mapped->index_key, mapped->redis_key,
         mapped->redis_prefix + "namespace-reset",
         mapped->redis_prefix + "namespace-marker", std::string(value),
         std::string(key)},
        "PUT", mapped->cluster_id);
}

ErrorCode RedisHaKvBackend::Range(std::string_view begin_key,
                                  std::string_view end_key, size_t limit,
                                  std::vector<KvPair>& kvs) {
    kvs.clear();
    const ErrorCode bounds = ValidateRangeBounds(begin_key, end_key);
    if (bounds != ErrorCode::OK) {
        return bounds;
    }
    if (begin_key == end_key) {
        return ErrorCode::OK;
    }
    auto begin = MapOpLogKey(begin_key);
    auto end = MapOpLogKey(end_key);
    if (!begin || !end) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (begin->cluster_id != end->cluster_id) {
        return ErrorCode::INVALID_PARAMS;
    }
    std::lock_guard<std::mutex> lock(mu_);
    const ErrorCode connected = EnsureConnectedLocked();
    if (connected != ErrorCode::OK) {
        return connected;
    }
#ifdef STORE_USE_REDIS
    auto lease = client_->Execute(
        {"EVAL", kRangeScript, "1", begin->index_key,
         std::string("[") + std::string(begin_key),
         std::string("(") + std::string(end_key), std::to_string(limit),
         begin->logical_prefix, begin->redis_prefix},
        begin->index_key, false);
    auto& reply = lease.reply;
    if (reply == nullptr) {
        LOG(WARNING) << "Redis RANGE failed for OpLog keys";
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
    if (reply->type == REDIS_REPLY_ERROR) {
        LOG(WARNING) << "Redis RANGE script failed";
        return RedisReadError(reply.get());
    }

    // kRangeScript reports invalid arguments as {-1}, a wrong-typed index as
    // {-2}, and an index member with no physical key as {-3}; a normal page
    // always has an even number of key/value elements.
    if (reply->type == REDIS_REPLY_ARRAY && reply->elements == 1 &&
        reply->element != nullptr && reply->element[0] != nullptr &&
        reply->element[0]->type == REDIS_REPLY_INTEGER) {
        switch (reply->element[0]->integer) {
            case -1:
                return ErrorCode::INVALID_PARAMS;
            case -2:
            case -3:
                return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
            default:
                return ErrorCode::ETCD_OPERATION_ERROR;
        }
    }
    if (reply->type != REDIS_REPLY_ARRAY || (reply->elements % 2) != 0) {
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
    kvs.reserve(reply->elements / 2);
    for (size_t i = 0; i < reply->elements; i += 2) {
        const auto* key_reply = reply->element[i];
        const auto* value_reply = reply->element[i + 1];
        if (key_reply == nullptr || value_reply == nullptr ||
            key_reply->type != REDIS_REPLY_STRING ||
            value_reply->type != REDIS_REPLY_STRING) {
            kvs.clear();
            return ErrorCode::ETCD_OPERATION_ERROR;
        }
        kvs.push_back(
            {.key = ReplyBytes(key_reply), .value = ReplyBytes(value_reply)});
    }
    return ErrorCode::OK;
#else
    (void)limit;
    return ErrorCode::UNAVAILABLE_IN_CURRENT_MODE;
#endif
}

ErrorCode RedisHaKvBackend::DeleteRange(std::string_view begin_key,
                                        std::string_view end_key) {
    return DeleteRangeWithResult(begin_key, end_key).ToLegacyError();
}

KvWriteResult RedisHaKvBackend::DeleteRangeWithResult(
    std::string_view begin_key, std::string_view end_key) {
    const auto bounds = ValidateRangeBounds(begin_key, end_key);
    if (bounds != ErrorCode::OK) {
        return KvWriteResult::FromError(bounds);
    }
    if (begin_key == end_key) {
        return KvWriteResult::Committed();
    }
    auto begin = MapOpLogKey(begin_key);
    auto end = MapOpLogKey(end_key);
    if (!begin || !end || begin->cluster_id != end->cluster_id) {
        return KvWriteResult::FromError(ErrorCode::INVALID_PARAMS);
    }
    std::lock_guard<std::mutex> lock(mu_);
    return ExecuteWriteLocked(
        {"EVAL", kDeleteRangeScript, "3", begin->index_key,
         begin->redis_prefix + "namespace-reset",
         begin->redis_prefix + "namespace-marker",
         std::string("[") + std::string(begin_key),
         std::string("(") + std::string(end_key), begin->logical_prefix,
         begin->redis_prefix},
        "DELETE_RANGE", begin->cluster_id);
}

ErrorCode RedisHaKvBackend::Txn(const KvTxn& txn) {
    return TxnWithResult(txn).ToLegacyError();
}

KvWriteResult RedisHaKvBackend::TxnWithResult(const KvTxn& txn) {
    for (const auto& compare : txn.compares) {
        if (compare.kind == KvCompareKind::kCreateRevisionEquals) {
            return KvWriteResult::FromError(ErrorCode::INVALID_PARAMS);
        }
        if (compare.kind != KvCompareKind::kValueEquals &&
            compare.kind != KvCompareKind::kKeyNotExists) {
            return KvWriteResult::FromError(ErrorCode::INVALID_PARAMS);
        }
    }
    if (txn.compares.empty() && txn.puts.empty()) {
        return KvWriteResult::Committed();
    }

    std::vector<std::string> keys;
    std::vector<std::string> args;
    std::string cluster_id;
    std::string index_key;
    auto add_key =
        [&](std::string_view logical) -> tl::expected<int, ErrorCode> {
        auto mapped = MapOpLogKey(logical);
        if (!mapped) {
            return tl::make_unexpected(mapped.error());
        }
        if (cluster_id.empty()) {
            cluster_id = mapped->cluster_id;
            index_key = mapped->index_key;
            keys.push_back(index_key);
        } else if (cluster_id != mapped->cluster_id) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        for (size_t i = 1; i < keys.size(); ++i) {
            if (keys[i] == mapped->redis_key) {
                return static_cast<int>(i + 1);
            }
        }
        keys.push_back(mapped->redis_key);
        return static_cast<int>(keys.size());
    };

    args.push_back(std::to_string(txn.compares.size()));
    args.push_back(std::to_string(txn.puts.size()));
    for (const auto& compare : txn.compares) {
        auto slot = add_key(compare.key);
        if (!slot) {
            return KvWriteResult::FromError(slot.error());
        }
        args.push_back(std::to_string(slot.value()));
        args.push_back(compare.kind == KvCompareKind::kKeyNotExists
                           ? "not_exists"
                           : "value_equals");
        args.push_back(compare.expected_value);
    }
    for (const auto& put : txn.puts) {
        auto slot = add_key(put.key);
        if (!slot) {
            return KvWriteResult::FromError(slot.error());
        }
        args.push_back(std::to_string(slot.value()));
        args.push_back(put.value);
        args.push_back(put.key);
    }

    const auto control =
        MapOpLogKey("/oplog/" + cluster_id + "/namespace-reset");
    keys.push_back(control->redis_key);
    keys.push_back(control->redis_prefix + "namespace-marker");

    std::vector<std::string> command;
    command.reserve(3 + keys.size() + args.size());
    command.emplace_back("EVAL");
    command.emplace_back(kTxnScript);
    command.emplace_back(std::to_string(keys.size()));
    command.insert(command.end(), keys.begin(), keys.end());
    command.insert(command.end(), args.begin(), args.end());
    std::lock_guard<std::mutex> lock(mu_);
    return ExecuteWriteLocked(command, "TXN", cluster_id);
}

KvWriteResult RedisHaKvBackend::ResetNamespace(
    std::string_view cluster_id, const NamespaceMarkerCompare& expected_marker,
    const NamespaceResetCompare& expected_reset,
    const std::string& initialized_marker) {
    return ResetNamespace(cluster_id, expected_marker, expected_reset,
                          initialized_marker, {});
}

KvWriteResult RedisHaKvBackend::ResetNamespace(
    std::string_view cluster_id, const NamespaceMarkerCompare& expected_marker,
    const NamespaceResetCompare& expected_reset,
    const std::string& initialized_marker,
    const CancelPredicate& cancelled) {
    const auto is_cancelled = [&] { return cancelled && cancelled(); };
    if (is_cancelled()) {
        return KvWriteResult::FromError(ErrorCode::ETCD_CTX_CANCELLED);
    }
    if (!IsValidClusterIdComponent(std::string(cluster_id))) {
        return KvWriteResult::FromError(ErrorCode::INVALID_PARAMS);
    }
    const auto marker =
        MapOpLogKey("/oplog/" + std::string(cluster_id) + "/namespace-marker");
    if (!marker || initialized_marker.empty() ||
        initialized_marker.starts_with("resetting:") ||
        (expected_marker.kind == NamespaceMarkerCompare::Kind::kValue &&
         expected_marker.value == initialized_marker)) {
        return KvWriteResult::FromError(ErrorCode::INVALID_PARAMS);
    }
    const char* compare_kind;
    switch (expected_marker.kind) {
        case NamespaceMarkerCompare::Kind::kAbsent:
            compare_kind = "absent";
            break;
        case NamespaceMarkerCompare::Kind::kValue:
            compare_kind = "value";
            break;
        case NamespaceMarkerCompare::Kind::kWrongType:
            compare_kind = "wrong_type";
            break;
        default:
            return KvWriteResult::FromError(ErrorCode::INVALID_PARAMS);
    }
    const char* reset_compare_kind;
    switch (expected_reset.kind) {
        case NamespaceResetCompare::Kind::kAbsent:
            reset_compare_kind = "absent";
            break;
        case NamespaceResetCompare::Kind::kValue:
            reset_compare_kind = "value";
            break;
        case NamespaceResetCompare::Kind::kWrongType:
            reset_compare_kind = "wrong_type";
            break;
        default:
            return KvWriteResult::FromError(ErrorCode::INVALID_PARAMS);
    }
    std::lock_guard<std::mutex> lock(mu_);
    const auto owner = UuidToString(generate_uuid());
    const auto sentinel = "resetting:" + owner;
    const auto control_key = marker->redis_prefix + "namespace-reset";
    auto result = ExecuteWriteLocked(
        {"EVAL", kResetClaimScript, "2", control_key, marker->redis_key,
         compare_kind, expected_marker.value, reset_compare_kind,
         expected_reset.value, owner, sentinel, kResetLeaseMs},
        "RESET_CLAIM", marker->cluster_id);
    if (result.status != KvWriteStatus::kCommitted) return result;
#ifdef STORE_USE_REDIS
    std::string cursor = "0";
    std::string scan_endpoint;
    do {
        if (is_cancelled()) {
            return KvWriteResult::FromError(ErrorCode::ETCD_CTX_CANCELLED);
        }
        std::vector<std::string> keys{control_key, marker->redis_key};
        {
            auto lease = client_->Execute(
                {"EVAL", kResetScanScript, "2", control_key, marker->redis_key,
                 owner, sentinel, cursor, marker->redis_prefix + "*",
                 std::to_string(kResetPageSize)},
                control_key, false);
            const auto* reply = lease.reply.get();
            if (lease.error != ErrorCode::OK || !reply ||
                reply->type != REDIS_REPLY_ARRAY || !reply->element ||
                (!scan_endpoint.empty() && scan_endpoint != lease.endpoint)) {
                return KvWriteResult::FromError(
                    ErrorCode::ETCD_OPERATION_ERROR);
            }
            scan_endpoint = lease.endpoint;
            if (reply->elements == 1 && reply->element[0] &&
                reply->element[0]->type == REDIS_REPLY_INTEGER &&
                reply->element[0]->integer == 0) {
                return KvWriteResult::FromError(
                    ErrorCode::ETCD_TRANSACTION_FAIL);
            }
            if (reply->elements != 2 || !reply->element[0] ||
                reply->element[0]->type != REDIS_REPLY_STRING ||
                !reply->element[1] ||
                reply->element[1]->type != REDIS_REPLY_ARRAY) {
                return KvWriteResult::FromError(
                    ErrorCode::ETCD_OPERATION_ERROR);
            }
            cursor = ReplyBytes(reply->element[0]);
            if (cursor.empty() ||
                cursor.find_first_not_of("0123456789") != std::string::npos) {
                return KvWriteResult::FromError(
                    ErrorCode::ETCD_OPERATION_ERROR);
            }
            const auto* page = reply->element[1];
            for (size_t i = 0; i < page->elements; ++i) {
                if (!page->element || !page->element[i] ||
                    page->element[i]->type != REDIS_REPLY_STRING) {
                    return KvWriteResult::FromError(
                        ErrorCode::ETCD_OPERATION_ERROR);
                }
                auto key = ReplyBytes(page->element[i]);
                // Redis glob matching is not an authorization boundary. Check
                // the exact physical prefix/hash tag before declaring a key.
                if (!key.starts_with(marker->redis_prefix)) {
                    return KvWriteResult::FromError(
                        ErrorCode::ETCD_OPERATION_ERROR);
                }
                if (key != control_key && key != marker->redis_key) {
                    keys.push_back(std::move(key));
                }
            }
        }
        // COUNT is only a hint. Bound each mutation even for an oversized SCAN
        // reply, and renew/ACK the owner on empty pages as well.
        size_t offset = 2;
        do {
            if (is_cancelled()) {
                return KvWriteResult::FromError(ErrorCode::ETCD_CTX_CANCELLED);
            }
            const size_t count = std::min(kResetPageSize, keys.size() - offset);
            std::vector<std::string> command{"EVAL", kResetDeleteScript,
                                             std::to_string(2 + count),
                                             control_key, marker->redis_key};
            command.insert(command.end(), keys.begin() + offset,
                           keys.begin() + offset + count);
            command.insert(command.end(), {owner, sentinel, kResetLeaseMs,
                                           marker->redis_prefix});
            result =
                ExecuteWriteLocked(command, "RESET_DELETE", marker->cluster_id);
            if (result.status != KvWriteStatus::kCommitted) return result;
            offset += count;
        } while (offset < keys.size());
    } while (cursor != "0");

    const auto prefix_key = BuildDurablePrefixKey(marker->cluster_id);
    const auto view_key = BuildProducerViewKey(marker->cluster_id);
    const auto floor_key =
        ha::BuildBatchOpLogSnapshotCompactionFloorKey(marker->cluster_id);
    result = ExecuteWriteLocked(
        {"EVAL", kResetPrepareScript, "6", control_key, marker->redis_key,
         marker->index_key, MapOpLogKey(prefix_key)->redis_key,
         MapOpLogKey(view_key)->redis_key, MapOpLogKey(floor_key)->redis_key,
         owner, sentinel, initialized_marker, EncodeDurablePrefix({0, 0}),
         marker->logical_prefix + "namespace-reset",
         marker->logical_prefix + "namespace-marker", prefix_key, view_key,
         floor_key, kResetLeaseMs},
        "RESET_PREPARE", marker->cluster_id);
    if (result.status != KvWriteStatus::kCommitted) return result;
    return ExecuteWriteLocked({"EVAL", kResetPublishScript, "2", control_key,
                               marker->redis_key, owner, initialized_marker},
                              "RESET_PUBLISH", marker->cluster_id);
#else
    return result;
#endif
}

}  // namespace mooncake
