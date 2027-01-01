#include "ha/oplog/p2p_standby_snapshot_service.h"

#include <glog/logging.h>

#include <algorithm>
#include <charconv>
#include <chrono>
#include <csignal>
#include <thread>
#include <utility>

#include <async_simple/coro/SyncAwait.h>
#include <ylt/coro_rpc/coro_rpc_client.hpp>
#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include "ha/oplog/p2p_hot_standby_service.h"
#include "master/p2p_master_service.h"
#ifdef STORE_USE_REDIS
#include "ha/ha_status.h"
#include "ha/redis_util.h"
#endif

namespace mooncake {

namespace {

constexpr auto SNAPSHOT_SESSION_IDLE_TIMEOUT = std::chrono::minutes(5);
constexpr auto SNAPSHOT_SESSION_CLEANUP_INTERVAL = std::chrono::minutes(1);
constexpr int SNAPSHOT_CHUNK_MAX_RETRIES = 3;
constexpr auto SNAPSHOT_CONNECT_TIMEOUT = std::chrono::seconds(5);
constexpr auto SNAPSHOT_CHUNK_RETRY_INITIAL_BACKOFF =
    std::chrono::milliseconds(200);
constexpr auto SNAPSHOT_CHUNK_RETRY_MAX_BACKOFF =
    std::chrono::milliseconds(2000);

bool HasValidSnapshotSource(const P2PStandbySnapshotService::Source& source) {
    return source.get_cluster_id && source.is_ready &&
           source.get_baseline_sequence_id && source.list_object_keys &&
           source.list_client_ids && source.get_object_metadata &&
           source.get_client_info;
}

P2PStandbySnapshotService::Source MakeStandbySnapshotSource(
    P2PHotStandbyService* standby) {
    P2PStandbySnapshotService::Source source;
    if (!standby) {
        return source;
    }
    source.get_cluster_id = [standby] { return standby->get_cluster_id(); };
    source.is_ready = [standby] { return standby->is_ready_for_snapshot(); };
    source.get_baseline_sequence_id = [standby] {
        return standby->get_latest_applied_sequence_id();
    };
    source.list_object_keys = [standby] {
        return standby->get_metadata_store()->list_route_keys();
    };
    source.list_client_ids = [standby] {
        return standby->get_metadata_store()->list_client_ids();
    };
    source.get_object_metadata = [standby](const std::string& key) {
        return standby->get_metadata_store()->get_route(key);
    };
    source.get_client_info = [standby](const UUID& client_id) {
        return standby->get_metadata_store()->get_client_info(client_id);
    };
    return source;
}

}  // namespace

P2PStandbySnapshotService::P2PStandbySnapshotService(
    P2PHotStandbyService* standby)
    : P2PStandbySnapshotService(MakeStandbySnapshotSource(standby)) {}

P2PStandbySnapshotService::P2PStandbySnapshotService(Source source)
    : source_(std::move(source)),
      cleanup_thread_([this] { cleanup_loop_(); }) {}

P2PStandbySnapshotService::~P2PStandbySnapshotService() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stopping_ = true;
    }
    cleanup_cv_.notify_all();
    if (cleanup_thread_.joinable()) {
        cleanup_thread_.join();
    }
}

BeginStandbySnapshotResponse P2PStandbySnapshotService::begin_snapshot(
    const BeginStandbySnapshotRequest& request) {
    BeginStandbySnapshotResponse response;
    const bool has_source = HasValidSnapshotSource(source_);
    const std::string local_cluster_id =
        has_source ? source_.get_cluster_id() : "";
    const bool snapshot_ready = has_source &&
                                request.cluster_id == local_cluster_id &&
                                source_.is_ready();
    if (!snapshot_ready) {
        LOG_EVERY_N(WARNING, 50)
            << "Standby snapshot: BeginSnapshot rejected"
            << ", request_cluster_id=" << request.cluster_id
            << ", local_cluster_id=" << local_cluster_id
            << ", has_source=" << has_source;
        response.error_code = ToInt(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        return response;
    }

    // NOTE: This snapshot is a bootstrap seed, not a consistent image of the
    // source metadata at baseline_sequence_id. The source standby may keep
    // applying OpLogs while chunks are fetched; entries deleted during the
    // fetch can be absent from the restored state, while newly-created keys
    // are not added unless they were already in the captured key set.
    // Correctness depends on idempotent OpLog replay, and the restored node
    // must catch up from baseline_sequence_id to converge to the final state.
    Session session;
    // Snapshot chunks are read from the live metadata store after the baseline
    // sequence ID is captured, so concurrent updates may be partially
    // reflected. This is intentional: P2P metadata OpLog operations are
    // designed to be idempotent, and replay from baseline_sequence_id + 1
    // reconciles the snapshot for the asynchronous HA consistency model.
    session.baseline_sequence_id = source_.get_baseline_sequence_id();
    session.object_keys = source_.list_object_keys();
    session.client_ids = source_.list_client_ids();
    session.last_access = std::chrono::steady_clock::now();

    std::lock_guard<std::mutex> lock(mutex_);
    cleanup_expired_sessions_locked_();
    if (sessions_.size() >= MAX_STANDBY_SNAPSHOT_SESSIONS) {
        LOG_EVERY_N(WARNING, 50)
            << "Standby snapshot: BeginSnapshot rejected, too many "
               "active sessions"
            << ", active_sessions=" << sessions_.size()
            << ", max_sessions=" << MAX_STANDBY_SNAPSHOT_SESSIONS;
        response.error_code = ToInt(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        return response;
    }
    response.session_id = std::to_string(next_session_id_++);
    response.baseline_sequence_id = session.baseline_sequence_id;
    response.object_count = session.object_keys.size();
    response.client_count = session.client_ids.size();
    sessions_.emplace(response.session_id, std::move(session));
    VLOG(1) << "Standby snapshot: session started"
            << ", session_id=" << response.session_id
            << ", baseline_sequence_id=" << response.baseline_sequence_id
            << ", objects=" << response.object_count
            << ", clients=" << response.client_count;
    return response;
}

StandbySnapshotChunkResponse P2PStandbySnapshotService::get_snapshot_chunk(
    const StandbySnapshotChunkRequest& request) {
    StandbySnapshotChunkResponse response;
    const bool has_source = HasValidSnapshotSource(source_);
    if (!has_source || request.limit == 0 ||
        request.limit > MAX_STANDBY_SNAPSHOT_CHUNK_SIZE) {
        LOG_EVERY_N(WARNING, 50)
            << "Standby snapshot: GetSnapshotChunk rejected, invalid "
               "request"
            << ", session_id=" << request.session_id
            << ", has_source=" << has_source << ", limit=" << request.limit
            << ", max_limit=" << MAX_STANDBY_SNAPSHOT_CHUNK_SIZE;
        response.error_code = ToInt(ErrorCode::INVALID_PARAMS);
        return response;
    }

    std::lock_guard<std::mutex> lock(mutex_);
    cleanup_expired_sessions_locked_();
    auto session_it = sessions_.find(request.session_id);
    if (session_it == sessions_.end()) {
        LOG_EVERY_N(WARNING, 50)
            << "Standby snapshot: GetSnapshotChunk rejected, unknown "
               "session"
            << ", session_id=" << request.session_id
            << ", active_sessions=" << sessions_.size();
        response.error_code = ToInt(ErrorCode::INVALID_PARAMS);
        return response;
    }

    auto& session = session_it->second;
    if (request.object_offset > session.object_keys.size() ||
        request.client_offset > session.client_ids.size()) {
        LOG_EVERY_N(WARNING, 50)
            << "Standby snapshot: GetSnapshotChunk rejected, invalid "
               "offsets"
            << ", session_id=" << request.session_id
            << ", object_offset=" << request.object_offset
            << ", object_count=" << session.object_keys.size()
            << ", client_offset=" << request.client_offset
            << ", client_count=" << session.client_ids.size();
        response.error_code = ToInt(ErrorCode::INVALID_PARAMS);
        return response;
    }
    session.last_access = std::chrono::steady_clock::now();
    const size_t object_offset = static_cast<size_t>(request.object_offset);
    const size_t client_offset = static_cast<size_t>(request.client_offset);
    const size_t object_end =
        object_offset +
        std::min<size_t>(request.limit,
                         session.object_keys.size() - object_offset);
    for (size_t i = object_offset; i < object_end; ++i) {
        auto route = source_.get_object_metadata(session.object_keys[i]);
        if (route) {
            response.objects.push_back(
                {session.object_keys[i], std::move(*route)});
        }
    }
    response.next_object_offset = object_end;

    const size_t client_end =
        client_offset +
        std::min<size_t>(request.limit,
                         session.client_ids.size() - client_offset);
    for (size_t i = client_offset; i < client_end; ++i) {
        auto info = source_.get_client_info(session.client_ids[i]);
        if (info) {
            response.clients.push_back(
                {session.client_ids[i], std::move(*info)});
        }
    }
    response.next_client_offset = client_end;
    response.done = object_end == session.object_keys.size() &&
                    client_end == session.client_ids.size();
    return response;
}

int32_t P2PStandbySnapshotService::end_snapshot(
    const EndStandbySnapshotRequest& request) {
    std::lock_guard<std::mutex> lock(mutex_);
    cleanup_expired_sessions_locked_();
    return sessions_.erase(request.session_id) == 1
               ? ToInt(ErrorCode::OK)
               : ToInt(ErrorCode::INVALID_PARAMS);
}

void P2PStandbySnapshotService::cleanup_expired_sessions_locked_() {
    const auto now = std::chrono::steady_clock::now();
    for (auto it = sessions_.begin(); it != sessions_.end();) {
        if (now - it->second.last_access > SNAPSHOT_SESSION_IDLE_TIMEOUT) {
            it = sessions_.erase(it);
        } else {
            ++it;
        }
    }
}

void P2PStandbySnapshotService::cleanup_loop_() {
    std::unique_lock<std::mutex> lock(mutex_);
    while (!stopping_) {
        cleanup_cv_.wait_for(lock, SNAPSHOT_SESSION_CLEANUP_INTERVAL,
                             [this] { return stopping_; });
        if (!stopping_) {
            cleanup_expired_sessions_locked_();
        }
    }
}

P2PStandbySnapshotService::Source MakeP2PPrimarySnapshotSource(
    std::string cluster_id, P2PMasterService* master_service) {
    P2PStandbySnapshotService::Source source;
    if (!master_service) {
        return source;
    }
    source.get_cluster_id = [cluster_id = std::move(cluster_id)] {
        return cluster_id;
    };
    source.is_ready = [master_service] { return master_service != nullptr; };
    source.get_baseline_sequence_id = [master_service] {
        return master_service->get_latest_op_log_sequence_id();
    };
    source.list_object_keys = [master_service] {
        return master_service->list_snapshot_object_keys();
    };
    source.list_client_ids = [master_service] {
        return master_service->list_snapshot_client_ids();
    };
    source.get_object_metadata = [master_service](const std::string& key) {
        return master_service->get_snapshot_object_metadata(key);
    };
    source.get_client_info = [master_service](const UUID& client_id) {
        return master_service->get_snapshot_client_info(client_id);
    };
    return source;
}

void RegisterP2PStandbySnapshotRpcHandlers(coro_rpc::coro_rpc_server& server,
                                           P2PStandbySnapshotService* service) {
    CHECK(service != nullptr);
    server.register_handler<&P2PStandbySnapshotService::begin_snapshot>(
        service);
    server.register_handler<&P2PStandbySnapshotService::get_snapshot_chunk>(
        service);
    server.register_handler<&P2PStandbySnapshotService::end_snapshot>(service);
}

namespace {

bool ParseEndpoint(const std::string& endpoint, std::string& host,
                   std::string& port) {
    auto separator = endpoint.rfind(':');
    if (separator == std::string::npos || separator == 0 ||
        separator + 1 == endpoint.size()) {
        return false;
    }
    host = endpoint.substr(0, separator);
    port = endpoint.substr(separator + 1);
    return true;
}

}  // namespace

ErrorCode P2PStandbySnapshotClient::bootstrap(const std::string& endpoint,
                                              const std::string& cluster_id,
                                              P2PStandbyMetadataStore* target,
                                              uint64_t& baseline_sequence_id,
                                              uint32_t chunk_size) {
    // The caller aggregates failed sources; avoid logging each retry twice.
    if (!target || chunk_size == 0 ||
        chunk_size > MAX_STANDBY_SNAPSHOT_CHUNK_SIZE) {
        VLOG(1) << "Standby snapshot: bootstrap rejected, invalid "
                   "request"
                << ", endpoint=" << endpoint
                << ", has_target=" << (target != nullptr)
                << ", chunk_size=" << chunk_size
                << ", max_chunk_size=" << MAX_STANDBY_SNAPSHOT_CHUNK_SIZE;
        return ErrorCode::INVALID_PARAMS;
    }

    std::string host;
    std::string port;
    if (!ParseEndpoint(endpoint, host, port)) {
        VLOG(1) << "Standby snapshot: bootstrap rejected, invalid "
                   "endpoint"
                << ", endpoint=" << endpoint;
        return ErrorCode::INVALID_PARAMS;
    }

    coro_rpc::coro_rpc_client client;
    auto connect_error = async_simple::coro::syncAwait(
        client.connect(host, port, SNAPSHOT_CONNECT_TIMEOUT));
    if (connect_error) {
        VLOG(1) << "Standby snapshot: connect failed"
                << ", endpoint=" << endpoint
                << ", error=" << connect_error.message();
        return ErrorCode::RPC_FAIL;
    }

    auto begin = async_simple::coro::syncAwait(
        client.call_for<&P2PStandbySnapshotService::begin_snapshot>(
            std::chrono::seconds(10), BeginStandbySnapshotRequest{cluster_id}));
    if (!begin || FromInt(begin->error_code) != ErrorCode::OK) {
        VLOG(1) << "Standby snapshot: BeginSnapshot RPC failed"
                << ", endpoint=" << endpoint << ", error="
                << (begin ? ToString(FromInt(begin->error_code))
                          : ToString(ErrorCode::RPC_FAIL));
        return begin ? FromInt(begin->error_code) : ErrorCode::RPC_FAIL;
    }

    const std::string session_id = begin->session_id;
    uint64_t object_offset = 0;
    uint64_t client_offset = 0;
    uint64_t chunk_count = 0;
    const auto started_at = std::chrono::steady_clock::now();
    VLOG(1) << "Standby snapshot: bootstrap started"
            << ", endpoint=" << endpoint << ", session_id=" << session_id
            << ", baseline_sequence_id=" << begin->baseline_sequence_id
            << ", objects=" << begin->object_count
            << ", clients=" << begin->client_count;
    target->remove_all_metadata();

    ErrorCode result = ErrorCode::OK;
    uint32_t chunk_retries = 0;
    auto reconnect_snapshot_client = [&]() {
        auto reconnect_error = async_simple::coro::syncAwait(
            client.connect(host, port, SNAPSHOT_CONNECT_TIMEOUT));
        if (reconnect_error) {
            VLOG(1) << "Standby snapshot: reconnect failed"
                    << ", endpoint=" << endpoint
                    << ", session_id=" << session_id
                    << ", error=" << reconnect_error.message();
            return false;
        }
        VLOG(1) << "Standby snapshot: reconnected"
                << ", endpoint=" << endpoint << ", session_id=" << session_id;
        return true;
    };
    // Retry transient RPC failures on the same session_id + offset before
    // giving up, so a single network blip does not abort the whole bootstrap.
    auto fetch_chunk_with_retry =
        [&](const StandbySnapshotChunkRequest& request)
        -> std::optional<StandbySnapshotChunkResponse> {
        for (int attempt = 0; attempt <= SNAPSHOT_CHUNK_MAX_RETRIES;
             ++attempt) {
            auto chunk = async_simple::coro::syncAwait(
                client.call_for<&P2PStandbySnapshotService::get_snapshot_chunk>(
                    std::chrono::seconds(30), request));
            if (chunk && FromInt(chunk->error_code) == ErrorCode::OK) {
                return std::optional(std::move(*chunk));
            }
            const ErrorCode chunk_error =
                chunk ? FromInt(chunk->error_code) : ErrorCode::RPC_FAIL;
            const bool transient = chunk_error == ErrorCode::RPC_FAIL ||
                                   chunk_error == ErrorCode::INTERNAL_ERROR;
            if (!transient || attempt == SNAPSHOT_CHUNK_MAX_RETRIES) {
                result = chunk_error;
                VLOG(1) << "Standby snapshot: GetSnapshotChunk failed"
                        << ", endpoint=" << endpoint
                        << ", session_id=" << session_id
                        << ", object_offset=" << object_offset
                        << ", client_offset=" << client_offset
                        << ", error=" << ToString(result)
                        << ", attempts=" << attempt + 1;
                return std::nullopt;
            }
            ++chunk_retries;
            const auto backoff =
                std::min(SNAPSHOT_CHUNK_RETRY_INITIAL_BACKOFF * (1 << attempt),
                         SNAPSHOT_CHUNK_RETRY_MAX_BACKOFF);
            VLOG(2) << "Standby snapshot: GetSnapshotChunk retrying"
                    << ", endpoint=" << endpoint
                    << ", session_id=" << session_id
                    << ", object_offset=" << object_offset
                    << ", client_offset=" << client_offset
                    << ", error=" << ToString(chunk_error)
                    << ", retry=" << attempt + 1 << "/"
                    << SNAPSHOT_CHUNK_MAX_RETRIES
                    << ", backoff_ms=" << backoff.count();
            std::this_thread::sleep_for(backoff);
            if (chunk_error == ErrorCode::RPC_FAIL) {
                reconnect_snapshot_client();
            }
        }
        return std::nullopt;
    };
    while (true) {
        StandbySnapshotChunkRequest request;
        request.session_id = session_id;
        request.object_offset = object_offset;
        request.client_offset = client_offset;
        request.limit = chunk_size;
        auto chunk = fetch_chunk_with_retry(request);
        if (!chunk) {
            break;
        }
        for (const auto& record : chunk->clients) {
            target->register_client(record.client_id, record.info.ip_address,
                                    record.info.rpc_port, record.info.segments);
        }
        for (const auto& record : chunk->objects) {
            target->restore_route(record.key, record.route);
        }
        object_offset = chunk->next_object_offset;
        client_offset = chunk->next_client_offset;
        ++chunk_count;
        if (chunk->done || chunk_count % 100 == 0) {
            VLOG(1) << "Standby snapshot: bootstrap progress"
                    << ", endpoint=" << endpoint
                    << ", session_id=" << session_id
                    << ", objects=" << object_offset << "/"
                    << begin->object_count << ", clients=" << client_offset
                    << "/" << begin->client_count;
        }
        if (chunk->done) {
            baseline_sequence_id = begin->baseline_sequence_id;
            break;
        }
    }

    if (result != ErrorCode::OK) {
        VLOG(1) << "Standby snapshot: bootstrap failed"
                << ", endpoint=" << endpoint << ", session_id=" << session_id
                << ", object_offset=" << object_offset
                << ", client_offset=" << client_offset
                << ", chunk_retries=" << chunk_retries
                << ", error=" << ToString(result);
        target->remove_all_metadata();
    } else {
        const auto elapsed =
            std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - started_at);
        LOG(INFO) << "Standby snapshot: bootstrap completed"
                  << ", endpoint=" << endpoint << ", session_id=" << session_id
                  << ", baseline_sequence_id=" << baseline_sequence_id
                  << ", chunks=" << chunk_count
                  << ", chunk_retries=" << chunk_retries
                  << ", elapsed_ms=" << elapsed.count();
    }

    // EndSnapshot is best-effort; the server-side cleanup_loop_ removes idle
    // sessions by timeout if this cleanup RPC fails.
    auto end = async_simple::coro::syncAwait(
        client.call_for<&P2PStandbySnapshotService::end_snapshot>(
            std::chrono::seconds(5), EndStandbySnapshotRequest{session_id}));
    const ErrorCode end_result = end ? FromInt(*end) : ErrorCode::RPC_FAIL;
    if (end_result != ErrorCode::OK) {
        LOG_EVERY_N(WARNING, 50)
            << "Standby snapshot: EndSnapshot RPC failed"
            << ", endpoint=" << endpoint << ", session_id=" << session_id
            << ", error=" << ToString(end_result);
    }
    return result;
}

#ifdef STORE_USE_REDIS
namespace {

std::string SerializeMasterRegistryEntry(
    const RedisMasterRegistryEntry& entry) {
    return entry.master_endpoint + "\n" + entry.snapshot_endpoint + "\n" +
           entry.role + "\n" + (entry.snapshot_ready ? "1" : "0") + "\n" +
           std::to_string(entry.applied_sequence_id);
}

bool ParseMasterRegistryEntry(const std::string& instance_id,
                              const std::string& value,
                              RedisMasterRegistryEntry& entry) {
    std::vector<std::string> fields;
    size_t begin = 0;
    while (true) {
        const auto separator = value.find('\n', begin);
        if (separator == std::string::npos) {
            fields.emplace_back(value.substr(begin));
            break;
        }
        fields.emplace_back(value.substr(begin, separator - begin));
        begin = separator + 1;
    }
    if ((fields.size() != 4 && fields.size() != 5) ||
        (fields[3] != "0" && fields[3] != "1")) {
        LOG(WARNING) << "Redis Master registry entry has invalid metadata"
                     << ", instance_id=" << instance_id
                     << ", field_count=" << fields.size()
                     << ", snapshot_ready_field="
                     << (fields.size() > 3 ? fields[3] : "");
        return false;
    }
    uint64_t applied_sequence_id = 0;
    if (fields.size() == 5) {
        const auto [end, error] = std::from_chars(
            fields[4].data(), fields[4].data() + fields[4].size(),
            applied_sequence_id);
        if (error != std::errc() ||
            end != fields[4].data() + fields[4].size()) {
            LOG(WARNING)
                << "Redis Master registry entry has invalid applied sequence"
                << ", instance_id=" << instance_id
                << ", applied_sequence_id_field=" << fields[4];
            return false;
        }
    }
    entry.instance_id = instance_id;
    entry.master_endpoint = std::move(fields[0]);
    entry.snapshot_endpoint = std::move(fields[1]);
    entry.role = std::move(fields[2]);
    entry.snapshot_ready = fields[3] == "1";
    entry.applied_sequence_id = applied_sequence_id;
    return true;
}

}  // namespace

RedisMasterRegistry::RedisMasterRegistry(std::string cluster_id,
                                         std::string redis_endpoint,
                                         std::string username,
                                         std::string password, int db_index)
    : heartbeat_key_("mooncake:{" + cluster_id + "}:masters:heartbeat"),
      metadata_key_("mooncake:{" + cluster_id + "}:masters:metadata"),
      redis_endpoint_(std::move(redis_endpoint)),
      username_(std::move(username)),
      password_(std::move(password)),
      db_index_(db_index) {}

ErrorCode RedisMasterRegistry::refresh(const RedisMasterRegistryEntry& entry) {
    if (entry.instance_id.empty() || entry.master_endpoint.empty()) {
        LOG(ERROR) << "Redis Master registry refresh got invalid entry"
                   << ", instance_id=" << entry.instance_id
                   << ", master_endpoint=" << entry.master_endpoint
                   << ", snapshot_endpoint=" << entry.snapshot_endpoint
                   << ", role=" << entry.role;
        return ErrorCode::INVALID_PARAMS;
    }
    std::unique_ptr<redisContext, decltype(&redisFree)> ctx(
        redis_util::CreateConnection(redis_endpoint_, username_, password_,
                                     db_index_),
        &redisFree);
    if (!ctx) {
        LOG(ERROR) << "Redis Master registry refresh failed to connect"
                   << ", instance_id=" << entry.instance_id
                   << ", role=" << entry.role;
        return ErrorCode::INTERNAL_ERROR;
    }
    const auto now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                            std::chrono::system_clock::now().time_since_epoch())
                            .count();
    const std::string metadata = SerializeMasterRegistryEntry(entry);
    static constexpr const char* REFRESH_SCRIPT =
        "redis.call('HSET', KEYS[2], ARGV[1], ARGV[3]); "
        "redis.call('ZADD', KEYS[1], ARGV[2], ARGV[1]); "
        "return 1";
    RedisReplyPtr reply((redisReply*)redisCommand(
        ctx.get(), "EVAL %s 2 %b %b %b %lld %b", REFRESH_SCRIPT,
        heartbeat_key_.data(), heartbeat_key_.size(), metadata_key_.data(),
        metadata_key_.size(), entry.instance_id.data(),
        entry.instance_id.size(), static_cast<long long>(now_ms),
        metadata.data(), metadata.size()));
    if (!reply || reply->type == REDIS_REPLY_ERROR) {
        LOG_EVERY_N(WARNING, 30)
            << "Redis Master registry refresh failed"
            << ", instance_id=" << entry.instance_id << ", role=" << entry.role
            << ", error="
            << redis_util::FormatCommandError(ctx.get(), reply.get());
        return ErrorCode::INTERNAL_ERROR;
    }
    return ErrorCode::OK;
}

ErrorCode RedisMasterRegistry::remove(const std::string& instance_id) {
    if (instance_id.empty()) {
        LOG(ERROR) << "Redis Master registry remove got empty instance_id";
        return ErrorCode::INVALID_PARAMS;
    }
    std::unique_ptr<redisContext, decltype(&redisFree)> ctx(
        redis_util::CreateConnection(redis_endpoint_, username_, password_,
                                     db_index_),
        &redisFree);
    if (!ctx) {
        LOG(ERROR) << "Redis Master registry remove failed to connect"
                   << ", instance_id=" << instance_id;
        return ErrorCode::INTERNAL_ERROR;
    }
    static constexpr const char* REMOVE_SCRIPT =
        "redis.call('ZREM', KEYS[1], ARGV[1]); "
        "redis.call('HDEL', KEYS[2], ARGV[1]); "
        "return 1";
    RedisReplyPtr reply((redisReply*)redisCommand(
        ctx.get(), "EVAL %s 2 %b %b %b", REMOVE_SCRIPT, heartbeat_key_.data(),
        heartbeat_key_.size(), metadata_key_.data(), metadata_key_.size(),
        instance_id.data(), instance_id.size()));
    if (!reply || reply->type == REDIS_REPLY_ERROR) {
        LOG(ERROR) << "Redis Master registry remove failed"
                   << ", instance_id=" << instance_id << ", error="
                   << redis_util::FormatCommandError(ctx.get(), reply.get());
        return ErrorCode::INTERNAL_ERROR;
    }
    return ErrorCode::OK;
}

ErrorCode RedisMasterRegistry::discover_alive(
    std::chrono::seconds ttl, std::vector<RedisMasterRegistryEntry>& entries) {
    entries.clear();
    std::unique_ptr<redisContext, decltype(&redisFree)> ctx(
        redis_util::CreateConnection(redis_endpoint_, username_, password_,
                                     db_index_),
        &redisFree);
    if (!ctx) {
        LOG_EVERY_N(WARNING, 50)
            << "Redis Master registry discover failed to connect"
            << ", ttl_sec=" << ttl.count();
        return ErrorCode::INTERNAL_ERROR;
    }
    const auto cutoff_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch() - ttl)
            .count();
    // Entries exactly at cutoff are conservatively treated as stale.
    static constexpr const char* DISCOVER_SCRIPT =
        "local stale = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1]); "
        "for _, id in ipairs(stale) do redis.call('HDEL', KEYS[2], id); end; "
        "redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', ARGV[1]); "
        "local alive = redis.call('ZRANGEBYSCORE', KEYS[1], ARGV[1], '+inf'); "
        "local result = {}; "
        "for _, id in ipairs(alive) do "
        "local metadata = redis.call('HGET', KEYS[2], id); "
        "if metadata then table.insert(result, id); "
        "table.insert(result, metadata); end; end; "
        "return result";
    RedisReplyPtr reply((redisReply*)redisCommand(
        ctx.get(), "EVAL %s 2 %b %b %lld", DISCOVER_SCRIPT,
        heartbeat_key_.data(), heartbeat_key_.size(), metadata_key_.data(),
        metadata_key_.size(), static_cast<long long>(cutoff_ms)));
    if (!reply || reply->type == REDIS_REPLY_ERROR) {
        LOG_EVERY_N(WARNING, 50)
            << "Redis Master registry discover failed"
            << ", ttl_sec=" << ttl.count() << ", error="
            << redis_util::FormatCommandError(ctx.get(), reply.get());
        return ErrorCode::INTERNAL_ERROR;
    }
    if (reply->type != REDIS_REPLY_ARRAY || reply->elements % 2 != 0) {
        LOG_EVERY_N(WARNING, 50)
            << "Redis Master registry discover got invalid Redis reply"
            << ", reply_type=" << reply->type
            << ", element_count=" << reply->elements;
        return ErrorCode::INTERNAL_ERROR;
    }
    for (size_t i = 0; i < reply->elements; i += 2) {
        auto* id = reply->element[i];
        auto* metadata = reply->element[i + 1];
        if (!id || id->type != REDIS_REPLY_STRING || !metadata ||
            metadata->type != REDIS_REPLY_STRING) {
            continue;
        }
        RedisMasterRegistryEntry entry;
        if (ParseMasterRegistryEntry(std::string(id->str, id->len),
                                     std::string(metadata->str, metadata->len),
                                     entry)) {
            entries.push_back(std::move(entry));
        }
    }
    return ErrorCode::OK;
}

RedisMasterRegistryHeartbeat::RedisMasterRegistryHeartbeat(
    std::unique_ptr<RedisMasterRegistry> registry,
    RedisMasterRegistryEntry entry, std::chrono::seconds interval)
    : registry_(std::move(registry)),
      entry_(std::move(entry)),
      interval_(interval) {}

RedisMasterRegistryHeartbeat::~RedisMasterRegistryHeartbeat() { stop(); }

ErrorCode RedisMasterRegistryHeartbeat::start() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (thread_.joinable()) {
        return ErrorCode::OK;
    }
    stopping_ = false;
    auto err = registry_->refresh(entry_);
    HAStatusManager::instance().record_registry_heartbeat(
        err,
        err == ErrorCode::OK
            ? ""
            : "Redis registry initial registration failed: " + ToString(err));
    thread_ = std::thread(&RedisMasterRegistryHeartbeat::run_, this);
    if (err == ErrorCode::OK) {
        LOG(INFO) << "Redis Master registered"
                  << ", instance_id=" << entry_.instance_id
                  << ", master_endpoint=" << entry_.master_endpoint
                  << ", snapshot_endpoint=" << entry_.snapshot_endpoint
                  << ", role=" << entry_.role;
    } else {
        LOG(ERROR) << "Redis Master initial registration failed"
                   << ", instance_id=" << entry_.instance_id
                   << ", master_endpoint=" << entry_.master_endpoint
                   << ", snapshot_endpoint=" << entry_.snapshot_endpoint
                   << ", role=" << entry_.role << ", error=" << ToString(err);
    }
    return err;
}

void RedisMasterRegistryHeartbeat::update_role(std::string role,
                                               bool snapshot_ready) {
    std::lock_guard<std::mutex> lock(mutex_);
    entry_.role = std::move(role);
    entry_.snapshot_ready = snapshot_ready;
    refresh_requested_ = true;
    cv_.notify_all();
}

void RedisMasterRegistryHeartbeat::set_standby_providers(
    std::function<uint64_t()> applied_sequence_provider,
    std::function<bool()> snapshot_ready_provider) {
    std::unique_lock<std::mutex> lock(mutex_);
    applied_sequence_provider_ = std::move(applied_sequence_provider);
    snapshot_ready_provider_ = std::move(snapshot_ready_provider);
    refresh_requested_ = true;
    cv_.notify_all();
    cv_.wait(lock, [this] { return provider_in_flight_ == 0; });
}

void RedisMasterRegistryHeartbeat::set_applied_sequence_provider(
    std::function<uint64_t()> provider) {
    std::unique_lock<std::mutex> lock(mutex_);
    applied_sequence_provider_ = std::move(provider);
    refresh_requested_ = true;
    cv_.notify_all();
    cv_.wait(lock, [this] { return provider_in_flight_ == 0; });
}

void RedisMasterRegistryHeartbeat::set_snapshot_ready_provider(
    std::function<bool()> provider) {
    std::unique_lock<std::mutex> lock(mutex_);
    snapshot_ready_provider_ = std::move(provider);
    refresh_requested_ = true;
    cv_.notify_all();
    cv_.wait(lock, [this] { return provider_in_flight_ == 0; });
}

void RedisMasterRegistryHeartbeat::clear_standby_providers() {
    set_standby_providers({}, {});
}

void RedisMasterRegistryHeartbeat::stop() {
    std::string instance_id;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!thread_.joinable()) {
            return;
        }
        stopping_ = true;
        instance_id = entry_.instance_id;
    }
    cv_.notify_all();
    thread_.join();
    const auto result = registry_->remove(instance_id);
    if (result != ErrorCode::OK) {
        LOG(ERROR)
            << "Failed to remove master heartbeat registration, instance_id="
            << instance_id << ", error=" << result;
    }
}

void RedisMasterRegistryHeartbeat::run_() {
    std::unique_lock<std::mutex> lock(mutex_);
    while (!stopping_) {
        cv_.wait_for(lock, interval_,
                     [this] { return stopping_ || refresh_requested_; });
        if (stopping_) {
            break;
        }
        refresh_requested_ = false;

        auto entry = entry_;
        std::function<uint64_t()> applied_sequence_provider;
        std::function<bool()> snapshot_ready_provider;
        applied_sequence_provider = applied_sequence_provider_;
        if (entry.role == "standby") {
            snapshot_ready_provider = snapshot_ready_provider_;
        } else {
            entry.snapshot_ready = false;
        }
        bool has_provider =
            applied_sequence_provider || snapshot_ready_provider;
        if (has_provider) {
            ++provider_in_flight_;
        }

        lock.unlock();
        if (applied_sequence_provider) {
            entry.applied_sequence_id = applied_sequence_provider();
        }
        if (snapshot_ready_provider) {
            entry.snapshot_ready = snapshot_ready_provider();
        }
        lock.lock();

        if (has_provider) {
            --provider_in_flight_;
            cv_.notify_all();
        }
        if (stopping_) {
            break;
        }
        if (refresh_requested_) {
            continue;
        }
        entry_ = entry;

        lock.unlock();
        const auto refresh_result = registry_->refresh(entry);
        HAStatusManager::instance().record_registry_heartbeat(
            refresh_result, refresh_result == ErrorCode::OK
                                ? ""
                                : "Redis registry heartbeat refresh failed: " +
                                      ToString(refresh_result));
        lock.lock();
    }
}
#endif

}  // namespace mooncake
