#include <async_simple/coro/SyncAwait.h>
#include <csignal>
#include <ylt/easylog/record.hpp>
#include <ylt/coro_rpc/coro_rpc_client.hpp>

#include <sys/mman.h>  // For shm_open, mmap, munmap
#include <sys/stat.h>  // For S_IRUSR, S_IWUSR
#include <fcntl.h>     // For O_CREAT, O_RDWR
#include <unistd.h>    // For ftruncate, close, shm_unlink
#include <chrono>
#include <cstdlib>
#include <utility>

#include "client/p2p_real_client.h"
#include "client/p2p_dummy_client.h"
#include "client/p2p_uds_transport.h"
#include "common.h"
#include "common/utils.h"
#include "common/result.h"
#include "common/scoped_vlog_timer.h"
#include "common/types.h"
#include "default_config.h"

namespace mooncake {

namespace {
using RpcPool = coro_io::client_pool<coro_rpc::coro_rpc_client>;

// Setup, heartbeat and teardown must work even when disconnected.
template <auto ServiceMethod, typename ReturnType, typename... Args>
tl::expected<ReturnType, ErrorCode> invoke_rpc_via(
    const std::shared_ptr<RpcPool>& pool, Args&&... args) {
    if (!pool) {
        LOG(ERROR) << "Dummy Client has no RPC connection pool";
        return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }

    return async_simple::coro::syncAwait(
        [&]() -> async_simple::coro::Lazy<tl::expected<ReturnType, ErrorCode>> {
            auto ret = co_await pool->send_request(
                [&](coro_io::client_reuse_hint,
                    coro_rpc::coro_rpc_client& client) {
                    return client.send_request<ServiceMethod>(
                        std::forward<Args>(args)...);
                });
            if (!ret.has_value()) {
                LOG(ERROR) << "Dummy Client not available";
                co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
            }
            auto result = co_await std::move(ret.value());
            if (!result) {
                LOG(ERROR) << "RPC call failed: " << result.error().msg;
                co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
            }
            co_return std::move(result->result());
        }());
}

}  // namespace

template <auto ServiceMethod, typename ReturnType, typename... Args>
tl::expected<ReturnType, ErrorCode> DummyClient::invoke_rpc(Args&&... args) {
    if (!connected_) {
        LOG(ERROR) << "Dummy Client not connected";
        return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    return invoke_rpc_via<ServiceMethod, ReturnType>(
        client_accessor_.GetClientPool(), std::forward<Args>(args)...);
}

template <auto ServiceMethod, typename ResultType, typename... Args>
std::vector<tl::expected<ResultType, ErrorCode>> DummyClient::invoke_batch_rpc(
    size_t input_size, Args&&... args) {
    auto pool = client_accessor_.GetClientPool();
    if (!pool || !connected_) {
        LOG(ERROR) << "Dummy Client not connected";
        std::vector<tl::expected<ResultType, ErrorCode>> error_results;
        error_results.reserve(input_size);
        for (size_t i = 0; i < input_size; ++i) {
            error_results.emplace_back(
                tl::make_unexpected(ErrorCode::RPC_FAIL));
        }
        return error_results;
    }

    return async_simple::coro::syncAwait(
        [&]() -> async_simple::coro::Lazy<
                  std::vector<tl::expected<ResultType, ErrorCode>>> {
            auto ret = co_await pool->send_request(
                [&](coro_io::client_reuse_hint,
                    coro_rpc::coro_rpc_client& client) {
                    return client.send_request<ServiceMethod>(
                        std::forward<Args>(args)...);
                });
            if (!ret.has_value()) {
                LOG(ERROR) << "Dummy Client not available";
                co_return std::vector<tl::expected<ResultType, ErrorCode>>(
                    input_size, tl::make_unexpected(ErrorCode::RPC_FAIL));
            }
            auto result = co_await std::move(ret.value());
            if (!result) {
                LOG(ERROR) << "Batch RPC call failed: " << result.error().msg;
                std::vector<tl::expected<ResultType, ErrorCode>> error_results;
                error_results.reserve(input_size);
                for (size_t i = 0; i < input_size; ++i) {
                    error_results.emplace_back(
                        tl::make_unexpected(ErrorCode::RPC_FAIL));
                }
                co_return error_results;
            }
            co_return std::move(result->result());
        }());
}

DummyClient::DummyClient() : client_id_(generate_uuid()) {
    // Initialize logging severity (leave as before)
    mooncake::init_ylt_log_level();
    // Initialize client pools
    coro_io::client_pool<coro_rpc::coro_rpc_client>::pool_config pool_conf{};
    client_pools_ =
        std::make_shared<coro_io::client_pools<coro_rpc::coro_rpc_client>>(
            pool_conf);
}

DummyClient::~DummyClient() { tearDownAll(); }

ErrorCode DummyClient::connect(const std::string& server_address) {
    ScopedVLogTimer timer(1, "DummyClient::Connect");
    timer.LogRequest("real_client_addr=", server_address);

    MutexLocker lock(&connect_mutex_);
    if (client_addr_param_ != server_address) {
        // WARNING: The existing client pool cannot be erased. So if there are a
        // lot of different addresses, there will be resource leak problems.
        auto client_pool = client_pools_->at(server_address);
        client_accessor_.SetClientPool(client_pool);
        client_addr_param_ = server_address;
    }
    auto pool = client_accessor_.GetClientPool();
    auto result =
        invoke_rpc_via<&RealClient::service_ready_internal, DeploymentMode>(
            pool);
    if (!result.has_value()) {
        timer.LogResponse("error_code=", result.error());
        return result.error();
    }
    if (result.value() != DeploymentMode::P2P) {
        LOG(ERROR) << "Dummy and Real must use the same client architecture";
        connected_ = false;
        return ErrorCode::INVALID_PARAMS;
    }
    deployment_mode_ = result.value();
    timer.LogResponse("error_code=", ErrorCode::OK);
    connected_ = true;
    return ErrorCode::OK;
}

int DummyClient::register_shm_via_ipc(const ShmHelper::ShmSegment* shm,
                                      bool is_local) {
    if (shm->fd < 0) {
        LOG(ERROR) << "Invalid shm_fd during IPC registration";
        return -1;
    }

    auto connection = p2p_uds::Connect(ipc_socket_path_);
    if (connection.Fd() < 0) return -1;

    ShmRegisterRequest req;
    req.client_id_first = client_id_.first;
    req.client_id_second = client_id_.second;
    req.dummy_base_addr = reinterpret_cast<uintptr_t>(shm->base_addr);
    req.shm_size = shm->requested_size;
    req.is_local_buffer = is_local;

    int status = -1;
    if (!connection.SendRegistration(shm->fd, req) ||
        !connection.ReceiveStatus(status)) {
        return -1;
    }

    if (status != 0) {
        LOG(ERROR) << "RealClient failed to map shared memory, error code: "
                   << status;
        return -1;
    }

    LOG(INFO) << "Successfully registered SHM via IPC, base: "
              << shm->base_addr;
    return 0;
}

int DummyClient::setup(DummyClientConfig& config) {
    if (is_initialized()) {
        LOG(ERROR) << "DummyClient is already initialized";
        return -1;
    }
    ErrorCode err = connect(config.real_client_addr);
    if (err != ErrorCode::OK) {
        LOG(ERROR) << "Failed to connect to real client";
        connected_ = false;
        deployment_mode_ = DeploymentMode::UNKNOWN;
        return -1;
    }

    ipc_socket_path_ = config.ipc_socket_path;
    shm_helper_ = ShmHelper::getInstance();
    std::shared_ptr<ShmHelper::ShmSegment> local_buffer_shm;
    if (config.local_buffer_size > 0) {
        void* base_addr = nullptr;
        try {
            base_addr = shm_helper_->allocate(config.local_buffer_size);
        } catch (const std::exception& e) {
            LOG(ERROR) << "Failed to allocate shared memory: " << e.what();
            connected_ = false;
            deployment_mode_ = DeploymentMode::UNKNOWN;
            return -1;
        }

        // Attempt registration for the primary segment.
        local_buffer_shm = shm_helper_->get_shm(base_addr);
        if (!local_buffer_shm) {
            LOG(ERROR) << "Failed to get shm segment for base address";
            shm_helper_->free(base_addr);
            connected_ = false;
            deployment_mode_ = DeploymentMode::UNKNOWN;
            return -1;
        }

        if (register_shm_via_ipc(local_buffer_shm.get(), true) != 0) {
            LOG(ERROR) << "Failed to register SHM via IPC";
            // A lost IPC reply can leave a mapping on Real despite a failed
            // call.
            if (unregister_shm() != 0) {
                LOG(ERROR)
                    << "Failed to roll back RealClient mappings after setup";
            }
            shm_helper_->free(local_buffer_shm->base_addr);
            connected_ = false;
            deployment_mode_ = DeploymentMode::UNKNOWN;
            return -1;
        }
        local_buffer_shm->is_local = true;
        shm_helper_->set_registered(local_buffer_shm, true);
    }

    ping_running_ = true;
    try {
        if (config.dummy_heartbeat_rpc_port == 0) {
            heartbeat_pool_ = client_accessor_.GetClientPool();
        } else {
            const auto address = buildHostNameWithPort(
                getHostNameWithoutPort(config.real_client_addr),
                config.dummy_heartbeat_rpc_port);
            heartbeat_pool_ = RpcPool::create(address);
        }
        ping_thread_ = std::thread([this] { ping_thread_main(); });
    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to start Dummy heartbeat: " << e.what();
        if (tearDownAll() != 0) {
            LOG(ERROR) << "Failed to roll back Dummy heartbeat startup";
        }
        if (local_buffer_shm) {
            shm_helper_->set_registered(local_buffer_shm, false);
            shm_helper_->free(local_buffer_shm->base_addr);
        }
        return -1;
    }
    return 0;
}

int DummyClient::tearDownAll() {
    // Stop and join the heartbeat before unmapping so it cannot re-register
    // SHM.
    if (!ping_running_.exchange(false)) {
        return 0;
    }
    if (ping_thread_.joinable()) {
        ping_thread_.join();
    }
    heartbeat_pool_.reset();
    connected_ = false;
    deployment_mode_ = DeploymentMode::UNKNOWN;

    return static_cast<int>(unregister_shm());
}

int64_t DummyClient::unregister_shm() {
    std::lock_guard lock(shm_mutex_);
    auto result = invoke_rpc_via<&RealClient::unmap_shm_internal, void>(
        client_accessor_.GetClientPool(), client_id_);
    if (!result) {
        LOG(ERROR) << "Failed to unmap DummyClient SHM: " << result.error();
    }
    return to_py_ret(result);
}

// Dummy only register buffer within the shared memory region
int DummyClient::register_buffer(void* buffer, size_t size) {
    std::lock_guard lock(shm_mutex_);
    if (!is_initialized() || buffer == nullptr) {
        LOG(ERROR) << "DummyClient is uninitialized or buffer is null";
        return -1;
    }
    // Find which shm this buffer belongs to
    auto shm = shm_helper_->get_shm(buffer);
    if (!shm) {
        LOG(ERROR) << "Buffer is not in any registered shared memory";
        return -1;
    }
    // Both exact lengths identify the same segment. IPC always sends the
    // original request, even when the caller supplied the padded length.
    if (buffer != shm->base_addr ||
        (size != shm->requested_size && size != shm->size)) {
        LOG(ERROR) << "Invalid SHM registration, addr=" << buffer
                   << ", base=" << shm->base_addr << ", size=" << size
                   << ", requested_size=" << shm->requested_size
                   << ", mapped_size=" << shm->size;
        return -1;
    }

    // If this shm is not registered with RealClient yet, do it now
    if (!shm->registered) {
        if (register_shm_via_ipc(shm.get(), shm->is_local) != 0) {
            LOG(ERROR) << "Failed to implicitly register new SHM via IPC";
            return -1;
        }
        shm_helper_->set_registered(shm, true);
    }

    return 0;
}

int DummyClient::unregister_buffer(void* buffer) {
    std::lock_guard lock(shm_mutex_);
    if (!is_initialized() || buffer == nullptr) {
        LOG(ERROR) << "DummyClient is uninitialized or buffer is null";
        return -1;
    }

    auto shm = shm_helper_->get_shm(buffer);
    if (!shm) {
        LOG(ERROR) << "Buffer is not in any registered shared memory";
        return -1;
    }
    if (!shm->registered) {
        LOG(ERROR) << "Buffer is not registered with RealClient";
        return -1;
    }
    if (buffer != shm->base_addr) {
        LOG(ERROR) << "Invalid buffer address for unregistration";
        return -1;
    }
    auto ret = invoke_rpc<&RealClient::unregister_shm_buffer_internal, void>(
        reinterpret_cast<uint64_t>(buffer), client_id_);
    // Real owns cleanup after detachment (INTERNAL_ERROR) or has no such
    // mapping (INVALID_PARAMS). An unconfirmed RPC must remain retryable.
    if (ret || ret.error() == ErrorCode::INTERNAL_ERROR ||
        ret.error() == ErrorCode::INVALID_PARAMS) {
        shm_helper_->set_registered(shm, false);
    }
    if (!ret) {
        LOG(ERROR) << "Failed to unregister SHM, addr=" << buffer
                   << ", error=" << ret.error();
    }
    return to_py_ret(ret);
}

uint64_t DummyClient::alloc_from_mem_pool(size_t size) {
    if (!is_initialized()) {
        LOG(ERROR) << "Cannot allocate shared memory before DummyClient setup";
        return 0;
    }
    try {
        void* addr = shm_helper_->allocate(size);
        return reinterpret_cast<uint64_t>(addr);
    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to allocate from mem pool: " << e.what();
        return 0;
    }
}

int DummyClient::put(const std::string& key, std::span<const char> value,
                     const std::optional<WriteConfig>& config) {
    return to_py_ret(invoke_rpc<&RealClient::put_dummy_helper, void>(
        key, value, config, client_id_));
}

int DummyClient::put_batch(const std::vector<std::string>& keys,
                           const std::vector<std::span<const char>>& values,
                           const std::optional<WriteConfig>& config) {
    return to_py_ret(invoke_rpc<&RealClient::put_batch_dummy_helper, void>(
        keys, values, config, client_id_));
}

int DummyClient::put_parts(const std::string& key,
                           std::vector<std::span<const char>> values,
                           const std::optional<WriteConfig>& config) {
    return to_py_ret(invoke_rpc<&RealClient::put_parts_dummy_helper, void>(
        key, values, config, client_id_));
}

int DummyClient::remove(const std::string& key, bool force) {
    return to_py_ret(
        invoke_rpc<&RealClient::remove_internal, void>(key, force));
}

long DummyClient::removeByRegex(const std::string& str, bool force) {
    return to_py_ret(
        invoke_rpc<&RealClient::removeByRegex_internal, long>(str, force));
}

long DummyClient::removeAll(bool force) {
    return to_py_ret(
        invoke_rpc<&RealClient::removeAll_internal, int64_t>(force));
}

long DummyClient::removeAllLocal() {
    return to_py_ret(
        invoke_rpc<&RealClient::removeAllLocal_internal, int64_t>());
}

int DummyClient::removeLocal(const std::string& key) {
    return to_py_ret(invoke_rpc<&RealClient::removeLocal_internal, void>(key));
}

int DummyClient::isExist(const std::string& key) {
    auto result = invoke_rpc<&RealClient::isExist_internal, bool>(key);

    if (result.has_value()) {
        return *result ? 1 : 0;  // 1 if exists, 0 if not
    } else {
        return toInt(result.error());
    }
}

std::vector<int> DummyClient::batchIsExist(
    const std::vector<std::string>& keys) {
    auto internal_results =
        invoke_batch_rpc<&RealClient::batchIsExist_internal, bool>(keys.size(),
                                                                   keys);
    std::vector<int> results;
    results.reserve(internal_results.size());

    for (const auto& result : internal_results) {
        if (result.has_value()) {
            results.push_back(result.value() ? 1 : 0);
        } else {
            LOG(ERROR) << "Batch isExist failed: " << toString(result.error());
            results.push_back(-1);
        }
    }

    return results;
}

int64_t DummyClient::getSize(const std::string& key) {
    return to_py_ret(invoke_rpc<&RealClient::getSize_internal, int64_t>(key));
}

std::shared_ptr<BufferHandle> DummyClient::get_buffer(
    const std::string& key, const std::optional<ReadConfig>& config) {
    // Dummy client does not use BufferHandle, so we return nullptr
    return nullptr;
}

tl::expected<std::string, ErrorCode> DummyClient::get(
    const std::string& key, const std::optional<ReadConfig>& config) {
    return invoke_rpc<&RealClient::get_dummy_helper, std::string>(key, config,
                                                                  client_id_);
}

std::vector<tl::expected<std::string, ErrorCode>> DummyClient::get_batch(
    const std::vector<std::string>& keys,
    const std::optional<ReadConfig>& config) {
    if (keys.empty()) return {};
    return invoke_batch_rpc<&RealClient::get_batch_dummy_helper, std::string>(
        keys.size(), keys, config, client_id_);
}

// TODO(v6 S3-20): Evaluate owning buffer handles for Dummy batch reads.
std::vector<std::shared_ptr<BufferHandle>> DummyClient::batch_get_buffer(
    const std::vector<std::string>& keys,
    const std::optional<ReadConfig>& config) {
    return std::vector<std::shared_ptr<BufferHandle>>();
}

int64_t DummyClient::get_into(const std::string& key, void* buffer, size_t size,
                              const std::optional<ReadConfig>& config) {
    auto results = batch_get_into({key}, {buffer}, {size}, config);
    if (results.size() != 1) {
        LOG(ERROR) << "Unexpected get_into result count, key=" << key
                   << ", count=" << results.size();
        return toInt(ErrorCode::RPC_FAIL);
    }

    const int64_t bytes_read = results.front();
    if (std::cmp_greater(bytes_read, size)) {
        LOG(ERROR) << "get_into result exceeds capacity, key=" << key
                   << ", bytes_read=" << bytes_read << ", capacity=" << size;
        return toInt(ErrorCode::RPC_FAIL);
    }
    return bytes_read;
}

std::string DummyClient::get_hostname() const {
    // Dummy client does not have a hostname
    return "";
}

// ATTENTION:
// A RealClient RPC timeout may leave TE transfers reading these SHM buffers.
// There is currently no TE cancel API; safe buffer reuse after a timeout
// remains unresolved and needs a future fix.
std::vector<int> DummyClient::batch_put_from(
    const std::vector<std::string>& keys, const std::vector<void*>& buffer_ptrs,
    const std::vector<size_t>& sizes,
    const std::optional<WriteConfig>& config) {
    std::vector<uint64_t> buffers;
    for (auto ptr : buffer_ptrs) {
        buffers.push_back(reinterpret_cast<uint64_t>(ptr));
    }
    auto internal_results =
        invoke_batch_rpc<&RealClient::batch_put_from_dummy_helper, void>(
            keys.size(), keys, buffers, sizes, config, client_id_);
    std::vector<int> results;
    results.reserve(internal_results.size());

    for (const auto& result : internal_results) {
        results.push_back(to_py_ret(result));
    }

    return results;
}

int DummyClient::put_from(const std::string& key, void* buffer, size_t size,
                          const std::optional<WriteConfig>& config) {
    if (size == 0) {
        LOG(ERROR) << "Empty put_from buffer, key=" << key;
        return toInt(ErrorCode::INVALID_PARAMS);
    }

    auto results = batch_put_from({key}, {buffer}, {size}, config);
    if (results.size() != 1) {
        LOG(ERROR) << "Unexpected put_from result count, key=" << key
                   << ", count=" << results.size();
    }
    return results.empty() ? -1 : results[0];
}

// ATTENTION:
// A RealClient RPC timeout may leave TE transfers writing these SHM buffers.
// There is currently no TE cancellation API; safe buffer reuse after a timeout
// remains unresolved and needs a future fix.
std::vector<int64_t> DummyClient::batch_get_into(
    const std::vector<std::string>& keys, const std::vector<void*>& buffer_ptrs,
    const std::vector<size_t>& sizes, const std::optional<ReadConfig>& config) {
    std::vector<uint64_t> buffers;
    for (auto ptr : buffer_ptrs) {
        buffers.push_back(reinterpret_cast<uint64_t>(ptr));
    }
    auto internal_results =
        invoke_batch_rpc<&RealClient::batch_get_into_dummy_helper, int64_t>(
            keys.size(), keys, buffers, sizes, config, client_id_);
    std::vector<int64_t> results;
    results.reserve(internal_results.size());

    for (const auto& result : internal_results) {
        results.push_back(to_py_ret(result));
    }

    return results;
}

// TODO(v6 S3-17): Evaluate Dummy writes from separate data and metadata
// buffers.
int DummyClient::put_from_with_metadata(
    const std::string& key, void* buffer, void* metadata_buffer, size_t size,
    size_t metadata_size, const std::optional<WriteConfig>& config) {
    return -1;
}

// TODO(v6 S3-18): Evaluate Dummy batch writes from multiple SHM buffers.
std::vector<int> DummyClient::batch_put_from_multi_buffers(
    const std::vector<std::string>& keys,
    const std::vector<std::vector<void*>>& all_buffer_ptrs,
    const std::vector<std::vector<size_t>>& all_sizes,
    const std::optional<WriteConfig>& config) {
    std::vector<int> vec(keys.size(), -1);
    return vec;
}

// TODO(v6 S3-19): Evaluate Dummy batch reads into multiple SHM buffers.
std::vector<int> DummyClient::batch_get_into_multi_buffers(
    const std::vector<std::string>& keys,
    const std::vector<std::vector<void*>>& all_buffer_ptrs,
    const std::vector<std::vector<size_t>>& all_sizes,
    bool aggregate_same_segment_task, const std::optional<ReadConfig>& config) {
    std::vector<int> vec(keys.size(), -1);
    return vec;
}

std::map<std::string, std::vector<ObjectDescriptor>>
DummyClient::batch_get_replica_desc(const std::vector<std::string>& keys) {
    std::map<std::string, std::vector<ObjectDescriptor>> replica_list_map = {};
    auto batch_result =
        invoke_rpc<&RealClient::batch_get_replica_desc,
                   std::map<std::string, std::vector<ObjectDescriptor>>>(keys);
    if (!batch_result.has_value()) {
        LOG(ERROR) << "Batch get replica failed."
                   << "Error is: " << toString(batch_result.error());
        return replica_list_map;
    }
    replica_list_map = std::move(batch_result.value());
    return replica_list_map;
}

std::vector<ObjectDescriptor> DummyClient::get_replica_desc(
    const std::string& key) {
    std::vector<ObjectDescriptor> replica_list = {};
    auto result = invoke_rpc<&RealClient::get_replica_desc,
                             std::vector<ObjectDescriptor>>(key);
    if (!result.has_value()) {
        LOG(ERROR) << "Get replica failed for key: " << key
                   << " with error: " << toString(result.error());
        return replica_list;
    }
    replica_list = std::move(result.value());
    return replica_list;
}

bool DummyClient::reregister_all_shms() {
    std::lock_guard lock(shm_mutex_);
    bool all_registered = true;
    for (const auto& shm_ptr : shm_helper_->get_registered_snapshot()) {
        if (register_shm_via_ipc(shm_ptr.get(), shm_ptr->is_local) != 0) {
            LOG(WARNING) << "Failed to re-register shared memory: "
                         << shm_ptr->name;
            all_registered = false;
            break;
        }
    }
    return all_registered;
}

void DummyClient::ping_thread_main() {
    const int max_ping_fail_count = 3;
    const int success_ping_interval_ms = 1000;
    const int fail_ping_interval_ms = 1000;
    const int retry_connect_interval_ms = 2000;

    int ping_fail_count = 0;

    while (ping_running_) {
        auto ping_result =
            invoke_rpc_via<&RealClient::ping, DummyHeartbeatResponse>(
                heartbeat_pool_, client_id_);
        if (!ping_result) {
            LOG(ERROR) << "RealClient heartbeat failed: "
                       << ping_result.error();
        } else if (ping_result->status != DummyClientStatus::HEALTH) {
            LOG(ERROR) << "RealClient is unavailable, status="
                       << ping_result->status;
        } else {
            const auto& resp = ping_result.value();
            const size_t registered = shm_helper_->count_registered();
            const bool needs_reregister = resp.mapped_shm_count < registered;

            if (!needs_reregister) {  // Client is healthy
                ping_fail_count = 0;
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(success_ping_interval_ms));
                continue;
            }

            LOG(WARNING) << "client_id=" << client_id_
                         << ", RealClient reachable but segments missing "
                            "(reported="
                         << resp.mapped_shm_count << ", expected=" << registered
                         << ", client_status=" << resp.status
                         << "), re-registering all shms";
            if (reregister_all_shms()) {
                ping_fail_count = 0;
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(success_ping_interval_ms));
                continue;
            }
            LOG(WARNING) << "client_id=" << client_id_
                         << ", reregister_all_shms failed, escalating";
        }

        // Ping failed or Re-registration failed
        ping_fail_count++;
        LOG(WARNING) << "Ping failed " << ping_fail_count << "/"
                     << max_ping_fail_count;

        if (ping_fail_count >= max_ping_fail_count) {
            connected_ = false;
            LOG(ERROR) << "RealClient lost, entering reconnection loop...";

            // Reconnection Loop
            while (ping_running_) {
                auto check_rpc =
                    invoke_rpc_via<&RealClient::ping, DummyHeartbeatResponse>(
                        heartbeat_pool_, client_id_);
                if (!check_rpc) {
                    LOG(ERROR) << "RealClient reconnect ping failed: "
                               << check_rpc.error();
                } else if (check_rpc->status != DummyClientStatus::HEALTH) {
                    LOG(ERROR) << "RealClient service is unavailable: "
                               << check_rpc->status;
                } else if (check_rpc->mapped_shm_count >=
                           shm_helper_->count_registered()) {
                    LOG(INFO) << "RPC connection restored";
                    ping_fail_count = 0;
                    connected_ = true;
                    break;
                } else if (!reregister_all_shms()) {
                    LOG(ERROR) << "Failed to restore RealClient SHM mappings";
                }

                LOG(WARNING) << "Reconnection attempt failed, retrying in "
                             << retry_connect_interval_ms << "ms";
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(retry_connect_interval_ms));
            }
        } else {
            std::this_thread::sleep_for(
                std::chrono::milliseconds(fail_ping_interval_ms));
        }
    }
}

}  // namespace mooncake
