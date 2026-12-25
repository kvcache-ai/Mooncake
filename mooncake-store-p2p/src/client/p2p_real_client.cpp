#include "client/p2p_real_client.h"

#include <netinet/in.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#include <numa.h>
#include <pthread.h>
#include <signal.h>
#include <thread>
#include <chrono>
#include <stop_token>

#include <dlfcn.h>  // for dlsym (Python detection)
#include <cstdlib>  // for atexit
#include <algorithm>
#include <array>
#include <cerrno>
#include <cctype>
#include <cstdint>
#include <cstring>
#include <optional>
#include <exception>
#include <utility>
#include <vector>

#include "client/p2p_uds_transport.h"
#include "client_buffer.h"
#include "common/mutex.h"
#include "client/shm_helper.h"
#include "common/types.h"
#include "common/utils.h"
#include "common/result.h"
#include "default_config.h"
#include "environ.h"

namespace mooncake {

// ============================================================================
// Resource tracking
// ============================================================================

// ResourceTracker implementation using singleton pattern
// Use a deliberately leaked heap object to avoid static destruction
// order issues with atexit/signal handlers during process teardown.
ResourceTracker& ResourceTracker::get_instance() {
    static ResourceTracker* instance = new ResourceTracker();
    return *instance;
}

ResourceTracker::ResourceTracker() {
    // In embedded environments (e.g. Python), the host runtime owns signal
    // handling.  Blocking SIGINT with pthread_sigmask (done inside
    // start_signal_thread_) would prevent Python from raising
    // KeyboardInterrupt, causing the process to hang on Ctrl-C.  Detect Python
    // at runtime via dlsym so we don't need to include <Python.h> or change any
    // public API.
    if (!dlsym(RTLD_DEFAULT, "Py_IsInitialized")) {
        // Standalone C/C++ process – install our own signal handling.
        start_signal_thread_();
    }

    // Register exit handler as a backstop (works in both standalone and
    // embedded modes).
    std::atexit(exit_handler_);
}

ResourceTracker::~ResourceTracker() {
    // Cleanup is handled by exit_handler_
}

void ResourceTracker::register_instance(
    const std::shared_ptr<PyClient>& instance) {
    MutexLocker locker(&mutex_);
    instances_.push_back(instance);
}

void ResourceTracker::cleanup_all_resources_() {
    // Ensure this runs only once
    bool expected = false;
    if (!cleaned_.compare_exchange_strong(expected, true,
                                          std::memory_order_acq_rel)) {
        return;
    }

    MutexLocker locker(&mutex_);

    for (auto& wp : instances_) {
        if (auto sp = wp.lock()) {
            LOG(INFO) << "Cleaning up DistributedObjectStore instance";
            sp->tear_down_all();
        }
    }
}

void ResourceTracker::signal_handler_(int signal) {
    // Legacy path (kept for compatibility if handlers are ever installed).
    // Prefer dedicated signal thread; avoid doing heavy work here.
    get_instance().cleanup_all_resources_();
    struct sigaction sa;
    sa.sa_handler = SIG_DFL;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    sigaction(signal, &sa, nullptr);
    raise(signal);
}

void ResourceTracker::exit_handler_() {
    get_instance().cleanup_all_resources_();
}

void ResourceTracker::start_signal_thread_() {
    std::call_once(signal_once_, [this]() {
        // Wait signal thread start
        std::promise<void> ready;
        auto ready_future = ready.get_future();

        // Block signals in this thread; new threads inherit this mask
        sigset_t set;
        sigemptyset(&set);
        sigaddset(&set, SIGINT);
        sigaddset(&set, SIGTERM);
        sigaddset(&set, SIGHUP);
        sigaddset(&set, SIGUSR1);  // used to interrupt sigwait on stop
        pthread_sigmask(SIG_BLOCK, &set, nullptr);

        signal_thread_ = std::jthread(
            [set, ready = std::move(ready)](std::stop_token st) mutable {
                // Register a stop callback to interrupt sigwait via SIGUSR1
                pthread_t self = pthread_self();
                std::stop_callback cb(
                    st, [self]() { pthread_kill(self, SIGUSR1); });
                ready.set_value();
                for (;;) {
                    int sig = 0;
                    int rc = sigwait(&set, &sig);
                    if (rc != 0) {
                        LOG(ERROR) << "sigwait failed: " << strerror(rc);
                        continue;
                    }

                    if (sig == SIGUSR1) {
                        if (st.stop_requested()) {
                            break;  // graceful stop
                        }
                        continue;  // spurious
                    }

                    // Perform cleanup in normal thread context
                    LOG(INFO) << "Received signal " << sig
                              << ", cleaning up resources";
                    ResourceTracker::get_instance().cleanup_all_resources_();

                    // Restore default action and re-raise to terminate normally
                    struct sigaction sa;
                    sa.sa_handler = SIG_DFL;
                    sigemptyset(&sa.sa_mask);
                    sa.sa_flags = 0;
                    sigaction(sig, &sa, nullptr);

                    // Unblock the signal before raising it so it can be
                    // delivered immediately
                    sigset_t unblock_set;
                    sigemptyset(&unblock_set);
                    sigaddset(&unblock_set, sig);
                    pthread_sigmask(SIG_UNBLOCK, &unblock_set, nullptr);

                    raise(sig);

                    break;  // Should not reach due to process termination
                }
            });
        ready_future.wait();  // Ensure thread is ready
    });
}

// ============================================================================
// RealClient lifecycle
// ============================================================================

RealClient::RealClient() {
    // Initialize logging severity (leave as before)
    mooncake::init_ylt_log_level();
}

RealClient::~RealClient() {
    // Ensure resources are cleaned even if not explicitly closed
    destroy_();
}

std::shared_ptr<RealClient> RealClient::create() {
    auto sp = std::shared_ptr<RealClient>(new RealClient());
    ResourceTracker::get_instance().register_instance(sp);
    return sp;
}

int RealClient::setup(const ClientConfig& config) {
    return ToPyRet(setup_internal(config));
}

tl::expected<void, ErrorCode> RealClient::setup_internal(
    const ClientConfig& config, bool enable_dummy_service,
    size_t rpc_thread_count, uint16_t rpc_port,
    uint16_t dummy_heartbeat_rpc_port) {
    auto startup_result = ErrorCode::OK;
    std::lock_guard lock(lifecycle_mutex_);
    if (state_.load(std::memory_order_acquire) != State::UNINITIALIZED) {
        LOG(ERROR) << "Cannot setup a closed or initialized RealClient";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto client = create_service_(config);
    if (!client) {
        LOG(ERROR) << "Failed to create native client: " << client.error();
        return tl::unexpected(client.error());
    }
    protocol_ = config.protocol;
    ipc_socket_path_ = config.ipc_socket_path;
    if (!ipc_socket_path_.empty()) {
        startup_result = start_ipc_server_();
    }
    if (startup_result != ErrorCode::OK) {
        LOG(ERROR) << "Failed to start IPC server: " << startup_result;
    } else if (enable_dummy_service &&
               (startup_result = start_dummy_client_monitor_()) !=
                   ErrorCode::OK) {
        LOG(ERROR) << "Failed to start Dummy monitor: " << startup_result;
    } else if (enable_dummy_service &&
               (startup_result = start_dummy_rpc_server_(
                    rpc_thread_count, rpc_port, dummy_heartbeat_rpc_port)) !=
                   ErrorCode::OK) {
        LOG(ERROR) << "Failed to start Dummy RPC server: " << startup_result;
    } else {
        std::atomic_store_explicit(&client_service_, std::move(*client),
                                   std::memory_order_release);
        state_.store(State::READY, std::memory_order_release);
        return {};
    }

    // Roll back the unpublished service under the same lifecycle lock.
    auto cleanup = destroy_locked_(std::move(*client));
    if (!cleanup) {
        LOG(ERROR) << "Deployment startup cleanup failed: " << cleanup.error();
    }
    return tl::unexpected(startup_result);
}

tl::expected<std::shared_ptr<ClientServiceImpl>, ErrorCode>
RealClient::create_service_(const ClientConfig& config) {
    auto client = P2PClientService::create(config);
    if (!client) {
        LOG(ERROR) << "Failed to create native client";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    return std::move(*client);
}

tl::expected<std::shared_ptr<ClientServiceImpl>, ErrorCode>
RealClient::get_service_() const {
    auto service =
        std::atomic_load_explicit(&client_service_, std::memory_order_acquire);
    if (service) return service;

    const auto state = state_.load(std::memory_order_acquire);
    const auto error = state == State::CLOSING || state == State::CLOSED
                           ? ErrorCode::SHUTTING_DOWN
                           : ErrorCode::INTERNAL_ERROR;
    return tl::unexpected(error);
}

int RealClient::init_all(const std::string& protocol_,
                         const std::string& device_name,
                         size_t mount_segment_size) {
    return ToPyRet(
        init_all_internal_(protocol_, device_name, mount_segment_size));
}

tl::expected<void, ErrorCode> RealClient::init_all_internal_(
    const std::string& /*protocol*/, const std::string& /*device_name*/,
    size_t /*mount_segment_size*/) {
    LOG(ERROR) << "initAll is not supported by the P2P build; use setup";
    return tl::unexpected(ErrorCode::NOT_IMPLEMENTED);
}

int RealClient::tear_down_all() { return ToPyRet(destroy_()); }

tl::expected<void, ErrorCode> RealClient::destroy_() {
    std::lock_guard lock(lifecycle_mutex_);
    return destroy_locked_();
}

tl::expected<void, ErrorCode> RealClient::destroy_locked_(
    std::shared_ptr<ClientServiceImpl> service) {
    if (state_.load(std::memory_order_acquire) == State::CLOSED) {
        if (shm_shutdown_failed_) {
            return tl::unexpected(ErrorCode::INTERNAL_ERROR);
        }
        return {};
    }

    state_.store(State::CLOSING, std::memory_order_release);
    if (!service) {
        service = std::atomic_exchange_explicit(
            &client_service_, std::shared_ptr<ClientServiceImpl>{},
            std::memory_order_acq_rel);
    }

    // Keep Dummy connections and SHM alive while native calls drain.
    if (service) {
        service->stop();
    }
    if (dummy_rpc_server_) {
        dummy_rpc_server_->stop();
    }
    if (dummy_heartbeat_server_) {
        dummy_heartbeat_server_->stop();
    }

    // Handlers have finished. Stop SHM reclamation and registration before
    // releasing mappings or their native owner.
    auto monitor_result = stop_dummy_client_monitor_();
    auto ipc_result = stop_ipc_server_();
    if (ipc_result != ErrorCode::OK || monitor_result != ErrorCode::OK) {
        LOG(ERROR) << "Failed to stop deployment workers: IPC=" << ipc_result
                   << ", Dummy monitor=" << monitor_result;
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }

    decltype(shm_contexts_) contexts;
    {
        SharedMutexLocker lock(&dummy_client_mutex_);
        contexts.swap(shm_contexts_);
    }
    if (service) {
        shm_shutdown_failed_ =
            retry_quarantined_shms_(*service) != ErrorCode::OK;
        for (auto& [id, context] : contexts) {
            if (release_shm_context_(*service, *context, std::nullopt) !=
                ErrorCode::OK) {
                LOG(ERROR) << "Failed to release SHM at shutdown, client_id="
                           << id;
                shm_shutdown_failed_ = true;
            }
        }
    } else {
        MutexLocker lock(&quarantine_mutex_);
        shm_shutdown_failed_ = !contexts.empty() || !quarantine_shms_.empty();
    }
    service.reset();
    protocol_ = "";
    state_.store(State::CLOSED, std::memory_order_release);
    if (shm_shutdown_failed_) {
        LOG(ERROR) << "SHM cleanup failed at shutdown, retaining mappings "
                      "until process exit";
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return {};
}

// ============================================================================
// Dummy service lifecycle
// ============================================================================

ErrorCode RealClient::start_ipc_server_() {
    const int backlog = p2p_uds::ListenBacklog(Environ::Process());
    auto handle = [this](const p2p_uds::Connection& connection) {
        ShmRegisterRequest req{};
        int fd = connection.receive_registration(req);
        int status = -1;
        if (fd >= 0) {
            // The local mapper consumes the descriptor on success and error.
            const UUID client_id{req.client_id_first, req.client_id_second};
            auto ret =
                map_shm_internal_(std::exchange(fd, -1), req.dummy_base_addr,
                                  req.shm_size, req.is_local_buffer, client_id);
            status = ret ? 0 : ToInt(ret.error());
        }
        if (ipc_acceptor_.running()) connection.send_status(status);
    };
    return ipc_acceptor_.start(ipc_socket_path_, backlog, handle)
               ? ErrorCode::OK
               : ErrorCode::INTERNAL_ERROR;
}

ErrorCode RealClient::stop_ipc_server_() {
    return ipc_acceptor_.stop() ? ErrorCode::OK : ErrorCode::INTERNAL_ERROR;
}

ErrorCode RealClient::start_dummy_client_monitor_() {
    dummy_client_monitor_running_ = true;
    try {
        dummy_client_monitor_thread_ =
            std::thread(&RealClient::dummy_client_monitor_func_, this);
    } catch (const std::exception& e) {
        dummy_client_monitor_running_ = false;
        LOG(ERROR) << "Failed to start Dummy monitor: " << e.what();
        return ErrorCode::INTERNAL_ERROR;
    }
    LOG(INFO) << "start dummy_client_monitor_thread";
    return ErrorCode::OK;
}

void RealClient::dummy_client_monitor_func_() {
    std::unordered_map<UUID, std::chrono::steady_clock::time_point,
                       boost::hash<UUID>>
        client_ttl;
    while (dummy_client_monitor_running_) {
        auto now = std::chrono::steady_clock::now();

        // Update the client ttl
        PodUUID pod_client_id;
        while (dummy_client_ping_queue_.pop(pod_client_id)) {
            UUID client_id = {pod_client_id.first, pod_client_id.second};
            client_ttl[client_id] =
                now + std::chrono::seconds(dummy_client_live_ttl_sec_);
        }

        // Find out expired clients
        std::vector<UUID> expired_clients;
        for (auto it = client_ttl.begin(); it != client_ttl.end();) {
            if (it->second < now) {
                LOG(WARNING)
                    << "client_id=" << it->first << ", action=client_expired"
                    << ", reason=heartbeat_ttl_timeout"
                    << ", ttl_sec=" << dummy_client_live_ttl_sec_
                    << ", will unmap all its shm segments";
                expired_clients.push_back(it->first);
                it = client_ttl.erase(it);
            } else {
                ++it;
            }
        }

        // Unmap expired clients
        for (auto& client_id : expired_clients) {
            auto result = unmap_shm_internal(client_id);
            if (!result) {
                LOG(ERROR) << "Expired SHM cleanup failed, client_id="
                           << client_id << ", error=" << result.error();
            }
        }

        std::this_thread::sleep_for(
            std::chrono::milliseconds(DUMMY_CLIENT_MONITOR_SLEEP_MS));
    }
}

ErrorCode RealClient::stop_dummy_client_monitor_() {
    dummy_client_monitor_running_ = false;
    if (dummy_client_monitor_thread_.joinable()) {
        try {
            dummy_client_monitor_thread_.join();
        } catch (const std::exception& e) {
            LOG(ERROR) << "Failed to join Dummy monitor: " << e.what();
            return ErrorCode::INTERNAL_ERROR;
        }
    }
    return ErrorCode::OK;
}

ErrorCode RealClient::start_dummy_rpc_server_(size_t thread_count,
                                              uint16_t port,
                                              uint16_t heartbeat_port) {
    if (heartbeat_port != 0 && heartbeat_port == port) {
        LOG(ERROR) << "Dummy RPC and heartbeat ports must differ: " << port;
        return ErrorCode::INVALID_PARAMS;
    }
    try {
        if (heartbeat_port != 0) {
            dummy_heartbeat_server_ =
                std::make_unique<coro_rpc::coro_rpc_server>(1, heartbeat_port,
                                                            "127.0.0.1");
            dummy_heartbeat_server_->register_handler<&RealClient::ping>(this);
            auto started = dummy_heartbeat_server_->async_start();
            if (started.hasResult()) {
                LOG(ERROR) << "Dummy heartbeat server failed on port "
                           << heartbeat_port << ": "
                           << started.result().value().message();
                return ErrorCode::RPC_FAIL;
            }
            LOG(INFO) << "Dummy heartbeat server listening at 127.0.0.1:"
                      << heartbeat_port;
        }

        dummy_rpc_server_ = std::make_unique<coro_rpc::coro_rpc_server>(
            thread_count, port, "127.0.0.1");
        register_dummy_rpc_handlers_();
        // async_start() binds and listens before returning the exit future.
        dummy_rpc_exit_ = dummy_rpc_server_->async_start();
    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to start Dummy RPC server: " << e.what();
        return ErrorCode::INTERNAL_ERROR;
    }
    if (dummy_rpc_exit_.hasResult()) {
        LOG(ERROR) << "Dummy RPC server failed to start on port " << port
                   << ": " << dummy_rpc_exit_.result().value().message();
        return ErrorCode::RPC_FAIL;
    }
    LOG(INFO) << "Dummy RPC server is listening at 127.0.0.1:"
              << dummy_rpc_server_->port();
    return ErrorCode::OK;
}

// Must call this exactly once after successful setup with Dummy RPC
// enabled. Concurrent or repeated waits are not supported.
int RealClient::wait_dummy_rpc_server() {
    if (!dummy_rpc_exit_.valid()) {
        LOG(ERROR) << "Cannot wait for Dummy RPC server: no exit future";
        return ToInt(ErrorCode::INVALID_PARAMS);
    }

    auto error = std::move(dummy_rpc_exit_).get();
    int result = 0;
    if (state_.load(std::memory_order_acquire) == State::READY) {
        LOG(ERROR) << "Dummy RPC server exited unexpectedly: "
                   << error.message();
        result = ToInt(ErrorCode::INTERNAL_ERROR);
    }
    auto cleanup = destroy_();
    if (!cleanup) {
        LOG(ERROR) << "Failed to close real client: " << cleanup.error();
        return ToInt(cleanup.error());
    }
    return result;
}

// ============================================================================
// Dummy RPC registration and client status
// ============================================================================

void RealClient::register_dummy_rpc_handlers_() {
    auto& server = *dummy_rpc_server_;
    server.register_handler<&RealClient::put_dummy_helper>(this);
    server.register_handler<&RealClient::put_batch_dummy_helper>(this);
    server.register_handler<&RealClient::put_parts_dummy_helper>(this);
    server.register_handler<&RealClient::remove_internal>(this);
    server.register_handler<&RealClient::remove_by_regex_internal>(this);
    server.register_handler<&RealClient::remove_all_internal>(this);
    server.register_handler<&RealClient::remove_all_local_internal>(this);
    server.register_handler<&RealClient::remove_local_internal>(this);
    server.register_handler<&RealClient::is_exist_internal>(this);
    server.register_handler<&RealClient::batch_is_exist_internal>(this);
    server.register_handler<&RealClient::get_size_internal>(this);
    server.register_handler<&RealClient::get_replica_desc>(this);
    server.register_handler<&RealClient::batch_get_replica_desc>(this);
    server.register_handler<&RealClient::get_dummy_helper>(this);
    server.register_handler<&RealClient::get_batch_dummy_helper>(this);
    server.register_handler<&RealClient::batch_put_from_dummy_helper>(this);
    server.register_handler<&RealClient::batch_get_into_dummy_helper>(this);
    server.register_handler<&RealClient::unmap_shm_internal>(this);
    server.register_handler<&RealClient::unregister_shm_buffer_internal>(this);
    server.register_handler<&RealClient::service_ready_internal>(this);
    if (!dummy_heartbeat_server_) {
        server.register_handler<&RealClient::ping>(this);
    }
}

tl::expected<DeploymentMode, ErrorCode> RealClient::service_ready_internal() {
    const auto state = state_.load(std::memory_order_acquire);
    if (state != State::READY) {
        const auto error = state == State::CLOSING || state == State::CLOSED
                               ? ErrorCode::SHUTTING_DOWN
                               : ErrorCode::INTERNAL_ERROR;
        LOG(ERROR) << "Real client is not ready, error=" << error;
        return tl::unexpected(error);
    }
    return get_deployment_mode();
}

DeploymentMode RealClient::get_deployment_mode() const {
    return DeploymentMode::P2P;
}

std::string RealClient::get_service_state() const {
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        return "";
    }
    return (*service)->get_health_status();
}

std::string RealClient::get_hostname() const {
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        return "";
    }
    return (*service)->local_endpoint();
}

tl::expected<DummyHeartbeatResponse, ErrorCode> RealClient::ping(
    const UUID& client_id) {
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        return tl::unexpected(service.error());
    }
    DummyHeartbeatResponse resp;
    auto context = find_shm_context_(client_id);
    resp.status = (*service)->get_service_status();

    if (context) {
        SharedMutexLocker lock(&context->mutex, SHARED_LOCK);
        resp.mapped_shm_count = context->mapped_shms.size();
    }

    // Record the heartbeat (lock-free queue) to refresh this client's TTL.
    PodUUID pod_client_id = {client_id.first, client_id.second};
    if (!dummy_client_ping_queue_.push(pod_client_id)) {
        // Queue is full
        LOG(WARNING) << "client_id=" << client_id
                     << ", error=dummy_client_ping_queue_";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    return resp;
}

// ============================================================================
// Shared memory mappings and address translation
// ============================================================================

std::shared_ptr<RealClient::ShmContext> RealClient::find_shm_context_(
    const UUID& client_id) {
    SharedMutexLocker lock(&dummy_client_mutex_, SHARED_LOCK);
    auto it = shm_contexts_.find(client_id);
    if (it == shm_contexts_.end() || it->second->state == ShmState::UNMAPPING) {
        return nullptr;
    }
    return it->second;
}

tl::expected<void, ErrorCode> RealClient::map_shm_internal_(
    int fd, uint64_t dummy_base_addr, size_t requested_size,
    bool is_local_buffer, const UUID& client_id) {
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        if (fd >= 0 && close(fd) != 0) {
            LOG(ERROR) << "Failed to close rejected SHM descriptor: "
                       << strerror(errno);
        }
        return tl::unexpected(service.error());
    }
    std::stringstream addr_stream;
    addr_stream << "0x" << std::hex << dummy_base_addr;

    std::string shm_name =
        std::string(MOONCAKE_SHM_NAME) + "_" + std::to_string(client_id.first) +
        "_" + std::to_string(client_id.second) + "_" + addr_stream.str();

    // Only the registration path installs a new pool. Keep the check valid
    // until publication without holding the global context lock across TE.
    MutexLocker registration_lock(&shm_registration_mutex_);
    std::shared_ptr<ShmContext> context_ptr;
    bool cleaning = false;
    {
        SharedMutexLocker lock(&dummy_client_mutex_, SHARED_LOCK);
        auto it = shm_contexts_.find(client_id);
        if (it != shm_contexts_.end()) {
            context_ptr = it->second;
            cleaning = context_ptr->state != ShmState::ACTIVE;
        }
    }
    if (cleaning) {
        LOG(ERROR) << "SHM cleanup in progress, client_id=" << client_id
                   << ", base=" << dummy_base_addr;
        if (fd >= 0 && close(fd) != 0) {
            LOG(ERROR) << "Failed to close rejected SHM fd: "
                       << strerror(errno);
        }
        return tl::unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    if (context_ptr) {
        auto& context = *context_ptr;
        SharedMutexLocker lock(&context.mutex, SHARED_LOCK);
        for (const auto& shm : context.mapped_shms) {
            if (shm.dummy_base_addr ==
                static_cast<uintptr_t>(dummy_base_addr)) {
                LOG(WARNING)
                    << "Segment already mapped: " << shm_name
                    << ", client_id=" << client_id << ", dummy_base_addr=0x"
                    << std::hex << dummy_base_addr << std::dec
                    << ", shm_size=" << shm.shm_size;
                if (fd >= 0) {
                    close(fd);
                }
                return {};
            }
        }
        if (is_local_buffer && context.client_buffer_allocator) {
            LOG(ERROR) << "Local SHM pool already mapped, client_id="
                       << client_id;
            if (fd >= 0 && close(fd) != 0) {
                LOG(ERROR) << "Failed to close rejected SHM descriptor: "
                           << strerror(errno);
            }
            return tl::unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
        }
    }

    // The request carries the usable length. The fd gives the full mapping.
    struct stat backing{};
    if (fstat(fd, &backing) != 0) {
        LOG(ERROR) << "Failed to inspect SHM, fd=" << fd
                   << ", client_id=" << client_id << ": " << strerror(errno);
        if (fd >= 0 && close(fd) != 0) {
            LOG(ERROR) << "Failed to close rejected SHM descriptor: "
                       << strerror(errno);
        }
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (dummy_base_addr == 0 || !std::in_range<uintptr_t>(dummy_base_addr) ||
        requested_size == 0 || requested_size > UINTPTR_MAX - dummy_base_addr ||
        !std::in_range<size_t>(backing.st_size) ||
        requested_size > static_cast<size_t>(backing.st_size)) {
        LOG(ERROR) << "Invalid SHM range, client_id=" << client_id
                   << ", dummy_base_addr=" << dummy_base_addr
                   << ", requested_size=" << requested_size
                   << ", backing_size=" << backing.st_size;
        if (close(fd) != 0) {
            LOG(ERROR) << "Failed to close rejected SHM descriptor: "
                       << strerror(errno);
        }
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    const size_t shm_size = static_cast<size_t>(backing.st_size);

    // Map shared memory from FD
    void* shm_buffer =
        mmap(nullptr, shm_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (shm_buffer == MAP_FAILED) {
        LOG(ERROR) << "Failed to map shared memory from fd: " << fd
                   << ", name: " << shm_name << ", client_id=" << client_id
                   << ", error: " << strerror(errno);
        close(fd);
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    close(fd);  // Close FD after mapping

    MappedShm shm;
    shm.shm_name = shm_name;
    shm.shm_buffer = shm_buffer;
    shm.shm_size = shm_size;
    shm.requested_size = requested_size;
    shm.dummy_base_addr = static_cast<uintptr_t>(dummy_base_addr);
    shm.shm_addr_offset = reinterpret_cast<uintptr_t>(shm_buffer) -
                          reinterpret_cast<uintptr_t>(dummy_base_addr);

    // Build the (potentially expensive) allocator BEFORE taking the global
    // lock.
    std::shared_ptr<ClientBufferAllocator> new_allocator;
    if (is_local_buffer) {
        auto allocator = ClientBufferAllocator::create(
            shm_buffer, requested_size, this->protocol_);
        if (!allocator) {
            LOG(ERROR) << "Failed to create SHM allocator: "
                       << allocator.error();
            if (munmap(shm_buffer, shm_size) != 0) {
                LOG(ERROR) << "Failed to unmap SHM after allocation failure: "
                           << strerror(errno);
            }
            return tl::unexpected(allocator.error());
        }
        new_allocator = std::move(*allocator);
    }

    auto registration = (*service)->register_transfer_buffer(
        shm_buffer, shm_size, kWildcardLocation);
    if (!registration) {
        LOG(ERROR) << "Failed to register SHM: " << registration.error();
        if (munmap(shm_buffer, shm_size) != 0) {
            LOG(ERROR) << "Failed to unmap SHM after registration failure: "
                       << strerror(errno);
        }
        return tl::unexpected(registration.error());
    }

    {
        SharedMutexLocker map_lock(&dummy_client_mutex_);
        auto& slot = shm_contexts_[client_id];
        if (!slot) {
            slot = std::make_shared<ShmContext>();
        }
        ShmContext& context = *slot;
        SharedMutexLocker ctx_lock(&context.mutex);
        if (is_local_buffer) {
            context.client_buffer_allocator = std::move(new_allocator);
        }
        context.mapped_shms.push_back(std::move(shm));

        LOG(INFO) << "Mapped new shared memory: " << shm_name
                  << ", client_id=" << client_id << ", dummy_base_addr=0x"
                  << std::hex << dummy_base_addr << std::dec
                  << ", shm_buffer=" << shm_buffer << ", shm_size=" << shm_size;
    }
    return {};
}

tl::expected<void, ErrorCode> RealClient::unregister_shm_buffer_internal(
    uint64_t dummy_base_addr, const UUID& client_id) {
    return cleanup_shm_(client_id, dummy_base_addr);
}

tl::expected<void, ErrorCode> RealClient::unmap_shm_internal(
    const UUID& client_id) {
    return cleanup_shm_(client_id, std::nullopt);
}

tl::expected<void, ErrorCode> RealClient::cleanup_shm_(
    const UUID& client_id, std::optional<uint64_t> base) {
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        // INTERNAL_ERROR on the single-buffer RPC acknowledges detachment.
        if (base && service.error() == ErrorCode::INTERNAL_ERROR) {
            return tl::unexpected(ErrorCode::RPC_FAIL);
        }
        return tl::unexpected(service.error());
    }

    std::shared_ptr<ShmContext> context;
    {
        // Claim this context before retrying unrelated mappings. A delayed
        // cleanup must never look up a replacement context by the same UUID.
        MutexLocker registration_lock(&shm_registration_mutex_);
        SharedMutexLocker lock(&dummy_client_mutex_);
        auto it = shm_contexts_.find(client_id);
        if (it != shm_contexts_.end()) {
            context = it->second;
            if (context->state != ShmState::ACTIVE) {
                LOG(ERROR) << "Concurrent SHM cleanup, client_id=" << client_id;
                return tl::unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
            }
            context->state =
                base ? ShmState::UNREGISTERING : ShmState::UNMAPPING;
        }
    }

    // A retry cannot change the result of the current request. A missing
    // group or segment is a successful replay of an earlier removal.
    (void)retry_quarantined_shms_(**service);
    if (!context) return {};
    const auto result = release_shm_context_(**service, *context, base);
    {
        SharedMutexLocker lock(&dummy_client_mutex_);
        context->state = ShmState::ACTIVE;
        // Once detached, a failed release belongs only to the quarantine.
        // A returning Dummy can install a new mapping of the same memfd.
        if (!base && result != ErrorCode::RPC_FAIL) {
            auto it = shm_contexts_.find(client_id);
            if (it != shm_contexts_.end() && it->second == context) {
                shm_contexts_.erase(it);
            }
        }
    }
    if (result != ErrorCode::OK) {
        return tl::unexpected(base ? result : ErrorCode::INTERNAL_ERROR);
    }
    return {};
}

ErrorCode RealClient::release_shm_context_(ClientServiceImpl& service,
                                           ShmContext& context,
                                           std::optional<uint64_t> base) {
    std::list<MappedShm> detached;
    try {
        // Wait for this Dummy's synchronous readers only. Allocate the list
        // nodes before detaching so retaining a failure needs no allocation.
        SharedMutexLocker lock(&context.mutex);
        auto& active = context.mapped_shms;
        auto& pool = context.client_buffer_allocator;
        if (base) {
            auto it = std::find_if(
                active.begin(), active.end(),
                [&](const auto& shm) { return shm.dummy_base_addr == *base; });
            if (it == active.end()) return ErrorCode::OK;
            detached.push_back(std::move(*it));
            active.erase(it);
            if (pool && pool->get_base() == detached.front().shm_buffer) {
                pool.reset();
            }
        } else {
            detached.resize(active.size());
            std::move(active.begin(), active.end(), detached.begin());
            active.clear();
            pool.reset();
        }
    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to prepare SHM cleanup: " << e.what();
        // No detachment was confirmed. Keep the registration retryable.
        return ErrorCode::RPC_FAIL;
    }
    return release_shms_(service, detached);
}

ErrorCode RealClient::retry_quarantined_shms_(ClientServiceImpl& service) {
    std::list<MappedShm> retry;
    {
        MutexLocker lock(&quarantine_mutex_);
        retry.swap(quarantine_shms_);
    }
    return release_shms_(service, retry);
}

ErrorCode RealClient::release_shms_(ClientServiceImpl& service,
                                    std::list<MappedShm>& mappings) {
    // Each batch has a single owner. Retry by the original Real address,
    // never by a Dummy address that may now refer to a new mapping.
    for (auto it = mappings.begin(); it != mappings.end();) {
        if (it->release(service) == ErrorCode::OK) {
            it = mappings.erase(it);
        } else {
            ++it;
        }
    }
    if (mappings.empty()) return ErrorCode::OK;
    MutexLocker lock(&quarantine_mutex_);
    quarantine_shms_.splice(quarantine_shms_.end(), mappings);
    return ErrorCode::INTERNAL_ERROR;
}

ErrorCode RealClient::MappedShm::release(ClientServiceImpl& service) {
    if (!shm_buffer) return ErrorCode::OK;
    if (te_registered) {
        try {
            auto result = service.unregister_local_memory(shm_buffer, true);
            if (!result) {
                LOG(ERROR) << "SHM unregistration failed: " << shm_name
                           << ", real_addr=" << shm_buffer
                           << ", error=" << result.error();
                return result.error();
            }
            te_registered = false;
        } catch (const std::exception& e) {
            LOG(ERROR) << "SHM unregistration threw for " << shm_name
                       << ", real_addr=" << shm_buffer << ": " << e.what();
            return ErrorCode::INTERNAL_ERROR;
        } catch (...) {
            LOG(ERROR) << "Unknown SHM unregistration failure for " << shm_name
                       << ", real_addr=" << shm_buffer;
            return ErrorCode::INTERNAL_ERROR;
        }
    }
    if (munmap(shm_buffer, shm_size) != 0) {
        const int error = errno;
        LOG(ERROR) << "Failed to unmap " << shm_name
                   << ", real_addr=" << shm_buffer << ", size=" << shm_size
                   << ": " << strerror(error);
        return ErrorCode::INTERNAL_ERROR;
    }
    shm_buffer = nullptr;
    return ErrorCode::OK;
}

tl::expected<std::vector<void*>, ErrorCode>
RealClient::translate_dummy_buffers_(const std::vector<MappedShm>& mappings,
                                     const std::vector<uint64_t>& addresses,
                                     const std::vector<size_t>& sizes,
                                     const UUID& client_id) {
    // Both callers validate the vector lengths and hold the context read lock.
    std::vector<void*> buffers;
    buffers.reserve(addresses.size());
    const MappedShm* last_hit = nullptr;
    for (size_t i = 0; i < addresses.size(); ++i) {
        void* buffer =
            last_hit ? last_hit->translate(addresses[i], sizes[i]) : nullptr;
        if (!buffer) {
            for (const auto& shm : mappings) {
                buffer = shm.translate(addresses[i], sizes[i]);
                if (buffer) {
                    last_hit = &shm;
                    break;
                }
            }
        }
        if (!buffer) {
            LOG(ERROR) << "Dummy buffer outside requested SHM range, client_id="
                       << client_id << ", index=" << i
                       << ", address=" << addresses[i] << ", size=" << sizes[i];
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        buffers.push_back(buffer);
    }
    return buffers;
}

void* RealClient::MappedShm::translate(uint64_t address, size_t size) const {
    if (address < dummy_base_addr) return nullptr;
    const uint64_t offset = address - dummy_base_addr;
    if (offset > requested_size || size > requested_size - offset) {
        return nullptr;
    }
    return static_cast<char*>(shm_buffer) + offset;
}

// ============================================================================
// Buffer registration
// ============================================================================

struct RealClient::DirectRegistration {
    DirectRegistration(Slice range,
                       std::shared_ptr<ShmHelper::ShmSegment> mapping)
        : range(range), mapping(std::move(mapping)) {}

    const Slice range;
    const std::shared_ptr<ShmHelper::ShmSegment> mapping;
    // Published after TE registration. Unregister revokes it under the
    // exclusive copy lock; readers recheck after taking the shared lock.
    std::atomic<bool> active{false};
    std::shared_mutex copy_mutex;
};

int RealClient::register_buffer(void* buffer, size_t size) {
    return ToPyRet(register_buffer_internal_(buffer, size));
}

tl::expected<void, ErrorCode> RealClient::register_buffer_internal_(
    void* buffer, size_t size) {
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        return tl::unexpected(service.error());
    }
    const auto address = reinterpret_cast<uintptr_t>(buffer);
    if (!buffer || size == 0 || size > UINTPTR_MAX - address) {
        LOG(ERROR) << "Invalid direct registration, buffer=" << buffer
                   << ", size=" << size;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto shm = ShmHelper::get_instance()->get_mapping_for_registration(buffer);
    auto mapping_guard = ShmHelper::pin_mapping(shm);
    std::lock_guard update_lock(direct_registration_update_mutex_);
    const bool kvcs_enabled = (*service)->is_kvcs_enabled_();
    size_t registration_size = size;
    if (shm) {
        if (!mapping_guard ||
            !ClientServiceImpl::contains_slice_(
                {shm->base_addr, shm->requested_size}, {buffer, size})) {
            LOG(ERROR) << "Direct registration outside active SHM, buffer="
                       << buffer << ", size=" << size;
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        // TE can register the full HugeTLB mapping; the cold copy cannot.
        if (buffer == shm->base_addr && shm->is_hugetlb) {
            registration_size = shm->size;
        }
    } else if (kvcs_enabled) {
        LOG_EVERY_N(ERROR, 100)
            << "KVCS direct registration requires ShmHelper memory, buffer="
            << buffer << ", size=" << size;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    std::shared_ptr<DirectRegistration> registration;
    if (kvcs_enabled) {
        try {
            std::lock_guard lock(direct_registrations_mutex_);
            if (!direct_registrations_.contains(address)) {
                registration = std::make_shared<DirectRegistration>(
                    Slice{buffer, size}, shm);
                direct_registrations_.emplace(address, registration);
            }
        } catch (const std::exception& e) {
            LOG(ERROR) << "Failed to prepare direct SHM registration for "
                       << buffer << ": " << e.what();
            return tl::unexpected(ErrorCode::INTERNAL_ERROR);
        }
    }
    auto result = (*service)->register_transfer_buffer(
        buffer, registration_size, kWildcardLocation);
    if (result) {
        if (registration) registration->active.store(true);
    } else {
        if (registration) {
            std::lock_guard lock(direct_registrations_mutex_);
            direct_registrations_.erase(address);
        }
        LOG(ERROR) << "register_buffer_internal failed"
                   << ", error=" << result.error();
    }
    return result;
}

int RealClient::unregister_buffer(void* buffer) {
    return ToPyRet(unregister_buffer_internal_(buffer));
}

tl::expected<void, ErrorCode> RealClient::unregister_buffer_internal_(
    void* buffer) {
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        return tl::unexpected(service.error());
    }
    const auto address = reinterpret_cast<uintptr_t>(buffer);
    const auto lookup = [&]() -> std::shared_ptr<DirectRegistration> {
        std::lock_guard lock(direct_registrations_mutex_);
        auto it = direct_registrations_.find(address);
        return it == direct_registrations_.end() ? nullptr : it->second;
    };
    std::shared_ptr<DirectRegistration> registration;
    std::unique_lock<std::shared_mutex> copy_lock;
    std::unique_lock update_lock(direct_registration_update_mutex_);
    registration = lookup();
    if (registration) {
        // Wait for this registration's copies without blocking other updates.
        update_lock.unlock();
        copy_lock = std::unique_lock(registration->copy_mutex);
        update_lock.lock();
        if (lookup() != registration) {
            return {};  // Another unregister removed this identity.
        }
        registration->active.store(false);
    }
    auto unregister_result = (*service)->unregister_local_memory(buffer, true);
    if (!unregister_result) {
        LOG(ERROR) << "Unregister buffer failed with error: "
                   << ToString(unregister_result.error());
        return tl::unexpected(unregister_result.error());
    }
    if (registration) {
        std::lock_guard lock(direct_registrations_mutex_);
        direct_registrations_.erase(address);
    }
    return {};
}

// ============================================================================
// Value writes
// ============================================================================

int RealClient::put(const std::string& key, std::span<const char> value,
                    const std::optional<WriteConfig>& config) {
    return ToPyRet(put_internal_(key, value, config));
}

tl::expected<void, ErrorCode> RealClient::put_dummy_helper(
    const std::string& key, std::span<const char> value,
    const std::optional<WriteConfig>& config, const UUID& client_id) {
    auto context_ptr = find_shm_context_(client_id);
    if (!context_ptr) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto& context = *context_ptr;
    SharedMutexLocker lock(&context.mutex, SHARED_LOCK);
    if (!context.client_buffer_allocator) {
        LOG(ERROR) << "Missing SHM buffer allocator for client_id="
                   << client_id;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    return put_internal_(key, value, config, context.client_buffer_allocator);
}

tl::expected<void, ErrorCode> RealClient::put_internal_(
    const std::string& key, std::span<const char> value,
    const std::optional<WriteConfig>& config,
    std::shared_ptr<ClientBufferAllocator> client_buffer_allocator) {
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        return tl::unexpected(service.error());
    }
    auto put_result = (*service)->put(key, {&value, 1}, config,
                                      std::move(client_buffer_allocator));
    if (!put_result) {
        LOG(ERROR) << "Put failed, key=" << key
                   << ", error=" << put_result.error();
        return tl::unexpected(put_result.error());
    }

    return {};
}

int RealClient::put_parts(const std::string& key,
                          std::vector<std::span<const char>> values,
                          const std::optional<WriteConfig>& config) {
    return ToPyRet(put_parts_internal_(key, values, config));
}

tl::expected<void, ErrorCode> RealClient::put_parts_dummy_helper(
    const std::string& key, std::vector<std::span<const char>> values,
    const std::optional<WriteConfig>& config, const UUID& client_id) {
    auto context_ptr = find_shm_context_(client_id);
    if (!context_ptr) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto& context = *context_ptr;
    SharedMutexLocker lock(&context.mutex, SHARED_LOCK);
    if (!context.client_buffer_allocator) {
        LOG(ERROR) << "Missing SHM buffer allocator for client_id="
                   << client_id;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    return put_parts_internal_(key, values, config,
                               context.client_buffer_allocator);
}

tl::expected<void, ErrorCode> RealClient::put_parts_internal_(
    const std::string& key, std::vector<std::span<const char>> values,
    const std::optional<WriteConfig>& config,
    std::shared_ptr<ClientBufferAllocator> client_buffer_allocator) {
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        return tl::unexpected(service.error());
    }
    // The existing parts API treats an empty concatenation as a no-op.
    if (std::all_of(values.begin(), values.end(),
                    [](auto part) { return part.empty(); })) {
        LOG(WARNING) << "Attempting to put empty data for key: " << key;
        return {};
    }
    auto put_result = (*service)->put(key, values, config,
                                      std::move(client_buffer_allocator));
    if (!put_result) {
        LOG(ERROR) << "Put operation failed with error: "
                   << ToString(put_result.error());
        return tl::unexpected(put_result.error());
    }

    return {};
}

int RealClient::put_batch(const std::vector<std::string>& keys,
                          const std::vector<std::span<const char>>& values,
                          const std::optional<WriteConfig>& config) {
    return ToPyRet(put_batch_internal_(keys, values, config));
}

tl::expected<void, ErrorCode> RealClient::put_batch_dummy_helper(
    const std::vector<std::string>& keys,
    const std::vector<std::span<const char>>& values,
    const std::optional<WriteConfig>& config, const UUID& client_id) {
    auto context_ptr = find_shm_context_(client_id);
    if (!context_ptr) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto& context = *context_ptr;
    SharedMutexLocker lock(&context.mutex, SHARED_LOCK);
    if (!context.client_buffer_allocator) {
        LOG(ERROR) << "Missing SHM buffer allocator for client_id="
                   << client_id;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    return put_batch_internal_(keys, values, config,
                               context.client_buffer_allocator);
}

tl::expected<void, ErrorCode> RealClient::put_batch_internal_(
    const std::vector<std::string>& keys,
    const std::vector<std::span<const char>>& values,
    const std::optional<WriteConfig>& config,
    std::shared_ptr<ClientBufferAllocator> client_buffer_allocator) {
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        return tl::unexpected(service.error());
    }
    if (keys.size() != values.size()) {
        LOG(ERROR) << "Key and value size mismatch";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto results = (*service)->batch_put(keys, values, config,
                                         std::move(client_buffer_allocator));

    // Check if any operations failed
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i]) {
            LOG(ERROR) << "BatchPut failed, key=" << keys[i]
                       << ", error=" << results[i].error();
            return tl::unexpected(results[i].error());
        }
    }
    return {};
}

std::vector<int> RealClient::batch_put_with_metadata(
    const std::vector<std::string>& keys,
    const std::vector<std::span<const char>>& metadata,
    const std::vector<std::span<const char>>& values,
    const std::optional<WriteConfig>& config) {
    if (keys.size() != metadata.size() || keys.size() != values.size()) {
        LOG(ERROR) << "Mismatched metadata and value counts for batch put";
        return std::vector<int>(keys.size(), ToInt(ErrorCode::INVALID_PARAMS));
    }
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        return std::vector<int>(keys.size(), ToInt(service.error()));
    }

    // Back the borrowed views with stable descriptors for the whole call.
    std::vector<std::array<std::span<const char>, 2>> parts(keys.size());
    std::vector<ClientServiceImpl::ValueParts> batch;
    batch.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        parts[i] = {metadata[i], values[i]};
        batch.emplace_back(parts[i]);
    }
    auto writes = (*service)->batch_put(keys, batch, config);
    std::vector<int> results;
    results.reserve(writes.size());
    for (const auto& write : writes) results.push_back(ToPyRet(write));
    return results;
}

// ============================================================================
// Writes from registered buffers
// ============================================================================

int RealClient::put_from(const std::string& key, void* buffer, size_t size,
                         const std::optional<WriteConfig>& config) {
    return ToPyRet(put_from_internal_(key, buffer, size, config));
}

tl::expected<void, ErrorCode> RealClient::put_from_internal_(
    const std::string& key, void* buffer, size_t size,
    const std::optional<WriteConfig>& config) {
    // NOTE: The buffer address must be previously registered with
    // register_buffer() for zero-copy RDMA operations to work correctly
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        return tl::unexpected(service.error());
    }

    if (size == 0) {
        LOG(WARNING) << "Attempting to put empty data for key: " << key;
        return {};
    }

    // Create slices directly from the user buffer
    std::vector<mooncake::Slice> slices;
    uint64_t offset = 0;

    while (offset < size) {
        auto chunk_size = std::min(size - offset, MAX_SLICE_SIZE);
        void* chunk_ptr = static_cast<char*>(buffer) + offset;
        slices.emplace_back(Slice{chunk_ptr, chunk_size});
        offset += chunk_size;
    }

    auto put_result = (*service)->put(key, slices, config);
    if (!put_result) {
        LOG(ERROR) << "put_from_internal failed, key=" << key
                   << ", error=" << put_result.error();
        return tl::unexpected(put_result.error());
    }

    return {};
}

int RealClient::put_from_with_metadata(
    const std::string& key, void* buffer, void* metadata_buffer, size_t size,
    size_t metadata_size, const std::optional<WriteConfig>& config) {
    // NOTE: The buffer address must be previously registered with
    // register_buffer() for zero-copy RDMA operations to work correctly
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        return -1;
    }

    if (size == 0 && metadata_size == 0) {
        LOG(WARNING) << "Attempting to put empty data for key: " << key;
        return 0;
    }
    if (size != 0 && buffer == nullptr) {
        LOG(ERROR) << __func__ << ": null data buffer, key=" << key
                   << ", size=" << size;
        return -1;
    }
    if (metadata_size != 0 && metadata_buffer == nullptr) {
        LOG(ERROR) << __func__ << ": null metadata buffer, key=" << key
                   << ", metadata_size=" << metadata_size;
        return -1;
    }

    std::vector<mooncake::Slice> slices =
        SplitIntoSlices(metadata_buffer, metadata_size);
    auto data_slices = SplitIntoSlices(buffer, size);
    slices.insert(slices.end(), data_slices.begin(), data_slices.end());
    auto put_result = (*service)->put(key, slices, config);
    if (!put_result) {
        LOG(ERROR) << "Put operation failed with error: "
                   << ToString(put_result.error());
        return -ToInt(put_result.error());
    }
    return 0;
}

std::vector<int> RealClient::batch_put_from(
    const std::vector<std::string>& keys, const std::vector<void*>& buffers,
    const std::vector<size_t>& sizes,
    const std::optional<WriteConfig>& config) {
    auto internal_results =
        batch_put_from_internal_(keys, buffers, sizes, config);
    std::vector<int> results;
    results.reserve(internal_results.size());

    for (const auto& result : internal_results) {
        results.push_back(ToPyRet(result));
    }

    return results;
}

std::vector<tl::expected<void, ErrorCode>>
RealClient::batch_put_from_dummy_helper(
    const std::vector<std::string>& keys,
    const std::vector<uint64_t>& dummy_buffers,
    const std::vector<size_t>& sizes, const std::optional<WriteConfig>& config,
    const UUID& client_id) {
    if (keys.size() != dummy_buffers.size() || keys.size() != sizes.size()) {
        LOG(ERROR) << "Input vector sizes mismatch: keys=" << keys.size()
                   << ", buffers=" << dummy_buffers.size()
                   << ", sizes=" << sizes.size();
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    if (keys.empty()) {
        return {};
    }
    auto context_ptr = find_shm_context_(client_id);
    if (!context_ptr) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    // Hold the context lock across translation and the transfer so a concurrent
    // unmap can't munmap the segments mid-transfer.
    ShmContext& context = *context_ptr;
    SharedMutexLocker lock(&context.mutex, SHARED_LOCK);

    auto buffers = translate_dummy_buffers_(context.mapped_shms, dummy_buffers,
                                            sizes, client_id);
    if (!buffers) {
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(buffers.error()));
    }
    return batch_put_from_internal_(keys, *buffers, sizes, config);
}

std::vector<tl::expected<void, ErrorCode>> RealClient::batch_put_from_internal_(
    const std::vector<std::string>& keys, const std::vector<void*>& buffers,
    const std::vector<size_t>& sizes,
    const std::optional<WriteConfig>& config) {
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(service.error()));
    }

    if (keys.size() != buffers.size() || keys.size() != sizes.size()) {
        LOG(ERROR) << "Mismatched sizes for keys, buffers, and sizes";
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }

    std::unordered_map<std::string, std::vector<mooncake::Slice>> all_slices;

    // Create slices from user buffers
    for (size_t i = 0; i < keys.size(); ++i) {
        const std::string& key = keys[i];
        void* buffer = buffers[i];
        size_t size = sizes[i];

        std::vector<mooncake::Slice> slices;
        uint64_t offset = 0;

        while (offset < size) {
            auto chunk_size = std::min(size - offset, MAX_SLICE_SIZE);
            void* chunk_ptr = static_cast<char*>(buffer) + offset;
            slices.emplace_back(Slice{chunk_ptr, chunk_size});
            offset += chunk_size;
        }

        all_slices[key] = std::move(slices);
    }

    std::vector<std::vector<mooncake::Slice>> ordered_batched_slices;
    ordered_batched_slices.reserve(keys.size());
    for (const auto& key : keys) {
        auto it = all_slices.find(key);
        if (it != all_slices.end()) {
            ordered_batched_slices.emplace_back(it->second);
        } else {
            LOG(ERROR) << "Missing slices for key: " << key;
            return std::vector<tl::expected<void, ErrorCode>>(
                keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
        }
    }

    // Call client BatchPut and return the vector<expected> directly
    auto results = (*service)->batch_put(keys, ordered_batched_slices, config);
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i]) {
            LOG(ERROR) << "BatchPut failed, key=" << keys[i]
                       << ", error=" << results[i].error();
        }
    }
    return results;
}

std::vector<int> RealClient::batch_put_from_multi_buffers(
    const std::vector<std::string>& keys,
    const std::vector<std::vector<void*>>& all_buffers,
    const std::vector<std::vector<size_t>>& sizes,
    const std::optional<WriteConfig>& config) {
    auto start = std::chrono::steady_clock::now();

    auto internal_results = batch_put_from_multi_buffers_internal_(
        keys, all_buffers, sizes, config);
    std::vector<int> results;
    results.reserve(internal_results.size());

    for (const auto& result : internal_results) {
        results.push_back(ToPyRet(result));
    }

    auto duration_call = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - start);
    VLOG(1) << "batch_put_from_multi_buffers: " << duration_call.count()
            << " us";
    return results;
}

std::vector<tl::expected<void, ErrorCode>>
RealClient::batch_put_from_multi_buffers_internal_(
    const std::vector<std::string>& keys,
    const std::vector<std::vector<void*>>& all_buffers,
    const std::vector<std::vector<size_t>>& all_sizes,
    const std::optional<WriteConfig>& config) {
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(service.error()));
    }

    if ((keys.size() != all_buffers.size()) ||
        (all_buffers.size() != all_sizes.size())) {
        LOG(ERROR) << "Mismatched sizes for keys, buffers, and sizes";
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }

    std::vector<std::vector<mooncake::Slice>> batched_slices(keys.size());
    for (size_t i = 0; i < all_buffers.size(); ++i) {
        const auto& buffers = all_buffers[i];
        const auto& sizes = all_sizes[i];
        if (buffers.size() != sizes.size()) {
            LOG(ERROR) << "Mismatched buffers and sizes of key:" << keys[i];
            return std::vector<tl::expected<void, ErrorCode>>(
                keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
        }
        batched_slices[i].reserve(buffers.size());
        for (size_t j = 0; j < buffers.size(); ++j) {
            batched_slices[i].emplace_back(Slice{buffers[j], sizes[j]});
        }
    }
    // Call client BatchPut and return the vector<expected> directly
    auto results = (*service)->batch_put(keys, batched_slices, config);
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i]) {
            LOG(ERROR) << "BatchPut failed, key=" << keys[i]
                       << ", error=" << results[i].error();
        }
    }
    return results;
}

// ============================================================================
// Reads with allocated buffers
// ============================================================================

std::shared_ptr<BufferHandle> RealClient::get_buffer(
    const std::string& key, const std::optional<ReadConfig>& config) {
    // The local caller owns the handle. A future Dummy get_buffer must
    // keep the allocation alive until Dummy finishes reading it. Returning
    // just the address and length would let the pool reuse it too early.
    return get_buffer_internal_(key, nullptr, config);
}

tl::expected<std::string, ErrorCode> RealClient::get_dummy_helper(
    const std::string& key, const std::optional<ReadConfig>& config,
    const UUID& client_id) {
    auto results = get_batch_dummy_helper({key}, config, client_id);
    return std::move(results.front());
}

std::vector<tl::expected<std::string, ErrorCode>>
RealClient::get_batch_dummy_helper(const std::vector<std::string>& keys,
                                   const std::optional<ReadConfig>& config,
                                   const UUID& client_id) {
    using Results = std::vector<tl::expected<std::string, ErrorCode>>;
    if (keys.empty()) return {};
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        return Results(keys.size(), tl::unexpected(service.error()));
    }
    auto context = find_shm_context_(client_id);
    if (!context) {
        LOG(ERROR) << "No SHM context for Dummy get, client_id=" << client_id;
        return Results(keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }

    // Pin the mapping through the last copy. Only owned bytes leave the RPC
    // handler, so a reconnect or the next allocation cannot change the reply.
    SharedMutexLocker lock(&context->mutex, SHARED_LOCK);
    if (!context->client_buffer_allocator) {
        LOG(ERROR) << "Missing SHM buffer allocator for client_id="
                   << client_id;
        return Results(keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    auto handles = (*service)->batch_get_allocated_(
        keys, config, context->client_buffer_allocator,
        /*dummy_allocator=*/true);
    if (handles.size() != keys.size()) {
        LOG(ERROR) << "Dummy get expected " << keys.size() << " results, got "
                   << handles.size();
        return Results(keys.size(), tl::unexpected(ErrorCode::INTERNAL_ERROR));
    }
    Results results;
    results.reserve(keys.size());
    for (const auto& handle : handles) {
        if (!handle) {
            if (handle.error() != ErrorCode::OBJECT_NOT_FOUND) {
                LOG_EVERY_N(ERROR, 100)
                    << "Dummy get failed for client_id=" << client_id
                    << ", error=" << handle.error();
            }
            results.emplace_back(tl::unexpected(handle.error()));
        } else if (!*handle) {
            LOG(ERROR) << "Missing read handle for client_id=" << client_id;
            results.emplace_back(tl::unexpected(ErrorCode::INTERNAL_ERROR));
        } else {
            try {
                const auto* data = static_cast<const char*>((*handle)->ptr());
                results.emplace_back(std::string(data, (*handle)->size()));
            } catch (const std::exception& e) {
                LOG(ERROR) << "Failed to copy Dummy get response: " << e.what();
                results.emplace_back(tl::unexpected(ErrorCode::INTERNAL_ERROR));
            }
        }
    }
    return results;
}

// Implementation of get_buffer_internal method
std::shared_ptr<BufferHandle> RealClient::get_buffer_internal_(
    const std::string& key,
    std::shared_ptr<ClientBufferAllocator> client_buffer_allocator,
    const std::optional<ReadConfig>& config) {
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        return nullptr;
    }
    auto result =
        (*service)->get(key, config, std::move(client_buffer_allocator));
    if (!result) {
        if (result.error() != ErrorCode::OBJECT_NOT_FOUND) {
            LOG_EVERY_N(ERROR, 100)
                << "Get failed for key: " << key
                << " with error: " << ToString(result.error());
        }
        return nullptr;
    }
    return result.value();
}

std::vector<std::shared_ptr<BufferHandle>> RealClient::batch_get_buffer(
    const std::vector<std::string>& keys,
    const std::optional<ReadConfig>& config) {
    return batch_get_buffer_internal_(keys, config);
}

// Implementation of batch_get_buffer_internal method
std::vector<std::shared_ptr<BufferHandle>>
RealClient::batch_get_buffer_internal_(
    const std::vector<std::string>& keys,
    const std::optional<ReadConfig>& config) {
    std::vector<std::shared_ptr<BufferHandle>> final_results(keys.size(),
                                                             nullptr);

    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        return final_results;
    }

    if (keys.empty()) {
        return final_results;
    }

    auto results = (*service)->batch_get(keys, config);

    ErrorCode first_error = ErrorCode::OK;
    for (size_t i = 0; i < keys.size(); ++i) {
        if (results[i]) {
            final_results[i] = results[i].value();
        } else if (first_error == ErrorCode::OK &&
                   results[i].error() != ErrorCode::OBJECT_NOT_FOUND) {
            first_error = results[i].error();
        }
    }
    if (first_error != ErrorCode::OK) {
        LOG_EVERY_N(ERROR, 100)
            << "batch_get_buffer failed, first_error=" << first_error
            << ", batch_keys=" << keys.size();
    }

    return final_results;
}

// ============================================================================
// Reads into registered buffers
// ============================================================================

ClientServiceImpl::ColdDestination RealClient::resolve_direct_cold_destination_(
    ClientServiceImpl& service, std::span<const Slice> capacities) {
    std::vector<std::shared_ptr<DirectRegistration>> captured;
    {
        std::unique_lock lock(direct_registrations_mutex_, std::defer_lock);
        bool first = true;
        for (const auto& capacity : capacities) {
            if (capacity.size == 0) continue;
            const Slice byte{capacity.ptr, 1};
            if (!service.is_local_buffer_(byte)) {
                if (!lock.owns_lock()) lock.lock();
                auto it = direct_registrations_.upper_bound(
                    reinterpret_cast<uintptr_t>(byte.ptr));
                if (it != direct_registrations_.begin() &&
                    (--it)->second->active.load() &&
                    ClientServiceImpl::contains_slice_(it->second->range,
                                                       byte)) {
                    captured.push_back(it->second);
                } else if (first) {
                    return {};  // Don't fetch into an unknown first
                                // destination.
                }
            }
            first = false;
        }
        if (first) return {};
    }

    return [&service, captured = std::move(captured)](
               std::span<const Slice> slices,
               const ClientServiceImpl::ColdCopy& copy) {
        std::vector<std::shared_ptr<DirectRegistration>> registrations;
        for (const auto& slice : slices) {
            if (service.is_local_buffer_(slice)) continue;
            auto it = std::find_if(
                captured.begin(), captured.end(), [&](const auto& reg) {
                    return ClientServiceImpl::contains_slice_(reg->range,
                                                              slice);
                });
            if (it == captured.end()) return false;
            registrations.push_back(*it);
        }
        // These are the identities captured before the KVCS read, not a fresh
        // lookup by address. Pin each once, in order, and only for the copy.
        std::sort(registrations.begin(), registrations.end());
        registrations.erase(
            std::unique(registrations.begin(), registrations.end()),
            registrations.end());
        std::vector<std::shared_lock<std::shared_mutex>> registration_guards;
        std::vector<std::shared_ptr<ShmHelper::ShmSegment>> mappings;
        for (const auto& reg : registrations) {
            registration_guards.emplace_back(reg->copy_mutex);
            if (!reg->active.load()) return false;
            mappings.push_back(reg->mapping);
        }
        std::sort(mappings.begin(), mappings.end());
        mappings.erase(std::unique(mappings.begin(), mappings.end()),
                       mappings.end());
        std::vector<std::shared_lock<std::shared_mutex>> mapping_guards;
        for (const auto& mapping : mappings) {
            auto guard = ShmHelper::pin_mapping(mapping);
            if (!guard) return false;
            mapping_guards.push_back(std::move(guard));
        }
        copy();
        return true;
    };
}

std::vector<tl::expected<int64_t, ErrorCode>> RealClient::batch_get_direct_(
    ClientServiceImpl& service, const std::vector<std::string>& keys,
    const std::vector<std::vector<void*>>& all_buffers,
    const std::vector<std::vector<size_t>>& all_sizes,
    const std::optional<ReadConfig>& config) {
    return service.batch_get_into_(keys, all_buffers, all_sizes, config,
                                   [&](std::span<const Slice> capacities) {
                                       return resolve_direct_cold_destination_(
                                           service, capacities);
                                   });
}

int64_t RealClient::get_into(const std::string& key, void* buffer, size_t size,
                             const std::optional<ReadConfig>& config) {
    return ToPyRet(get_into_internal_(key, buffer, size, config));
}

tl::expected<int64_t, ErrorCode> RealClient::get_into_internal_(
    const std::string& key, void* buffer, size_t size,
    const std::optional<ReadConfig>& config) {
    // NOTE: The buffer address must be previously registered with
    // register_buffer() for zero-copy RDMA operations to work correctly
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        return tl::unexpected(service.error());
    }

    auto result = std::move(
        batch_get_direct_(**service, {key}, {{buffer}}, {{size}}, config)[0]);
    if (!result && result.error() != ErrorCode::OBJECT_NOT_FOUND) {
        LOG_EVERY_N(ERROR, 100)
            << "Get failed, key=" << key << ", error=" << result.error();
    }
    return result;
}

std::vector<int64_t> RealClient::batch_get_into(
    const std::vector<std::string>& keys, const std::vector<void*>& buffers,
    const std::vector<size_t>& sizes, const std::optional<ReadConfig>& config) {
    auto internal_results =
        batch_get_into_internal_(keys, buffers, sizes, config);
    std::vector<int64_t> results;
    results.reserve(internal_results.size());

    for (const auto& result : internal_results) {
        results.push_back(ToPyRet(result));
    }

    return results;
}

std::vector<tl::expected<int64_t, ErrorCode>>
RealClient::batch_get_into_dummy_helper(
    const std::vector<std::string>& keys,
    const std::vector<uint64_t>& dummy_buffers,
    const std::vector<size_t>& sizes, const std::optional<ReadConfig>& config,
    const UUID& client_id) {
    if (keys.size() != dummy_buffers.size() || keys.size() != sizes.size()) {
        LOG(ERROR) << "Input vector sizes mismatch: keys=" << keys.size()
                   << ", buffers=" << dummy_buffers.size()
                   << ", sizes=" << sizes.size();
        return std::vector<tl::expected<int64_t, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    if (keys.empty()) {
        return {};
    }
    auto context_ptr = find_shm_context_(client_id);
    if (!context_ptr) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return std::vector<tl::expected<int64_t, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    // Hold the context lock across translation and the transfer so a concurrent
    // unmap can't munmap the segments mid-transfer.
    ShmContext& context = *context_ptr;
    SharedMutexLocker lock(&context.mutex, SHARED_LOCK);

    auto buffers = translate_dummy_buffers_(context.mapped_shms, dummy_buffers,
                                            sizes, client_id);
    if (!buffers) {
        return std::vector<tl::expected<int64_t, ErrorCode>>(
            keys.size(), tl::unexpected(buffers.error()));
    }
    return batch_get_into_internal_(keys, *buffers, sizes, config,
                                    /*translated_shm=*/true);
}

std::vector<tl::expected<int64_t, ErrorCode>>
RealClient::batch_get_into_internal_(const std::vector<std::string>& keys,
                                     const std::vector<void*>& buffers,
                                     const std::vector<size_t>& sizes,
                                     const std::optional<ReadConfig>& config,
                                     bool translated_shm) {
    // Validate preconditions
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        return std::vector<tl::expected<int64_t, ErrorCode>>(
            keys.size(), tl::unexpected(service.error()));
    }

    if (keys.size() != buffers.size() || keys.size() != sizes.size()) {
        LOG(ERROR) << "Input vector sizes mismatch: keys=" << keys.size()
                   << ", buffers=" << buffers.size()
                   << ", sizes=" << sizes.size();
        return std::vector<tl::expected<int64_t, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }

    if (keys.empty()) {
        return {};
    }

    std::vector<std::vector<void*>> all_buffers(keys.size());
    std::vector<std::vector<size_t>> all_sizes(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        all_buffers[i] = {buffers[i]};
        all_sizes[i] = {sizes[i]};
    }
    auto results = translated_shm
                       ? (*service)->batch_get_into_(
                             keys, all_buffers, all_sizes, config,
                             ClientServiceImpl::translated_cold_destination_)
                       : batch_get_direct_(**service, keys, all_buffers,
                                           all_sizes, config);
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i] && results[i].error() != ErrorCode::OBJECT_NOT_FOUND) {
            LOG_EVERY_N(ERROR, 100)
                << __func__ << " failed, first_error=" << results[i].error()
                << ", batch_keys=" << keys.size();
            break;
        }
    }
    return results;
}

std::vector<int> RealClient::batch_get_into_multi_buffers(
    const std::vector<std::string>& keys,
    const std::vector<std::vector<void*>>& all_buffers,
    const std::vector<std::vector<size_t>>& all_sizes,
    bool prefer_alloc_in_same_node, const std::optional<ReadConfig>& config) {
    auto start = std::chrono::steady_clock::now();
    auto internal_results = batch_get_into_multi_buffers_internal_(
        keys, all_buffers, all_sizes, prefer_alloc_in_same_node, config);
    std::vector<int> results;
    results.reserve(internal_results.size());

    for (const auto& result : internal_results) {
        results.push_back(ToPyRet(result));
    }
    auto duration_call = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - start);
    VLOG(1) << "batch_get_into_multi_buffers: " << duration_call.count()
            << " us";
    return results;
}

std::vector<tl::expected<int64_t, ErrorCode>>
RealClient::batch_get_into_multi_buffers_internal_(
    const std::vector<std::string>& keys,
    const std::vector<std::vector<void*>>& all_buffers,
    const std::vector<std::vector<size_t>>& all_sizes,
    bool /*prefer_alloc_in_same_node*/,
    const std::optional<ReadConfig>& config) {
    // Validate preconditions
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        return std::vector<tl::expected<int64_t, ErrorCode>>(
            keys.size(), tl::unexpected(service.error()));
    }

    if (keys.size() != all_buffers.size() || keys.size() != all_sizes.size()) {
        LOG(ERROR) << "Input vector sizes mismatch: keys=" << keys.size()
                   << ", buffers=" << all_buffers.size()
                   << ", sizes=" << all_sizes.size();
        return std::vector<tl::expected<int64_t, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }

    if (keys.empty()) {
        return {};
    }

    auto results =
        batch_get_direct_(**service, keys, all_buffers, all_sizes, config);
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i] && results[i].error() != ErrorCode::OBJECT_NOT_FOUND) {
            LOG_EVERY_N(ERROR, 100)
                << __func__ << " failed, first_error=" << results[i].error()
                << ", batch_keys=" << keys.size();
            break;
        }
    }
    return results;
}

// ============================================================================
// Key and replica queries
// ============================================================================

int RealClient::is_exist(const std::string& key) {
    auto result = is_exist_internal(key);

    if (result.has_value()) {
        return *result ? 1 : 0;  // 1 if exists, 0 if not
    } else {
        return ToInt(result.error());
    }
}

tl::expected<bool, ErrorCode> RealClient::is_exist_internal(
    const std::string& key) {
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        return tl::unexpected(service.error());
    }
    auto result = (*service)->is_exist(key);
    if (!result) {
        LOG_EVERY_N(ERROR, 100)
            << "IsExist failed, key=" << key << ", error=" << result.error();
    }
    return result;
}

std::vector<int> RealClient::batch_is_exist(
    const std::vector<std::string>& keys) {
    auto internal_results = batch_is_exist_internal(keys);
    std::vector<int> results;
    results.reserve(internal_results.size());

    for (const auto& result : internal_results) {
        if (result.has_value()) {
            results.push_back(result.value() ? 1 : 0);  // 1 if exists, 0 if not
        } else {
            results.push_back(ToInt(result.error()));
        }
    }

    return results;
}

std::vector<tl::expected<bool, ErrorCode>> RealClient::batch_is_exist_internal(
    const std::vector<std::string>& keys) {
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        return std::vector<tl::expected<bool, ErrorCode>>(
            keys.size(), tl::unexpected(service.error()));
    }

    if (keys.empty()) {
        LOG(WARNING) << "Empty keys vector provided to batchIsExist_internal";
        return std::vector<tl::expected<bool, ErrorCode>>();
    }

    // Call client BatchIsExist and return the vector<expected> directly
    auto results = (*service)->batch_is_exist(keys);
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i]) {
            LOG_EVERY_N(ERROR, 100)
                << "BatchIsExist failed, first_error=" << results[i].error()
                << ", batch_keys=" << keys.size();
            break;
        }
    }
    return results;
}

int64_t RealClient::get_size(const std::string& key) {
    return ToPyRet(get_size_internal(key));
}

tl::expected<int64_t, ErrorCode> RealClient::get_size_internal(
    const std::string& key) {
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        return tl::unexpected(service.error());
    }
    auto result = (*service)->get_object_size(key);
    if (!result) {
        if (result.error() != ErrorCode::OBJECT_NOT_FOUND &&
            result.error() != ErrorCode::NOT_IMPLEMENTED) {
            LOG_EVERY_N(ERROR, 100) << "GetObjectSize failed, key=" << key
                                    << ", error=" << result.error();
        }
        return tl::unexpected(result.error());
    }
    return static_cast<int64_t>(*result);
}

std::vector<ObjectDescriptor> RealClient::get_replica_desc(
    const std::string& key) {
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        return {};
    }
    auto query_result = (*service)->query(key);
    if (!query_result) {
        std::vector<ObjectDescriptor> replica_list = {};
        if (query_result.error() != ErrorCode::OBJECT_NOT_FOUND) {
            LOG(ERROR) << "Query failed for key: " << key
                       << " with error: " << ToString(query_result.error());
        }
        return replica_list;
    }
    const std::vector<ObjectDescriptor>& replica_list = *query_result;
    if (replica_list.empty()) {
        LOG(ERROR) << "Empty replica list for key: " << key;
    }
    return replica_list;
}

std::map<std::string, std::vector<ObjectDescriptor>>
RealClient::batch_get_replica_desc(const std::vector<std::string>& keys) {
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        return {};
    }
    auto query_results = (*service)->batch_query(keys);
    std::map<std::string, std::vector<ObjectDescriptor>> replica_map;
    if (query_results.size() != keys.size()) {
        LOG(ERROR) << "Batch query response size mismatch in "
                      "batch_get_allocated_buffer_desc: expected "
                   << keys.size() << ", got " << query_results.size() << ".";
        return replica_map;
    }

    for (size_t i = 0; i < query_results.size(); ++i) {
        if (query_results[i]) {
            replica_map[keys[i]] = *query_results[i];
        } else if (query_results[i].error() != ErrorCode::OBJECT_NOT_FOUND) {
            LOG(ERROR) << "batch_get_replica failed for key: " << keys[i]
                       << " with error: " << ToString(query_results[i].error());
        }
    }
    return replica_map;
}

// ============================================================================
// Key removal
// ============================================================================

int RealClient::remove(const std::string& key, bool force) {
    return ToPyRet(remove_internal(key, force));
}

tl::expected<void, ErrorCode> RealClient::remove_internal(
    const std::string& key, bool force) {
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        return tl::unexpected(service.error());
    }
    auto remove_result = (*service)->remove(key, force);
    if (!remove_result) {
        LOG(ERROR) << "Remove failed, key=" << key
                   << ", error=" << remove_result.error();
        return tl::unexpected(remove_result.error());
    }
    return {};
}

long RealClient::remove_by_regex(const std::string& str, bool force) {
    return ToPyRet(remove_by_regex_internal(str, force));
}

tl::expected<long, ErrorCode> RealClient::remove_by_regex_internal(
    const std::string& str, bool force) {
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        return tl::unexpected(service.error());
    }
    auto result = (*service)->remove_by_regex(str, force);
    if (!result) {
        LOG(ERROR) << "removeByRegex_internal failed"
                   << ", error=" << result.error();
    }
    return result;
}

long RealClient::remove_all(bool force) {
    return ToPyRet(remove_all_internal(force));
}

tl::expected<int64_t, ErrorCode> RealClient::remove_all_internal(bool force) {
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        return tl::unexpected(service.error());
    }
    auto result = (*service)->remove_all(force);
    if (!result) {
        LOG(ERROR) << "removeAll_internal failed"
                   << ", error=" << result.error();
    }
    return result;
}

int RealClient::remove_local(const std::string& key) {
    return ToPyRet(remove_local_internal(key));
}

tl::expected<void, ErrorCode> RealClient::remove_local_internal(
    const std::string& key) {
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        return tl::unexpected(service.error());
    }
    auto result = (*service)->remove_local(key);
    if (!result) {
        LOG(ERROR) << "removeLocal_internal failed, error=" << result.error();
    }
    return result;
}

long RealClient::remove_all_local() {
    return ToPyRet(remove_all_local_internal());
}

tl::expected<int64_t, ErrorCode> RealClient::remove_all_local_internal() {
    auto service = get_service_();
    if (!service) {
        LOG(ERROR) << __func__ << ": no service, error=" << service.error();
        return tl::unexpected(service.error());
    }
    auto result = (*service)->remove_all_local();
    if (!result) {
        LOG(ERROR) << "RemoveAllLocal failed, error=" << result.error();
    }
    return result;
}

}  // namespace mooncake
