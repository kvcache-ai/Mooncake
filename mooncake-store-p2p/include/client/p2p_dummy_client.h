#pragma once

#include "client/p2p_client_config.h"
#include <csignal>
#include <ylt/coro_io/client_pool.hpp>
#include <ylt/coro_rpc/coro_rpc_client.hpp>

#include "client/p2p_pyclient.h"
#include "client/shm_helper.h"
#include <atomic>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <thread>

namespace mooncake {

class DummyClient : public PyClient {
   public:
    DummyClient();
    ~DummyClient();

    int64_t UnregisterShm();

    int Setup(DummyClientConfig& config);

    bool IsInitialized() const override { return ping_running_.load(); }

    int InitAll(const std::string& protocol, const std::string& device_name,
                size_t mount_segment_size) override {
        // Dummy client does not support real setup
        return -1;
    }

    uint64_t AllocFromMemPool(size_t size) override;

    // if a dummy client has connected to a real client,
    // return the mode of real client
    DeploymentMode GetDeploymentMode() const override {
        return deployment_mode_;
    }

    int Put(const std::string& key, std::span<const char> value,
            const std::optional<WriteConfig>& config = std::nullopt) override;

    int RegisterBuffer(void* buffer, size_t size) override;

    int UnregisterBuffer(void* buffer) override;

    int64_t GetInto(
        const std::string& key, void* buffer, size_t size,
        const std::optional<ReadConfig>& config = std::nullopt) override;

    std::vector<int64_t> BatchGetInto(
        const std::vector<std::string>& keys, const std::vector<void*>& buffers,
        const std::vector<size_t>& sizes,
        const std::optional<ReadConfig>& config = std::nullopt) override;

    std::vector<int> BatchGetIntoMultiBuffers(
        const std::vector<std::string>& keys,
        const std::vector<std::vector<void*>>& all_buffers,
        const std::vector<std::vector<size_t>>& all_sizes,
        bool aggregate_same_segment_task,
        const std::optional<ReadConfig>& config = std::nullopt) override;

    int PutFrom(
        const std::string& key, void* buffer, size_t size,
        const std::optional<WriteConfig>& config = std::nullopt) override;

    int PutFromWithMetadata(
        const std::string& key, void* buffer, void* metadata_buffer,
        size_t size, size_t metadata_size,
        const std::optional<WriteConfig>& config = std::nullopt) override;

    std::vector<int> BatchPutFrom(
        const std::vector<std::string>& keys, const std::vector<void*>& buffers,
        const std::vector<size_t>& sizes,
        const std::optional<WriteConfig>& config = std::nullopt) override;

    std::vector<int> BatchPutFromMultiBuffers(
        const std::vector<std::string>& keys,
        const std::vector<std::vector<void*>>& all_buffers,
        const std::vector<std::vector<size_t>>& all_sizes,
        const std::optional<WriteConfig>& config = std::nullopt) override;

    std::shared_ptr<BufferHandle> GetBuffer(
        const std::string& key,
        const std::optional<ReadConfig>& config = std::nullopt) override;

    // Byte RPCs copy the payload. Prefer get_into or batch_get_into for
    // performance-sensitive reads into registered SHM.
    tl::expected<std::string, ErrorCode> Get(
        const std::string& key,
        const std::optional<ReadConfig>& config = std::nullopt);

    std::vector<tl::expected<std::string, ErrorCode>> GetBatch(
        const std::vector<std::string>& keys,
        const std::optional<ReadConfig>& config = std::nullopt);

    std::vector<std::shared_ptr<BufferHandle>> BatchGetBuffer(
        const std::vector<std::string>& keys,
        const std::optional<ReadConfig>& config = std::nullopt) override;

    int PutParts(
        const std::string& key, std::vector<std::span<const char>> values,
        const std::optional<WriteConfig>& config = std::nullopt) override;

    int PutBatch(
        const std::vector<std::string>& keys,
        const std::vector<std::span<const char>>& values,
        const std::optional<WriteConfig>& config = std::nullopt) override;

    [[nodiscard]] std::string GetHostname() const override;

    int Remove(const std::string& key, bool force = false) override;

    long RemoveByRegex(const std::string& str, bool force = false) override;

    long RemoveAll(bool force = false) override;

    long RemoveAllLocal() override;

    int RemoveLocal(const std::string& key) override;

    int IsExist(const std::string& key) override;

    std::vector<int> BatchIsExist(
        const std::vector<std::string>& keys) override;

    int64_t GetSize(const std::string& key) override;

    std::map<std::string, std::vector<ObjectDescriptor>> batch_get_replica_desc(
        const std::vector<std::string>& keys);
    std::vector<ObjectDescriptor> get_replica_desc(const std::string& key);

    int TearDownAll() override;

   private:
    ErrorCode connect_(const std::string& server_address);

    int register_shm_via_ipc_(const ShmHelper::ShmSegment* shm,
                              bool is_local = false);

    bool reregister_all_shms_();

    /**
     * @brief Generic RPC invocation helper for single-result operations
     * @tparam ServiceMethod Pointer to WrappedMasterService member function
     * @tparam ReturnType The expected return type of the RPC call
     * @tparam Args Parameter types for the RPC call
     * @param args Arguments to pass to the RPC call
     * @return The result of the RPC call
     */
    template <auto ServiceMethod, typename ReturnType, typename... Args>
    [[nodiscard]] tl::expected<ReturnType, ErrorCode> invoke_rpc_(
        Args&&... args);

    /**
     * @brief Generic RPC invocation helper for batch operations
     * @tparam ServiceMethod Pointer to WrappedMasterService member function
     * @tparam ResultType The expected return type of the RPC call
     * @tparam Args Parameter types for the RPC call
     * @param input_size Size of input batch for error handling
     * @param args Arguments to pass to the RPC call
     * @return Vector of results from the batch RPC call
     */
    template <auto ServiceMethod, typename ResultType, typename... Args>
    [[nodiscard]] std::vector<tl::expected<ResultType, ErrorCode>>
    invoke_batch_rpc_(size_t input_size, Args&&... args);

    /**
     * @brief Accessor for the coro_rpc_client pool. Since coro_rpc_client
     * pool cannot reconnect to a different address, a new coro_rpc_client
     * pool is created if the address is different from the current one.
     */
    class RpcClientAccessor {
       public:
        void SetClientPool(
            std::shared_ptr<coro_io::client_pool<coro_rpc::coro_rpc_client>>
                client_pool) {
            std::lock_guard<std::shared_mutex> lock(client_mutex_);
            client_pool_ = client_pool;
        }

        std::shared_ptr<coro_io::client_pool<coro_rpc::coro_rpc_client>>
        GetClientPool() {
            std::shared_lock<std::shared_mutex> lock(client_mutex_);
            return client_pool_;
        }

       private:
        mutable std::shared_mutex client_mutex_;
        std::shared_ptr<coro_io::client_pool<coro_rpc::coro_rpc_client>>
            client_pool_;
    };
    RpcClientAccessor client_accessor_;

    // The client identification.
    const UUID client_id_;

    std::shared_ptr<coro_io::client_pools<coro_rpc::coro_rpc_client>>
        client_pools_;

    // Mutex to insure the Connect function is atomic.
    mutable Mutex connect_mutex_;
    // The address which is passed to the coro_rpc_client
    std::string client_addr_param_ GUARDED_BY(connect_mutex_);

    DeploymentMode deployment_mode_ = DeploymentMode::UNKNOWN;

    // Serialize registration and unregistration with replay so an older
    // snapshot cannot re-register a segment after its removal.
    std::mutex shm_mutex_;
    ShmHelper* shm_helper_ = nullptr;
    std::string ipc_socket_path_;

    // Shares the business pool unless a dedicated heartbeat port is set.
    std::shared_ptr<coro_io::client_pool<coro_rpc::coro_rpc_client>>
        heartbeat_pool_;
    std::thread ping_thread_;
    std::atomic<bool> ping_running_{false};
    void ping_thread_main_();
    std::atomic<bool> connected_{false};
};

}  // namespace mooncake
