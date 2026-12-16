#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "storage/distributed/object_storage_adapter.h"

struct redisContext;

namespace mooncake {

class ValkeyEfaDirectEndpoint;

/**
 * @brief Connection settings for the Valkey object storage adapter.
 *
 * Read from MOONCAKE_VALKEY_ADDR (host:port), MOONCAKE_VALKEY_USERNAME,
 * MOONCAKE_VALKEY_PASSWORD, MOONCAKE_VALKEY_POOL_SIZE,
 * MOONCAKE_VALKEY_TIMEOUT_MS, MOONCAKE_VALKEY_TRANSPORT (`tcp`, `rdma` or
 * `efa-direct`), MOONCAKE_VALKEY_EFA_DEVICE, MOONCAKE_VALKEY_TLS,
 * MOONCAKE_VALKEY_TLS_CA_CERT and MOONCAKE_VALKEY_TLS_SERVER_NAME.
 */
struct ValkeyAdapterConfig {
    std::string host = "127.0.0.1";
    int port = 6379;
    std::string username;
    std::string password;
    // Connections per server node.
    int pool_size = 8;
    int timeout_ms = 30000;
    // Move object bytes with server-initiated RDMA (BLOB.RDMA_*): into and
    // out of this process's Transfer Engine buffers (`rdma`, for a server with
    // the module's Transfer Engine backend), or of buffers registered with an
    // efa-direct endpoint of the adapter's own (`efa-direct`, for a server on
    // the module's efa-direct transport, such as ElastiCache).
    bool rdma = false;
    bool efa_direct = false;
    // EFA device for efa-direct, e.g. rdmap159s0; empty picks the first.
    std::string efa_device;
    // TLS on every connection. The server certificate is verified against
    // `tls_ca_cert`, or the system trust store when it is empty.
    bool tls = false;
    std::string tls_ca_cert;
    // Server name for SNI; empty sends none.
    std::string tls_server_name;

    static tl::expected<ValkeyAdapterConfig, ErrorCode> FromEnvironment();
};

// The Valkey Cluster hash slot (0-16383) of a key: CRC16 of the key, or of
// its hash tag (the bytes between the first `{` and the next `}`, if any).
uint16_t ValkeyKeyHashSlot(std::string_view key);

/**
 * @brief Stores Mooncake objects in Valkey through the valkey-large-object
 * module (https://github.com/valkey-io/valkey-large-object).
 *
 * Each logical key maps to the Valkey key `key_prefix/logical_key` (the prefix
 * with leading and trailing slashes stripped, as the OSS adapter does), holding
 * one large object. Logical keys are binary-safe. Valkey may evict objects
 * under its own maxmemory policy; a missing object reads as FILE_NOT_FOUND.
 *
 * Topology: MOONCAKE_VALKEY_ADDR is a standalone server or any node of a
 * Valkey Cluster, such as an ElastiCache configuration endpoint. In cluster
 * mode each key goes to the node that owns its hash slot, from CLUSTER SLOTS;
 * a MOVED reply refreshes the slot map and the request is retried once.
 *
 * Transport: object bytes travel over the RESP connection by default
 * (BLOB.TCP_SET / BLOB.TCP_GET), optionally with TLS. With RDMA the server
 * reads and writes the caller's buffers directly with one-sided RDMA
 * (BLOB.RDMA_SET / BLOB.RDMA_GET):
 * - MOONCAKE_VALKEY_TRANSPORT=rdma: the buffers are this process's Transfer
 *   Engine memory, under the segment bound through BindTransferEndpoint().
 *   That needs the module's Transfer Engine backend on the server.
 * - MOONCAKE_VALKEY_TRANSPORT=efa-direct: the adapter opens its own
 *   efa-direct endpoint, and the buffers are those passed to
 *   RegisterBuffer(). That is what the module's efa-direct transport, e.g.
 *   ElastiCache distributed KV caching, accepts.
 * FileStorage passes both kinds: offload sources (mounted segments) and its
 * load buffers. A request that cannot go over RDMA, e.g. one whose buffer is
 * not registered, is done over TCP.
 *
 * Thread-safe: requests draw connections from per-node pools, and batch
 * requests are grouped by node, spread across its pool and pipelined per
 * connection.
 */
class ValkeyObjectStorageAdapter : public ObjectStorageAdapter {
   public:
    struct TransportStats {
        uint64_t rdma_requests = 0;
        uint64_t tcp_requests = 0;
        // RDMA attempts that were redone over TCP.
        uint64_t rdma_fallbacks = 0;
        // MOVED or ASK replies, each followed by a slot map refresh.
        uint64_t redirects = 0;
    };

    explicit ValkeyObjectStorageAdapter(std::string key_prefix);
    ~ValkeyObjectStorageAdapter() override;

    tl::expected<void, ErrorCode> Put(const std::string& logical_key,
                                      std::span<const char> data) override;
    tl::expected<void, ErrorCode> PutV(const std::string& logical_key,
                                       const iovec* iov, int iovcnt) override;
    tl::expected<size_t, ErrorCode> Get(const std::string& logical_key,
                                        void* buf, size_t len) override;
    std::vector<tl::expected<void, ErrorCode>> PutBatch(
        const std::vector<ObjectPutRequest>& requests) override;
    std::vector<tl::expected<size_t, ErrorCode>> GetBatch(
        const std::vector<ObjectGetRequest>& requests) override;
    tl::expected<bool, ErrorCode> Exists(
        const std::string& logical_key) override;
    tl::expected<void, ErrorCode> Delete(
        const std::string& logical_key) override;
    tl::expected<std::vector<KeyInfo>, ErrorCode> ListKeys() override;
    tl::expected<void, ErrorCode> Init() override;
    tl::expected<void, ErrorCode> CheckHealth() override;
    void BindTransferEndpoint(const std::string& segment_name) override;
    void RegisterBuffer(void* base, size_t size) override;
    void UnregisterBuffer(void* base) override;
    const char* GetName() const override { return "valkey"; }

    TransportStats GetTransportStats() const;
    // Number of nodes serving keys: 1 for a standalone server.
    size_t NodeCount() const;
    // INFO `section` from each node serving keys, e.g. "largeobj_rdma".
    tl::expected<std::vector<std::string>, ErrorCode> Info(
        const std::string& section);

   private:
    struct Node;
    struct Connection {
        Node* node = nullptr;
        redisContext* context = nullptr;
        // BLOB.RDMA_HELLO was tried on this connection, and whether it worked.
        bool rdma_tried = false;
        bool rdma_ready = false;
    };
    class Lease;
    // Runs on a connection to the node that owns a key; returns true if the
    // node redirected the request (MOVED or ASK), so it should be retried.
    using KeyOp = std::function<bool(Connection&)>;

    // `key_prefix_/`, or empty for an empty prefix.
    std::string PhysicalPrefix() const;
    std::string PhysicalKey(const std::string& logical_key) const;

    tl::expected<redisContext*, ErrorCode> Connect(const std::string& host,
                                                   int port) const;
    Node* NodeAt(const std::string& host, int port);
    Node* NodeForKey(const std::string& key);
    std::vector<Node*> ServingNodes();
    tl::expected<void, ErrorCode> RefreshSlots();
    // `op` on the owner of `key`, once more after a redirect. Returns false if
    // no connection to the owner could be made.
    bool RunOnKey(const std::string& key, const KeyOp& op);

    Connection* Acquire(Node& node);
    void Release(Connection* connection);
    // Whether this connection carries RDMA, opening its session on first use.
    bool EnsureRdma(Connection& connection);
    // The memory key of each region, or false if one is not reachable by the
    // server (efa-direct: not inside a registered buffer).
    bool RegionKeys(const iovec* iov, int iovcnt,
                    std::vector<uint64_t>& keys) const;

    // Each returns true on a redirect, leaving `result` unset.
    bool PutOn(Connection& connection, const std::string& key, const iovec* iov,
               int iovcnt, tl::expected<void, ErrorCode>& result);
    bool TcpPutOn(Connection& connection, const std::string& key,
                  const iovec* iov, int iovcnt,
                  tl::expected<void, ErrorCode>& result);
    bool TcpGetOn(Connection& connection, const std::string& key, void* buf,
                  size_t len, tl::expected<size_t, ErrorCode>& result);
    // Pipelined gets of `indices` on one node (a connection from its pool, or
    // `connection`); requests it redirects are added to `redirected`.
    void GetOnNode(Node& node, const std::vector<ObjectGetRequest>& requests,
                   const std::vector<size_t>& indices,
                   std::vector<tl::expected<size_t, ErrorCode>>& results,
                   std::vector<size_t>& redirected);
    void GetOnConnection(Connection& connection,
                         const std::vector<ObjectGetRequest>& requests,
                         const std::vector<size_t>& indices,
                         std::vector<tl::expected<size_t, ErrorCode>>& results,
                         std::vector<size_t>& redirected);
    void NoteRedirect();

    std::string key_prefix_;
    ValkeyAdapterConfig config_;
    // Opaque hiredis redisSSLContext; null without TLS.
    void* ssl_context_ = nullptr;
    std::mutex endpoint_mutex_;
    std::string transfer_endpoint_;

    // efa-direct: the endpoint, opened by Init(), and every buffer passed to
    // RegisterBuffer(), so ones that come before Init() are registered then.
    std::mutex buffers_mutex_;
    std::map<void*, size_t> buffers_;
    std::shared_ptr<ValkeyEfaDirectEndpoint> efa_;

    // Topology. Nodes are never removed, so Node pointers stay valid.
    mutable std::shared_mutex topology_mutex_;
    std::vector<std::unique_ptr<Node>> nodes_;
    bool cluster_ = false;
    // Owner of each hash slot, in cluster mode (16384 entries; on the heap so
    // the adapter stays small enough to live on a stack).
    std::vector<Node*> slots_;
    Node* seed_ = nullptr;
    std::mutex refresh_mutex_;

    std::atomic<uint64_t> rdma_requests_{0};
    std::atomic<uint64_t> tcp_requests_{0};
    std::atomic<uint64_t> rdma_fallbacks_{0};
    std::atomic<uint64_t> redirects_{0};
};

}  // namespace mooncake
