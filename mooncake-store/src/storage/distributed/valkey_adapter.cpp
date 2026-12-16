#include "storage/distributed/valkey_adapter.h"

#include <arpa/inet.h>
#include <glog/logging.h>
#include <hiredis/hiredis.h>
#ifdef HAVE_VALKEY_TLS
#include <hiredis/hiredis_ssl.h>
#endif

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>

#include "environ.h"
#include "environment_value_parser.h"
#include "environment_variables.h"
#ifdef HAVE_VALKEY_EFA
#include "storage/distributed/valkey_efa_direct.h"
#endif

namespace mooncake {
namespace {

using Reply = std::unique_ptr<redisReply, decltype(&freeReplyObject)>;

Reply MakeReply(void* reply) {
    return Reply(static_cast<redisReply*>(reply), &freeReplyObject);
}

// One command as binary-safe argv.
struct Command {
    std::vector<const char*> argv;
    std::vector<size_t> argvlen;

    Command& Arg(const char* data, size_t len) {
        argv.push_back(data);
        argvlen.push_back(len);
        return *this;
    }
    Command& Arg(const std::string& value) {
        return Arg(value.data(), value.size());
    }
};

Reply Run(redisContext* context, const Command& command) {
    // hiredis takes `const char**` but does not modify the array.
    return MakeReply(redisCommandArgv(
        context, static_cast<int>(command.argv.size()),
        const_cast<const char**>(command.argv.data()), command.argvlen.data()));
}

// A MOVED or ASK reply: the key's slot is served by another node.
bool IsRedirect(const redisReply* reply) {
    if (!reply || reply->type != REDIS_REPLY_ERROR || !reply->str) {
        return false;
    }
    const std::string_view error(reply->str, reply->len);
    return error.starts_with("MOVED ") || error.starts_with("ASK ");
}

bool IsIpLiteral(const std::string& host) {
    unsigned char buf[sizeof(in6_addr)];
    return inet_pton(AF_INET, host.c_str(), buf) == 1 ||
           inet_pton(AF_INET6, host.c_str(), buf) == 1;
}

// CRC16-CCITT (XMODEM), the checksum Valkey Cluster hashes keys with.
constexpr std::array<uint16_t, 256> MakeCrc16Table() {
    std::array<uint16_t, 256> table{};
    for (uint32_t i = 0; i < 256; ++i) {
        uint32_t crc = i << 8;
        for (int bit = 0; bit < 8; ++bit) {
            crc = (crc & 0x8000) ? (crc << 1) ^ 0x1021 : crc << 1;
        }
        table[i] = static_cast<uint16_t>(crc);
    }
    return table;
}
constexpr std::array<uint16_t, 256> kCrc16Table = MakeCrc16Table();

uint16_t Crc16(std::string_view data) {
    uint16_t crc = 0;
    for (unsigned char c : data) {
        crc = static_cast<uint16_t>((crc << 8) ^
                                    kCrc16Table[((crc >> 8) ^ c) & 0xff]);
    }
    return crc;
}

// Escape glob metacharacters so a key prefix matches literally in SCAN.
std::string GlobEscape(const std::string& value) {
    std::string escaped;
    escaped.reserve(value.size());
    for (char c : value) {
        if (c == '*' || c == '?' || c == '[' || c == ']' || c == '\\') {
            escaped.push_back('\\');
        }
        escaped.push_back(c);
    }
    return escaped;
}

tl::expected<void, ErrorCode> PutResult(const Reply& reply) {
    if (!reply) return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    if (reply->type == REDIS_REPLY_STATUS) return {};
    if (reply->type == REDIS_REPLY_ERROR) {
        LOG(ERROR) << "Valkey BLOB.TCP_SET failed: "
                   << std::string(reply->str, reply->len);
    }
    return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
}

tl::expected<size_t, ErrorCode> GetResult(const Reply& reply, void* buf,
                                          size_t len) {
    if (!reply) return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    if (reply->type == REDIS_REPLY_NIL) {
        return tl::make_unexpected(ErrorCode::FILE_NOT_FOUND);
    }
    if (reply->type != REDIS_REPLY_STRING) {
        if (reply->type == REDIS_REPLY_ERROR) {
            LOG(ERROR) << "Valkey BLOB.TCP_GET failed: "
                       << std::string(reply->str, reply->len);
        }
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }
    // Like a ranged object-store read: the caller asks for exactly `len`
    // bytes from the start of the object.
    if (reply->len < len) {
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }
    std::memcpy(buf, reply->str, len);
    return len;
}

std::string HexEncode(const std::string& bytes) {
    static constexpr char kDigits[] = "0123456789abcdef";
    std::string hex;
    hex.reserve(bytes.size() * 2);
    for (unsigned char c : bytes) {
        hex.push_back(kDigits[c >> 4]);
        hex.push_back(kDigits[c & 0xf]);
    }
    return hex;
}

// BLOB.RDMA_GET replies [object length, crc32c]; nil for a missing key.
// `nullopt` means the server could not serve this request over RDMA.
std::optional<tl::expected<size_t, ErrorCode>> RdmaGetResult(const Reply& reply,
                                                             size_t len) {
    if (!reply) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    if (reply->type == REDIS_REPLY_NIL) {
        return tl::make_unexpected(ErrorCode::FILE_NOT_FOUND);
    }
    if (reply->type != REDIS_REPLY_ARRAY || reply->elements < 1 ||
        reply->element[0]->type != REDIS_REPLY_INTEGER) {
        return std::nullopt;
    }
    // The object filled the front of the buffer; a shorter object than asked
    // for fails like an overlong ranged read.
    if (static_cast<size_t>(reply->element[0]->integer) != len) {
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }
    return len;
}

// Whether a failed BLOB.RDMA_SET would fail the same way over TCP:
// BLOB.TCP_SET applies the same type, length and memory checks, so resending
// the object there only moves the bytes for nothing.
bool TcpSetWouldFailToo(const redisReply& reply) {
    if (reply.type != REDIS_REPLY_ERROR || !reply.str) return false;
    const std::string_view error(reply.str, reply.len);
    return error.starts_with("OOM ") || error.starts_with("WRONGTYPE") ||
           error == "ERR max object size exceeded" ||
           error == "ERR object length must be > 0";
}

// Append the (rkey, addr, len) triples of a BLOB.RDMA_* command. The key is
// unused with the Transfer Engine backend, which resolves it from the segment.
// Appends a (key, address, length) triple per region. `storage` holds the
// text and must not grow until the command has been sent.
void AppendRegions(Command& command, std::vector<std::string>& storage,
                   const iovec* iov, int iovcnt,
                   const std::vector<uint64_t>& keys) {
    const size_t first = storage.size();
    storage.reserve(first + static_cast<size_t>(iovcnt) * 3);
    for (int i = 0; i < iovcnt; ++i) {
        storage.push_back(std::to_string(keys[i]));
        storage.push_back(
            std::to_string(reinterpret_cast<uintptr_t>(iov[i].iov_base)));
        storage.push_back(std::to_string(iov[i].iov_len));
    }
    for (size_t i = first; i < storage.size(); ++i) command.Arg(storage[i]);
}

std::string HexDecode(const char* hex, size_t len) {
    auto digit = [](char c) -> int {
        if (c >= '0' && c <= '9') return c - '0';
        if (c >= 'a' && c <= 'f') return c - 'a' + 10;
        if (c >= 'A' && c <= 'F') return c - 'A' + 10;
        return -1;
    };
    std::string bytes;
    if (len % 2) return bytes;
    bytes.reserve(len / 2);
    for (size_t i = 0; i < len; i += 2) {
        const int high = digit(hex[i]), low = digit(hex[i + 1]);
        if (high < 0 || low < 0) return {};
        bytes.push_back(static_cast<char>(high << 4 | low));
    }
    return bytes;
}

}  // namespace

uint16_t ValkeyKeyHashSlot(std::string_view key) {
    const size_t open = key.find('{');
    if (open != std::string_view::npos) {
        const size_t close = key.find('}', open + 1);
        if (close != std::string_view::npos && close > open + 1) {
            key = key.substr(open + 1, close - open - 1);
        }
    }
    return Crc16(key) & 16383;
}

// ─── Config ──────────────────────────────────────────────────────────────────

tl::expected<ValkeyAdapterConfig, ErrorCode>
ValkeyAdapterConfig::FromEnvironment() {
    using Variables = ValkeyAdapterEnvironmentVariables;
    ValkeyAdapterConfig config;
    const auto addr = Environ::Read(Variables::MOONCAKE_VALKEY_ADDR);
    if (addr.has_value() && !addr->empty()) {
        const auto colon = addr->rfind(':');
        if (colon == std::string::npos || colon == 0) {
            LOG(ERROR) << "MOONCAKE_VALKEY_ADDR must be host:port: " << *addr;
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        const auto port =
            TryParseEnvironmentValue<int>(addr->substr(colon + 1));
        if (!port.has_value() || *port <= 0 || *port > 65535) {
            LOG(ERROR) << "MOONCAKE_VALKEY_ADDR has an invalid port: " << *addr;
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        config.host = addr->substr(0, colon);
        config.port = *port;
    }
    config.username =
        Environ::Read(Variables::MOONCAKE_VALKEY_USERNAME).value_or("");
    config.password =
        Environ::Read(Variables::MOONCAKE_VALKEY_PASSWORD).value_or("");
    config.pool_size =
        Environ::ReadOr(Variables::MOONCAKE_VALKEY_POOL_SIZE, config.pool_size);
    config.timeout_ms = Environ::ReadOr(Variables::MOONCAKE_VALKEY_TIMEOUT_MS,
                                        config.timeout_ms);
    const auto transport =
        Environ::Read(Variables::MOONCAKE_VALKEY_TRANSPORT).value_or("tcp");
    if (transport == "rdma") {
        config.rdma = true;
    } else if (transport == "efa-direct") {
        config.rdma = true;
        config.efa_direct = true;
    } else if (transport != "tcp") {
        LOG(ERROR)
            << "MOONCAKE_VALKEY_TRANSPORT must be tcp, rdma or efa-direct: "
            << transport;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    config.efa_device =
        Environ::Read(Variables::MOONCAKE_VALKEY_EFA_DEVICE).value_or("");
    config.tls = Environ::ReadOr(Variables::MOONCAKE_VALKEY_TLS, false);
    config.tls_ca_cert =
        Environ::Read(Variables::MOONCAKE_VALKEY_TLS_CA_CERT).value_or("");
    config.tls_server_name =
        Environ::Read(Variables::MOONCAKE_VALKEY_TLS_SERVER_NAME).value_or("");
    // Default SNI: the configured host name, e.g. a configuration endpoint.
    if (config.tls && config.tls_server_name.empty() &&
        !IsIpLiteral(config.host)) {
        config.tls_server_name = config.host;
    }
    if (config.pool_size <= 0 || config.timeout_ms <= 0) {
        LOG(ERROR)
            << "MOONCAKE_VALKEY_POOL_SIZE and MOONCAKE_VALKEY_TIMEOUT_MS "
               "must be positive";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return config;
}

// ─── Connection pool ─────────────────────────────────────────────────────────

// One server node and its connections, opened on demand up to pool_size.
struct ValkeyObjectStorageAdapter::Node {
    std::string host;
    int port = 0;
    std::mutex mutex;
    std::condition_variable cv;
    std::vector<Connection*> idle;
    std::vector<std::unique_ptr<Connection>> all;
    int opening = 0;
};

class ValkeyObjectStorageAdapter::Lease {
   public:
    Lease(ValkeyObjectStorageAdapter& adapter, Node& node)
        : adapter_(adapter), connection_(adapter.Acquire(node)) {}
    ~Lease() {
        if (connection_) adapter_.Release(connection_);
    }
    Lease(const Lease&) = delete;
    Lease& operator=(const Lease&) = delete;

    explicit operator bool() const { return connection_ != nullptr; }
    Connection& operator*() const { return *connection_; }
    redisContext* get() const { return connection_->context; }

   private:
    ValkeyObjectStorageAdapter& adapter_;
    Connection* connection_;
};

ValkeyObjectStorageAdapter::ValkeyObjectStorageAdapter(std::string key_prefix)
    : key_prefix_(std::move(key_prefix)) {
    const size_t first = key_prefix_.find_first_not_of('/');
    if (first == std::string::npos) {
        key_prefix_.clear();
        return;
    }
    key_prefix_.erase(0, first);
    while (!key_prefix_.empty() && key_prefix_.back() == '/') {
        key_prefix_.pop_back();
    }
}

ValkeyObjectStorageAdapter::~ValkeyObjectStorageAdapter() {
    for (const auto& node : nodes_) {
        for (const auto& connection : node->all) {
            redisFree(connection->context);
        }
    }
#ifdef HAVE_VALKEY_TLS
    if (ssl_context_) {
        redisFreeSSLContext(static_cast<redisSSLContext*>(ssl_context_));
    }
#endif
}

std::string ValkeyObjectStorageAdapter::PhysicalPrefix() const {
    return key_prefix_.empty() ? std::string() : key_prefix_ + "/";
}

std::string ValkeyObjectStorageAdapter::PhysicalKey(
    const std::string& logical_key) const {
    return PhysicalPrefix() + logical_key;
}

tl::expected<redisContext*, ErrorCode> ValkeyObjectStorageAdapter::Connect(
    const std::string& host, int port) const {
    const timeval timeout{config_.timeout_ms / 1000,
                          (config_.timeout_ms % 1000) * 1000};
    redisContext* context =
        redisConnectWithTimeout(host.c_str(), port, timeout);
    if (!context || context->err) {
        LOG(ERROR) << "Valkey connect to " << host << ":" << port << " failed: "
                   << (context ? context->errstr : "out of memory");
        if (context) redisFree(context);
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    redisSetTimeout(context, timeout);
#ifdef HAVE_VALKEY_TLS
    if (ssl_context_ &&
        redisInitiateSSLWithContext(
            context, static_cast<redisSSLContext*>(ssl_context_)) != REDIS_OK) {
        LOG(ERROR) << "Valkey TLS handshake with " << host << ":" << port
                   << " failed: " << context->errstr;
        redisFree(context);
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
#endif
    if (!config_.password.empty()) {
        Command auth;
        auth.Arg("AUTH", 4);
        if (!config_.username.empty()) auth.Arg(config_.username);
        auth.Arg(config_.password);
        auto reply = Run(context, auth);
        if (!reply || reply->type == REDIS_REPLY_ERROR) {
            LOG(ERROR) << "Valkey AUTH with " << host << ":" << port
                       << " failed"
                       << (reply ? ": " + std::string(reply->str, reply->len)
                                 : std::string(config_.tls
                                                   ? ""
                                                   : " (no reply; if the "
                                                     "server requires TLS, "
                                                     "set MOONCAKE_VALKEY_"
                                                     "TLS=1)"));
            redisFree(context);
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
    }
    return context;
}

ValkeyObjectStorageAdapter::Connection* ValkeyObjectStorageAdapter::Acquire(
    Node& node) {
    std::unique_lock<std::mutex> lock(node.mutex);
    while (true) {
        if (!node.idle.empty()) {
            Connection* connection = node.idle.back();
            node.idle.pop_back();
            return connection;
        }
        if (static_cast<int>(node.all.size()) + node.opening <
            config_.pool_size) {
            ++node.opening;
            lock.unlock();
            auto context = Connect(node.host, node.port);
            lock.lock();
            --node.opening;
            if (!context) {
                node.cv.notify_one();
                return nullptr;
            }
            node.all.push_back(std::make_unique<Connection>());
            Connection* connection = node.all.back().get();
            connection->node = &node;
            connection->context = *context;
            return connection;
        }
        node.cv.wait(lock);
    }
}

void ValkeyObjectStorageAdapter::Release(Connection* connection) {
    // A connection that hit an I/O error (e.g. a timeout) cannot be reused:
    // replace it. If the server is unreachable, keep the broken one; requests
    // on it fail fast and the next Release() tries again. Do not use
    // redisReconnect(): it would not repeat AUTH, and a connection that came
    // back unauthenticated fails every command without setting `err`, so it
    // would never be replaced. A new connection has no RDMA session yet.
    Node& node = *connection->node;
    if (connection->context->err) {
        auto fresh = Connect(node.host, node.port);
        if (fresh) {
            redisFree(connection->context);
            connection->context = *fresh;
            connection->rdma_tried = false;
            connection->rdma_ready = false;
        }
    }
    {
        std::lock_guard<std::mutex> lock(node.mutex);
        node.idle.push_back(connection);
    }
    node.cv.notify_one();
}

// ─── Topology ────────────────────────────────────────────────────────────────

// Caller holds topology_mutex_ exclusively.
ValkeyObjectStorageAdapter::Node* ValkeyObjectStorageAdapter::NodeAt(
    const std::string& host, int port) {
    for (const auto& node : nodes_) {
        if (node->host == host && node->port == port) return node.get();
    }
    nodes_.push_back(std::make_unique<Node>());
    nodes_.back()->host = host;
    nodes_.back()->port = port;
    return nodes_.back().get();
}

ValkeyObjectStorageAdapter::Node* ValkeyObjectStorageAdapter::NodeForKey(
    const std::string& key) {
    std::shared_lock<std::shared_mutex> lock(topology_mutex_);
    if (!cluster_ || slots_.empty()) return seed_;
    Node* node = slots_[ValkeyKeyHashSlot(key)];
    return node ? node : seed_;
}

std::vector<ValkeyObjectStorageAdapter::Node*>
ValkeyObjectStorageAdapter::ServingNodes() {
    std::shared_lock<std::shared_mutex> lock(topology_mutex_);
    if (!cluster_ || slots_.empty()) return {seed_};
    std::vector<Node*> nodes;
    for (Node* node : slots_) {
        if (node &&
            std::find(nodes.begin(), nodes.end(), node) == nodes.end()) {
            nodes.push_back(node);
        }
    }
    return nodes;
}

size_t ValkeyObjectStorageAdapter::NodeCount() const {
    std::shared_lock<std::shared_mutex> lock(topology_mutex_);
    if (!cluster_ || slots_.empty()) return 1;
    std::vector<Node*> nodes;
    for (Node* node : slots_) {
        if (node &&
            std::find(nodes.begin(), nodes.end(), node) == nodes.end()) {
            nodes.push_back(node);
        }
    }
    return nodes.size();
}

tl::expected<void, ErrorCode> ValkeyObjectStorageAdapter::RefreshSlots() {
    std::lock_guard<std::mutex> refresh(refresh_mutex_);
    std::vector<Node*> candidates;
    {
        std::shared_lock<std::shared_mutex> lock(topology_mutex_);
        candidates.push_back(seed_);
        for (const auto& node : nodes_) {
            if (node.get() != seed_) candidates.push_back(node.get());
        }
    }
    for (Node* source : candidates) {
        Lease lease(*this, *source);
        if (!lease) continue;
        auto reply = MakeReply(redisCommand(lease.get(), "CLUSTER SLOTS"));
        if (!reply || reply->type != REDIS_REPLY_ARRAY) continue;
        struct Range {
            long long first, last;
            std::string host;
            int port;
        };
        std::vector<Range> ranges;
        for (size_t i = 0; i < reply->elements; ++i) {
            const redisReply* entry = reply->element[i];
            if (entry->type != REDIS_REPLY_ARRAY || entry->elements < 3) {
                continue;
            }
            const redisReply* primary = entry->element[2];
            if (primary->type != REDIS_REPLY_ARRAY || primary->elements < 2) {
                continue;
            }
            // An empty host means the node we asked.
            std::string host(
                primary->element[0]->str ? primary->element[0]->str : "",
                primary->element[0]->len);
            if (host.empty() || host == "?") host = source->host;
            ranges.push_back({entry->element[0]->integer,
                              entry->element[1]->integer, std::move(host),
                              static_cast<int>(primary->element[1]->integer)});
        }
        std::unique_lock<std::shared_mutex> lock(topology_mutex_);
        std::vector<Node*> slots(16384, nullptr);
        for (const auto& range : ranges) {
            Node* node = NodeAt(range.host, range.port);
            for (long long slot = range.first;
                 slot <= range.last && slot < 16384; ++slot) {
                slots[slot] = node;
            }
        }
        slots_ = std::move(slots);
        return {};
    }
    LOG(ERROR) << "Valkey CLUSTER SLOTS failed on every known node";
    return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
}

void ValkeyObjectStorageAdapter::NoteRedirect() {
    redirects_.fetch_add(1, std::memory_order_relaxed);
    (void)RefreshSlots();
}

bool ValkeyObjectStorageAdapter::RunOnKey(const std::string& key,
                                          const KeyOp& op) {
    for (int attempt = 0; attempt < 2; ++attempt) {
        bool redirected = false;
        {
            Lease lease(*this, *NodeForKey(key));
            if (!lease) return false;
            redirected = op(*lease);
        }
        if (!redirected) return true;
        NoteRedirect();
    }
    LOG(ERROR) << "Valkey kept redirecting a request after a slot refresh";
    return true;
}

// ─── RDMA session ────────────────────────────────────────────────────────────

void ValkeyObjectStorageAdapter::BindTransferEndpoint(
    const std::string& segment_name) {
    std::lock_guard<std::mutex> lock(endpoint_mutex_);
    transfer_endpoint_ = segment_name;
}

void ValkeyObjectStorageAdapter::RegisterBuffer(void* base, size_t size) {
    std::lock_guard<std::mutex> lock(buffers_mutex_);
    buffers_[base] = size;
#ifdef HAVE_VALKEY_EFA
    if (efa_) efa_->Register(base, size);
#endif
}

void ValkeyObjectStorageAdapter::UnregisterBuffer(void* base) {
    std::lock_guard<std::mutex> lock(buffers_mutex_);
    buffers_.erase(base);
#ifdef HAVE_VALKEY_EFA
    if (efa_) efa_->Unregister(base);
#endif
}

bool ValkeyObjectStorageAdapter::RegionKeys(const iovec* iov, int iovcnt,
                                            std::vector<uint64_t>& keys) const {
    keys.assign(static_cast<size_t>(iovcnt), 0);
    // Transfer Engine resolves each address on the server side.
    if (!config_.efa_direct) return true;
#ifdef HAVE_VALKEY_EFA
    if (!efa_) return false;
    for (int i = 0; i < iovcnt; ++i) {
        auto key = efa_->KeyFor(iov[i].iov_base, iov[i].iov_len);
        if (!key) return false;
        keys[i] = *key;
    }
    return true;
#else
    return false;
#endif
}

bool ValkeyObjectStorageAdapter::EnsureRdma(Connection& connection) {
    if (!config_.rdma) return false;
    if (connection.rdma_tried) return connection.rdma_ready;
    std::string endpoint;
    if (config_.efa_direct) {
#ifdef HAVE_VALKEY_EFA
        if (efa_) endpoint = efa_->Address();
#endif
    } else {
        std::lock_guard<std::mutex> lock(endpoint_mutex_);
        endpoint = transfer_endpoint_;
    }
    // Before a segment is bound, stay on TCP and try again next time.
    if (endpoint.empty()) return false;
    connection.rdma_tried = true;
    const std::string hex = HexEncode(endpoint);
    Command hello;
    hello.Arg("BLOB.RDMA_HELLO", 15).Arg(hex);
    auto reply = Run(connection.context, hello);
    connection.rdma_ready = reply && reply->type == REDIS_REPLY_ARRAY;
#ifdef HAVE_VALKEY_EFA
    // efa-direct takes RMA only from peers in its address vector: add the
    // server's (one per server EFA device).
    if (connection.rdma_ready && config_.efa_direct) {
        for (size_t i = 0; i < reply->elements; ++i) {
            const redisReply* address = reply->element[i];
            if (address->type != REDIS_REPLY_STRING ||
                !efa_->AddPeer(HexDecode(address->str, address->len))) {
                connection.rdma_ready = false;
            }
        }
    }
#endif
    if (!connection.rdma_ready) {
        LOG(WARNING) << "Valkey BLOB.RDMA_HELLO for "
                     << (config_.efa_direct ? std::string("efa-direct")
                                            : "segment " + endpoint)
                     << " failed ("
                     << (reply && reply->type == REDIS_REPLY_ERROR
                             ? std::string(reply->str, reply->len)
                             : std::string("no reply"))
                     << "); this connection uses TCP";
    }
    return connection.rdma_ready;
}

tl::expected<std::vector<std::string>, ErrorCode>
ValkeyObjectStorageAdapter::Info(const std::string& section) {
    std::vector<std::string> infos;
    for (Node* node : ServingNodes()) {
        Lease lease(*this, *node);
        if (!lease) {
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        Command command;
        command.Arg("INFO", 4).Arg(section);
        auto reply = Run(lease.get(), command);
        if (!reply || reply->type != REDIS_REPLY_STRING) {
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        infos.emplace_back(reply->str, reply->len);
    }
    return infos;
}

ValkeyObjectStorageAdapter::TransportStats
ValkeyObjectStorageAdapter::GetTransportStats() const {
    return {rdma_requests_.load(), tcp_requests_.load(), rdma_fallbacks_.load(),
            redirects_.load()};
}

// ─── Init ────────────────────────────────────────────────────────────────────

tl::expected<void, ErrorCode> ValkeyObjectStorageAdapter::Init() {
    auto config = ValkeyAdapterConfig::FromEnvironment();
    if (!config) return tl::make_unexpected(config.error());
    config_ = std::move(*config);
    if (config_.tls) {
#ifdef HAVE_VALKEY_TLS
        redisInitOpenSSL();
        redisSSLOptions options{};
        options.cacert_filename =
            config_.tls_ca_cert.empty() ? nullptr : config_.tls_ca_cert.c_str();
        options.server_name = config_.tls_server_name.empty()
                                  ? nullptr
                                  : config_.tls_server_name.c_str();
        options.verify_mode = REDIS_SSL_VERIFY_PEER;
        redisSSLContextError error = REDIS_SSL_CTX_NONE;
        ssl_context_ = redisCreateSSLContextWithOptions(&options, &error);
        if (!ssl_context_) {
            LOG(ERROR) << "Valkey TLS setup failed: "
                       << redisSSLContextGetError(error);
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
#else
        LOG(ERROR) << "MOONCAKE_VALKEY_TLS is set, but this build has no TLS "
                      "support (hiredis_ssl and OpenSSL)";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
#endif
    }
    if (config_.efa_direct) {
#ifdef HAVE_VALKEY_EFA
        auto endpoint = ValkeyEfaDirectEndpoint::Open(config_.efa_device);
        if (!endpoint) return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        std::lock_guard<std::mutex> lock(buffers_mutex_);
        efa_ = std::move(endpoint);
        for (const auto& [base, size] : buffers_) efa_->Register(base, size);
#else
        LOG(ERROR) << "MOONCAKE_VALKEY_TRANSPORT=efa-direct, but this build "
                      "has no efa-direct support (libfabric)";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
#endif
    }
    {
        std::unique_lock<std::shared_mutex> lock(topology_mutex_);
        seed_ = NodeAt(config_.host, config_.port);
    }
    {
        Lease lease(*this, *seed_);
        if (!lease)
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        // Fail fast if the server lacks the large-object module.
        auto reply =
            MakeReply(redisCommand(lease.get(), "COMMAND INFO BLOB.TCP_SET"));
        if (!reply || lease.get()->err) {
            LOG(ERROR) << "Valkey at " << config_.host << ":" << config_.port
                       << " did not answer"
                       << (config_.tls ? ""
                                       : "; if the server requires TLS, set "
                                         "MOONCAKE_VALKEY_TLS=1");
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        if (reply->type != REDIS_REPLY_ARRAY || reply->elements == 0 ||
            reply->element[0]->type == REDIS_REPLY_NIL) {
            LOG(ERROR) << "Valkey at " << config_.host << ":" << config_.port
                       << " has no BLOB.TCP_SET; load the valkey-large-object "
                          "module";
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        // Cluster mode: route by hash slot. A standalone server answers
        // CLUSTER SLOTS with an error.
        auto slots = MakeReply(redisCommand(lease.get(), "CLUSTER SLOTS"));
        if (slots && slots->type == REDIS_REPLY_ARRAY) {
            std::unique_lock<std::shared_mutex> lock(topology_mutex_);
            cluster_ = true;
        }
    }
    if (cluster_) {
        if (auto refreshed = RefreshSlots(); !refreshed) return refreshed;
    }
    const char* transport = config_.efa_direct ? "efa-direct"
                            : config_.rdma     ? "rdma"
                                               : "tcp";
    LOG(INFO) << "Valkey adapter initialized: " << config_.host << ":"
              << config_.port << (cluster_ ? ", cluster" : ", standalone")
              << ", nodes=" << NodeCount() << ", pool=" << config_.pool_size
              << " per node, tls=" << (config_.tls ? "on" : "off")
              << ", transport=" << transport << ", key_prefix=" << key_prefix_;
    return {};
}

// ─── Object operations ───────────────────────────────────────────────────────

bool ValkeyObjectStorageAdapter::TcpPutOn(
    Connection& connection, const std::string& key, const iovec* iov,
    int iovcnt, tl::expected<void, ErrorCode>& result) {
    // BLOB.TCP_SET takes the object as one argument.
    std::string joined;
    const char* data = static_cast<const char*>(iov[0].iov_base);
    size_t size = iov[0].iov_len;
    if (iovcnt > 1) {
        size_t total = 0;
        for (int i = 0; i < iovcnt; ++i) total += iov[i].iov_len;
        joined.reserve(total);
        for (int i = 0; i < iovcnt; ++i) {
            joined.append(static_cast<const char*>(iov[i].iov_base),
                          iov[i].iov_len);
        }
        data = joined.data();
        size = joined.size();
    }
    Command command;
    command.Arg("BLOB.TCP_SET", 12).Arg(key).Arg(data, size);
    auto reply = Run(connection.context, command);
    if (IsRedirect(reply.get())) return true;
    tcp_requests_.fetch_add(1, std::memory_order_relaxed);
    result = PutResult(reply);
    return false;
}

bool ValkeyObjectStorageAdapter::PutOn(Connection& connection,
                                       const std::string& key, const iovec* iov,
                                       int iovcnt,
                                       tl::expected<void, ErrorCode>& result) {
    size_t total = 0;
    for (int i = 0; i < iovcnt; ++i) total += iov[i].iov_len;
    if (total == 0) {
        result = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        return false;
    }
    std::vector<uint64_t> keys;
    const bool rdma = EnsureRdma(connection);
    if (rdma && !RegionKeys(iov, iovcnt, keys)) {
        rdma_fallbacks_.fetch_add(1, std::memory_order_relaxed);
    } else if (rdma) {
        // The server pulls each region straight from our buffers.
        const std::string total_text = std::to_string(total);
        std::vector<std::string> storage;
        Command command;
        command.Arg("BLOB.RDMA_SET", 13).Arg(key).Arg(total_text);
        AppendRegions(command, storage, iov, iovcnt, keys);
        auto reply = Run(connection.context, command);
        if (!reply) {
            result = tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
            return false;
        }
        if (IsRedirect(reply.get())) return true;
        if (reply->type == REDIS_REPLY_STATUS) {
            rdma_requests_.fetch_add(1, std::memory_order_relaxed);
            result = {};
            return false;
        }
        if (TcpSetWouldFailToo(*reply)) {
            LOG(ERROR) << "Valkey BLOB.RDMA_SET failed: "
                       << std::string(reply->str, reply->len);
            result = tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
            return false;
        }
        VLOG(1) << "Valkey BLOB.RDMA_SET fell back to TCP: "
                << (reply->str ? std::string(reply->str, reply->len)
                               : std::string("unexpected reply type"));
        rdma_fallbacks_.fetch_add(1, std::memory_order_relaxed);
    }
    return TcpPutOn(connection, key, iov, iovcnt, result);
}

bool ValkeyObjectStorageAdapter::TcpGetOn(
    Connection& connection, const std::string& key, void* buf, size_t len,
    tl::expected<size_t, ErrorCode>& result) {
    Command command;
    command.Arg("BLOB.TCP_GET", 12).Arg(key);
    auto reply = Run(connection.context, command);
    if (IsRedirect(reply.get())) return true;
    tcp_requests_.fetch_add(1, std::memory_order_relaxed);
    result = GetResult(reply, buf, len);
    return false;
}

tl::expected<void, ErrorCode> ValkeyObjectStorageAdapter::Put(
    const std::string& logical_key, std::span<const char> data) {
    if (data.empty()) return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    const iovec iov{const_cast<char*>(data.data()), data.size()};
    return PutV(logical_key, &iov, 1);
}

tl::expected<void, ErrorCode> ValkeyObjectStorageAdapter::PutV(
    const std::string& logical_key, const iovec* iov, int iovcnt) {
    if (iovcnt <= 0 || !iov) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const std::string key = PhysicalKey(logical_key);
    tl::expected<void, ErrorCode> result =
        tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    RunOnKey(key, [&](Connection& connection) {
        return PutOn(connection, key, iov, iovcnt, result);
    });
    return result;
}

tl::expected<size_t, ErrorCode> ValkeyObjectStorageAdapter::Get(
    const std::string& logical_key, void* buf, size_t len) {
    if (len == 0) return 0;
    if (!buf) return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    std::vector<tl::expected<size_t, ErrorCode>> results =
        GetBatch({ObjectGetRequest{logical_key, buf, len}});
    return std::move(results.front());
}

std::vector<tl::expected<void, ErrorCode>> ValkeyObjectStorageAdapter::PutBatch(
    const std::vector<ObjectPutRequest>& requests) {
    std::vector<tl::expected<void, ErrorCode>> results(
        requests.size(), tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
    // Enough lanes to keep every node's pool busy; each put finds its node.
    const size_t lanes = std::min<size_t>(
        requests.size(),
        static_cast<size_t>(config_.pool_size) * ServingNodes().size());
    auto run_lane = [&](size_t lane) {
        for (size_t i = lane; i < requests.size(); i += lanes) {
            results[i] = PutV(requests[i].logical_key, requests[i].iov,
                              requests[i].iovcnt);
        }
    };
    if (lanes <= 1) {
        if (lanes == 1) run_lane(0);
        return results;
    }
    std::vector<std::thread> workers;
    for (size_t lane = 0; lane < lanes; ++lane) {
        workers.emplace_back(run_lane, lane);
    }
    for (auto& worker : workers) worker.join();
    return results;
}

void ValkeyObjectStorageAdapter::GetOnNode(
    Node& node, const std::vector<ObjectGetRequest>& requests,
    const std::vector<size_t>& indices,
    std::vector<tl::expected<size_t, ErrorCode>>& results,
    std::vector<size_t>& redirected) {
    Lease lease(*this, node);
    if (!lease) {
        for (size_t i : indices) {
            results[i] =
                tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        return;
    }
    GetOnConnection(*lease, requests, indices, results, redirected);
}

void ValkeyObjectStorageAdapter::GetOnConnection(
    Connection& connection, const std::vector<ObjectGetRequest>& requests,
    const std::vector<size_t>& indices,
    std::vector<tl::expected<size_t, ErrorCode>>& results,
    std::vector<size_t>& redirected) {
    redisContext* context = connection.context;
    const bool rdma = EnsureRdma(connection);
    std::vector<size_t> retry_tcp;
    // Per request: whether it went out over RDMA.
    std::vector<char> via_rdma;
    via_rdma.reserve(indices.size());
    for (size_t i : indices) {
        const std::string key = PhysicalKey(requests[i].logical_key);
        const iovec iov{requests[i].buffer, requests[i].size};
        std::vector<std::string> storage;
        std::vector<uint64_t> keys;
        Command command;
        const bool this_rdma = rdma && RegionKeys(&iov, 1, keys);
        if (rdma && !this_rdma) {
            rdma_fallbacks_.fetch_add(1, std::memory_order_relaxed);
        }
        via_rdma.push_back(this_rdma);
        if (this_rdma) {
            command.Arg("BLOB.RDMA_GET", 13).Arg(key);
            AppendRegions(command, storage, &iov, 1, keys);
        } else {
            command.Arg("BLOB.TCP_GET", 12).Arg(key);
        }
        redisAppendCommandArgv(context, static_cast<int>(command.argv.size()),
                               command.argv.data(), command.argvlen.data());
    }
    for (size_t n = 0; n < indices.size(); ++n) {
        const size_t i = indices[n];
        void* raw = nullptr;
        if (redisGetReply(context, &raw) != REDIS_OK) {
            results[i] =
                tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
            continue;
        }
        auto reply = MakeReply(raw);
        if (IsRedirect(reply.get())) {
            redirected.push_back(i);
            continue;
        }
        if (!via_rdma[n]) {
            tcp_requests_.fetch_add(1, std::memory_order_relaxed);
            results[i] = GetResult(reply, requests[i].buffer, requests[i].size);
            continue;
        }
        auto result = RdmaGetResult(reply, requests[i].size);
        if (result.has_value()) {
            rdma_requests_.fetch_add(1, std::memory_order_relaxed);
            results[i] = std::move(*result);
        } else {
            retry_tcp.push_back(i);
        }
    }
    for (size_t i : retry_tcp) {
        rdma_fallbacks_.fetch_add(1, std::memory_order_relaxed);
        if (TcpGetOn(connection, PhysicalKey(requests[i].logical_key),
                     requests[i].buffer, requests[i].size, results[i])) {
            redirected.push_back(i);
        }
    }
}

std::vector<tl::expected<size_t, ErrorCode>>
ValkeyObjectStorageAdapter::GetBatch(
    const std::vector<ObjectGetRequest>& requests) {
    std::vector<tl::expected<size_t, ErrorCode>> results(
        requests.size(), tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
    // Group by owning node, then split each node's share across its pool.
    std::vector<std::pair<Node*, std::vector<size_t>>> by_node;
    for (size_t i = 0; i < requests.size(); ++i) {
        if (requests[i].size == 0) {
            results[i] = 0;
            continue;
        }
        if (!requests[i].buffer) {
            results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            continue;
        }
        Node* node = NodeForKey(PhysicalKey(requests[i].logical_key));
        auto it = std::find_if(by_node.begin(), by_node.end(),
                               [&](const auto& e) { return e.first == node; });
        if (it == by_node.end()) {
            by_node.push_back({node, {}});
            it = std::prev(by_node.end());
        }
        it->second.push_back(i);
    }
    struct Lane {
        Node* node;
        std::vector<size_t> indices;
    };
    std::vector<Lane> lanes;
    for (auto& [node, indices] : by_node) {
        const size_t count = std::min<size_t>(
            indices.size(), static_cast<size_t>(config_.pool_size));
        for (size_t lane = 0; lane < count; ++lane) {
            Lane l{node, {}};
            for (size_t j = lane; j < indices.size(); j += count) {
                l.indices.push_back(indices[j]);
            }
            lanes.push_back(std::move(l));
        }
    }
    std::mutex redirected_mutex;
    std::vector<size_t> redirected;
    auto run_lane = [&](const Lane& lane) {
        std::vector<size_t> mine;
        GetOnNode(*lane.node, requests, lane.indices, results, mine);
        if (!mine.empty()) {
            std::lock_guard<std::mutex> lock(redirected_mutex);
            redirected.insert(redirected.end(), mine.begin(), mine.end());
        }
    };
    if (lanes.size() == 1) {
        run_lane(lanes.front());
    } else if (!lanes.empty()) {
        std::vector<std::thread> workers;
        for (const auto& lane : lanes) workers.emplace_back(run_lane, lane);
        for (auto& worker : workers) worker.join();
    }
    // Redirected requests: refresh the slot map once, then retry each on its
    // new owner.
    if (!redirected.empty()) {
        redirects_.fetch_add(redirected.size(), std::memory_order_relaxed);
        (void)RefreshSlots();
        for (size_t i : redirected) {
            results[i] =
                tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
            const std::string key = PhysicalKey(requests[i].logical_key);
            RunOnKey(key, [&](Connection& connection) {
                std::vector<size_t> again;
                GetOnConnection(connection, requests, {i}, results, again);
                return !again.empty();
            });
        }
    }
    return results;
}

tl::expected<bool, ErrorCode> ValkeyObjectStorageAdapter::Exists(
    const std::string& logical_key) {
    const std::string key = PhysicalKey(logical_key);
    tl::expected<bool, ErrorCode> result =
        tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    RunOnKey(key, [&](Connection& connection) {
        Command command;
        command.Arg("EXISTS", 6).Arg(key);
        auto reply = Run(connection.context, command);
        if (IsRedirect(reply.get())) return true;
        if (reply && reply->type == REDIS_REPLY_INTEGER) {
            result = reply->integer > 0;
        }
        return false;
    });
    return result;
}

tl::expected<void, ErrorCode> ValkeyObjectStorageAdapter::Delete(
    const std::string& logical_key) {
    const std::string key = PhysicalKey(logical_key);
    tl::expected<void, ErrorCode> result =
        tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    RunOnKey(key, [&](Connection& connection) {
        Command command;
        command.Arg("DEL", 3).Arg(key);
        auto reply = Run(connection.context, command);
        if (IsRedirect(reply.get())) return true;
        if (reply && reply->type == REDIS_REPLY_INTEGER) result = {};
        return false;
    });
    return result;
}

tl::expected<std::vector<KeyInfo>, ErrorCode>
ValkeyObjectStorageAdapter::ListKeys() {
    const std::string prefix = PhysicalPrefix();
    const std::string pattern = GlobEscape(prefix) + "*";
    std::vector<KeyInfo> infos;
    // In cluster mode each primary holds its own keys, so scan them all.
    for (Node* node : ServingNodes()) {
        Lease lease(*this, *node);
        if (!lease) {
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        std::vector<std::string> keys;
        std::string cursor = "0";
        do {
            Command scan;
            scan.Arg("SCAN", 4)
                .Arg(cursor)
                .Arg("MATCH", 5)
                .Arg(pattern)
                .Arg("COUNT", 5)
                .Arg("1000", 4);
            auto reply = Run(lease.get(), scan);
            if (!reply || reply->type != REDIS_REPLY_ARRAY ||
                reply->elements != 2) {
                return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
            }
            cursor.assign(reply->element[0]->str, reply->element[0]->len);
            const redisReply* batch = reply->element[1];
            for (size_t i = 0; i < batch->elements; ++i) {
                keys.emplace_back(batch->element[i]->str,
                                  batch->element[i]->len);
            }
        } while (cursor != "0");

        // Sizes, pipelined on the same node. A key evicted between SCAN and
        // BLOB.INFO is skipped.
        for (const auto& key : keys) {
            Command info;
            info.Arg("BLOB.INFO", 9).Arg(key).Arg("LEN", 3);
            redisAppendCommandArgv(lease.get(),
                                   static_cast<int>(info.argv.size()),
                                   info.argv.data(), info.argvlen.data());
        }
        for (const auto& key : keys) {
            void* raw = nullptr;
            if (redisGetReply(lease.get(), &raw) != REDIS_OK) {
                return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
            }
            auto reply = MakeReply(raw);
            if (!reply || reply->type != REDIS_REPLY_INTEGER) continue;
            infos.push_back(KeyInfo{key.substr(prefix.size()),
                                    static_cast<size_t>(reply->integer)});
        }
    }
    return infos;
}

tl::expected<void, ErrorCode> ValkeyObjectStorageAdapter::CheckHealth() {
    const std::string logical_key = "__mooncake_health_check__";
    const std::string payload = "mooncake";
    if (auto put = Put(logical_key, {payload.data(), payload.size()}); !put) {
        return put;
    }
    std::string read(payload.size(), '\0');
    auto get = Get(logical_key, read.data(), read.size());
    (void)Delete(logical_key);
    if (!get) return tl::make_unexpected(get.error());
    if (read != payload) return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    return {};
}

}  // namespace mooncake
