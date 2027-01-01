#include <map>
#include <memory>
// Copyright 2024 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "transfer_metadata.h"

#include <gflags/gflags.h>
#include <glog/logging.h>
#include <gtest/gtest.h>
#include <arpa/inet.h>
#include <fcntl.h>
#ifdef __linux__
#include <dirent.h>
#endif
#include <optional>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <new>
#include <set>
#include <sstream>
#include <thread>
#include <unordered_map>

#include "common.h"
#include "config.h"
#include "transfer_metadata_plugin.h"
#include "transfer_engine.h"
#include "transport/transport.h"

using namespace mooncake;

namespace mooncake {

class TransferMetadataTest : public ::testing::Test {
   protected:
    void SetUp() override {
        // initialize glog
        google::InitGoogleLogging("TransferMetadataTest");
        FLAGS_logtostderr = 1;  // output to stdout

        const char *env = std::getenv("MC_METADATA_SERVER");
        if (env)
            metadata_server = env;
        else
            metadata_server = metadata_server;
        LOG(INFO) << "metadata_server: " << metadata_server;

        env = std::getenv("MC_LOCAL_SERVER_NAME");
        if (env)
            local_server_name = env;
        else
            local_server_name = "127.0.0.2:12345";
        LOG(INFO) << "local_server_name: " << local_server_name;

        metadata_client = std::make_unique<TransferMetadata>(metadata_server);
    }
    void TearDown() override {
        // clean up glog
        google::ShutdownGoogleLogging();
    }
    std::unique_ptr<TransferMetadata> metadata_client;
    std::string metadata_server;
    std::string local_server_name;
};

// add and search LocalSegmentMeta
TEST_F(TransferMetadataTest, LocalSegmentTest) {
    auto segment_des = std::make_shared<TransferMetadata::SegmentDesc>();
    segment_des->name = "test_server";
    segment_des->protocol = "rdma";
    TransferMetadata::SegmentID segment_id = 1111111;
    std::string segment_name = "test_segment";
    int re = metadata_client->addLocalSegment(segment_id, segment_name,
                                              std::move(segment_des));
    ASSERT_EQ(re, 0);
    auto des = metadata_client->getSegmentDescByName(segment_name);
    ASSERT_EQ(des, segment_des);
    des = metadata_client->getSegmentDescByID(segment_id, false);
    ASSERT_EQ(des, segment_des);
    auto id = metadata_client->getSegmentID(segment_name);
    ASSERT_EQ(id, segment_id);
    re = metadata_client->removeLocalSegment(segment_name);
    ASSERT_EQ(re, 0);
}

// add and remove LocalMemoryBufferMeta
TEST_F(TransferMetadataTest, LocalMemoryBufferTest) {
    auto segment_des = std::make_shared<TransferMetadata::SegmentDesc>();
    segment_des->name = "test_localMemory";
    segment_des->protocol = "rdma";
    int re = metadata_client->addLocalSegment(
        LOCAL_SEGMENT_ID, "test_local_segment", std::move(segment_des));
    ASSERT_EQ(re, 0);
    uint64_t addr = 0;
    for (int i = 0; i < 10; ++i) {
        TransferMetadata::BufferDesc buffer_des;
        buffer_des.addr = addr + i * 2048;
        buffer_des.length = 1024;
        re = metadata_client->addLocalMemoryBuffer(buffer_des, false);
        ASSERT_EQ(re, 0);
    }
    addr = 1000;
    re = metadata_client->removeLocalMemoryBuffer((void *)addr, false);
    ASSERT_EQ(re, ERR_ADDRESS_NOT_REGISTERED);
    for (int i = 9; i > 0; --i) {
        addr = i * 2048;
        re = metadata_client->removeLocalMemoryBuffer((void *)addr, false);
        ASSERT_EQ(re, 0);
    }
    re = metadata_client->removeLocalSegment("test_local_segment");
    ASSERT_EQ(re, 0);
}

static TransferMetadata::BufferDesc makeTestBuffer(const char *name,
                                                   uint64_t addr,
                                                   uint64_t length) {
    TransferMetadata::BufferDesc buffer{};
    buffer.name = name;
    buffer.addr = addr;
    buffer.length = length;
    return buffer;
}

TEST(TransferMetadataBatchTest, MatchesSingleBufferOperations) {
    using BufferDesc = TransferMetadata::BufferDesc;
    TransferMetadata single(P2PHANDSHAKE);
    TransferMetadata batch(P2PHANDSHAKE);
    for (auto *metadata : {&single, &batch}) {
        auto segment = std::make_shared<TransferMetadata::SegmentDesc>();
        segment->name = "local";
        ASSERT_EQ(metadata->addLocalSegment(LOCAL_SEGMENT_ID, "local",
                                            std::move(segment)),
                  0);
    }

    std::vector<BufferDesc> buffers{
        makeTestBuffer("foreign", 0x4000, 0x100),
        makeTestBuffer("first", 0x2000, 0x100),
        makeTestBuffer("second", 0x2000, 0x200),
        makeTestBuffer("kept", 0x1000, 0x100),
    };
    buffers[1].rkey = {1};
    buffers[2].rkey = {2};
    for (const auto &buffer : buffers)
        ASSERT_EQ(single.addLocalMemoryBuffer(buffer, false), 0);
    ASSERT_EQ(batch.addLocalMemoryBuffers(buffers, true), 0);
    auto snapshot = batch.getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_EQ(snapshot->buffers,
              single.getSegmentDescByID(LOCAL_SEGMENT_ID)->buffers);
    EXPECT_TRUE(snapshot->buffer_range_index.overlaps());

    auto eligible = [](const BufferDesc &buffer) {
        return buffer.name != "foreign";
    };
    auto *duplicate = reinterpret_cast<void *>(0x2000);
    const std::vector<void *> addresses{
        duplicate, reinterpret_cast<void *>(0x4000), duplicate, duplicate,
        reinterpret_cast<void *>(0x3000)};
    std::vector<int> expected;
    for (auto *addr : addresses)
        expected.push_back(
            single.removeLocalMemoryBuffer(addr, eligible, false));
    std::vector<int> results;
    EXPECT_EQ(
        batch.removeLocalMemoryBuffers(addresses, eligible, true, &results),
        ERR_ADDRESS_NOT_REGISTERED);
    EXPECT_EQ(results, expected);

    auto remaining = batch.getSegmentDescByID(LOCAL_SEGMENT_ID);
    auto single_remaining = single.getSegmentDescByID(LOCAL_SEGMENT_ID);
    EXPECT_EQ(remaining->buffers, single_remaining->buffers);
    ASSERT_EQ(remaining->buffers.size(), 2U);
    EXPECT_FALSE(remaining->buffer_range_index.overlaps());
    for (uint64_t addr : {0x4000, 0x2000, 0x1000, 0x40ff, 0x4100}) {
        EXPECT_EQ(remaining->buffer_range_index.findCovering(addr, 1),
                  single_remaining->buffer_range_index.findCovering(addr, 1));
    }
    EXPECT_EQ(snapshot->buffers, buffers);
    EXPECT_TRUE(snapshot->buffer_range_index.overlaps());

    EXPECT_EQ(batch.addLocalMemoryBuffers({}, true), 0);
    EXPECT_EQ(batch.removeLocalMemoryBuffers({}, eligible, true, &results), 0);
    EXPECT_TRUE(results.empty());
    EXPECT_EQ(batch.getSegmentDescByID(LOCAL_SEGMENT_ID)->buffers,
              remaining->buffers);
}

#ifdef USE_CXL
TEST(TransferMetadataBatchTest, ConsumesCxlAliasInRequestOrder) {
    TransferMetadata metadata(P2PHANDSHAKE);
    auto segment = std::make_shared<TransferMetadata::SegmentDesc>();
    segment->name = "local";
    segment->cxl_base_addr = 0x8000;
    ASSERT_EQ(
        metadata.addLocalSegment(LOCAL_SEGMENT_ID, "local", std::move(segment)),
        0);

    auto tcp_first = makeTestBuffer("tcp_first", 0x1000, 0x100);
#ifdef ENABLE_MULTI_PROTOCOL
    tcp_first.protocol = "tcp";
#endif
    auto cxl_base = makeTestBuffer("cxl_base", 0, 0x100);
    cxl_base.offset = 0;
    auto cxl_second = makeTestBuffer("cxl_second", 0, 0x100);
    cxl_second.offset = 0x2000;
#ifdef ENABLE_MULTI_PROTOCOL
    cxl_base.protocol = "cxl";
    cxl_second.protocol = "cxl";
#endif
    const std::vector<TransferMetadata::BufferDesc> buffers{tcp_first, cxl_base,
                                                            cxl_second};
    ASSERT_EQ(metadata.addLocalMemoryBuffers(buffers, false), 0);

    // Removing the CXL base address must not consume the earlier TCP buffer
    // whose default offset is also 0.
    const std::vector<void *> aliases{reinterpret_cast<void *>(0x8000),
                                      reinterpret_cast<void *>(0x8000)};
    EXPECT_EQ(metadata.removeLocalMemoryBuffers(aliases, false),
              ERR_ADDRESS_NOT_REGISTERED);
    auto remaining = metadata.getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_EQ(remaining->buffers.size(), 2U);
    EXPECT_EQ(remaining->buffers.front(), tcp_first);
    EXPECT_EQ(remaining->buffers.back(), cxl_second);

    const std::vector<void *> cleanup{reinterpret_cast<void *>(0xa000),
                                      reinterpret_cast<void *>(0x1000)};
    EXPECT_EQ(metadata.removeLocalMemoryBuffers(cleanup, false), 0);
    EXPECT_TRUE(metadata.getSegmentDescByID(LOCAL_SEGMENT_ID)->buffers.empty());

    // Without a CXL segment (cxl_base_addr == 0), nullptr must not match an
    // ordinary buffer whose default offset is 0.
    TransferMetadata non_cxl(P2PHANDSHAKE);
    auto non_cxl_seg = std::make_shared<TransferMetadata::SegmentDesc>();
    non_cxl_seg->name = "local";
    ASSERT_EQ(non_cxl.addLocalSegment(LOCAL_SEGMENT_ID, "local",
                                      std::move(non_cxl_seg)),
              0);
    ASSERT_EQ(non_cxl.addLocalMemoryBuffers({&tcp_first, 1}, false), 0);
    void *null_addr = nullptr;
    EXPECT_EQ(non_cxl.removeLocalMemoryBuffers({&null_addr, 1}, false),
              ERR_ADDRESS_NOT_REGISTERED);
    EXPECT_EQ(non_cxl.removeLocalMemoryBuffer(nullptr, false),
              ERR_ADDRESS_NOT_REGISTERED);
    EXPECT_EQ(non_cxl.getSegmentDescByID(LOCAL_SEGMENT_ID)->buffers.size(), 1U);
}
#endif

TEST(TransferMetadataBatchTest, EvaluatesPredicateOutsideSegmentLock) {
    TransferMetadata metadata(P2PHANDSHAKE);
    auto segment = std::make_shared<TransferMetadata::SegmentDesc>();
    segment->name = "local";
    ASSERT_EQ(
        metadata.addLocalSegment(LOCAL_SEGMENT_ID, "local", std::move(segment)),
        0);

    const std::vector<TransferMetadata::BufferDesc> buffers{
        makeTestBuffer("keep", 0x1000, 0x100),
        makeTestBuffer("drop", 0x2000, 0x100),
    };
    ASSERT_EQ(metadata.addLocalMemoryBuffers(buffers, false), 0);

    auto pred = [&](const TransferMetadata::BufferDesc &buffer) {
        auto current = metadata.getCachedSegmentDescByID(LOCAL_SEGMENT_ID);
        return current && current->buffers.size() == 2U &&
               buffer.name == "drop";
    };
    const std::vector<void *> addrs{reinterpret_cast<void *>(0x2000)};
    std::vector<int> results;
    EXPECT_EQ(metadata.removeLocalMemoryBuffers(addrs, pred, false, &results),
              0);
    EXPECT_EQ(results, std::vector<int>({0}));
    auto remaining = metadata.getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_EQ(remaining->buffers.size(), 1U);
    EXPECT_EQ(remaining->buffers.front().name, "keep");
}

TEST(TransferMetadataBatchTest, BoundsSnapshotConflictRetries) {
    TransferMetadata metadata(P2PHANDSHAKE);
    auto segment = std::make_shared<TransferMetadata::SegmentDesc>();
    segment->name = "local";
    ASSERT_EQ(
        metadata.addLocalSegment(LOCAL_SEGMENT_ID, "local", std::move(segment)),
        0);

    const std::vector<TransferMetadata::BufferDesc> buffers{
        makeTestBuffer("target", 0x2000, 0x100),
    };
    ASSERT_EQ(metadata.addLocalMemoryBuffers(buffers, false), 0);

    uint64_t churn_addr = 0x10000;
    auto pred = [&](const TransferMetadata::BufferDesc &buffer) {
        if (buffer.addr == 0x2000) {
            metadata.addLocalMemoryBuffer(
                makeTestBuffer("churn", churn_addr, 0x100), false);
            churn_addr += 0x1000;
        }
        return true;
    };
    const std::vector<void *> addrs{reinterpret_cast<void *>(0x2000)};
    std::vector<int> results;
    EXPECT_EQ(metadata.removeLocalMemoryBuffers(addrs, pred, false, &results),
              ERR_METADATA);
    EXPECT_EQ(results, std::vector<int>({ERR_ADDRESS_NOT_REGISTERED}));
    auto current = metadata.getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_FALSE(current->buffers.empty());
    EXPECT_EQ(current->buffers.front().addr, 0x2000U);
}

TEST_F(TransferMetadataTest, NcclMetadataAndHandshakePayloadRoundTrip) {
    TransferMetadata server(P2PHANDSHAKE);
    int sockfd = -1;
    const uint16_t port = findAvailableTcpPort(sockfd);
    ASSERT_NE(port, 0);
    const std::string host = globalConfig().use_ipv6 ? "::1" : "127.0.0.1";

    auto server_segment = std::make_shared<TransferMetadata::SegmentDesc>();
    server_segment->name = maybeWrapIpV6(host) + ":" + std::to_string(port);
    server_segment->protocol = "nccl";
    TransferMetadata::BufferDesc server_buffer;
    server_buffer.name = "cuda:2";
    server_buffer.addr = 0x10000;
    server_buffer.length = 4096;
    server_buffer.device_id = 2;
    server_segment->buffers.push_back(server_buffer);
    const std::string server_name = server_segment->name;
    TransferMetadata::BufferDesc server_buffer_2;
    server_buffer_2.name = "cuda:2-aux";
    server_buffer_2.addr = 0x08000;
    server_buffer_2.length = 8192;
    server_buffer_2.device_id = 2;
    server_segment->buffers.push_back(server_buffer_2);
    ASSERT_EQ(server.addLocalSegment(LOCAL_SEGMENT_ID, server_name,
                                     std::move(server_segment)),
              0);

    TransferMetadata::RpcMetaDesc rpc{};
    rpc.ip_or_host_name = host;
    rpc.rpc_port = port;
    rpc.sockfd = sockfd;
    ASSERT_EQ(server.addRpcMetaEntry("nccl-metadata-test", rpc), 0);
    ASSERT_EQ(server.startHandshakeDaemon(
                  [](const TransferMetadata::HandShakeDesc& peer,
                     TransferMetadata::HandShakeDesc& local) {
                      local.payload = "reply:" + peer.payload;
                      local.auto_gid_reprobe_from = peer.auto_gid_reprobe_from;
                      local.qp_generation = peer.qp_generation;
                      return 0;
                  },
                  port, sockfd),
              0);

    TransferMetadata client(P2PHANDSHAKE);
    auto client_segment = std::make_shared<TransferMetadata::SegmentDesc>();
    client_segment->name = "client";
    client_segment->protocol = "nccl";
    ASSERT_EQ(client.addLocalSegment(LOCAL_SEGMENT_ID, "client",
                                     std::move(client_segment)),
              0);

    auto peer_segment = client.getSegmentDesc(server_name);
    ASSERT_NE(peer_segment, nullptr);
    ASSERT_EQ(peer_segment->protocol, "nccl");
    ASSERT_EQ(peer_segment->buffers.size(), 2U);
    EXPECT_EQ(peer_segment->buffers[0].name, "cuda:2");
    EXPECT_EQ(peer_segment->buffers[0].addr, 0x10000U);
    EXPECT_EQ(peer_segment->buffers[0].length, 4096U);
    EXPECT_EQ(peer_segment->buffers[0].device_id, 2);
    EXPECT_EQ(peer_segment->buffers[1].name, "cuda:2-aux");
    EXPECT_EQ(peer_segment->buffers[1].addr, 0x08000U);
    EXPECT_EQ(peer_segment->buffers[1].length, 8192U);
    EXPECT_EQ(peer_segment->buffers[1].device_id, 2);

    TransferMetadata::HandShakeDesc request;
    request.payload = "bootstrap";
    request.auto_gid_reprobe_from = "gid-before-reprobe";
    request.qp_generation = 1798000000000000001;  // Not exact as a double.
    TransferMetadata::HandShakeDesc response;
    ASSERT_EQ(client.sendHandshake(server_name, request, response), 0);
    EXPECT_EQ(response.payload, "reply:bootstrap");
    EXPECT_EQ(response.auto_gid_reprobe_from, "gid-before-reprobe");
    EXPECT_EQ(response.qp_generation, 1798000000000000001U);

    TransferMetadata::HandShakeDesc legacy_request;
    legacy_request.payload = "legacy";
    TransferMetadata::HandShakeDesc legacy_response;
    ASSERT_EQ(
        client.sendHandshake(server_name, legacy_request, legacy_response), 0);
    EXPECT_EQ(legacy_response.payload, "reply:legacy");
    EXPECT_TRUE(legacy_response.auto_gid_reprobe_from.empty());
}

// add, get and remove RPCMetaEntryMeta
TEST_F(TransferMetadataTest, RpcMetaEntryTest) {
    auto hostname_port = parseHostNameWithPort(local_server_name);
    TransferMetadata::RpcMetaDesc desc;
    desc.ip_or_host_name = hostname_port.first.c_str();
    desc.rpc_port = hostname_port.second;
    int re = metadata_client->addRpcMetaEntry("test_server", desc);
    ASSERT_EQ(re, 0);
    TransferMetadata::RpcMetaDesc desc1;
    re = metadata_client->getRpcMetaEntry("test_server", desc1);
    ASSERT_EQ(desc.ip_or_host_name, desc1.ip_or_host_name);
    ASSERT_EQ(desc.rpc_port, desc1.rpc_port);
    re = metadata_client->removeRpcMetaEntry("test_server");
    ASSERT_EQ(re, 0);
}

namespace {

uint64_t rpcSocketInode(uint16_t port) {
#ifdef __linux__
    DIR *fds = opendir("/proc/self/fd");
    EXPECT_NE(fds, nullptr);
    if (!fds) return 0;
    uint64_t inode = 0;
    while (auto *entry = readdir(fds)) {
        if (entry->d_name[0] == '.') continue;
        int fd = atoi(entry->d_name), type = 0;
        sockaddr_storage addr{};
        socklen_t size = sizeof(addr), type_size = sizeof(type);
        if (getsockname(fd, reinterpret_cast<sockaddr *>(&addr), &size) ||
            getsockopt(fd, SOL_SOCKET, SO_TYPE, &type, &type_size) ||
            type != SOCK_STREAM)
            continue;
        uint16_t bound =
            addr.ss_family == AF_INET
                ? ntohs(reinterpret_cast<sockaddr_in *>(&addr)->sin_port)
            : addr.ss_family == AF_INET6
                ? ntohs(reinterpret_cast<sockaddr_in6 *>(&addr)->sin6_port)
                : 0;
        struct stat info{};
        if (port && bound == port && fstat(fd, &info) == 0) inode = info.st_ino;
    }
    closedir(fds);
    return inode;
#else
    return 0;  // Keep HTTP/status assertions on platforms without /proc.
#endif
}

#ifdef USE_HTTP
class LocalHttpMetadataServer {
   public:
    LocalHttpMetadataServer() {
        listen_fd_ = socket(AF_INET, SOCK_STREAM, 0);
        if (listen_fd_ < 0) return;

        int one = 1;
        if (setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &one,
                       sizeof(one)) != 0)
            return;

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = 0;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        if (bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr),
                 sizeof(addr)) != 0)
            return;
        if (listen(listen_fd_, 16) != 0) return;

        socklen_t len = sizeof(addr);
        if (getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&addr), &len) !=
            0)
            return;
        port_ = ntohs(addr.sin_port);
        ok_ = true;
        thread_ = std::thread([this] { serve(); });
    }

    ~LocalHttpMetadataServer() {
        stopped_.store(true, std::memory_order_release);
        if (listen_fd_ >= 0) (void)shutdown(listen_fd_, SHUT_RDWR);
        if (thread_.joinable()) thread_.join();
        if (listen_fd_ >= 0) close(listen_fd_);
    }

    std::atomic<int> rpc_put_status{200};
    std::atomic<int> rpc_puts{0};
    std::atomic<int> rpc_deletes{0};
    std::atomic<uint16_t> rpc_port{0};
    std::atomic<uint64_t> rpc_inode{0};
    void seed(const std::string &key, const std::string &value) {
        std::lock_guard<std::mutex> lock(values_mutex_);
        values_[key] = value;
    }
    std::string value(const std::string &key) {
        std::lock_guard<std::mutex> lock(values_mutex_);
        auto it = values_.find(key);
        return it == values_.end() ? "" : it->second;
    }

    bool ok() const { return ok_; }
    std::string uri() const {
        return "http://127.0.0.1:" + std::to_string(port_) + "/metadata";
    }

    std::string lastPutHeaders() {
        std::lock_guard<std::mutex> lock(values_mutex_);
        return last_put_headers_;
    }

   private:
    static std::string decodeUrlComponent(const std::string& value) {
        auto hex_digit = [](char c) -> int {
            if (c >= '0' && c <= '9') return c - '0';
            if (c >= 'a' && c <= 'f') return c - 'a' + 10;
            if (c >= 'A' && c <= 'F') return c - 'A' + 10;
            return -1;
        };

        std::string decoded;
        decoded.reserve(value.size());
        for (size_t i = 0; i < value.size(); ++i) {
            if (value[i] == '%' && i + 2 < value.size()) {
                const int high = hex_digit(value[i + 1]);
                const int low = hex_digit(value[i + 2]);
                if (high >= 0 && low >= 0) {
                    decoded.push_back(static_cast<char>((high << 4) | low));
                    i += 2;
                    continue;
                }
            }
            decoded.push_back(value[i] == '+' ? ' ' : value[i]);
        }
        return decoded;
    }

    static bool sendExact(int fd, const std::string& value) {
        size_t offset = 0;
        while (offset < value.size()) {
            const ssize_t n = send(fd, value.data() + offset,
                                   value.size() - offset, MSG_NOSIGNAL);
            if (n <= 0) return false;
            offset += static_cast<size_t>(n);
        }
        return true;
    }

    static bool readRequest(int fd, std::string& request) {
        constexpr size_t kMaximumRequestSize = 4 << 20;
        char buffer[4096];
        size_t header_end = std::string::npos;
        while ((header_end = request.find("\r\n\r\n")) == std::string::npos) {
            const ssize_t n = recv(fd, buffer, sizeof(buffer), 0);
            if (n <= 0) return false;
            request.append(buffer, static_cast<size_t>(n));
            if (request.size() > kMaximumRequestSize) return false;
        }

        size_t content_length = 0;
        std::istringstream headers(request.substr(0, header_end));
        std::string line;
        std::getline(headers, line);
        while (std::getline(headers, line)) {
            if (!line.empty() && line.back() == '\r') line.pop_back();
            std::string lower = line;
            std::transform(lower.begin(), lower.end(), lower.begin(),
                           [](unsigned char c) { return std::tolower(c); });
            constexpr char kContentLength[] = "content-length:";
            if (lower.rfind(kContentLength, 0) == 0) {
                content_length =
                    std::stoull(line.substr(sizeof(kContentLength) - 1));
            }
        }

        const size_t complete_size = header_end + 4 + content_length;
        while (request.size() < complete_size) {
            const ssize_t n = recv(fd, buffer, sizeof(buffer), 0);
            if (n <= 0) return false;
            request.append(buffer, static_cast<size_t>(n));
            if (request.size() > kMaximumRequestSize) return false;
        }
        return true;
    }

    void handle(int fd) {
        std::string request;
        if (!readRequest(fd, request)) return;

        const size_t request_line_end = request.find("\r\n");
        if (request_line_end == std::string::npos) return;
        std::istringstream request_line(request.substr(0, request_line_end));
        std::string method;
        std::string target;
        std::string version;
        request_line >> method >> target >> version;
        (void)version;

        const size_t key_pos = target.find("?key=");
        if (key_pos == std::string::npos) return;
        const std::string key = decodeUrlComponent(target.substr(key_pos + 5));

        std::string body = "{}";
        int status = 200;
        if (method == "PUT") {
            const size_t header_end = request.find("\r\n\r\n");
            const std::string value = request.substr(header_end + 4);
            std::lock_guard<std::mutex> lock(values_mutex_);
            if (key.find("/rpc_meta/") != std::string::npos) {
                ++rpc_puts;
                status = rpc_put_status;
                rpc_port = 0;
                rpc_inode = 0;
                Json::Value rpc;
                if (Json::Reader().parse(value, rpc)) {
                    rpc_port = rpc["rpc_port"].asUInt();
                    rpc_inode = rpcSocketInode(rpc_port);
                }
            }
            if (status == 200) values_[key] = value;
            last_put_headers_ = request.substr(0, header_end);
        } else if (method == "GET") {
            std::lock_guard<std::mutex> lock(values_mutex_);
            auto it = values_.find(key);
            if (it == values_.end()) {
                status = 404;
            } else {
                body = it->second;
            }
        } else if (method == "DELETE") {
            if (key.find("/rpc_meta/") != std::string::npos) ++rpc_deletes;
            std::lock_guard<std::mutex> lock(values_mutex_);
            values_.erase(key);
        } else {
            status = 405;
        }

        const std::string response =
            "HTTP/1.1 " + std::to_string(status) +
            (status == 200 ? " OK\r\n" : " Error\r\n") +
            "Content-Type: application/json\r\nContent-Length: " +
            std::to_string(body.size()) + "\r\nConnection: close\r\n\r\n" +
            body;
        (void)sendExact(fd, response);
    }

    void serve() {
        while (!stopped_.load(std::memory_order_acquire)) {
            const int fd = accept(listen_fd_, nullptr, nullptr);
            if (fd < 0) break;
            handle(fd);
            close(fd);
        }
    }

    int listen_fd_ = -1;
    uint16_t port_ = 0;
    bool ok_ = false;
    std::thread thread_;
    std::atomic<bool> stopped_{false};
    std::mutex values_mutex_;
    std::unordered_map<std::string, std::string> values_;
    std::string last_put_headers_;
};

TEST(HttpMetadataPluginTest, BufferedPutDoesNotRequest100Continue) {
    LocalHttpMetadataServer server;
    ASSERT_TRUE(server.ok());
    auto plugin = MetadataStoragePlugin::Create(server.uri());
    ASSERT_NE(plugin, nullptr);
    // Exceed modern libcurl's automatic Expect threshold as well as testing
    // a small request. The server deliberately never sends 100 Continue.
    for (size_t size : {size_t{32}, size_t{2 * 1024 * 1024}}) {
        Json::Value value;
        value["payload"] = std::string(size, 'x');
        ASSERT_TRUE(plugin->set("buffered-put", value));
        auto headers = server.lastPutHeaders();
        std::transform(headers.begin(), headers.end(), headers.begin(),
                       [](unsigned char c) { return std::tolower(c); });
        EXPECT_EQ(headers.find("\r\nexpect:"), std::string::npos);
        EXPECT_NE(headers.find("content-type: application/json"),
                  std::string::npos);
        Json::Value actual;
        ASSERT_TRUE(plugin->get("buffered-put", actual));
        EXPECT_EQ(actual, value);
    }
}
#endif

struct ScopedMetadataRefreshConfig {
    uint64_t old_interval_seconds;
    bool old_metacache;

    ScopedMetadataRefreshConfig(uint64_t interval_seconds, bool metacache)
        : old_interval_seconds(
              globalConfig().te_metadata_refresh_interval_seconds),
          old_metacache(globalConfig().metacache) {
        globalConfig().te_metadata_refresh_interval_seconds = interval_seconds;
        globalConfig().metacache = metacache;
    }

    ~ScopedMetadataRefreshConfig() {
        globalConfig().te_metadata_refresh_interval_seconds =
            old_interval_seconds;
        globalConfig().metacache = old_metacache;
    }
};

TransferMetadata::BufferDesc makeRdmaBufferDesc(uint64_t addr) {
    TransferMetadata::BufferDesc buffer_desc;
    buffer_desc.name = "buffer";
    buffer_desc.addr = addr;
    buffer_desc.length = 1024;
    buffer_desc.lkey.push_back(1);
    buffer_desc.rkey.push_back(2);
    return buffer_desc;
}

std::shared_ptr<TransferMetadata::SegmentDesc> makeRdmaSegmentDesc(
    const std::string &name, uint64_t addr) {
    auto segment_desc = std::make_shared<TransferMetadata::SegmentDesc>();
    segment_desc->name = name;
    segment_desc->protocol = "rdma";
    segment_desc->tcp_data_port = 0;

    TransferMetadata::DeviceDesc device_desc;
    device_desc.name = "mlx5_0";
    device_desc.lid = 1;
    device_desc.gid = "00000000000000000000ffff7f000001";
    segment_desc->devices.push_back(device_desc);

    segment_desc->buffers.push_back(makeRdmaBufferDesc(addr));
    return segment_desc;
}

}  // namespace

TEST(TransferMetadataInvalidationTest, UnknownRemoteIsIdempotent) {
    TransferMetadata metadata(P2PHANDSHAKE);
    EXPECT_EQ(metadata.getCachedSegmentID("not-an-endpoint"),
              static_cast<TransferMetadata::SegmentID>(-1));
    EXPECT_EQ(metadata.invalidateRemoteSegmentCache("127.0.0.1:0"), 0);
    EXPECT_EQ(metadata.invalidateRemoteSegmentCache("127.0.0.1:0"), 0);
}

TEST(TransferMetadataInvalidationTest, CachedLookupUsesTheRequestedName) {
    TransferMetadata metadata(P2PHANDSHAKE);
    constexpr TransferMetadata::SegmentID kRemoteID = 17;
    auto remote = makeRdmaSegmentDesc("127.0.0.1:1234", 0x1000);
    ASSERT_EQ(metadata.addLocalSegment(
                  kRemoteID, "localhost:1234",
                  std::shared_ptr<TransferMetadata::SegmentDesc>(remote)),
              0);
    EXPECT_EQ(metadata.getCachedSegmentID("localhost:1234"), kRemoteID);
    EXPECT_EQ(metadata.getCachedSegmentID(remote->name),
              static_cast<TransferMetadata::SegmentID>(-1));
    ASSERT_EQ(metadata.invalidateRemoteSegmentCache("localhost:1234"), 0);
    EXPECT_EQ(metadata.getCachedSegmentID("localhost:1234"),
              static_cast<TransferMetadata::SegmentID>(-1));
}

TEST(TransferMetadataInvalidationTest, RejectsLocalAndPreservesDescriptor) {
    TransferMetadata metadata(P2PHANDSHAKE);
    const std::string local_name = "127.0.0.1:0";
    auto local_desc = makeRdmaSegmentDesc(local_name, 0x3000);
    ASSERT_EQ(metadata.addLocalSegment(
                  LOCAL_SEGMENT_ID, local_name,
                  std::shared_ptr<TransferMetadata::SegmentDesc>(local_desc)),
              0);

    EXPECT_NE(metadata.invalidateRemoteSegmentCache(local_name), 0);
    EXPECT_EQ(metadata.getCachedSegmentID(local_name), LOCAL_SEGMENT_ID);
    EXPECT_EQ(metadata.getSegmentID(local_name), LOCAL_SEGMENT_ID);
    EXPECT_EQ(metadata.getSegmentDescByID(LOCAL_SEGMENT_ID), local_desc);
    EXPECT_EQ(metadata.getSegmentDescByName(local_name), local_desc);
}

static std::string startRdmaPeer(TransferMetadata &metadata) {
    TransferMetadata::RpcMetaDesc rpc;
    rpc.rpc_port = findAvailableTcpPort(rpc.sockfd);
    rpc.ip_or_host_name = globalConfig().use_ipv6 ? "::1" : "127.0.0.1";
    const auto name =
        maybeWrapIpV6(rpc.ip_or_host_name) + ":" + std::to_string(rpc.rpc_port);
    EXPECT_NE(rpc.rpc_port, 0);
    EXPECT_EQ(metadata.addLocalSegment(LOCAL_SEGMENT_ID, name,
                                       makeRdmaSegmentDesc(name, 0x1000)),
              0);
    EXPECT_EQ(metadata.addRpcMetaEntry(name, rpc), 0);
    return name;
}

TEST(TransferMetadataInvalidationTest,
     P2PReregistrationRefreshesOnlyChangedPeer) {
    ScopedMetadataRefreshConfig restore(0, true);
    TransferMetadata sender(P2PHANDSHAKE), receiver(P2PHANDSHAKE),
        other(P2PHANDSHAKE);
    startRdmaPeer(sender);
    auto target = startRdmaPeer(receiver);
    auto untouched = startRdmaPeer(other);
    const auto id = sender.getSegmentID(target);
    auto old = sender.getSegmentDescByID(id);
    ASSERT_NE(old, nullptr);
    auto stable = sender.getSegmentDescByName(untouched);
    ASSERT_NE(stable, nullptr);

    // No address or size change to trigger the transport's range-miss retry.
    for (uint32_t key : {3, 4}) {
        auto mr = makeRdmaBufferDesc(0x1000);
        mr.rkey[0] = key;
        ASSERT_EQ(receiver.removeLocalMemoryBuffer(
                      reinterpret_cast<void *>(mr.addr), false),
                  0);
        ASSERT_EQ(receiver.updateLocalSegmentDesc(), 0);
        ASSERT_EQ(receiver.addLocalMemoryBuffer(mr, true), 0);
        auto fresh = sender.getSegmentDescByID(id);
        ASSERT_NE(fresh, nullptr);
        ASSERT_EQ(fresh->buffers.size(), 1U);
        EXPECT_EQ(fresh->buffers[0].rkey[0], key);
        EXPECT_EQ(sender.getSegmentID(target), id);
        EXPECT_EQ(sender.getSegmentDescByName(target), fresh);
        EXPECT_EQ(sender.getSegmentDescByName(untouched), stable);
    }
    EXPECT_EQ(old->buffers[0].rkey[0], 2U);
    std::vector<TransferMetadata::NotifyDesc> pending;
    EXPECT_EQ(sender.getNotifies(pending), 0);
    EXPECT_TRUE(pending.empty());
}

TEST(TransferMetadataInvalidationTest,
     P2PInvalidationOvertakesFirstMetadataReply) {
    ScopedMetadataRefreshConfig restore(0, true);
    TransferMetadata sender(P2PHANDSHAKE);
    const auto [host, client_port] =
        parseHostNameWithPort(startRdmaPeer(sender));
    int fd = -1;
    const auto port = findAvailableTcpPort(fd);
    ASSERT_NE(port, 0);
    const auto target = maybeWrapIpV6(host) + ":" + std::to_string(port);
    std::atomic<int> fetches{0};
    auto peer = HandShakePlugin::Create(P2PHANDSHAKE);
    peer->registerOnMetadataCallBack([&](const Json::Value &request,
                                         Json::Value &reply) {
        const auto attempt = ++fetches;
        if (attempt == 1) {
            Json::Value invalidate, ack;
            invalidate["invalidate_watch"].append(request["watch_token"]);
            EXPECT_EQ(
                peer->exchangeMetadata(host, client_port, invalidate, ack), 0);
            EXPECT_EQ(ack["ack"], Json::Value(true));
        }
        reply = request;
        reply["name"] = target;
        reply["buffers"][0]["rkey"][0] = attempt;
        return 0;
    });
    ASSERT_EQ(peer->startDaemon(port, fd), 0);

    auto desc = sender.getSegmentDescByID(sender.getSegmentID(target));
    ASSERT_NE(desc, nullptr);
    ASSERT_EQ(desc->buffers.size(), 1U);
    ASSERT_EQ(desc->buffers[0].rkey.size(), 1U);
    EXPECT_EQ(desc->buffers[0].rkey[0], 2U);
    EXPECT_EQ(fetches.load(), 2);
}

TEST(TransferMetadataInvalidationTest,
     P2PRefreshDuringUnregisterSubscribesAgain) {
    ScopedMetadataRefreshConfig restore(0, true);
    TransferMetadata sender(P2PHANDSHAKE), receiver(P2PHANDSHAKE);
    startRdmaPeer(sender);
    const auto target = startRdmaPeer(receiver);
    auto mr = makeRdmaBufferDesc(0x3000);
    ASSERT_EQ(receiver.addLocalMemoryBuffer(mr, true), 0);
    const auto id = sender.getSegmentID(target);
    ASSERT_NE(id, static_cast<TransferMetadata::SegmentID>(-1));

    // A departed subscriber must not prevent delivery to the live peer.
    {
        TransferMetadata departed(P2PHANDSHAKE);
        startRdmaPeer(departed);
        ASSERT_NE(departed.getSegmentDescByName(target), nullptr);
    }

    // A poll between the two publications sees just the unaffected buffer.
    ASSERT_EQ(receiver.removeLocalMemoryBuffer(
                  reinterpret_cast<void *>(mr.addr), true),
              0);
    ASSERT_EQ(sender.refreshCachedSegment(target), 0);
    auto partial = sender.getSegmentDescByName(target);
    ASSERT_NE(partial, nullptr);
    ASSERT_EQ(partial->buffers.size(), 1U);

    mr.rkey[0] = 42;
    ASSERT_EQ(receiver.addLocalMemoryBuffer(mr, true), 0);
    auto restored = sender.getSegmentDescByName(target);
    ASSERT_NE(restored, nullptr);
    ASSERT_EQ(restored->buffers.size(), 2U);
    EXPECT_EQ(restored->buffers.back().rkey[0], 42U);
    EXPECT_EQ(sender.getSegmentDescByID(id), restored);
}

TEST(TransferMetadataInvalidationTest,
     P2PRepeatedStaleFetchInstallsStaleAndRefreshesNextLookup) {
    ScopedMetadataRefreshConfig restore(0, true);
    TransferMetadata sender(P2PHANDSHAKE);
    const auto [host, client_port] =
        parseHostNameWithPort(startRdmaPeer(sender));
    int fd = -1;
    const auto port = findAvailableTcpPort(fd);
    ASSERT_NE(port, 0);
    const auto target = maybeWrapIpV6(host) + ":" + std::to_string(port);
    std::atomic<int> fetches{0};
    auto peer = HandShakePlugin::Create(P2PHANDSHAKE);
    peer->registerOnMetadataCallBack([&](const Json::Value &request,
                                         Json::Value &reply) {
        const auto attempt = ++fetches;
        // Invalidate across both the initial 3-attempt open and a subsequent
        // 3-attempt refresh, then allow attempt 7 to land cleanly.
        if (attempt <= 6) {
            Json::Value invalidate, ack;
            invalidate["invalidate_watch"].append(request["watch_token"]);
            EXPECT_EQ(
                peer->exchangeMetadata(host, client_port, invalidate, ack), 0);
            EXPECT_EQ(ack["ack"], Json::Value(true));
        }
        reply = request;
        reply["name"] = target;
        reply["buffers"][0]["rkey"][0] = attempt;
        return 0;
    });
    ASSERT_EQ(peer->startDaemon(port, fd), 0);

    const auto id = sender.getSegmentID(target);
    ASSERT_NE(id, static_cast<TransferMetadata::SegmentID>(-1));
    EXPECT_EQ(fetches.load(), 3);
    auto initial = sender.getCachedSegmentDescByID(id);
    ASSERT_NE(initial, nullptr);
    ASSERT_EQ(initial->buffers.size(), 1U);
    EXPECT_EQ(initial->buffers[0].rkey[0], 3U);
    EXPECT_TRUE(initial->stale());

    auto refreshed_stale = sender.getSegmentDescByID(id);
    ASSERT_NE(refreshed_stale, nullptr);
    ASSERT_EQ(refreshed_stale->buffers.size(), 1U);
    EXPECT_EQ(refreshed_stale->buffers[0].rkey[0], 6U);
    EXPECT_TRUE(refreshed_stale->stale());
    EXPECT_EQ(fetches.load(), 6);

    auto fresh = sender.getSegmentDescByID(id);
    ASSERT_NE(fresh, nullptr);
    ASSERT_EQ(fresh->buffers.size(), 1U);
    EXPECT_EQ(fresh->buffers[0].rkey[0], 7U);
    EXPECT_FALSE(fresh->stale());
    EXPECT_EQ(fetches.load(), 7);

    EXPECT_EQ(sender.getSegmentDescByID(id), fresh);
    EXPECT_EQ(fetches.load(), 7);
}

TEST(TransferMetadataInvalidationTest,
     P2PMalformedInvalidateWatchDoesNotPartiallyInvalidate) {
    ScopedMetadataRefreshConfig restore(0, true);
    TransferMetadata sender(P2PHANDSHAKE);
    const auto [host, client_port] =
        parseHostNameWithPort(startRdmaPeer(sender));
    int fd = -1;
    const auto port = findAvailableTcpPort(fd);
    ASSERT_NE(port, 0);
    const auto target = maybeWrapIpV6(host) + ":" + std::to_string(port);
    std::atomic<int> fetches{0};
    std::mutex token_mu;
    std::vector<uint64_t> tokens;
    auto peer = HandShakePlugin::Create(P2PHANDSHAKE);
    peer->registerOnMetadataCallBack(
        [&](const Json::Value &request, Json::Value &reply) {
            const auto attempt = ++fetches;
            if (request["watch_token"].isUInt64()) {
                std::lock_guard<std::mutex> lock(token_mu);
                tokens.push_back(request["watch_token"].asUInt64());
            }
            reply = request;
            reply["name"] = target;
            reply["buffers"][0]["rkey"][0] = attempt;
            return 0;
        });
    ASSERT_EQ(peer->startDaemon(port, fd), 0);

    const auto id = sender.getSegmentID(target);
    ASSERT_NE(id, static_cast<TransferMetadata::SegmentID>(-1));
    auto initial = sender.getSegmentDescByID(id);
    ASSERT_NE(initial, nullptr);
    EXPECT_EQ(fetches.load(), 1);

    uint64_t watch_token = 0;
    {
        std::lock_guard<std::mutex> lock(token_mu);
        ASSERT_EQ(tokens.size(), 1U);
        watch_token = tokens[0];
    }

    // Malformed element after a valid token must reject the whole batch
    // without invalidating the valid token.
    Json::Value malformed, ack;
    malformed["invalidate_watch"].append(Json::UInt64(watch_token));
    malformed["invalidate_watch"].append("not-a-uint64");
    ASSERT_EQ(peer->exchangeMetadata(host, client_port, malformed, ack), 0);
    EXPECT_FALSE(ack.isObject() && ack["ack"] == Json::Value(true));

    // Cache hit remains intact and force_update reuses the non-stale watch.
    EXPECT_EQ(sender.getSegmentDescByID(id), initial);
    EXPECT_EQ(fetches.load(), 1);
    auto forced = sender.getSegmentDescByName(target, true);
    ASSERT_NE(forced, nullptr);
    EXPECT_EQ(fetches.load(), 2);
    {
        std::lock_guard<std::mutex> lock(token_mu);
        ASSERT_EQ(tokens.size(), 2U);
        EXPECT_EQ(tokens[1], watch_token);
    }

    // A well-formed invalidation for the same token still works.
    Json::Value valid, valid_ack;
    valid["invalidate_watch"].append(Json::UInt64(watch_token));
    ASSERT_EQ(peer->exchangeMetadata(host, client_port, valid, valid_ack), 0);
    EXPECT_EQ(valid_ack["ack"], Json::Value(true));
    auto refreshed = sender.getSegmentDescByID(id);
    ASSERT_NE(refreshed, nullptr);
    EXPECT_EQ(refreshed->buffers[0].rkey[0], 3U);
    EXPECT_EQ(fetches.load(), 3);
}

TEST(TransferMetadataInvalidationTest, P2PNotificationRetriesTransientFailure) {
    ScopedMetadataRefreshConfig restore(0, true);
    TransferMetadata receiver(P2PHANDSHAKE);
    const auto [host, receiver_port] =
        parseHostNameWithPort(startRdmaPeer(receiver));

    constexpr uint64_t kToken = 0x123456789abcdef0ULL;
    // Declare callback-captured state before the plugin so the listener thread
    // joins in ~HandShakePlugin() before these locals are destroyed.
    std::mutex mu;
    std::condition_variable cv;
    int attempts = 0;
    bool acked = false;

    int peer_fd = -1;
    const auto peer_port = findAvailableTcpPort(peer_fd);
    ASSERT_NE(peer_port, 0);
    auto peer = HandShakePlugin::Create(P2PHANDSHAKE);
    peer->registerOnMetadataCallBack(
        [&](const Json::Value &request, Json::Value &reply) {
            if (!request.isMember("invalidate_watch")) return -1;
            const auto &tokens = request["invalidate_watch"];
            bool found = false;
            if (tokens.isArray()) {
                for (const auto &t : tokens) {
                    if (t.isUInt64() && t.asUInt64() == kToken) {
                        found = true;
                        break;
                    }
                }
            }
            if (!found) return -1;
            std::lock_guard<std::mutex> lock(mu);
            ++attempts;
            if (attempts < 3) {
                cv.notify_all();
                return -1;
            }
            reply["ack"] = true;
            acked = true;
            cv.notify_all();
            return 0;
        });
    ASSERT_EQ(peer->startDaemon(peer_port, peer_fd), 0);

    Json::Value sub_req, sub_reply;
    sub_req["watch_token"] = Json::UInt64(kToken);
    sub_req["watch_port"] = peer_port;
    ASSERT_EQ(peer->exchangeMetadata(host, receiver_port, sub_req, sub_reply),
              0);

    // Trigger a single publication; transient failures must be retried in the
    // background without requiring another updateLocalSegmentDesc().
    ASSERT_EQ(receiver.updateLocalSegmentDesc(), 0);
    {
        std::unique_lock<std::mutex> lock(mu);
        ASSERT_TRUE(
            cv.wait_for(lock, std::chrono::seconds(5), [&] { return acked; }));
        EXPECT_EQ(attempts, 3);
        // Wait past the maximum single-step retry backoff (400 ms) via cv so
        // any spurious post-ack retry wakes immediately.
        EXPECT_FALSE(cv.wait_for(lock, std::chrono::milliseconds(500),
                                 [&] { return attempts != 3; }));
        EXPECT_EQ(attempts, 3);
    }
}

TEST(TransferMetadataInvalidationTest, P2PWatchTokenReconnectUpdatesEndpoint) {
    ScopedMetadataRefreshConfig restore(0, true);
    TransferMetadata receiver(P2PHANDSHAKE);
    const auto [host, receiver_port] =
        parseHostNameWithPort(startRdmaPeer(receiver));

    constexpr uint64_t kToken = 0xfeedfacecafebeefULL;
    // Declare callback-captured state before the plugins for safe teardown.
    std::atomic<int> old_hits{0};
    std::atomic<int> new_hits{0};

    int old_fd = -1;
    const auto old_port = findAvailableTcpPort(old_fd);
    ASSERT_NE(old_port, 0);
    auto old_peer = HandShakePlugin::Create(P2PHANDSHAKE);
    old_peer->registerOnMetadataCallBack(
        [&](const Json::Value &request, Json::Value &reply) {
            if (request.isMember("invalidate_watch")) {
                ++old_hits;
                reply["ack"] = true;
            }
            return 0;
        });
    ASSERT_EQ(old_peer->startDaemon(old_port, old_fd), 0);

    int new_fd = -1;
    const auto new_port = findAvailableTcpPort(new_fd);
    ASSERT_NE(new_port, 0);
    auto new_peer = HandShakePlugin::Create(P2PHANDSHAKE);
    new_peer->registerOnMetadataCallBack(
        [&](const Json::Value &request, Json::Value &reply) {
            if (request.isMember("invalidate_watch") &&
                request["invalidate_watch"].isArray()) {
                for (const auto &t : request["invalidate_watch"]) {
                    if (t.isUInt64() && t.asUInt64() == kToken) {
                        ++new_hits;
                    }
                }
                reply["ack"] = true;
            }
            return 0;
        });
    ASSERT_EQ(new_peer->startDaemon(new_port, new_fd), 0);

    // Subscribe first with old_port, then reconnect with the same watch token
    // on new_port.
    Json::Value req, reply;
    req["watch_token"] = Json::UInt64(kToken);
    req["watch_port"] = old_port;
    ASSERT_EQ(old_peer->exchangeMetadata(host, receiver_port, req, reply), 0);

    req["watch_port"] = new_port;
    ASSERT_EQ(new_peer->exchangeMetadata(host, receiver_port, req, reply), 0);

    ASSERT_EQ(receiver.updateLocalSegmentDesc(), 0);
    EXPECT_EQ(new_hits.load(), 1);
    EXPECT_EQ(old_hits.load(), 0);
}

TEST(TransferMetadataInvalidationTest,
     P2PReconnectCancelsPendingRetryToOldEndpoint) {
    ScopedMetadataRefreshConfig restore(0, true);
    TransferMetadata receiver(P2PHANDSHAKE);
    const auto [host, receiver_port] =
        parseHostNameWithPort(startRdmaPeer(receiver));

    constexpr uint64_t kToken = 0xabcdef0123456789ULL;
    std::mutex mu;
    std::condition_variable cv;
    int old_hits = 0;
    int new_hits = 0;

    int old_fd = -1;
    const auto old_port = findAvailableTcpPort(old_fd);
    ASSERT_NE(old_port, 0);
    auto old_peer = HandShakePlugin::Create(P2PHANDSHAKE);
    old_peer->registerOnMetadataCallBack(
        [&](const Json::Value &request, Json::Value &) {
            if (request.isMember("invalidate_watch")) {
                std::lock_guard<std::mutex> lock(mu);
                ++old_hits;
                cv.notify_all();
            }
            return -1;
        });
    ASSERT_EQ(old_peer->startDaemon(old_port, old_fd), 0);

    int new_fd = -1;
    const auto new_port = findAvailableTcpPort(new_fd);
    ASSERT_NE(new_port, 0);
    auto new_peer = HandShakePlugin::Create(P2PHANDSHAKE);
    new_peer->registerOnMetadataCallBack(
        [&](const Json::Value &request, Json::Value &reply) {
            if (request.isMember("invalidate_watch") &&
                request["invalidate_watch"].isArray()) {
                std::lock_guard<std::mutex> lock(mu);
                for (const auto &t : request["invalidate_watch"]) {
                    if (t.isUInt64() && t.asUInt64() == kToken) {
                        ++new_hits;
                    }
                }
                reply["ack"] = true;
                cv.notify_all();
            }
            return 0;
        });
    ASSERT_EQ(new_peer->startDaemon(new_port, new_fd), 0);

    // Subscribe on old_port and fail the initial invalidation so a retry is
    // queued, then reconnect with the same watch token on new_port.
    Json::Value req, reply;
    req["watch_token"] = Json::UInt64(kToken);
    req["watch_port"] = old_port;
    ASSERT_EQ(old_peer->exchangeMetadata(host, receiver_port, req, reply), 0);
    ASSERT_EQ(receiver.updateLocalSegmentDesc(), 0);

    req["watch_port"] = new_port;
    ASSERT_EQ(new_peer->exchangeMetadata(host, receiver_port, req, reply), 0);

    int old_hits_after_reconnect = 0;
    {
        std::unique_lock<std::mutex> lock(mu);
        EXPECT_GE(old_hits, 1);
        old_hits_after_reconnect = old_hits;
        EXPECT_FALSE(cv.wait_for(lock, std::chrono::milliseconds(500), [&] {
            return old_hits != old_hits_after_reconnect;
        }));
    }

    // Subsequent update notifies only the reconnected endpoint.
    ASSERT_EQ(receiver.updateLocalSegmentDesc(), 0);
    {
        std::lock_guard<std::mutex> lock(mu);
        EXPECT_EQ(new_hits, 1);
        EXPECT_EQ(old_hits, old_hits_after_reconnect);
    }
}

TEST(TransferMetadataInvalidationTest,
     RefetchesUpdatedPeerAndPreservesAuthoritativeDescriptor) {
    constexpr uint64_t kInitialAddr = 0x1000;
    constexpr uint64_t kUpdatedAddr = 0x2000;
    ScopedMetadataRefreshConfig restore(0, true);
    TransferMetadata server(P2PHANDSHAKE);
    TransferMetadata client(P2PHANDSHAKE);

    int sockfd = -1;
    const uint16_t port = findAvailableTcpPort(sockfd);
    ASSERT_GT(port, 0);
    const std::string remote_name = "127.0.0.1:" + std::to_string(port);
    ASSERT_EQ(
        server.addLocalSegment(LOCAL_SEGMENT_ID, remote_name,
                               makeRdmaSegmentDesc(remote_name, kInitialAddr)),
        0);
    TransferMetadata::RpcMetaDesc rpc_desc;
    rpc_desc.ip_or_host_name = "127.0.0.1";
    rpc_desc.rpc_port = port;
    rpc_desc.sockfd = sockfd;
    ASSERT_EQ(server.addRpcMetaEntry(remote_name, rpc_desc), 0);
    ASSERT_EQ(
        client.addLocalSegment(LOCAL_SEGMENT_ID, "127.0.0.1:0",
                               makeRdmaSegmentDesc("127.0.0.1:0", 0x3000)),
        0);

    const auto old_id = client.getSegmentID(remote_name);
    ASSERT_NE(old_id, static_cast<TransferMetadata::SegmentID>(-1));
    auto cached_desc = client.getSegmentDescByID(old_id);
    ASSERT_NE(cached_desc, nullptr);
    ASSERT_EQ(cached_desc->buffers.size(), 1U);
    ASSERT_EQ(cached_desc->buffers[0].addr, kInitialAddr);
    ASSERT_EQ(server.removeLocalMemoryBuffer(
                  reinterpret_cast<void *>(kInitialAddr), false),
              0);
    ASSERT_EQ(
        server.addLocalMemoryBuffer(makeRdmaBufferDesc(kUpdatedAddr), false),
        0);
    EXPECT_EQ(client.getSegmentDescByName(remote_name), cached_desc);

    ASSERT_EQ(client.invalidateRemoteSegmentCache(remote_name), 0);
    ASSERT_EQ(client.invalidateRemoteSegmentCache(remote_name), 0);
    EXPECT_EQ(client.getSegmentDescByID(old_id), nullptr);
    auto refreshed_desc = client.getSegmentDescByName(remote_name);
    ASSERT_NE(refreshed_desc, nullptr);
    ASSERT_EQ(refreshed_desc->buffers.size(), 1U);
    EXPECT_EQ(refreshed_desc->buffers[0].addr, kUpdatedAddr);
    EXPECT_NE(client.getSegmentID(remote_name), old_id);
    auto authoritative_desc = server.getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_NE(authoritative_desc, nullptr);
    ASSERT_EQ(authoritative_desc->buffers.size(), 1U);
    EXPECT_EQ(authoritative_desc->buffers[0].addr, kUpdatedAddr);
    auto fetched_desc = client.getSegmentDesc(remote_name);
    ASSERT_NE(fetched_desc, nullptr);
    ASSERT_EQ(fetched_desc->buffers.size(), 1U);
    EXPECT_EQ(fetched_desc->buffers[0].addr, kUpdatedAddr);
}

TEST(TransferMetadataPollingTest, PollingRefreshesCachedRemoteSegmentDesc) {
    constexpr uint64_t kInitialAddr = 0x1000;
    constexpr uint64_t kUpdatedAddr = 0x2000;

    ScopedMetadataRefreshConfig restore(1, true);
    TransferMetadata server(P2PHANDSHAKE);
    TransferMetadata client(P2PHANDSHAKE);

    int sockfd = -1;
    const uint16_t port = findAvailableTcpPort(sockfd);
    ASSERT_GT(port, 0);
    const std::string remote_segment_name = "127.0.0.1:" + std::to_string(port);

    ASSERT_EQ(server.addLocalSegment(
                  LOCAL_SEGMENT_ID, remote_segment_name,
                  makeRdmaSegmentDesc(remote_segment_name, kInitialAddr)),
              0);
    TransferMetadata::RpcMetaDesc rpc_desc;
    rpc_desc.ip_or_host_name = "127.0.0.1";
    rpc_desc.rpc_port = port;
    rpc_desc.sockfd = sockfd;
    ASSERT_EQ(server.addRpcMetaEntry(remote_segment_name, rpc_desc), 0);

    ASSERT_EQ(
        client.addLocalSegment(LOCAL_SEGMENT_ID, "127.0.0.1:0",
                               makeRdmaSegmentDesc("127.0.0.1:0", 0x3000)),
        0);

    const auto segment_id = client.getSegmentID(remote_segment_name);
    ASSERT_NE(segment_id, static_cast<TransferMetadata::SegmentID>(-1));
    auto cached_desc = client.getSegmentDescByID(segment_id);
    ASSERT_TRUE(cached_desc);
    ASSERT_EQ(cached_desc->buffers[0].addr, kInitialAddr);

    ASSERT_EQ(server.removeLocalMemoryBuffer(
                  reinterpret_cast<void *>(kInitialAddr), false),
              0);
    ASSERT_EQ(
        server.addLocalMemoryBuffer(makeRdmaBufferDesc(kUpdatedAddr), false),
        0);

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (std::chrono::steady_clock::now() < deadline) {
        cached_desc = client.getSegmentDescByID(segment_id);
        ASSERT_TRUE(cached_desc);
        if (!cached_desc->buffers.empty() &&
            cached_desc->buffers[0].addr == kUpdatedAddr) {
            return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }

    FAIL() << "TE metadata refresh polling did not refresh cached descriptor";
}

TEST(TransferMetadataVersionTest, SyncAcceptsNewerMetadataVersion) {
    constexpr uint64_t kInitialAddr = 0x1000;
    constexpr uint64_t kUpdatedAddr = 0x2000;

    TransferMetadata server(P2PHANDSHAKE);
    TransferMetadata client(P2PHANDSHAKE);

    int sockfd = -1;
    const uint16_t port = findAvailableTcpPort(sockfd);
    ASSERT_GT(port, 0);
    const std::string remote_segment_name = "127.0.0.1:" + std::to_string(port);
    const uint64_t base_version =
        static_cast<uint64_t>(getCurrentTimeInNano() / 1000);

    auto server_desc = makeRdmaSegmentDesc(remote_segment_name, kInitialAddr);
    server_desc->metadata_version = base_version;
    ASSERT_EQ(server.addLocalSegment(LOCAL_SEGMENT_ID, remote_segment_name,
                                     std::move(server_desc)),
              0);
    TransferMetadata::RpcMetaDesc rpc_desc;
    rpc_desc.ip_or_host_name = "127.0.0.1";
    rpc_desc.rpc_port = port;
    rpc_desc.sockfd = sockfd;
    ASSERT_EQ(server.addRpcMetaEntry(remote_segment_name, rpc_desc), 0);

    ASSERT_EQ(
        client.addLocalSegment(LOCAL_SEGMENT_ID, "127.0.0.1:0",
                               makeRdmaSegmentDesc("127.0.0.1:0", 0x3000)),
        0);

    const auto segment_id = client.getSegmentID(remote_segment_name);
    ASSERT_NE(segment_id, static_cast<TransferMetadata::SegmentID>(-1));
    auto cached_desc = client.getSegmentDescByID(segment_id);
    ASSERT_NE(cached_desc, nullptr);
    ASSERT_EQ(cached_desc->metadata_version, base_version);
    ASSERT_EQ(cached_desc->buffers[0].addr, kInitialAddr);

    auto updated_desc = makeRdmaSegmentDesc(remote_segment_name, kUpdatedAddr);
    updated_desc->metadata_version = base_version + 1;
    ASSERT_EQ(server.removeLocalSegment(remote_segment_name), 0);
    ASSERT_EQ(server.addLocalSegment(LOCAL_SEGMENT_ID, remote_segment_name,
                                     std::move(updated_desc)),
              0);

    ASSERT_EQ(client.syncSegmentCache(remote_segment_name), 0);
    cached_desc = client.getSegmentDescByID(segment_id);
    ASSERT_NE(cached_desc, nullptr);
    EXPECT_EQ(cached_desc->metadata_version, base_version + 1);
    EXPECT_EQ(cached_desc->buffers[0].addr, kUpdatedAddr);
}

TEST(TransferMetadataVersionTest, SyncRejectsOlderMetadataVersion) {
    constexpr uint64_t kInitialAddr = 0x1000;
    constexpr uint64_t kStaleAddr = 0x2000;

    TransferMetadata server(P2PHANDSHAKE);
    TransferMetadata client(P2PHANDSHAKE);

    int sockfd = -1;
    const uint16_t port = findAvailableTcpPort(sockfd);
    ASSERT_GT(port, 0);
    const std::string remote_segment_name = "127.0.0.1:" + std::to_string(port);
    const uint64_t base_version =
        static_cast<uint64_t>(getCurrentTimeInNano() / 1000);

    auto server_desc = makeRdmaSegmentDesc(remote_segment_name, kInitialAddr);
    server_desc->metadata_version = base_version + 1;
    ASSERT_EQ(server.addLocalSegment(LOCAL_SEGMENT_ID, remote_segment_name,
                                     std::move(server_desc)),
              0);
    TransferMetadata::RpcMetaDesc rpc_desc;
    rpc_desc.ip_or_host_name = "127.0.0.1";
    rpc_desc.rpc_port = port;
    rpc_desc.sockfd = sockfd;
    ASSERT_EQ(server.addRpcMetaEntry(remote_segment_name, rpc_desc), 0);

    ASSERT_EQ(
        client.addLocalSegment(LOCAL_SEGMENT_ID, "127.0.0.1:0",
                               makeRdmaSegmentDesc("127.0.0.1:0", 0x3000)),
        0);

    const auto segment_id = client.getSegmentID(remote_segment_name);
    ASSERT_NE(segment_id, static_cast<TransferMetadata::SegmentID>(-1));
    auto cached_desc = client.getSegmentDescByID(segment_id);
    ASSERT_NE(cached_desc, nullptr);
    ASSERT_EQ(cached_desc->metadata_version, base_version + 1);
    ASSERT_EQ(cached_desc->buffers[0].addr, kInitialAddr);

    auto stale_desc = makeRdmaSegmentDesc(remote_segment_name, kStaleAddr);
    stale_desc->metadata_version = base_version;
    ASSERT_EQ(server.removeLocalSegment(remote_segment_name), 0);
    ASSERT_EQ(server.addLocalSegment(LOCAL_SEGMENT_ID, remote_segment_name,
                                     std::move(stale_desc)),
              0);

    ASSERT_EQ(client.syncSegmentCache(remote_segment_name), 0);
    cached_desc = client.getSegmentDescByID(segment_id);
    ASSERT_NE(cached_desc, nullptr);
    EXPECT_EQ(cached_desc->metadata_version, base_version + 1);
    EXPECT_EQ(cached_desc->buffers[0].addr, kInitialAddr);
}

TEST(TransferMetadataVersionTest,
     SyncAdvancesVersionForUnchangedDescriptorBeforeRejectingOlderUpdate) {
    constexpr uint64_t kInitialAddr = 0x1000;
    constexpr uint64_t kStaleAddr = 0x2000;

    TransferMetadata server(P2PHANDSHAKE);
    TransferMetadata client(P2PHANDSHAKE);

    int sockfd = -1;
    const uint16_t port = findAvailableTcpPort(sockfd);
    ASSERT_GT(port, 0);
    const std::string remote_segment_name = "127.0.0.1:" + std::to_string(port);
    const uint64_t base_version =
        static_cast<uint64_t>(getCurrentTimeInNano() / 1000);

    auto server_desc = makeRdmaSegmentDesc(remote_segment_name, kInitialAddr);
    server_desc->metadata_version = base_version;
    ASSERT_EQ(server.addLocalSegment(LOCAL_SEGMENT_ID, remote_segment_name,
                                     std::move(server_desc)),
              0);
    TransferMetadata::RpcMetaDesc rpc_desc;
    rpc_desc.ip_or_host_name = "127.0.0.1";
    rpc_desc.rpc_port = port;
    rpc_desc.sockfd = sockfd;
    ASSERT_EQ(server.addRpcMetaEntry(remote_segment_name, rpc_desc), 0);

    ASSERT_EQ(
        client.addLocalSegment(LOCAL_SEGMENT_ID, "127.0.0.1:0",
                               makeRdmaSegmentDesc("127.0.0.1:0", 0x3000)),
        0);

    const auto segment_id = client.getSegmentID(remote_segment_name);
    ASSERT_NE(segment_id, static_cast<TransferMetadata::SegmentID>(-1));
    auto cached_desc = client.getSegmentDescByID(segment_id);
    ASSERT_NE(cached_desc, nullptr);
    ASSERT_EQ(cached_desc->metadata_version, base_version);
    ASSERT_EQ(cached_desc->buffers[0].addr, kInitialAddr);

    auto same_desc = makeRdmaSegmentDesc(remote_segment_name, kInitialAddr);
    same_desc->metadata_version = base_version + 2;
    ASSERT_EQ(server.removeLocalSegment(remote_segment_name), 0);
    ASSERT_EQ(server.addLocalSegment(LOCAL_SEGMENT_ID, remote_segment_name,
                                     std::move(same_desc)),
              0);

    ASSERT_EQ(client.syncSegmentCache(remote_segment_name), 0);
    cached_desc = client.getSegmentDescByID(segment_id);
    ASSERT_NE(cached_desc, nullptr);
    EXPECT_EQ(cached_desc->metadata_version, base_version + 2);
    EXPECT_EQ(cached_desc->buffers[0].addr, kInitialAddr);

    auto stale_desc = makeRdmaSegmentDesc(remote_segment_name, kStaleAddr);
    stale_desc->metadata_version = base_version + 1;
    ASSERT_EQ(server.removeLocalSegment(remote_segment_name), 0);
    ASSERT_EQ(server.addLocalSegment(LOCAL_SEGMENT_ID, remote_segment_name,
                                     std::move(stale_desc)),
              0);

    ASSERT_EQ(client.syncSegmentCache(remote_segment_name), 0);
    cached_desc = client.getSegmentDescByID(segment_id);
    ASSERT_NE(cached_desc, nullptr);
    EXPECT_EQ(cached_desc->metadata_version, base_version + 2);
    EXPECT_EQ(cached_desc->buffers[0].addr, kInitialAddr);
}

TEST(TransferMetadataVersionTest,
     SyncInvalidatesRpcCacheForUnchangedNewerSegmentVersion) {
#ifdef USE_HTTP
    constexpr uint64_t kInitialAddr = 0x1000;
    constexpr uint16_t kInitialRpcPort = 1234;
    constexpr uint16_t kUpdatedRpcPort = 2345;

    LocalHttpMetadataServer metadata_server;
    ASSERT_TRUE(metadata_server.ok());

    TransferMetadata publisher(metadata_server.uri());
    TransferMetadata client(metadata_server.uri());

    const std::string remote_segment_name = "rpc-refresh-segment";
    ASSERT_EQ(publisher.updateSegmentDesc(
                  remote_segment_name,
                  *makeRdmaSegmentDesc(remote_segment_name, kInitialAddr)),
              0);

    TransferMetadata::RpcMetaDesc rpc_desc;
    rpc_desc.ip_or_host_name = "127.0.0.1";
    rpc_desc.rpc_port = kInitialRpcPort;
    ASSERT_EQ(publisher.addRpcMetaEntry(remote_segment_name, rpc_desc), 0);

    const auto segment_id = client.getSegmentID(remote_segment_name);
    ASSERT_NE(segment_id, static_cast<TransferMetadata::SegmentID>(-1));

    TransferMetadata::RpcMetaDesc cached_rpc_desc;
    ASSERT_EQ(client.getRpcMetaEntry(remote_segment_name, cached_rpc_desc), 0);
    ASSERT_EQ(cached_rpc_desc.ip_or_host_name, "127.0.0.1");
    ASSERT_EQ(cached_rpc_desc.rpc_port, kInitialRpcPort);

    rpc_desc.ip_or_host_name = "127.0.0.2";
    rpc_desc.rpc_port = kUpdatedRpcPort;
    ASSERT_EQ(publisher.addRpcMetaEntry(remote_segment_name, rpc_desc), 0);
    ASSERT_EQ(publisher.updateSegmentDesc(
                  remote_segment_name,
                  *makeRdmaSegmentDesc(remote_segment_name, kInitialAddr)),
              0);

    ASSERT_EQ(client.syncSegmentCache(remote_segment_name), 0);
    auto cached_desc = client.getSegmentDescByID(segment_id);
    ASSERT_NE(cached_desc, nullptr);
    EXPECT_EQ(cached_desc->buffers[0].addr, kInitialAddr);

    ASSERT_EQ(client.getRpcMetaEntry(remote_segment_name, cached_rpc_desc), 0);
    EXPECT_EQ(cached_rpc_desc.ip_or_host_name, "127.0.0.2");
    EXPECT_EQ(cached_rpc_desc.rpc_port, kUpdatedRpcPort);
#else
    GTEST_SKIP() << "HTTP metadata storage is required";
#endif
}

TEST(TransferMetadataVersionTest, SyncRejectsConflictingSameVersionMetadata) {
    constexpr uint64_t kInitialAddr = 0x1000;
    constexpr uint64_t kConflictingAddr = 0x2000;

    TransferMetadata server(P2PHANDSHAKE);
    TransferMetadata client(P2PHANDSHAKE);

    int sockfd = -1;
    const uint16_t port = findAvailableTcpPort(sockfd);
    ASSERT_GT(port, 0);
    const std::string remote_segment_name = "127.0.0.1:" + std::to_string(port);
    const uint64_t base_version =
        static_cast<uint64_t>(getCurrentTimeInNano() / 1000);

    auto server_desc = makeRdmaSegmentDesc(remote_segment_name, kInitialAddr);
    server_desc->metadata_version = base_version;
    ASSERT_EQ(server.addLocalSegment(LOCAL_SEGMENT_ID, remote_segment_name,
                                     std::move(server_desc)),
              0);
    TransferMetadata::RpcMetaDesc rpc_desc;
    rpc_desc.ip_or_host_name = "127.0.0.1";
    rpc_desc.rpc_port = port;
    rpc_desc.sockfd = sockfd;
    ASSERT_EQ(server.addRpcMetaEntry(remote_segment_name, rpc_desc), 0);

    ASSERT_EQ(
        client.addLocalSegment(LOCAL_SEGMENT_ID, "127.0.0.1:0",
                               makeRdmaSegmentDesc("127.0.0.1:0", 0x3000)),
        0);

    const auto segment_id = client.getSegmentID(remote_segment_name);
    ASSERT_NE(segment_id, static_cast<TransferMetadata::SegmentID>(-1));
    auto cached_desc = client.getSegmentDescByID(segment_id);
    ASSERT_NE(cached_desc, nullptr);
    ASSERT_EQ(cached_desc->metadata_version, base_version);
    ASSERT_EQ(cached_desc->buffers[0].addr, kInitialAddr);

    auto conflicting_desc =
        makeRdmaSegmentDesc(remote_segment_name, kConflictingAddr);
    conflicting_desc->metadata_version = base_version;
    ASSERT_EQ(server.removeLocalSegment(remote_segment_name), 0);
    ASSERT_EQ(server.addLocalSegment(LOCAL_SEGMENT_ID, remote_segment_name,
                                     std::move(conflicting_desc)),
              0);

    ASSERT_EQ(client.syncSegmentCache(remote_segment_name), 0);
    cached_desc = client.getSegmentDescByID(segment_id);
    ASSERT_NE(cached_desc, nullptr);
    EXPECT_EQ(cached_desc->metadata_version, base_version);
    EXPECT_EQ(cached_desc->buffers[0].addr, kInitialAddr);
}

TEST(TransferMetadataVersionTest, P2PSegmentUpdateKeepsLegacyVersionZero) {
    TransferMetadata metadata(P2PHANDSHAKE);
    ASSERT_EQ(
        metadata.addLocalSegment(LOCAL_SEGMENT_ID, "127.0.0.1:0",
                                 makeRdmaSegmentDesc("127.0.0.1:0", 0x3000)),
        0);

    ASSERT_EQ(metadata.updateLocalSegmentDesc(), 0);

    auto desc = metadata.getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_NE(desc, nullptr);
    EXPECT_EQ(desc->metadata_version, 0U);

    ASSERT_EQ(metadata.updateLocalSegmentDesc(), 0);
    desc = metadata.getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_NE(desc, nullptr);
    EXPECT_EQ(desc->metadata_version, 0U);
}

TEST(TransferMetadataVersionTest, P2PRpcMetaKeepsLegacyVersionZero) {
    TransferMetadata metadata(P2PHANDSHAKE);

    int sockfd = -1;
    const uint16_t port = findAvailableTcpPort(sockfd);
    ASSERT_GT(port, 0);

    TransferMetadata::RpcMetaDesc rpc_desc;
    rpc_desc.ip_or_host_name = "127.0.0.1";
    rpc_desc.rpc_port = port;
    rpc_desc.sockfd = sockfd;

    ASSERT_EQ(
        metadata.addRpcMetaEntry("127.0.0.1:" + std::to_string(port), rpc_desc),
        0);

    EXPECT_EQ(rpc_desc.metadata_version, 0U);
    EXPECT_EQ(metadata.localRpcMeta().metadata_version, 0U);
}

TEST(TransferMetadataPublicationTest, PreservesLocalOnlyBufferWithoutRkey) {
    constexpr uint64_t kRemoteAddr = 0x1000;
    constexpr uint64_t kLocalOnlyAddr = 0x2000;

    TransferMetadata server(P2PHANDSHAKE);
    TransferMetadata client(P2PHANDSHAKE);

    int sockfd = -1;
    const uint16_t port = findAvailableTcpPort(sockfd);
    ASSERT_GT(port, 0);
    const std::string remote_segment_name = "127.0.0.1:" + std::to_string(port);

    auto server_desc = makeRdmaSegmentDesc(remote_segment_name, kRemoteAddr);
    auto local_only_buffer = makeRdmaBufferDesc(kLocalOnlyAddr);
    local_only_buffer.rkey.clear();
    server_desc->buffers.push_back(local_only_buffer);
    ASSERT_EQ(server.addLocalSegment(LOCAL_SEGMENT_ID, remote_segment_name,
                                     std::move(server_desc)),
              0);

    TransferMetadata::RpcMetaDesc rpc_desc;
    rpc_desc.ip_or_host_name = "127.0.0.1";
    rpc_desc.rpc_port = port;
    rpc_desc.sockfd = sockfd;
    ASSERT_EQ(server.addRpcMetaEntry(remote_segment_name, rpc_desc), 0);

    ASSERT_EQ(
        client.addLocalSegment(LOCAL_SEGMENT_ID, "127.0.0.1:0",
                               makeRdmaSegmentDesc("127.0.0.1:0", 0x3000)),
        0);

    const auto segment_id = client.getSegmentID(remote_segment_name);
    ASSERT_NE(segment_id, static_cast<TransferMetadata::SegmentID>(-1));
    auto remote_desc = client.getSegmentDescByID(segment_id, true);
    ASSERT_NE(remote_desc, nullptr);
    ASSERT_EQ(remote_desc->buffers.size(), 2);
    EXPECT_EQ(remote_desc->buffers[0].addr, kRemoteAddr);
    EXPECT_EQ(remote_desc->buffers[1].addr, kLocalOnlyAddr);
    EXPECT_TRUE(remote_desc->buffers[1].rkey.empty());
}

// A peer descriptor whose key vector is longer than its device list lets the
// topology-selected device_id pass the rkey bound in selectPeerDevice() and
// still index devices[] out of bounds. Such a descriptor must be rejected at
// decode time.
TEST(TransferMetadataValidationTest, RejectsMoreKeysThanDevices) {
    constexpr uint64_t kRemoteAddr = 0x1000;
    constexpr size_t kKeyCount = 64;

    TransferMetadata server(P2PHANDSHAKE);
    TransferMetadata client(P2PHANDSHAKE);

    int sockfd = -1;
    const uint16_t port = findAvailableTcpPort(sockfd);
    ASSERT_GT(port, 0);
    const std::string remote_segment_name = "127.0.0.1:" + std::to_string(port);

    auto server_desc = makeRdmaSegmentDesc(remote_segment_name, kRemoteAddr);
    ASSERT_EQ(server_desc->devices.size(), 1u);
    auto& buffer = server_desc->buffers[0];
    while (buffer.rkey.size() < kKeyCount) {
        buffer.lkey.push_back(1);
        buffer.rkey.push_back(2);
    }
    ASSERT_EQ(server.addLocalSegment(LOCAL_SEGMENT_ID, remote_segment_name,
                                     std::move(server_desc)),
              0);

    TransferMetadata::RpcMetaDesc rpc_desc;
    rpc_desc.ip_or_host_name = "127.0.0.1";
    rpc_desc.rpc_port = port;
    rpc_desc.sockfd = sockfd;
    ASSERT_EQ(server.addRpcMetaEntry(remote_segment_name, rpc_desc), 0);

    ASSERT_EQ(
        client.addLocalSegment(LOCAL_SEGMENT_ID, "127.0.0.1:0",
                               makeRdmaSegmentDesc("127.0.0.1:0", 0x3000)),
        0);

    EXPECT_EQ(client.getSegmentID(remote_segment_name),
              static_cast<TransferMetadata::SegmentID>(-1));
}

// The multi-NIC case a real publisher produces: one key per device. It must
// still decode.
TEST(TransferMetadataValidationTest, AcceptsOneKeyPerDevice) {
    constexpr uint64_t kRemoteAddr = 0x1000;
    constexpr size_t kDeviceCount = 4;

    TransferMetadata server(P2PHANDSHAKE);
    TransferMetadata client(P2PHANDSHAKE);

    int sockfd = -1;
    const uint16_t port = findAvailableTcpPort(sockfd);
    ASSERT_GT(port, 0);
    const std::string remote_segment_name = "127.0.0.1:" + std::to_string(port);

    auto server_desc = makeRdmaSegmentDesc(remote_segment_name, kRemoteAddr);
    auto& buffer = server_desc->buffers[0];
    while (server_desc->devices.size() < kDeviceCount) {
        TransferMetadata::DeviceDesc device_desc;
        device_desc.name =
            "mlx5_" + std::to_string(server_desc->devices.size());
        device_desc.lid = 1;
        device_desc.gid = "00000000000000000000ffff7f000001";
        server_desc->devices.push_back(device_desc);
        buffer.lkey.push_back(1);
        buffer.rkey.push_back(2);
    }
    ASSERT_EQ(buffer.rkey.size(), kDeviceCount);
    ASSERT_EQ(server.addLocalSegment(LOCAL_SEGMENT_ID, remote_segment_name,
                                     std::move(server_desc)),
              0);

    TransferMetadata::RpcMetaDesc rpc_desc;
    rpc_desc.ip_or_host_name = "127.0.0.1";
    rpc_desc.rpc_port = port;
    rpc_desc.sockfd = sockfd;
    ASSERT_EQ(server.addRpcMetaEntry(remote_segment_name, rpc_desc), 0);

    ASSERT_EQ(
        client.addLocalSegment(LOCAL_SEGMENT_ID, "127.0.0.1:0",
                               makeRdmaSegmentDesc("127.0.0.1:0", 0x3000)),
        0);

    const auto segment_id = client.getSegmentID(remote_segment_name);
    ASSERT_NE(segment_id, static_cast<TransferMetadata::SegmentID>(-1));
    auto remote_desc = client.getSegmentDescByID(segment_id, true);
    ASSERT_NE(remote_desc, nullptr);
    EXPECT_EQ(remote_desc->devices.size(), kDeviceCount);
    EXPECT_EQ(remote_desc->buffers[0].rkey.size(), kDeviceCount);
}

TEST(HandshakeFrameTest, ValidFrameRoundTrips) {
    int fds[2];
    ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);

    ASSERT_EQ(writeString(fds[0], HandShakeRequestType::Metadata,
                          "{\"name\":\"segment\"}"),
              0);
    auto [type, payload] = readString(fds[1]);
    EXPECT_EQ(type, HandShakeRequestType::Metadata);
    EXPECT_EQ(payload, "{\"name\":\"segment\"}");

    close(fds[0]);
    close(fds[1]);
}

TEST(HandshakeFrameTest, ValidTypedFrameWithTlsLikeNativeEndianLength) {
    int fds[2];
    ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);

    // 790 is encoded as 0x16 0x03 0x00 ... on little-endian machines, which
    // collides with the first two bytes of a TLS ClientHello record. It is
    // still a valid native-endian handshake frame length.
    const std::string payload(789, 'x');
    ASSERT_EQ(writeString(fds[0], HandShakeRequestType::Metadata, payload), 0);

    auto [type, read_payload] = readString(fds[1]);
    EXPECT_EQ(type, HandShakeRequestType::Metadata);
    EXPECT_EQ(read_payload, payload);

    close(fds[0]);
    close(fds[1]);
}

TEST(HandshakeFrameTest, OldProtocolFrameStillWorks) {
    int fds[2];
    ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);

    const std::string old_payload = "{\"name\":\"segment\"}";
    uint64_t old_length = old_payload.size();
    ASSERT_EQ(writeFully(fds[0], &old_length, sizeof(old_length)),
              static_cast<ssize_t>(sizeof(old_length)));
    ASSERT_EQ(writeFully(fds[0], old_payload.data(), old_payload.size()),
              static_cast<ssize_t>(old_payload.size()));

    auto [type, payload] = readString(fds[1]);
    EXPECT_EQ(type, HandShakeRequestType::OldProtocol);
    EXPECT_EQ(payload, old_payload);

    close(fds[0]);
    close(fds[1]);
}

TEST(HandshakeFrameTest, RejectsHttpProbe) {
    int fds[2];
    ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);

    const std::string request = "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n";
    ASSERT_EQ(writeFully(fds[0], request.data(), request.size()),
              static_cast<ssize_t>(request.size()));

    auto [type, payload] = readString(fds[1]);
    EXPECT_EQ(type, HandShakeRequestType::Invalid);
    EXPECT_TRUE(payload.empty());

    close(fds[0]);
    close(fds[1]);
}

TEST(HandshakeFrameTest, RejectsTlsProbe) {
    int fds[2];
    ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);

    const uint8_t client_hello_prefix[] = {0x16, 0x03, 0x01, 0x05,
                                           0xc2, 0x01, 0x00, 0x05};

    ASSERT_EQ(
        writeFully(fds[0], client_hello_prefix, sizeof(client_hello_prefix)),
        static_cast<ssize_t>(sizeof(client_hello_prefix)));

    auto [read_type, payload] = readString(fds[1]);
    EXPECT_EQ(read_type, HandShakeRequestType::Invalid);
    EXPECT_TRUE(payload.empty());

    close(fds[0]);
    close(fds[1]);
}

TEST(HandshakeFrameTest, RejectsInvalidLength) {
    int fds[2];
    ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);

    const uint64_t oversized_length = kMaxHandshakeMaxLength + 1;
    ASSERT_EQ(writeFully(fds[0], &oversized_length, sizeof(oversized_length)),
              static_cast<ssize_t>(sizeof(oversized_length)));

    auto [oversized_type, oversized_payload] = readString(fds[1]);
    EXPECT_EQ(oversized_type, HandShakeRequestType::Invalid);
    EXPECT_TRUE(oversized_payload.empty());

    close(fds[0]);
    close(fds[1]);

    ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);

    const uint64_t zero_length = 0;
    ASSERT_EQ(writeFully(fds[0], &zero_length, sizeof(zero_length)),
              static_cast<ssize_t>(sizeof(zero_length)));

    auto [zero_type, zero_payload] = readString(fds[1]);
    EXPECT_EQ(zero_type, HandShakeRequestType::Invalid);
    EXPECT_TRUE(zero_payload.empty());

    close(fds[0]);
    close(fds[1]);
}

TEST(HandshakeFrameTest, WriteToSilentPeerFailsWithinSendTimeout) {
    int fds[2];
    ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);

    // Nobody reads fds[1], so a payload far larger than the send buffer
    // stalls the writer. With SO_SNDTIMEO the write has to fail fast instead
    // of blocking (or spinning on EAGAIN) forever.
    int sndbuf = 4096;
    ASSERT_EQ(
        setsockopt(fds[0], SOL_SOCKET, SO_SNDBUF, &sndbuf, sizeof(sndbuf)), 0);
    struct timeval timeout;
    timeout.tv_sec = 1;
    timeout.tv_usec = 0;
    ASSERT_EQ(
        setsockopt(fds[0], SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)),
        0);

    const std::string payload(8 << 20, 'x');
    const auto start = std::chrono::steady_clock::now();
    EXPECT_EQ(writeString(fds[0], HandShakeRequestType::Metadata, payload),
              ERR_SOCKET);
    const auto elapsed = std::chrono::steady_clock::now() - start;
    EXPECT_LT(elapsed, std::chrono::seconds(30));

    close(fds[0]);
    close(fds[1]);
}

// Every notify frame the daemon accepts lands in an in-memory vector that
// used to have no bound, so any peer that can reach the RPC port could grow
// the host's RSS forever (#4445). The queue now caps at
// getHandshakeMaxNotifyEntries() and evicts the oldest undrained entry once
// full. Flood cap + 64 frames over the real socket, then drain.
TEST(HandshakeNotifyTest, BoundedQueueEvictsOldestUnderFlood) {
    TransferMetadata server(P2PHANDSHAKE);
    int sockfd = -1;
    const uint16_t port = findAvailableTcpPort(sockfd);
    ASSERT_NE(port, 0);

    TransferMetadata::RpcMetaDesc rpc{};
    rpc.ip_or_host_name = "127.0.0.1";
    rpc.rpc_port = port;
    rpc.sockfd = sockfd;
    ASSERT_EQ(server.addRpcMetaEntry("notify-bounded-test", rpc), 0);

    const size_t cap = getHandshakeMaxNotifyEntries();
    const size_t total = cap + 64;
    for (size_t i = 0; i < total; ++i) {
        int fd = socket(AF_INET, SOCK_STREAM, 0);
        ASSERT_NE(fd, -1);
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port);
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        ASSERT_EQ(
            connect(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)), 0);
        Json::Value body;
        body["name"] = "atk";
        body["notify_msg"] = "m" + std::to_string(i);
        ASSERT_EQ(writeString(fd, HandShakeRequestType::Notify,
                              Json::FastWriter{}.write(body)),
                  0);
        // The daemon answers each accepted frame before half-closing, so
        // reading the reply orders frame i before frame i+1. Read the whole
        // frame: a bare read() can return after the header alone, and closing
        // while the daemon is still writing the payload resets the socket
        // and kills the process with SIGPIPE on its next write.
        auto [rtype, rjson] = readString(fd);
        ASSERT_EQ(rtype, HandShakeRequestType::Notify);
        ASSERT_FALSE(rjson.empty());
        close(fd);
    }

    std::vector<TransferMetadata::NotifyDesc> drained;
    ASSERT_EQ(server.getNotifies(drained), 0);
    ASSERT_EQ(drained.size(), cap);
    // The oldest 64 frames were evicted; the survivors keep arrival order.
    EXPECT_EQ(drained.front().notify_msg, "m64");
    EXPECT_EQ(drained.back().notify_msg, "m" + std::to_string(total - 1));
}

namespace {

// Hardware-free in-memory MetadataStoragePlugin. get() returns false for keys
// absent from the store (a removed/unmounted segment) and can be made to fail
// a bounded number of times via failNext() to reproduce a transient backend
// blip. No RDMA/CUDA/etcd is required.
class FakeMetadataStoragePlugin : public MetadataStoragePlugin {
   public:
    bool get(const std::string &key, Json::Value &value) override {
        auto fit = forced_failures_.find(key);
        if (fit != forced_failures_.end() && fit->second > 0) {
            --fit->second;
            return false;  // transient blip: the key may still be in store_
        }
        auto it = store_.find(key);
        if (it == store_.end()) return false;
        value = it->second;
        return true;
    }

    // Error-aware variant: forced failures report kUnavailable (the key may
    // still live in the backend), missing keys report kNotFound (the master
    // removed them), and present keys report kFound.
    GetResult getWithStatus(const std::string &key,
                            Json::Value &value) override {
        auto fit = forced_failures_.find(key);
        if (fit != forced_failures_.end() && fit->second > 0) {
            --fit->second;
            return GetResult::kUnavailable;
        }
        auto it = store_.find(key);
        if (it == store_.end()) return GetResult::kNotFound;
        value = it->second;
        return GetResult::kFound;
    }
    bool set(const std::string &key, const Json::Value &value) override {
        store_[key] = value;
        return true;
    }
    bool remove(const std::string &key) override {
        store_.erase(key);
        return true;
    }

    // Simulate the master-side cleanup of a peer's segment key (unmount or
    // client expiry): the key vanishes from the backend, so every later
    // get() returns false.
    void drop(const std::string &key) { store_.erase(key); }

    // Inject n transient get() failures for key without removing the key,
    // modelling a curl timeout / etcd blip that resolves next sync cycle.
    void failNext(const std::string &key, int n) { forced_failures_[key] = n; }

   private:
    std::map<std::string, Json::Value> store_;
    std::map<std::string, int> forced_failures_;
};

// A backend that only implements the legacy bool get() and cannot tell a
// missing key from a backend failure, so it inherits the default
// getWithStatus() mapping instead of overriding it.
class OpaqueMetadataStoragePlugin : public MetadataStoragePlugin {
   public:
    bool get(const std::string &key, Json::Value &value) override {
        auto fit = forced_failures_.find(key);
        if (fit != forced_failures_.end() && fit->second > 0) {
            --fit->second;
            return false;
        }
        auto it = store_.find(key);
        if (it == store_.end()) return false;
        value = it->second;
        return true;
    }
    bool set(const std::string &key, const Json::Value &value) override {
        store_[key] = value;
        return true;
    }
    bool remove(const std::string &key) override {
        store_.erase(key);
        return true;
    }
    void failNext(const std::string &key, int n) { forced_failures_[key] = n; }

   private:
    std::map<std::string, Json::Value> store_;
    std::map<std::string, int> forced_failures_;
};

// Exposes the protected storage-plugin injection seam to hardware-free tests.
class TestableTransferMetadata : public TransferMetadata {
   public:
    explicit TestableTransferMetadata(
        std::shared_ptr<MetadataStoragePlugin> storage_plugin)
        : TransferMetadata(std::move(storage_plugin)) {}
};

class RpcOwnershipStoragePlugin : public FakeMetadataStoragePlugin {
   public:
    bool reject = true;
    bool reject_remove = false;
    int puts = 0, deletes = 0;
    bool set(const std::string &key, const Json::Value &value) override {
        ++puts;
        return !reject && FakeMetadataStoragePlugin::set(key, value);
    }
    bool remove(const std::string &key) override {
        ++deletes;
        return !reject_remove && FakeMetadataStoragePlugin::remove(key);
    }
};

int createRpcTestSocket(int type) {
    int fd = socket(AF_INET, type, 0);
    if (fd < 0) return -1;
    // Isolate intentional reuse from low descriptors opened by runtime threads.
    int reserved = fcntl(fd, F_DUPFD, 64);
    close(fd);
    return reserved;
}

int reuseRpcTestSocket(int fd) {
    int replacement = socket(AF_INET, SOCK_STREAM, 0);
    if (replacement < 0 || replacement == fd) return replacement;
    int result = dup2(replacement, fd);
    close(replacement);
    return result;
}

class TransferMetadataRpcOwnershipTest : public ::testing::Test {
   protected:
    const std::string key = "mooncake/rpc_meta/127.0.0.1";
    const std::string original =
        R"({"ip_or_host_name":"127.0.0.1","rpc_port":12345,"metadata_version":1})";
    std::map<std::string, std::optional<std::string>> environment;
    void SetUp() override {
        google::InitGoogleLogging("TransferMetadataRpcOwnershipTest");
        FLAGS_logtostderr = 1;
        for (const char *name :
             {"MC_FORCE_TCP", "MC_LEGACY_RPC_PORT_BINDING",
              "MC_METADATA_CLUSTER_ID", "MC_USE_TENT", "MC_USE_TEV1",
              "MC_TCP_BIND_ADDRESS", "MC_NUM_TCP_IO_THREADS"}) {
            const char *value = getenv(name);
            environment[name] =
                value ? std::optional<std::string>(value) : std::nullopt;
            unsetenv(name);
        }
        setenv("MC_TCP_BIND_ADDRESS", "127.0.0.1", 1);
        setenv("MC_NUM_TCP_IO_THREADS", "1", 1);
    }
    void TearDown() override {
        for (const auto &[name, value] : environment) {
            if (value)
                setenv(name.c_str(), value->c_str(), 1);
            else
                unsetenv(name.c_str());
        }
        google::ShutdownGoogleLogging();
    }
};

TEST_F(TransferMetadataRpcOwnershipTest, RejectedHttpPublicationAndRetry) {
#ifdef USE_HTTP
    std::vector<std::string> retries{""};
#ifdef USE_TCP
    retries.insert(retries.end(), {"http", "p2p"});
#endif
    for (int status : {400, 503})
        for (const auto &retry : retries) {
            SCOPED_TRACE(std::to_string(status) + retry);
            LocalHttpMetadataServer server;
            ASSERT_TRUE(server.ok());
            server.seed(key, original);
            server.rpc_put_status = status;
            {
                TransferEngine engine(false);
                for (int attempt = 0; attempt < 8; ++attempt) {
                    ASSERT_EQ(engine.init(server.uri(), "127.0.0.1"),
                              ERR_METADATA);
                    EXPECT_EQ(server.rpc_puts, attempt + 1);  // Must reach PUT.
                    EXPECT_GT(server.rpc_port, 0);
#ifdef __linux__
                    EXPECT_NE(server.rpc_inode,
                              0);  // Reservation existed during PUT.
                    EXPECT_EQ(rpcSocketInode(server.rpc_port), 0);
#endif
                    EXPECT_EQ(engine.getMetadata()->localRpcMeta().sockfd, -1);
                    EXPECT_EQ(engine.getRpcPort(), 0);
                    EXPECT_EQ(server.value(key), original);
                    EXPECT_EQ(server.rpc_deletes, 0);
                }
                if (!retry.empty()) {
                    server.rpc_put_status = 200;
                    ASSERT_EQ(engine.init(
                                  retry == "http" ? server.uri() : P2PHANDSHAKE,
                                  "127.0.0.1"),
                              0);
                    ASSERT_NE(engine.installTransport("tcp", nullptr), nullptr);
                    EXPECT_EQ(server.rpc_deletes, 0);
                    EXPECT_EQ(server.rpc_puts, retry == "http" ? 9 : 8);
                    if (retry == "http")
                        EXPECT_NE(server.value(key), original);
                    else
                        EXPECT_EQ(server.value(key), original);
                }
            }
            EXPECT_EQ(server.rpc_deletes, retry == "http" ? 1 : 0);
            EXPECT_EQ(server.value(key), retry == "http" ? "" : original);
            EXPECT_EQ(rpcSocketInode(server.rpc_port), 0);
        }
#else
    GTEST_SKIP() << "requires HTTP";
#endif
}

TEST_F(TransferMetadataRpcOwnershipTest,
       PublicationOwnershipAndStoreRepublish) {
    auto storage = std::make_shared<RpcOwnershipStoragePlugin>();
    Json::Value previous;
    ASSERT_TRUE(Json::Reader().parse(original, previous));
    storage->FakeMetadataStoragePlugin::set(key, previous);
    TestableTransferMetadata metadata(storage);
    TransferMetadata::RpcMetaDesc desc;
    desc.ip_or_host_name = "127.0.0.1";
    desc.rpc_port = 23456;
    for (int attempt = 0; attempt < 8; ++attempt) {
        EXPECT_EQ(metadata.addRpcMetaEntry("127.0.0.1", desc), ERR_METADATA);
        EXPECT_EQ(metadata.removeRpcMetaEntry("127.0.0.1"), 0);
        EXPECT_EQ(metadata.rePublishRpcMetaEntry("127.0.0.1"), ERR_METADATA);
        Json::Value value;
        ASSERT_TRUE(storage->get(key, value));
        EXPECT_EQ(value, previous);
    }
    EXPECT_EQ(storage->puts, 8);
    EXPECT_EQ(storage->deletes, 0);
    storage->reject = false;
    ASSERT_EQ(metadata.addRpcMetaEntry("127.0.0.1", desc), 0);
    storage->drop(key);  // Store heartbeat recovery after server-side loss.
    storage->reject = true;
    EXPECT_EQ(metadata.rePublishRpcMetaEntry("127.0.0.1"), ERR_METADATA);
    EXPECT_EQ(storage->deletes, 0);
    storage->reject = false;
    ASSERT_EQ(metadata.rePublishRpcMetaEntry("127.0.0.1"), 0);
    Json::Value value;
    ASSERT_TRUE(storage->get(key, value));
    EXPECT_EQ(value["ip_or_host_name"].asString(), desc.ip_or_host_name);
    EXPECT_EQ(value["rpc_port"].asUInt(), desc.rpc_port);
    EXPECT_GT(value["metadata_version"].asUInt64(), desc.metadata_version);
    EXPECT_EQ(metadata.removeRpcMetaEntry("other-owner"), 0);
    EXPECT_EQ(storage->deletes, 0);
    EXPECT_EQ(metadata.removeRpcMetaEntry("127.0.0.1"), 0);
    EXPECT_EQ(metadata.removeRpcMetaEntry("127.0.0.1"), 0);
    EXPECT_EQ(storage->deletes, 1);
    storage->reject = true;
    EXPECT_EQ(metadata.addRpcMetaEntry("127.0.0.1", desc), ERR_METADATA);
    EXPECT_EQ(metadata.removeRpcMetaEntry("127.0.0.1"), 0);
    EXPECT_EQ(storage->deletes, 1);

    // One metadata instance may acknowledge more than one RPC key. Removing
    // an earlier key must not lose eligibility for the current publication.
    storage->reject = false;
    ASSERT_EQ(metadata.addRpcMetaEntry("first", desc), 0);
    ASSERT_EQ(metadata.addRpcMetaEntry("second", desc), 0);
    storage->reject = true;
    EXPECT_EQ(metadata.addRpcMetaEntry("unpublished", desc), ERR_METADATA);
    EXPECT_EQ(metadata.removeRpcMetaEntry("unpublished"), 0);
    EXPECT_EQ(storage->deletes, 1);
    EXPECT_EQ(metadata.rePublishRpcMetaEntry("first"), ERR_METADATA);
    storage->reject_remove = true;
    EXPECT_EQ(metadata.removeRpcMetaEntry("first"), ERR_METADATA);
    storage->reject_remove = false;
    EXPECT_EQ(metadata.removeRpcMetaEntry("first"), 0);
    EXPECT_FALSE(storage->get("mooncake/rpc_meta/first", value));
    EXPECT_TRUE(storage->get("mooncake/rpc_meta/second", value));
    storage->drop("mooncake/rpc_meta/second");
    storage->reject = false;
    EXPECT_EQ(metadata.rePublishRpcMetaEntry("second"), 0);
    EXPECT_EQ(metadata.removeRpcMetaEntry("second"), 0);
    EXPECT_EQ(metadata.removeRpcMetaEntry("first"), 0);
    EXPECT_EQ(metadata.removeRpcMetaEntry("second"), 0);
    EXPECT_EQ(metadata.rePublishRpcMetaEntry("second"), ERR_METADATA);
    EXPECT_EQ(storage->deletes, 4);
}

TEST_F(TransferMetadataRpcOwnershipTest, FailedHandshakeConsumesFdOnce) {
    std::vector<std::string> connections{P2PHANDSHAKE};
#ifdef USE_HTTP
    LocalHttpMetadataServer server;
    ASSERT_TRUE(server.ok());
    connections.push_back(server.uri());
#endif
    for (const auto &connection : connections) {
        int fd = createRpcTestSocket(SOCK_DGRAM), replacement = -1;
        ASSERT_GE(fd, 0);
        {
            TransferMetadata metadata(connection);
            TransferMetadata::RpcMetaDesc desc;
            desc.ip_or_host_name = "127.0.0.1";
            desc.rpc_port = 0;
            desc.sockfd = fd;
            // listen() fails only after the daemon consumes this datagram fd.
            int rc = metadata.addRpcMetaEntry("owner", desc);
            if (connection == P2PHANDSHAKE)
                EXPECT_EQ(rc, ERR_SOCKET);
            else {
                ASSERT_EQ(rc, 0);
                EXPECT_EQ(metadata.startHandshakeDaemon(nullptr, 0, fd),
                          ERR_SOCKET);
            }
            EXPECT_EQ(desc.sockfd, -1);
            EXPECT_EQ(metadata.localRpcMeta().sockfd, -1);
            EXPECT_EQ(fcntl(fd, F_GETFD), -1);
            replacement = reuseRpcTestSocket(fd);
            ASSERT_EQ(replacement, fd);
        }
        EXPECT_NE(fcntl(replacement, F_GETFD), -1);
        close(replacement);
    }
}

TEST_F(TransferMetadataRpcOwnershipTest, SuccessfulHttpP2pAndLegacyCleanup) {
#if defined(USE_HTTP) && defined(USE_TCP)
    for (const std::string mode : {"http", "p2p", "legacy"}) {
        SCOPED_TRACE(mode);
        LocalHttpMetadataServer server;
        ASSERT_TRUE(server.ok());
        server.seed(key, original);
        std::string name = "127.0.0.1";
        if (mode == "legacy") {
            int fd = -1;
            auto port = findAvailableTcpPort(fd);
            ASSERT_NE(port, 0);
            close(fd);
            name += ":" + std::to_string(port);
            setenv("MC_LEGACY_RPC_PORT_BINDING", "1", 1);
        }
        uint16_t rpc_port = 0, data_port = 0;
        {
            TransferEngine engine(false);
            ASSERT_EQ(
                engine.init(mode == "p2p" ? P2PHANDSHAKE : server.uri(), name),
                0);
            auto metadata = engine.getMetadata();
            int reserved = metadata->localRpcMeta().sockfd;
            rpc_port = engine.getRpcPort();
            auto inode = rpcSocketInode(rpc_port);
            if (mode == "http") {
                EXPECT_GE(reserved, 0);
            }
            ASSERT_NE(engine.installTransport("tcp", nullptr), nullptr);
            EXPECT_EQ(metadata->localRpcMeta().sockfd, -1);
#ifdef __linux__
            EXPECT_NE(rpcSocketInode(rpc_port), 0);
            if (mode != "legacy") {
                EXPECT_EQ(rpcSocketInode(rpc_port), inode);
            }
#endif
            auto local = metadata->getSegmentDescByID(LOCAL_SEGMENT_ID);
            ASSERT_NE(local, nullptr);
            data_port = local->tcp_data_port;
#ifdef __linux__
            EXPECT_NE(rpcSocketInode(data_port), 0);
#endif
            for (int attempt = 0; attempt < 3; ++attempt) {
                // Exact Store-RS shim call sequence, using a borrowed cache
                // copy.
                auto cached = metadata->localRpcMeta();
                ASSERT_EQ(metadata->addRpcMetaEntry(local->name, cached), 0);
                ASSERT_EQ(metadata->updateLocalSegmentDesc(), 0);
                EXPECT_EQ(cached.sockfd, -1);
                EXPECT_EQ(metadata->localRpcMeta().sockfd, -1);
                EXPECT_EQ(metadata->sendProbe(local->name), 0);
            }
            EXPECT_EQ(metadata->rePublishRpcMetaEntry(name), 0);
            if (mode != "p2p") {
                EXPECT_FALSE(server.value("mooncake/rpc_meta/" + name).empty());
            }
            if (mode == "legacy") {
                EXPECT_EQ(server.value(key), original);
            }
            EXPECT_EQ(server.rpc_deletes, 0);
        }
        EXPECT_EQ(rpcSocketInode(rpc_port), 0);
        EXPECT_EQ(rpcSocketInode(data_port), 0);
        EXPECT_EQ(server.rpc_puts, mode == "p2p" ? 0 : 4);
        EXPECT_EQ(server.rpc_deletes, mode == "p2p" ? 0 : 1);
        EXPECT_EQ(server.value("mooncake/rpc_meta/" + name),
                  mode == "p2p" ? original : "");
        unsetenv("MC_LEGACY_RPC_PORT_BINDING");
    }
#else
    GTEST_SKIP() << "requires HTTP and TCP";
#endif
}

TEST_F(TransferMetadataRpcOwnershipTest,
       RepeatedDaemonStartConsumesNewReservation) {
    int listener = -1;
    const uint16_t port = findAvailableTcpPort(listener);
    ASSERT_NE(port, 0);
    int replacement = -1;
    {
        TransferMetadata metadata(P2PHANDSHAKE);
        TransferMetadata::RpcMetaDesc desc;
        desc.ip_or_host_name = "127.0.0.1";
        desc.rpc_port = port;
        desc.sockfd = listener;
        ASSERT_EQ(metadata.addRpcMetaEntry("owner", desc), 0);
        EXPECT_EQ(desc.sockfd, -1);
        EXPECT_EQ(metadata.localRpcMeta().sockfd, -1);
        EXPECT_EQ(metadata.startHandshakeDaemon(nullptr, port, listener), 0);
        EXPECT_NE(fcntl(listener, F_GETFD), -1);
        int unused = socket(AF_INET, SOCK_STREAM, 0);
        ASSERT_GE(unused, 0);
        EXPECT_EQ(metadata.startHandshakeDaemon(nullptr, port, unused), 0);
        EXPECT_EQ(fcntl(unused, F_GETFD), -1);
        replacement = socket(AF_INET, SOCK_STREAM, 0);
        ASSERT_GE(replacement, 0);
    }
    EXPECT_EQ(fcntl(listener, F_GETFD), -1);
    EXPECT_NE(fcntl(replacement, F_GETFD), -1);
    close(replacement);
}

TEST_F(TransferMetadataRpcOwnershipTest,
       DeferredReservationRepublishAndDestruction) {
    auto storage = std::make_shared<RpcOwnershipStoragePlugin>();
    storage->reject = false;
    int fd = createRpcTestSocket(SOCK_STREAM);
    ASSERT_GE(fd, 0);
    {
        TestableTransferMetadata metadata(storage);
        TransferMetadata::RpcMetaDesc desc;
        desc.ip_or_host_name = "127.0.0.1";
        desc.rpc_port = 23456;
        desc.sockfd = fd;
        ASSERT_EQ(metadata.addRpcMetaEntry("owner", desc), 0);
        EXPECT_EQ(desc.sockfd, -1);
        struct stat identity{}, current{};
        ASSERT_EQ(fstat(fd, &identity), 0);
        auto cached = metadata.localRpcMeta();
        ASSERT_EQ(metadata.addRpcMetaEntry("owner", cached), 0);
        EXPECT_EQ(cached.sockfd, -1);
        EXPECT_EQ(metadata.localRpcMeta().sockfd, fd);
        ASSERT_EQ(fstat(fd, &current), 0);
        EXPECT_EQ(current.st_ino, identity.st_ino);
        EXPECT_EQ(current.st_dev, identity.st_dev);
        EXPECT_EQ(metadata.removeRpcMetaEntry("owner"), 0);
        EXPECT_EQ(storage->deletes, 1);
    }
    EXPECT_EQ(fcntl(fd, F_GETFD), -1);
    EXPECT_EQ(errno, EBADF);
}

// startHandshakeDaemon() is a public entry point and must not dereference a
// null handshake_plugin_. The plugin is only assigned by the conn-string
// constructor, TransferMetadata(const std::string &); the plugin-only test seam
// leaves it null, which makes the case reachable here.
//
// Plain TEST, not TEST_F: TransferMetadataTest::SetUp() builds a
// TransferMetadata from MC_METADATA_SERVER and needs a live backend.
TEST(TransferMetadataHandshakeGuardTest,
     StartHandshakeDaemonWithoutPluginReturnsError) {
    google::InitGoogleLogging("TransferMetadataHandshakeGuardTest");
    FLAGS_logtostderr = 1;

    TestableTransferMetadata metadata(
        std::make_shared<FakeMetadataStoragePlugin>());

    // A bound, unconnected socket holds the port and is safe to consume.
    int probe_fd = socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(probe_fd, 0);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    ASSERT_EQ(bind(probe_fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)),
              0);
    socklen_t addr_len = sizeof(addr);
    ASSERT_EQ(
        getsockname(probe_fd, reinterpret_cast<sockaddr *>(&addr), &addr_len),
        0);
    const uint16_t port = ntohs(addr.sin_port);
    ASSERT_NE(port, 0u);

    // Before the guard this dereferenced null and crashed.
    EXPECT_EQ(metadata.startHandshakeDaemon(
                  [](const TransferMetadata::HandShakeDesc &,
                     TransferMetadata::HandShakeDesc &local) {
                      local.payload.clear();
                      return 0;
                  },
                  port, probe_fd),
              ERR_METADATA);
    EXPECT_EQ(fcntl(probe_fd, F_GETFD), -1);
    EXPECT_EQ(errno, EBADF);

    google::ShutdownGoogleLogging();
}

TEST_F(TransferMetadataRpcOwnershipTest,
       NullPluginClearsStoredSocketOnConsumption) {
    int fd = createRpcTestSocket(SOCK_STREAM);
    ASSERT_GE(fd, 0);
    {
        TestableTransferMetadata metadata(
            std::make_shared<FakeMetadataStoragePlugin>());
        TransferMetadata::RpcMetaDesc desc;
        desc.ip_or_host_name = "127.0.0.1";
        desc.rpc_port = 0;
        desc.sockfd = fd;
        ASSERT_EQ(metadata.addRpcMetaEntry("owner", desc), 0);
        ASSERT_EQ(metadata.localRpcMeta().sockfd, fd);
        EXPECT_EQ(metadata.startHandshakeDaemon({}, 0, fd), ERR_METADATA);
        EXPECT_EQ(metadata.localRpcMeta().sockfd, -1);
        EXPECT_EQ(fcntl(fd, F_GETFD), -1);
        EXPECT_EQ(errno, EBADF);
        // The destructor must not close another resource that reuses this fd.
        ASSERT_EQ(reuseRpcTestSocket(fd), fd);
    }
    EXPECT_NE(fcntl(fd, F_GETFD), -1);
    close(fd);
}

}  // namespace

class TransferMetadataStaleSegmentInvalidationTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging(
            "TransferMetadataStaleSegmentInvalidationTest");
        FLAGS_logtostderr = 1;
    }
    void TearDown() override { google::ShutdownGoogleLogging(); }

    // Publish a remote rdma segment to the fake backend and cache it locally
    // (as a non-local id), returning the cached descriptor so callers can
    // assert on cache state.
    std::shared_ptr<TransferMetadata::SegmentDesc> seedRemoteSegment(
        TransferMetadata &client, const std::string &name) {
        auto desc = makeRdmaSegmentDesc(name, 0x1000);
        EXPECT_EQ(client.updateSegmentDesc(name, *desc), 0);
        EXPECT_NE(client.getSegmentID(name),
                  static_cast<TransferMetadata::SegmentID>(-1));
        return client.getSegmentDescByName(name);
    }
};

TEST_F(TransferMetadataStaleSegmentInvalidationTest,
       StrictRefreshRequiresCachedRemoteButLegacySyncDoesNot) {
    ScopedMetadataRefreshConfig restore(0, true);
    auto plugin = std::make_shared<FakeMetadataStoragePlugin>();
    TestableTransferMetadata client(plugin);
    ASSERT_EQ(
        client.updateSegmentDesc("peer", *makeRdmaSegmentDesc("peer", 0x1000)),
        0);
    EXPECT_NE(client.refreshCachedSegment(""), 0);
    EXPECT_NE(client.refreshCachedSegment("peer"), 0);
    // openSegmentNoCache calls sync before its first lookup. Keep that
    // contract.
    EXPECT_EQ(client.syncSegmentCache("peer"), 0);
    ASSERT_TRUE(client.getSegmentDescByName("peer"));
    EXPECT_EQ(client.refreshCachedSegment("peer"), 0);
    EXPECT_EQ(client.syncSegmentCache(""), 0);
}

TEST_F(TransferMetadataStaleSegmentInvalidationTest,
       StrictRefreshAcceptsUnchangedAndRetainsOldReferences) {
    ScopedMetadataRefreshConfig restore(0, true);
    auto plugin = std::make_shared<FakeMetadataStoragePlugin>();
    TestableTransferMetadata client(plugin);
    auto old = seedRemoteSegment(client, "peer");
    ASSERT_TRUE(old);
    ASSERT_EQ(client.refreshCachedSegment("peer"), 0);
    ASSERT_EQ(
        client.updateSegmentDesc("peer", *makeRdmaSegmentDesc("peer", 0x2000)),
        0);
    ASSERT_EQ(client.refreshCachedSegment("peer"), 0);
    EXPECT_EQ(client.getSegmentDescByName("peer")->buffers.front().addr,
              0x2000);
    EXPECT_EQ(old->buffers.front().addr, 0x1000);
}

TEST_F(TransferMetadataStaleSegmentInvalidationTest,
       StrictRefreshAcceptsUnchangedCxlBuffer) {
    ScopedMetadataRefreshConfig restore(0, true);
    auto plugin = std::make_shared<FakeMetadataStoragePlugin>();
    TestableTransferMetadata client(plugin);
    TransferMetadata::SegmentDesc desc{};
    desc.name = "peer";
    desc.protocol = "cxl";
    desc.cxl_name = "test-cxl";
    TransferMetadata::BufferDesc buffer{};
    buffer.name = "buffer";
    buffer.offset = 0x1000;
    buffer.length = 1024;
    desc.buffers.push_back(buffer);
    ASSERT_EQ(client.updateSegmentDesc("peer", desc), 0);
    auto cached = client.getSegmentDescByName("peer");
    ASSERT_TRUE(cached);
    ASSERT_EQ(cached->buffers.size(), 1U);
    EXPECT_EQ(cached->buffers.front().addr, 0U);
    EXPECT_EQ(cached->buffers.front().offset, buffer.offset);
    EXPECT_EQ(client.refreshCachedSegment("peer"), 0);
}

TEST_F(TransferMetadataStaleSegmentInvalidationTest,
       StrictRefreshRejectsUnavailableAndMissingMetadata) {
    ScopedMetadataRefreshConfig restore(0, true);
    auto plugin = std::make_shared<FakeMetadataStoragePlugin>();
    TestableTransferMetadata client(plugin);
    auto old = seedRemoteSegment(client, "peer");
    ASSERT_TRUE(old);
    plugin->failNext("mooncake/ram/peer", 1);
    EXPECT_NE(client.refreshCachedSegment("peer"), 0);
    EXPECT_EQ(client.getSegmentDescByName("peer"), old);
    EXPECT_EQ(client.refreshCachedSegment("peer"), 0);
    plugin->drop("mooncake/ram/peer");
    EXPECT_NE(client.refreshCachedSegment("peer"), 0);
    // All-cache refresh remains best effort even with missing metadata.
    EXPECT_EQ(client.syncSegmentCache(""), 0);
    EXPECT_EQ(old->buffers.front().addr, 0x1000);
}

TEST_F(TransferMetadataStaleSegmentInvalidationTest,
       StrictRefreshRejectsRollbackAndSameVersionConflict) {
    ScopedMetadataRefreshConfig restore(0, true);
    auto plugin = std::make_shared<FakeMetadataStoragePlugin>();
    TestableTransferMetadata client(plugin);
    auto old = seedRemoteSegment(client, "peer");
    ASSERT_TRUE(old);
    Json::Value original;
    ASSERT_TRUE(plugin->get("mooncake/ram/peer", original));
    auto stale = original;
    stale["metadata_version"] = Json::UInt64(old->metadata_version - 1);
    plugin->set("mooncake/ram/peer", stale);
    EXPECT_NE(client.refreshCachedSegment("peer"), 0);
    EXPECT_EQ(client.syncSegmentCache("peer"), 0);
    auto conflict = original;
    conflict["buffers"][0]["addr"] = Json::UInt64(0x2000);
    plugin->set("mooncake/ram/peer", conflict);
    EXPECT_NE(client.refreshCachedSegment("peer"), 0);
    EXPECT_EQ(client.syncSegmentCache("peer"), 0);
    EXPECT_EQ(client.getSegmentDescByName("peer"), old);
    original["metadata_version"] = Json::UInt64(old->metadata_version + 1);
    plugin->set("mooncake/ram/peer", original);
    EXPECT_EQ(client.refreshCachedSegment("peer"), 0);
    EXPECT_EQ(client.getSegmentDescByName("peer")->metadata_version,
              old->metadata_version + 1);
}

// Red on master / green on branch: a cached remote segment whose backend key
// is removed (peer unmount) is invalidated only after the consecutive-failure
// streak reaches the threshold -- not on the first failure. On master there
// is no invalidation branch, so the stale entry is never erased and the final
// expectation fails.
TEST_F(TransferMetadataStaleSegmentInvalidationTest,
       ErasesStaleEntryAfterConsecutiveFailures) {
    // No background refresh thread (interval == 0) with the cache-hit fast path
    // on (metacache == true): getSegmentDescByName reflects the local cache,
    // and we drive syncSegmentCache explicitly to count failures precisely.
    ScopedMetadataRefreshConfig restore(0, true);

    auto plugin = std::make_shared<FakeMetadataStoragePlugin>();
    TestableTransferMetadata client(plugin);

    const std::string name = "B";
    ASSERT_TRUE(seedRemoteSegment(client, name));

    // Peer B unmounts: the master removes mooncake/ram/B; every get() fails.
    plugin->drop("mooncake/ram/B");

    // First failed sync: streak is 1, below the threshold -> retain the entry,
    // guarding against a single transient blip purging the whole cache.
    ASSERT_EQ(client.syncSegmentCache(""), 0);
    EXPECT_NE(client.getSegmentDescByName(name), nullptr);

    // Second consecutive failed sync: streak reaches the threshold -> the
    // stale cached entry is invalidated. Red-on-master: master never erases,
    // so getSegmentDescByName keeps returning the cached descriptor.
    ASSERT_EQ(client.syncSegmentCache(""), 0);
    EXPECT_EQ(client.getSegmentDescByName(name), nullptr);
}

// Transient-failure guard: a segment that fails once and then succeeds on the
// next cycle must NOT be invalidated -- the successful fetch resets its
// streak. Guards against an erase-on-first-failure regression.
TEST_F(TransferMetadataStaleSegmentInvalidationTest,
       TransientFailureIsRetained) {
    ScopedMetadataRefreshConfig restore(0, true);

    auto plugin = std::make_shared<FakeMetadataStoragePlugin>();
    TestableTransferMetadata client(plugin);

    const std::string name = "C";
    ASSERT_TRUE(seedRemoteSegment(client, name));

    // One transient get() failure: the key still lives in the backend, so the
    // segment is genuinely alive and must not count toward removal.
    plugin->failNext("mooncake/ram/C", 1);

    ASSERT_EQ(client.syncSegmentCache(""), 0);
    EXPECT_NE(client.getSegmentDescByName(name), nullptr);

    // Next cycle the blip clears: get() succeeds again, the streak resets to
    // zero, and the cached entry survives.
    ASSERT_EQ(client.syncSegmentCache(""), 0);
    EXPECT_NE(client.getSegmentDescByName(name), nullptr);
}

// Backend-outage guard: a sustained transient failure (kUnavailable) must NOT
// advance the invalidation streak, so the cached entry survives even after
// many consecutive sync cycles -- only an authoritative key removal
// (kNotFound) can invalidate. Guards against a metadata-service outage
// purging the entire live cache.
TEST_F(TransferMetadataStaleSegmentInvalidationTest,
       BackendOutageDoesNotInvalidateCache) {
    ScopedMetadataRefreshConfig restore(0, true);

    auto plugin = std::make_shared<FakeMetadataStoragePlugin>();
    TestableTransferMetadata client(plugin);

    const std::string name = "D";
    ASSERT_TRUE(seedRemoteSegment(client, name));

    // Sustained backend outage: every get() fails for 5 sync cycles (well
    // past the invalidation threshold of 2), but the key still lives in
    // the backend -- this is kUnavailable, not kNotFound.
    plugin->failNext("mooncake/ram/D", 5);

    for (int i = 0; i < 5; ++i) {
        ASSERT_EQ(client.syncSegmentCache(""), 0);
        EXPECT_NE(client.getSegmentDescByName(name), nullptr)
            << "entry purged after " << (i + 1) << " transient failures";
    }

    // Outage clears: get() succeeds again, the entry was never invalidated.
    ASSERT_EQ(client.syncSegmentCache(""), 0);
    EXPECT_NE(client.getSegmentDescByName(name), nullptr);
}

// Default-mapping guard: a backend that only implements the legacy bool
// get() (no getWithStatus() override) inherits the default mapping, which
// must fail closed -- an ambiguous false is kUnavailable, never kNotFound --
// so a sustained failure cannot purge the cached entry. Guards against the
// default treating an opaque backend failure as an authoritative removal.
TEST_F(TransferMetadataStaleSegmentInvalidationTest,
       DefaultPluginMappingFailsClosed) {
    ScopedMetadataRefreshConfig restore(0, true);

    auto plugin = std::make_shared<OpaqueMetadataStoragePlugin>();
    TestableTransferMetadata client(plugin);

    const std::string name = "E";
    ASSERT_TRUE(seedRemoteSegment(client, name));

    // Sustained failures through the inherited default path: 5 sync cycles
    // of get() == false with no way to prove the key is gone.
    plugin->failNext("mooncake/ram/E", 5);

    for (int i = 0; i < 5; ++i) {
        ASSERT_EQ(client.syncSegmentCache(""), 0);
        EXPECT_NE(client.getSegmentDescByName(name), nullptr)
            << "default mapping invalidated after " << (i + 1)
            << " opaque failures";
    }
}

// MC_DISABLE_METACACHE refetches the peer descriptor on every lookup.
TEST(TransferMetadataRefreshTest, RefetchedDescriptorContinuesRoundRobin) {
    ScopedMetadataRefreshConfig restore(0, false);
    TestableTransferMetadata client(
        std::make_shared<FakeMetadataStoragePlugin>());
    auto desc = makeRdmaSegmentDesc("peer", 0x1000);
    ASSERT_EQ(desc->topology.parse(R"({"cpu:0":[["mlx5_0","mlx5_1"],[]]})"), 0);
    ASSERT_EQ(client.updateSegmentDesc("peer", *desc), 0);

    const auto segment_id = client.getSegmentID("peer");
    std::set<int> picked;
    for (int i = 0; i < 2; ++i) {
        desc = client.getSegmentDescByID(segment_id);
        ASSERT_NE(desc, nullptr);
        picked.insert(desc->topology.selectDevice("cpu:0"));
    }
    EXPECT_EQ(picked.size(), 2u);
}

#ifdef USE_BAREX
namespace {

class ScopedEnvVar {
   public:
    explicit ScopedEnvVar(const char *name) : name_(name) {
        const char *val = std::getenv(name);
        if (val != nullptr) {
            original_ = std::string(val);
        }
    }

    ~ScopedEnvVar() {
        if (original_.has_value()) {
            setenv(name_.c_str(), original_->c_str(), 1);
        } else {
            unsetenv(name_.c_str());
        }
    }

    void set(const std::string &val) { setenv(name_.c_str(), val.c_str(), 1); }

    void unset() { unsetenv(name_.c_str()); }

   private:
    std::string name_;
    std::optional<std::string> original_;
};

}  // namespace

TEST(BarexMetadataDefaultsTest, BarexPortsAreZeroInitialized) {
    // Regression guard: RpcMetaDesc::barex_port and HandShakeDesc::barex_port
    // must be value-initialized to 0 so non-Barex runtime paths and default
    // construction never read or serialize uninitialized stack bytes.
    alignas(TransferMetadata::RpcMetaDesc) unsigned char
        rpc_storage[sizeof(TransferMetadata::RpcMetaDesc)];
    std::memset(rpc_storage, 0xA5, sizeof(rpc_storage));
    auto *rpc_desc = new (rpc_storage) TransferMetadata::RpcMetaDesc;
    EXPECT_EQ(rpc_desc->barex_port, 0u);
    rpc_desc->~RpcMetaDesc();

    alignas(TransferMetadata::HandShakeDesc) unsigned char
        hs_storage[sizeof(TransferMetadata::HandShakeDesc)];
    std::memset(hs_storage, 0x5A, sizeof(hs_storage));
    auto *hs_desc = new (hs_storage) TransferMetadata::HandShakeDesc;
    EXPECT_EQ(hs_desc->barex_port, 0u);
    hs_desc->~HandShakeDesc();
}

TEST(BarexPortAllocationTest, ValidatesAccPortRangeBounds) {
    ScopedEnvVar min_guard("ACCL_MIN_PORT");
    ScopedEnvVar max_guard("ACCL_MAX_PORT");

    // ACCL_MIN_PORT > default max (35000) with ACCL_MAX_PORT unset must return
    // 0 cleanly instead of dividing by zero in range modulo arithmetic.
    min_guard.set("35001");
    max_guard.unset();
    int sockfd = 42;
    EXPECT_EQ(findAvailableTcpPort(sockfd, true), 0u);
    EXPECT_EQ(sockfd, -1);

    // Inverted explicit range [40000, 36000] must also fail cleanly.
    min_guard.set("40000");
    max_guard.set("36000");
    sockfd = 42;
    EXPECT_EQ(findAvailableTcpPort(sockfd, true), 0u);
    EXPECT_EQ(sockfd, -1);

    // ACCL_MAX_PORT below default min (17000) with ACCL_MIN_PORT unset must
    // fail cleanly rather than silently widening to 35000.
    min_guard.unset();
    max_guard.set("16000");
    sockfd = 42;
    EXPECT_EQ(findAvailableTcpPort(sockfd, true), 0u);
    EXPECT_EQ(sockfd, -1);

    // Single-port range [p, p] must honor max_port == min_port strictly.
    min_guard.unset();
    max_guard.unset();
    int blocker_fd = -1;
    const uint16_t pinned_port = findAvailableTcpPort(blocker_fd, true);
    ASSERT_NE(pinned_port, 0u);
    ASSERT_GE(blocker_fd, 0);
    EXPECT_GE(pinned_port, 17000u);
    EXPECT_LE(pinned_port, 35000u);

    const std::string pinned_str = std::to_string(pinned_port);
    min_guard.set(pinned_str);
    max_guard.set(pinned_str);

    int busy_fd = 42;
    EXPECT_EQ(findAvailableTcpPort(busy_fd, true), 0u);
    EXPECT_EQ(busy_fd, -1);

    close(blocker_fd);
    int reopened_fd = -1;
    const uint16_t reopened_port = findAvailableTcpPort(reopened_fd, true);
    if (reopened_port != 0u) {
        EXPECT_EQ(reopened_port, pinned_port);
        EXPECT_GE(reopened_fd, 0);
        close(reopened_fd);
    } else {
        EXPECT_EQ(reopened_fd, -1);
    }
}
#endif

}  // namespace mooncake

int main(int argc, char **argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
