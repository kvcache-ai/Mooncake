// Copyright 2026 KVCache.AI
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

#include <arpa/inet.h>
#include <glog/logging.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "common.h"
#include "transfer_engine.h"
#include "transport/transport.h"

#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
namespace mooncake {
void tcpTransportSetSocketOptionsObserverHookForTest(
    void (*hook)(bool, const char*, const char*, int) noexcept) noexcept;
std::optional<uint8_t> tcpTransportParseDscpForTest(const char* value) noexcept;
bool tcpTransportParseBoolEnvForTest(const char* name, const char* value,
                                     bool default_value) noexcept;
bool tcpTransportProbeClientSocketOptionsForTest(
    const char* target_ip, uint16_t port, const char* bind_src_ip,
    std::optional<uint8_t> dscp, int* out_v4_dscp, int* out_v6_dscp,
    std::string* out_local_ip, int* out_bind_no_port = nullptr) noexcept;
void tcpTransportGetLastListenerDscpForTest(int* out_v4_dscp,
                                            int* out_v6_dscp) noexcept;
}  // namespace mooncake
#endif

using namespace mooncake;

namespace {

class ScopedEnvVar {
   public:
    ScopedEnvVar(const char* name, const char* value) : name_(name) {
        const char* existing = std::getenv(name);
        if (existing) {
            had_previous_ = true;
            previous_ = existing;
        }
        if (value) {
            setenv(name, value, 1);
        } else {
            unsetenv(name);
        }
    }

    ~ScopedEnvVar() {
        if (had_previous_) {
            setenv(name_.c_str(), previous_.c_str(), 1);
        } else {
            unsetenv(name_.c_str());
        }
    }

   private:
    std::string name_;
    bool had_previous_ = false;
    std::string previous_;
};

struct ObservedSocket {
    bool is_server = false;
    std::string local_ip;
    std::string remote_ip;
    int dscp = -1;
};

std::mutex g_obs_mutex;
std::vector<ObservedSocket> g_observed;

void recordObservedSocket(bool is_server, const char* local_ip,
                          const char* remote_ip, int dscp) noexcept {
    try {
        std::lock_guard<std::mutex> lock(g_obs_mutex);
        g_observed.push_back(ObservedSocket{is_server, local_ip ? local_ip : "",
                                            remote_ip ? remote_ip : "", dscp});
    } catch (...) {
    }
}

void clearObservedSockets() {
    std::lock_guard<std::mutex> lock(g_obs_mutex);
    g_observed.clear();
}

std::vector<ObservedSocket> snapshotObservedSockets() {
    std::lock_guard<std::mutex> lock(g_obs_mutex);
    return g_observed;
}

bool ipMatchesV4(const std::string& ip, const std::string& expected_v4) {
    return ip == expected_v4 || ip == ("::ffff:" + expected_v4);
}

bool canBindLoopbackV4(const char* ip) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return false;
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = 0;
    if (::inet_pton(AF_INET, ip, &addr.sin_addr) != 1) {
        ::close(fd);
        return false;
    }
    int rc = ::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
    ::close(fd);
    return rc == 0;
}

bool canBindLoopbackV6() {
    int fd = ::socket(AF_INET6, SOCK_STREAM, 0);
    if (fd < 0) return false;
    sockaddr_in6 addr{};
    addr.sin6_family = AF_INET6;
    addr.sin6_port = 0;
    addr.sin6_addr = in6addr_loopback;
    int rc = ::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
    ::close(fd);
    return rc == 0;
}

struct DualStackListener {
    int fd = -1;
    uint16_t port = 0;

    ~DualStackListener() {
        if (fd >= 0) ::close(fd);
    }

    bool start() {
        fd = ::socket(AF_INET6, SOCK_STREAM, 0);
        if (fd < 0) return false;
        int off = 0;
        if (::setsockopt(fd, IPPROTO_IPV6, IPV6_V6ONLY, &off, sizeof(off)) !=
            0) {
            return false;
        }
        sockaddr_in6 addr{};
        addr.sin6_family = AF_INET6;
        addr.sin6_port = 0;
        addr.sin6_addr = in6addr_any;
        if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
            return false;
        }
        if (::listen(fd, 8) != 0) return false;
        socklen_t len = sizeof(addr);
        if (::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &len) != 0) {
            return false;
        }
        port = ntohs(addr.sin6_port);
        return true;
    }
};

void runSingleTransfer(TransferEngine& client, Transport::SegmentID segment_id,
                       void* local_buf, uint64_t remote_addr, size_t length,
                       TransferRequest::OpCode opcode) {
    auto batch_id = client.allocateBatchID(1);
    ASSERT_NE(batch_id, INVALID_BATCH_ID);
    TransferRequest req{};
    req.opcode = opcode;
    req.source = local_buf;
    req.target_id = segment_id;
    req.target_offset = remote_addr;
    req.length = length;
    ASSERT_TRUE(client.submitTransfer(batch_id, {req}).ok());

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(30);
    TransferStatus status{};
    while (std::chrono::steady_clock::now() < deadline) {
        ASSERT_TRUE(client.getTransferStatus(batch_id, 0, status).ok());
        ASSERT_NE(status.s, TransferStatusEnum::FAILED);
        if (status.s == TransferStatusEnum::COMPLETED) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    auto freed = client.freeBatchID(batch_id);
    ASSERT_TRUE(freed.ok() || freed.IsBatchCleanupDeferred());
    ASSERT_EQ(status.s, TransferStatusEnum::COMPLETED);
}

struct PeerNode {
    std::unique_ptr<TransferEngine> engine;
    void* buffer = nullptr;
    size_t buffer_size = 0;

    ~PeerNode() {
        engine.reset();
        free(buffer);
    }

    void init(const std::string& ip, size_t size) {
        buffer_size = size;
        buffer = malloc(size);
        ASSERT_NE(buffer, nullptr);
        std::memset(buffer, 0, size);

        engine = std::make_unique<TransferEngine>(false);
        ASSERT_EQ(engine->init(P2PHANDSHAKE, ip, ip.c_str(), 0), 0);
        ASSERT_NE(engine->installTransport("tcp", nullptr), nullptr);
        ASSERT_EQ(engine->registerLocalMemory(buffer, size, "cpu:0"), 0);
    }
};

class TcpSocketOptionsTest : public ::testing::Test {
   protected:
    void SetUp() override {
        proto_env_ = std::make_unique<ScopedEnvVar>("MC_TCP_PROTO", "2");
        tent_env_ = std::make_unique<ScopedEnvVar>("MC_USE_TENT", "0");
        tev1_env_ = std::make_unique<ScopedEnvVar>("MC_USE_TEV1", nullptr);
        clearObservedSockets();
#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
        tcpTransportSetSocketOptionsObserverHookForTest(&recordObservedSocket);
#endif
    }

    void TearDown() override {
#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
        tcpTransportSetSocketOptionsObserverHookForTest(nullptr);
#endif
        clearObservedSockets();
        tev1_env_.reset();
        tent_env_.reset();
        proto_env_.reset();
    }

   private:
    std::unique_ptr<ScopedEnvVar> proto_env_;
    std::unique_ptr<ScopedEnvVar> tent_env_;
    std::unique_ptr<ScopedEnvVar> tev1_env_;
};

TEST_F(TcpSocketOptionsTest, ParseDscpEnvValidation) {
    EXPECT_EQ(tcpTransportParseDscpForTest(nullptr), std::nullopt);
    EXPECT_EQ(tcpTransportParseDscpForTest(""), std::nullopt);
    EXPECT_EQ(tcpTransportParseDscpForTest("0"), std::optional<uint8_t>(0));
    EXPECT_EQ(tcpTransportParseDscpForTest("46"), std::optional<uint8_t>(46));
    EXPECT_EQ(tcpTransportParseDscpForTest("63"), std::optional<uint8_t>(63));

    EXPECT_EQ(tcpTransportParseDscpForTest("-1"), std::nullopt);
    EXPECT_EQ(tcpTransportParseDscpForTest("64"), std::nullopt);
    EXPECT_EQ(tcpTransportParseDscpForTest("255"), std::nullopt);
    EXPECT_EQ(tcpTransportParseDscpForTest("999999999999"), std::nullopt);
    EXPECT_EQ(tcpTransportParseDscpForTest("abc"), std::nullopt);
    EXPECT_EQ(tcpTransportParseDscpForTest("46 "), std::nullopt);
}

TEST_F(TcpSocketOptionsTest, ParseBoolEnvValidation) {
    EXPECT_FALSE(tcpTransportParseBoolEnvForTest("MC_TCP_ENABLE_BIND_SRC",
                                                 nullptr, false));
    EXPECT_TRUE(
        tcpTransportParseBoolEnvForTest("MC_TCP_ENABLE_BIND_SRC", "1", false));
    EXPECT_TRUE(tcpTransportParseBoolEnvForTest("MC_TCP_ENABLE_BIND_SRC",
                                                "TRUE", false));
    EXPECT_TRUE(tcpTransportParseBoolEnvForTest("MC_TCP_ENABLE_BIND_SRC",
                                                " yes ", false));
    EXPECT_TRUE(tcpTransportParseBoolEnvForTest("MC_TCP_ENABLE_BIND_SRC",
                                                "enable", false));
    EXPECT_FALSE(
        tcpTransportParseBoolEnvForTest("MC_TCP_ENABLE_BIND_SRC", "0", true));
    EXPECT_FALSE(tcpTransportParseBoolEnvForTest("MC_TCP_ENABLE_BIND_SRC",
                                                 "false", true));
    EXPECT_FALSE(tcpTransportParseBoolEnvForTest("MC_TCP_ENABLE_BIND_SRC",
                                                 "disable", true));
    EXPECT_FALSE(
        tcpTransportParseBoolEnvForTest("MC_TCP_ENABLE_BIND_SRC", "OFF", true));
    EXPECT_TRUE(tcpTransportParseBoolEnvForTest("MC_TCP_ENABLE_BIND_SRC",
                                                "invalid", true));
}

TEST_F(TcpSocketOptionsTest, DscpAppliedOnClientAndServerSocketsPooled) {
    ScopedEnvVar pool_env("MC_TCP_ENABLE_CONNECTION_POOL", "1");
    ScopedEnvVar dscp_env("MC_TCP_DSCP", "46");
    ScopedEnvVar bind_env("MC_TCP_ENABLE_BIND_SRC", nullptr);

    constexpr size_t kBufSize = 256 * 1024;
    constexpr size_t kLen = 64 * 1024;
    PeerNode server, client;
    ASSERT_NO_FATAL_FAILURE(server.init("127.0.0.1", kBufSize));
    ASSERT_NO_FATAL_FAILURE(client.init("127.0.0.1", kBufSize));

    auto* src = static_cast<uint8_t*>(client.buffer);
    auto* dst = static_cast<uint8_t*>(server.buffer);
    for (size_t i = 0; i < kLen; ++i) {
        src[i] = static_cast<uint8_t>((i * 7) & 0xFF);
    }

    auto seg_id =
        client.engine->openSegment(server.engine->getLocalIpAndPort());
    auto desc = client.engine->getMetadata()->getSegmentDescByID(seg_id);
    ASSERT_NE(desc, nullptr);
    const uint64_t remote_base = desc->buffers[0].addr;

    ASSERT_NO_FATAL_FAILURE(runSingleTransfer(*client.engine, seg_id, src,
                                              remote_base, kLen,
                                              TransferRequest::WRITE));
    EXPECT_EQ(std::memcmp(src, dst, kLen), 0);

    ASSERT_NO_FATAL_FAILURE(runSingleTransfer(*client.engine, seg_id,
                                              src + kLen, remote_base, kLen,
                                              TransferRequest::READ));
    EXPECT_EQ(std::memcmp(src, src + kLen, kLen), 0);

    auto observed = snapshotObservedSockets();
    bool saw_client = false;
    bool saw_server = false;
    for (const auto& entry : observed) {
        if (entry.is_server) {
            saw_server = true;
            EXPECT_EQ(entry.dscp, 46);
        } else {
            saw_client = true;
            EXPECT_EQ(entry.dscp, 46);
        }
    }
    EXPECT_TRUE(saw_client);
    EXPECT_TRUE(saw_server);

    int listener_v4_dscp = -1;
    int listener_v6_dscp = -1;
    tcpTransportGetLastListenerDscpForTest(&listener_v4_dscp,
                                           &listener_v6_dscp);
    EXPECT_EQ(listener_v4_dscp, 46);
    if (listener_v6_dscp >= 0) {
        EXPECT_EQ(listener_v6_dscp, 46);
    }
}

TEST_F(TcpSocketOptionsTest, ExplicitZeroAndInvalidDscp) {
    ScopedEnvVar pool_env("MC_TCP_ENABLE_CONNECTION_POOL", "1");
    ScopedEnvVar bind_env("MC_TCP_ENABLE_BIND_SRC", nullptr);
    constexpr size_t kBufSize = 128 * 1024;
    constexpr size_t kLen = 16 * 1024;

    for (const char* dscp_val : {"0", "99"}) {
        clearObservedSockets();
        ScopedEnvVar dscp_env("MC_TCP_DSCP", dscp_val);
        PeerNode server, client;
        ASSERT_NO_FATAL_FAILURE(server.init("127.0.0.1", kBufSize));
        ASSERT_NO_FATAL_FAILURE(client.init("127.0.0.1", kBufSize));

        auto* src = static_cast<uint8_t*>(client.buffer);
        auto* dst = static_cast<uint8_t*>(server.buffer);
        for (size_t i = 0; i < kLen; ++i) {
            src[i] = static_cast<uint8_t>((i + 3) & 0xFF);
        }
        auto seg_id =
            client.engine->openSegment(server.engine->getLocalIpAndPort());
        auto desc = client.engine->getMetadata()->getSegmentDescByID(seg_id);
        ASSERT_NE(desc, nullptr);
        ASSERT_NO_FATAL_FAILURE(runSingleTransfer(*client.engine, seg_id, src,
                                                  desc->buffers[0].addr, kLen,
                                                  TransferRequest::WRITE));
        EXPECT_EQ(std::memcmp(src, dst, kLen), 0);

        auto observed = snapshotObservedSockets();
        ASSERT_FALSE(observed.empty());
        for (const auto& entry : observed) {
            EXPECT_EQ(entry.dscp, 0);
        }
    }
}

TEST_F(TcpSocketOptionsTest, BindSrcOnlyAndWithDscpPooled) {
    if (!canBindLoopbackV4("127.0.0.2")) {
        GTEST_SKIP() << "Secondary loopback IP 127.0.0.2 is not bindable";
    }
    ScopedEnvVar pool_env("MC_TCP_ENABLE_CONNECTION_POOL", "1");
    ScopedEnvVar bind_env("MC_TCP_ENABLE_BIND_SRC", "1");
    constexpr size_t kBufSize = 256 * 1024;
    constexpr size_t kLen = 32 * 1024;

    for (const char* dscp_val : {static_cast<const char*>(nullptr), "26"}) {
        clearObservedSockets();
        ScopedEnvVar dscp_env("MC_TCP_DSCP", dscp_val);
        PeerNode server, client;
        ASSERT_NO_FATAL_FAILURE(server.init("127.0.0.1", kBufSize));
        ASSERT_NO_FATAL_FAILURE(client.init("127.0.0.2", kBufSize));

        auto* src = static_cast<uint8_t*>(client.buffer);
        auto* dst = static_cast<uint8_t*>(server.buffer);
        for (size_t i = 0; i < kLen; ++i) {
            src[i] = static_cast<uint8_t>((i + 13) & 0xFF);
        }
        auto seg_id =
            client.engine->openSegment(server.engine->getLocalIpAndPort());
        auto desc = client.engine->getMetadata()->getSegmentDescByID(seg_id);
        ASSERT_NE(desc, nullptr);
        ASSERT_NO_FATAL_FAILURE(runSingleTransfer(*client.engine, seg_id, src,
                                                  desc->buffers[0].addr, kLen,
                                                  TransferRequest::WRITE));
        EXPECT_EQ(std::memcmp(src, dst, kLen), 0);

        const int expected_dscp = dscp_val ? 26 : 0;
        auto observed = snapshotObservedSockets();
        bool saw_client = false;
        bool saw_server = false;
        for (const auto& entry : observed) {
            if (entry.is_server) {
                saw_server = true;
                EXPECT_TRUE(ipMatchesV4(entry.remote_ip, "127.0.0.2"))
                    << "Got remote_ip=" << entry.remote_ip;
                EXPECT_EQ(entry.dscp, expected_dscp);
            } else {
                saw_client = true;
                EXPECT_EQ(entry.local_ip, "127.0.0.2");
                EXPECT_EQ(entry.dscp, expected_dscp);
            }
        }
        EXPECT_TRUE(saw_client);
        EXPECT_TRUE(saw_server);
    }
}

TEST_F(TcpSocketOptionsTest, BindSrcAndDscpUnpooled) {
    if (!canBindLoopbackV4("127.0.0.2")) {
        GTEST_SKIP() << "Secondary loopback IP 127.0.0.2 is not bindable";
    }
    ScopedEnvVar pool_env("MC_TCP_ENABLE_CONNECTION_POOL", "0");
    ScopedEnvVar dscp_env("MC_TCP_DSCP", "18");
    ScopedEnvVar bind_env("MC_TCP_ENABLE_BIND_SRC", "true");

    constexpr size_t kBufSize = 256 * 1024;
    constexpr size_t kLen = 32 * 1024;
    PeerNode server, client;
    ASSERT_NO_FATAL_FAILURE(server.init("127.0.0.1", kBufSize));
    ASSERT_NO_FATAL_FAILURE(client.init("127.0.0.2", kBufSize));

    auto* src = static_cast<uint8_t*>(client.buffer);
    auto* dst = static_cast<uint8_t*>(server.buffer);
    for (size_t i = 0; i < kLen; ++i) {
        src[i] = static_cast<uint8_t>((i * 3 + 5) & 0xFF);
    }

    auto seg_id =
        client.engine->openSegment(server.engine->getLocalIpAndPort());
    auto desc = client.engine->getMetadata()->getSegmentDescByID(seg_id);
    ASSERT_NE(desc, nullptr);
    const uint64_t remote_base = desc->buffers[0].addr;

    ASSERT_NO_FATAL_FAILURE(runSingleTransfer(*client.engine, seg_id, src,
                                              remote_base, kLen,
                                              TransferRequest::WRITE));
    EXPECT_EQ(std::memcmp(src, dst, kLen), 0);

    ASSERT_NO_FATAL_FAILURE(runSingleTransfer(*client.engine, seg_id,
                                              src + kLen, remote_base, kLen,
                                              TransferRequest::READ));
    EXPECT_EQ(std::memcmp(src, src + kLen, kLen), 0);

    auto observed = snapshotObservedSockets();
    bool saw_client = false;
    bool saw_server = false;
    for (const auto& entry : observed) {
        if (entry.is_server) {
            saw_server = true;
            EXPECT_TRUE(ipMatchesV4(entry.remote_ip, "127.0.0.2"))
                << "Got remote_ip=" << entry.remote_ip;
            EXPECT_EQ(entry.dscp, 18);
        } else {
            saw_client = true;
            EXPECT_EQ(entry.local_ip, "127.0.0.2");
            EXPECT_EQ(entry.dscp, 18);
        }
    }
    EXPECT_TRUE(saw_client);
    EXPECT_TRUE(saw_server);

    int listener_v4_dscp = -1;
    int listener_v6_dscp = -1;
    tcpTransportGetLastListenerDscpForTest(&listener_v4_dscp,
                                           &listener_v6_dscp);
    EXPECT_EQ(listener_v4_dscp, 18);
    if (listener_v6_dscp >= 0) {
        EXPECT_EQ(listener_v6_dscp, 18);
    }
}

TEST_F(TcpSocketOptionsTest, BindSrcRejectsUnspecifiedAddressOnInstall) {
    ScopedEnvVar bind_env("MC_TCP_ENABLE_BIND_SRC", "1");
    for (const char* addr : {"0.0.0.0", "[::]", "[::ffff:0.0.0.0]"}) {
        auto engine = std::make_unique<TransferEngine>(false);
        ASSERT_EQ(engine->init(P2PHANDSHAKE, addr, addr, 0), 0);
        EXPECT_EQ(engine->installTransport("tcp", nullptr), nullptr)
            << "Expected install() to reject unspecified address " << addr;
    }
}

TEST_F(TcpSocketOptionsTest, BindSrcRejectsNonLocalAndHostnameOnInstall) {
    ScopedEnvVar bind_env("MC_TCP_ENABLE_BIND_SRC", "1");
    for (const char* addr : {"192.0.2.1", "localhost"}) {
        auto engine = std::make_unique<TransferEngine>(false);
        ASSERT_EQ(engine->init(P2PHANDSHAKE, addr, addr, 0), 0);
        EXPECT_EQ(engine->installTransport("tcp", nullptr), nullptr)
            << "Expected install() to reject address " << addr;
    }
}

TEST_F(TcpSocketOptionsTest, BindSrcTransferToClosedPortFailsCleanly) {
    const std::string client_ip =
        canBindLoopbackV4("127.0.0.2") ? "127.0.0.2" : "127.0.0.1";
    constexpr size_t kBufSize = 64 * 1024;
    constexpr size_t kLen = 4096;

    for (const char* pool_val : {"1", "0"}) {
        ScopedEnvVar pool_env("MC_TCP_ENABLE_CONNECTION_POOL", pool_val);
        ScopedEnvVar lanes_env("MC_TCP_LANES_PER_PEER", "2");
        ScopedEnvVar bind_env("MC_TCP_ENABLE_BIND_SRC", "1");
        ScopedEnvVar dscp_env("MC_TCP_DSCP", "26");

        PeerNode server, client;
        ASSERT_NO_FATAL_FAILURE(server.init("127.0.0.1", kBufSize));
        ASSERT_NO_FATAL_FAILURE(client.init(client_ip, kBufSize));

        auto seg_id =
            client.engine->openSegment(server.engine->getLocalIpAndPort());
        auto desc = client.engine->getMetadata()->getSegmentDescByID(seg_id);
        ASSERT_NE(desc, nullptr);
        const uint64_t remote_base = desc->buffers[0].addr;

        // Tear down the server so its TCP data port refuses connections.
        server.engine.reset();

        auto batch_id = client.engine->allocateBatchID(1);
        ASSERT_NE(batch_id, INVALID_BATCH_ID);
        TransferRequest req{};
        req.opcode = TransferRequest::WRITE;
        req.source = client.buffer;
        req.target_id = seg_id;
        req.target_offset = remote_base;
        req.length = kLen;
        ASSERT_TRUE(client.engine->submitTransfer(batch_id, {req}).ok());

        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        TransferStatus status{};
        while (std::chrono::steady_clock::now() < deadline) {
            ASSERT_TRUE(
                client.engine->getTransferStatus(batch_id, 0, status).ok());
            if (status.s != TransferStatusEnum::WAITING) break;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        auto freed = client.engine->freeBatchID(batch_id);
        ASSERT_TRUE(freed.ok() || freed.IsBatchCleanupDeferred());
        EXPECT_EQ(status.s, TransferStatusEnum::FAILED)
            << "Expected FAILED for closed port with pool=" << pool_val;
    }
}

TEST_F(TcpSocketOptionsTest, BindSrcAddressFamilyMismatchFailsCleanly) {
    if (!canBindLoopbackV6()) {
        GTEST_SKIP() << "IPv6 loopback ::1 is unavailable";
    }
    constexpr size_t kBufSize = 64 * 1024;
    constexpr size_t kLen = 4096;

    for (const char* pool_val : {"1", "0"}) {
        ScopedEnvVar pool_env("MC_TCP_ENABLE_CONNECTION_POOL", pool_val);
        ScopedEnvVar lanes_env("MC_TCP_LANES_PER_PEER", "2");
        ScopedEnvVar bind_env("MC_TCP_ENABLE_BIND_SRC", "1");
        ScopedEnvVar dscp_env("MC_TCP_DSCP", nullptr);

        PeerNode server, client;
        ASSERT_NO_FATAL_FAILURE(server.init("127.0.0.1", kBufSize));
        ASSERT_NO_FATAL_FAILURE(client.init("[::1]", kBufSize));

        auto seg_id =
            client.engine->openSegment(server.engine->getLocalIpAndPort());
        auto desc = client.engine->getMetadata()->getSegmentDescByID(seg_id);
        ASSERT_NE(desc, nullptr);
        const uint64_t remote_base = desc->buffers[0].addr;

        auto batch_id = client.engine->allocateBatchID(1);
        ASSERT_NE(batch_id, INVALID_BATCH_ID);
        TransferRequest req{};
        req.opcode = TransferRequest::WRITE;
        req.source = client.buffer;
        req.target_id = seg_id;
        req.target_offset = remote_base;
        req.length = kLen;
        ASSERT_TRUE(client.engine->submitTransfer(batch_id, {req}).ok());

        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        TransferStatus status{};
        while (std::chrono::steady_clock::now() < deadline) {
            ASSERT_TRUE(
                client.engine->getTransferStatus(batch_id, 0, status).ok());
            if (status.s != TransferStatusEnum::WAITING) break;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        auto freed = client.engine->freeBatchID(batch_id);
        ASSERT_TRUE(freed.ok() || freed.IsBatchCleanupDeferred());
        EXPECT_EQ(status.s, TransferStatusEnum::FAILED)
            << "Expected FAILED for family mismatch with pool=" << pool_val;
    }
}

TEST_F(TcpSocketOptionsTest, DualStackClientAndMappedIpv6Dscp) {
    if (!canBindLoopbackV6()) {
        GTEST_SKIP() << "IPv6 loopback ::1 is unavailable";
    }
    DualStackListener listener;
    ASSERT_TRUE(listener.start());

    std::atomic<bool> stop_accept{false};
    std::thread accept_thread([&] {
        while (!stop_accept.load(std::memory_order_acquire)) {
            sockaddr_storage ss{};
            socklen_t slen = sizeof(ss);
            int cfd =
                ::accept(listener.fd, reinterpret_cast<sockaddr*>(&ss), &slen);
            if (cfd < 0) break;
            ::close(cfd);
        }
    });

    // 1) Native IPv6 ::1 with DSCP 38 and IPv6 bind source.
    int v4_dscp = -1;
    int v6_dscp = -1;
    int bind_no_port = -1;
    std::string local_ip;
    EXPECT_TRUE(tcpTransportProbeClientSocketOptionsForTest(
        "::1", listener.port, "::1", uint8_t{38}, &v4_dscp, &v6_dscp, &local_ip,
        &bind_no_port));
    EXPECT_EQ(v6_dscp, 38);
    EXPECT_EQ(local_ip, "::1");
#ifdef IP_BIND_ADDRESS_NO_PORT
    EXPECT_EQ(bind_no_port, 1);
#endif

    // 2) Single-stack IPv4 target with IPv4 bind source.
    v4_dscp = -1;
    v6_dscp = -1;
    bind_no_port = -1;
    local_ip.clear();
    EXPECT_TRUE(tcpTransportProbeClientSocketOptionsForTest(
        "127.0.0.1", listener.port, "127.0.0.1", uint8_t{42}, &v4_dscp,
        &v6_dscp, &local_ip, &bind_no_port));
    EXPECT_EQ(v4_dscp, 42);
    EXPECT_EQ(local_ip, "127.0.0.1");
#ifdef IP_BIND_ADDRESS_NO_PORT
    EXPECT_EQ(bind_no_port, 1);
#endif

    // 3) Explicit IPv4-mapped IPv6 client target (::ffff:127.0.0.1):
    //    Linux must set IP_TOS as well as IPV6_TCLASS; IPv4 bind source must
    //    map cleanly to ::ffff:<v4>.
    v4_dscp = -1;
    v6_dscp = -1;
    bind_no_port = -1;
    local_ip.clear();
    const std::string mapped_src =
        canBindLoopbackV4("127.0.0.2") ? "127.0.0.2" : "127.0.0.1";
    EXPECT_TRUE(tcpTransportProbeClientSocketOptionsForTest(
        "::ffff:127.0.0.1", listener.port, mapped_src.c_str(), uint8_t{46},
        &v4_dscp, &v6_dscp, &local_ip, &bind_no_port));
    EXPECT_EQ(v6_dscp, 46);
#ifdef __linux__
    EXPECT_EQ(v4_dscp, 46);
#endif
#ifdef IP_BIND_ADDRESS_NO_PORT
    EXPECT_EQ(bind_no_port, 1);
#endif
    EXPECT_TRUE(ipMatchesV4(local_ip, mapped_src))
        << "Got local_ip=" << local_ip;

    // 4) Unbound socket leaves IP_BIND_ADDRESS_NO_PORT unset.
    bind_no_port = -1;
    EXPECT_TRUE(tcpTransportProbeClientSocketOptionsForTest(
        "127.0.0.1", listener.port, nullptr, uint8_t{10}, &v4_dscp, nullptr,
        nullptr, &bind_no_port));
    EXPECT_EQ(v4_dscp, 10);
#ifdef IP_BIND_ADDRESS_NO_PORT
    EXPECT_EQ(bind_no_port, 0);
#endif

    // 5) No matching address family must fail cleanly (no unbound fallback).
    EXPECT_FALSE(tcpTransportProbeClientSocketOptionsForTest(
        "127.0.0.1", listener.port, "::1", uint8_t{46}, nullptr, nullptr,
        nullptr));
    EXPECT_FALSE(tcpTransportProbeClientSocketOptionsForTest(
        "::ffff:127.0.0.1", listener.port, "::1", uint8_t{46}, nullptr, nullptr,
        nullptr));

    stop_accept.store(true, std::memory_order_release);
    ::shutdown(listener.fd, SHUT_RDWR);
    ::close(listener.fd);
    listener.fd = -1;
    accept_thread.join();
}

TEST_F(TcpSocketOptionsTest, MultiIoThreadsConcurrentTransfersCleanShutdown) {
    if (!canBindLoopbackV4("127.0.0.2")) {
        GTEST_SKIP() << "Secondary loopback IP 127.0.0.2 is not bindable";
    }
    ScopedEnvVar pool_env("MC_TCP_ENABLE_CONNECTION_POOL", "1");
    ScopedEnvVar io_env("MC_NUM_TCP_IO_THREADS", "2");
    ScopedEnvVar lanes_env("MC_TCP_LANES_PER_PEER", "4");
    ScopedEnvVar dscp_env("MC_TCP_DSCP", "34");
    ScopedEnvVar bind_env("MC_TCP_ENABLE_BIND_SRC", "1");

    constexpr size_t kTasks = 16;
    constexpr size_t kChunk = 16 * 1024;
    constexpr size_t kBufSize = kTasks * kChunk * 2;
    PeerNode server, client;
    ASSERT_NO_FATAL_FAILURE(server.init("127.0.0.1", kBufSize));
    ASSERT_NO_FATAL_FAILURE(client.init("127.0.0.2", kBufSize));

    auto* src = static_cast<uint8_t*>(client.buffer);
    auto* dst = static_cast<uint8_t*>(server.buffer);
    for (size_t i = 0; i < kTasks * kChunk; ++i) {
        src[i] = static_cast<uint8_t>((i * 11 + 7) & 0xFF);
    }

    auto seg_id =
        client.engine->openSegment(server.engine->getLocalIpAndPort());
    auto desc = client.engine->getMetadata()->getSegmentDescByID(seg_id);
    ASSERT_NE(desc, nullptr);
    const uint64_t remote_base = desc->buffers[0].addr;

    auto batch_id = client.engine->allocateBatchID(kTasks);
    ASSERT_NE(batch_id, INVALID_BATCH_ID);
    std::vector<TransferRequest> reqs(kTasks);
    for (size_t i = 0; i < kTasks; ++i) {
        reqs[i].opcode = TransferRequest::WRITE;
        reqs[i].source = src + i * kChunk;
        reqs[i].target_id = seg_id;
        reqs[i].target_offset = remote_base + i * kChunk;
        reqs[i].length = kChunk;
    }
    ASSERT_TRUE(client.engine->submitTransfer(batch_id, reqs).ok());

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(30);
    for (size_t i = 0; i < kTasks; ++i) {
        TransferStatus st{};
        while (std::chrono::steady_clock::now() < deadline) {
            ASSERT_TRUE(client.engine->getTransferStatus(batch_id, i, st).ok());
            ASSERT_NE(st.s, TransferStatusEnum::FAILED);
            if (st.s == TransferStatusEnum::COMPLETED) break;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        ASSERT_EQ(st.s, TransferStatusEnum::COMPLETED);
    }
    auto freed = client.engine->freeBatchID(batch_id);
    ASSERT_TRUE(freed.ok() || freed.IsBatchCleanupDeferred());
    EXPECT_EQ(std::memcmp(src, dst, kTasks * kChunk), 0);

    auto observed = snapshotObservedSockets();
    ASSERT_FALSE(observed.empty());
    for (const auto& entry : observed) {
        EXPECT_EQ(entry.dscp, 34);
        if (entry.is_server) {
            EXPECT_TRUE(ipMatchesV4(entry.remote_ip, "127.0.0.2"));
        } else {
            EXPECT_EQ(entry.local_ip, "127.0.0.2");
        }
    }
}

}  // namespace

int main(int argc, char** argv) {
    google::InitGoogleLogging(argv[0]);
    FLAGS_logtostderr = 1;
    ::testing::InitGoogleTest(&argc, argv);
    int rc = RUN_ALL_TESTS();
    google::ShutdownGoogleLogging();
    return rc;
}
