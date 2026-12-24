#include "master_service_test_fixture.h"

#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <string>
#include <thread>

namespace mooncake::test {
namespace {

using namespace std::chrono_literals;

// Claims a loopback port and releases it, so later connections are refused:
// the death probe's definition of a dead owner.
uint32_t TakeFreeLocalPort() {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    EXPECT_GE(fd, 0);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    EXPECT_EQ(::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
    socklen_t len = sizeof(addr);
    EXPECT_EQ(::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &len), 0);
    const uint32_t port = ntohs(addr.sin_port);
    ::close(fd);
    return port;
}

// A bound, listening loopback socket. connect() completes while it is open,
// which is the death probe's definition of a live owner.
class LoopbackListener {
   public:
    LoopbackListener() {
        fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
        EXPECT_GE(fd_, 0);
        int one = 1;
        setsockopt(fd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        EXPECT_EQ(::bind(fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)),
                  0);
        socklen_t len = sizeof(addr);
        EXPECT_EQ(::getsockname(fd_, reinterpret_cast<sockaddr*>(&addr), &len),
                  0);
        port_ = ntohs(addr.sin_port);
        EXPECT_EQ(::listen(fd_, SOMAXCONN), 0);
    }
    ~LoopbackListener() { ::close(fd_); }
    LoopbackListener(const LoopbackListener&) = delete;
    LoopbackListener& operator=(const LoopbackListener&) = delete;
    uint32_t Port() const { return port_; }

   private:
    int fd_ = -1;
    uint32_t port_ = 0;
};

// The suspicion TTL is an hour away so only the probe can retire a session.
MasterServiceConfig DeathProbeConfig(int64_t suspicion_ttl_sec = 3600,
                                     uint32_t failures_threshold = 2,
                                     bool enable_worker = true) {
    auto config = MasterServiceConfig::builder()
                      .set_memory_allocator(BufferAllocatorType::OFFSET)
                      .set_client_active_ttl_sec(1)
                      .set_client_suspicion_ttl_sec(suspicion_ttl_sec)
                      .build();
    config.client_death_probe_enable = enable_worker;
    config.client_death_probe_interval_ms = 100;
    config.client_death_probe_timeout_ms = 150;
    config.client_death_probe_failures_threshold = failures_threshold;
    return config;
}

// Moves ACTIVE straight to SUSPECTED for a synchronous probe round.
void MarkSuspectedForTest(MasterService& service, const UUID& client_id) {
    const auto record = ClientSessionRegistryTestPeer::Find(
        MasterServiceTestPeer::ClientSessions(service), client_id);
    ASSERT_NE(record, nullptr);
    ASSERT_EQ(
        record->Evaluate(ClientLivenessRecord::Clock::now(),
                         std::chrono::seconds::zero(), std::chrono::hours(1)),
        ClientLivenessTransition::BECAME_SUSPECTED);
}

TEST_F(MasterServiceTest, DeathProbeClassifiesEndpointOutcomes) {
    MasterService service(DeathProbeConfig());
    MasterServiceTestPeer peer(service);

    EXPECT_EQ(peer.ProbeClientEndpointsForTesting(
                  {"127.0.0.1:" + std::to_string(TakeFreeLocalPort())}),
              MasterService::ClientDeathProbeOutcome::kRefused);
    LoopbackListener listener;
    EXPECT_EQ(peer.ProbeClientEndpointsForTesting(
                  {"127.0.0.1:" + std::to_string(listener.Port())}),
              MasterService::ClientDeathProbeOutcome::kReachable);
    // RFC 5737 documentation range: no route answers, so the probe times out.
    EXPECT_EQ(peer.ProbeClientEndpointsForTesting({"192.0.2.1:8341"}),
              MasterService::ClientDeathProbeOutcome::kTimeout);
    // Unprobeable endpoints yield kInconclusive, leaving retirement to the TTL.
    EXPECT_EQ(peer.ProbeClientEndpointsForTesting({"", "localhost"}),
              MasterService::ClientDeathProbeOutcome::kInconclusive);

    // Bracketed IPv6 literals must be unwrapped before getaddrinfo().
    const int v6_fd = ::socket(AF_INET6, SOCK_STREAM, 0);
    sockaddr_in6 v6{};
    v6.sin6_family = AF_INET6;
    v6.sin6_addr = in6addr_loopback;
    socklen_t v6_len = sizeof(v6);
    if (v6_fd >= 0 &&
        ::bind(v6_fd, reinterpret_cast<sockaddr*>(&v6), sizeof(v6)) == 0 &&
        ::getsockname(v6_fd, reinterpret_cast<sockaddr*>(&v6), &v6_len) == 0) {
        const uint32_t port = ntohs(v6.sin6_port);
        ::close(v6_fd);
        EXPECT_EQ(peer.ProbeClientEndpointsForTesting(
                      {"[::1]:" + std::to_string(port)}),
                  MasterService::ClientDeathProbeOutcome::kRefused);
    } else if (v6_fd >= 0) {
        ::close(v6_fd);
    }
}

TEST_F(MasterServiceTest, DeathProbeRetiresDeadClientAndFreesSegmentName) {
    MasterService service(DeathProbeConfig());
    Segment segment = MakeSegment("death_probe_refused_segment");
    segment.te_endpoint = "127.0.0.1:" + std::to_string(TakeFreeLocalPort());
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service.MountSegment(segment, client_id).has_value());

    // Retired on the first refused connection, before the one-hour TTL.
    WaitUntil(
        [&] {
            return FindClientLivenessForTest(service, client_id) == nullptr;
        },
        std::chrono::seconds(15));
    EXPECT_FALSE(service.QuerySegmentStatusById(segment.id).has_value());

    // The original bug: the name stayed claimed after the process died.
    Segment remount = MakeSegment(segment.name, segment.base, segment.size);
    remount.te_endpoint = segment.te_endpoint;
    ASSERT_TRUE(service.MountSegment(remount, generate_uuid()).has_value());
}

TEST_F(MasterServiceTest, DeathProbeKeepsReachableSuspectedClient) {
    MasterService service(DeathProbeConfig());
    LoopbackListener listener;
    Segment segment = MakeSegment("death_probe_reachable_segment");
    segment.te_endpoint = "127.0.0.1:" + std::to_string(listener.Port());
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service.MountSegment(segment, client_id).has_value());

    WaitUntil([&] {
        const auto record = FindClientLivenessForTest(service, client_id);
        return record != nullptr &&
               record->state() == ClientLivenessState::SUSPECTED;
    });
    std::this_thread::sleep_for(1500ms);  // several probe rounds pass
    const auto record = FindClientLivenessForTest(service, client_id);
    ASSERT_NE(record, nullptr);
    EXPECT_EQ(record->state(), ClientLivenessState::SUSPECTED);
    EXPECT_TRUE(service.QuerySegmentStatusById(segment.id).has_value());
}

TEST_F(MasterServiceTest, DeathProbeLeavesSegmentlessSuspectedClientToTtl) {
    MasterService service(DeathProbeConfig(/*suspicion_ttl_sec=*/3600,
                                           /*threshold=*/2,
                                           /*enable_worker=*/false));
    Segment segment = MakeSegment("death_probe_segmentless_segment");
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service.MountSegment(segment, client_id).has_value());
    ASSERT_TRUE(service.UnmountSegment(segment.id, client_id));

    // Segmentless/LOCAL_DISK-only/pure-reader clients have nothing to probe,
    // so the probe must not force-retire; the suspicion TTL owns that.
    MarkSuspectedForTest(service, client_id);
    MasterServiceTestPeer peer(service);
    peer.RunClientDeathProbeRoundForTesting();
    EXPECT_FALSE(peer.ClientDeathProbeTrackedForTesting(client_id));
    const auto still_alive = FindClientLivenessForTest(service, client_id);
    ASSERT_NE(still_alive, nullptr);
    EXPECT_EQ(still_alive->state(), ClientLivenessState::SUSPECTED);
}

}  // namespace
}  // namespace mooncake::test
