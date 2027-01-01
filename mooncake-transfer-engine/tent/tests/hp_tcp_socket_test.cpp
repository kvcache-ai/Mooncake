// Copyright 2026 KVCache.AI
#include <gtest/gtest.h>

#include <asio.hpp>

#include <arpa/inet.h>
#include <netinet/in.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <fstream>
#include <future>
#include <optional>
#include <sstream>
#include <string>
#include <thread>

#include "tent/transport/hp_tcp/hp_tcp_client.h"
#include "tent/transport/hp_tcp/hp_tcp_server.h"

namespace mooncake::tent {
namespace {
using namespace std::chrono_literals;
constexpr char kIncarnation[] = "00112233445566778899aabbccddeeff";

struct Completion {
    std::atomic<bool> done{false};
    TransferStatusEnum status{PENDING};
    size_t bytes{0};
    std::optional<HighPerformanceTcpStatus> protocol_status;

    auto callback() {
        return [this](TransferStatusEnum value, size_t count,
                      std::optional<HighPerformanceTcpStatus> result) {
            status = value;
            bytes = count;
            protocol_status = result;
            done.store(true, std::memory_order_release);
        };
    }
    bool wait() {
        const auto deadline = std::chrono::steady_clock::now() + 2s;
        while (!done.load(std::memory_order_acquire) &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(1ms);
        }
        return done.load(std::memory_order_acquire);
    }
};

template <class Predicate>
bool WaitUntil(Predicate predicate) {
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    while (!predicate() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(1ms);
    }
    return predicate();
}

// Kernel TCP orders the remote write before its response, but that ordering is
// not visible to ThreadSanitizer as a C++ happens-before edge.
template <size_t N>
__attribute__((no_sanitize("thread"))) bool SocketOrderedEqual(
    const std::array<uint8_t, N>& left, const std::array<uint8_t, N>& right) {
    return left == right;
}

class Runtime {
   public:
    explicit Runtime(size_t max_connections = 16, uint64_t timeout_ms = 500,
                     uint64_t idle_timeout_ms = 60000, size_t chunk_size = 128)
        : workers({.worker_count = 2}),
          client({.max_transfer_bytes = 4 << 20,
                  .chunk_size = chunk_size,
                  .connect_timeout_ms = 500,
                  .progress_timeout_ms = timeout_ms,
                  .connections_per_peer = 2,
                  .idle_connection_timeout_ms = idle_timeout_ms},
                 &workers),
          server({.bind_address = "127.0.0.1",
                  .port = 0,
                  .max_transfer_bytes = 4 << 20,
                  .chunk_size = chunk_size,
                  .progress_timeout_ms = timeout_ms,
                  .max_connections = max_connections},
                 &registry, &workers) {}

    ~Runtime() {
        (void)server.stopAccepting();
        (void)client.cancelAll();
        (void)server.stop();
        (void)workers.stop();
    }
    void start() {
        ASSERT_TRUE(workers.start().ok());
        ASSERT_TRUE(server.start(&port).ok());
    }
    Status submit(HighPerformanceTcpClient::Operation operation) {
        const size_t owner =
            workers.affinityOwner(operation.peer_id, operation.lane_id);
        std::vector<HighPerformanceTcpWorkers::Command> commands;
        commands.push_back({.worker_id = owner,
                            .run =
                                [this, owner, operation = std::move(operation)](
                                    size_t) mutable {
                                    client.enqueueOnOwner(owner,
                                                          std::move(operation));
                                },
                            .cancel = {}});
        return workers.tryCommitBatch(commands, nullptr, 0, 0, [] {});
    }

    HighPerformanceTcpWorkers workers;
    HighPerformanceTcpBufferRegistry registry;
    HighPerformanceTcpClient client;
    HighPerformanceTcpServer server;
    uint16_t port{0};
};

HighPerformanceTcpClient::Operation Operation(
    void* local, size_t length, uint64_t remote, uint64_t registration,
    uint64_t request_id, HighPerformanceTcpOpcode opcode,
    Completion* completion, uint16_t port) {
    HighPerformanceTcpClient::Operation operation;
    operation.peer_id = 7;
    operation.incarnation = kIncarnation;
    operation.host = "127.0.0.1";
    operation.port = port;
    operation.registration_id = registration;
    operation.remote_addr = remote;
    operation.local_addr = local;
    operation.length = length;
    operation.opcode = opcode;
    operation.request_id = request_id;
    operation.complete = completion->callback();
    return operation;
}

TEST(HighPerformanceTcpSocketTest, WriteReadAndReuseConnection) {
    Runtime runtime(/*max_connections=*/16, /*timeout_ms=*/100);
    runtime.start();
    std::array<uint8_t, 1024> remote{};
    std::array<uint8_t, 1024> source{};
    std::array<uint8_t, 1024> destination{};
    source.fill(0x5a);
    uint64_t registration = 0;
    ASSERT_TRUE(runtime.registry
                    .add(reinterpret_cast<uint64_t>(remote.data()),
                         remote.size(), kGlobalReadWrite, &registration)
                    .ok());

    Completion write;
    ASSERT_TRUE(
        runtime
            .submit(Operation(source.data(), source.size(),
                              reinterpret_cast<uint64_t>(remote.data()),
                              registration, 1, HighPerformanceTcpOpcode::kWrite,
                              &write, runtime.port))
            .ok());
    ASSERT_TRUE(write.wait());
    EXPECT_EQ(write.status, COMPLETED);
    EXPECT_TRUE(SocketOrderedEqual(remote, source));

    std::this_thread::sleep_for(300ms);
    ASSERT_EQ(runtime.server.activeSessionsForTest(), 1u);

    Completion read;
    ASSERT_TRUE(
        runtime
            .submit(Operation(destination.data(), destination.size(),
                              reinterpret_cast<uint64_t>(remote.data()),
                              registration, 2, HighPerformanceTcpOpcode::kRead,
                              &read, runtime.port))
            .ok());
    ASSERT_TRUE(read.wait());
    EXPECT_EQ(read.status, COMPLETED);
    EXPECT_TRUE(SocketOrderedEqual(destination, source));
    EXPECT_EQ(runtime.client.connectionsCreatedForTest(), 1u);
}

#if defined(__linux__)
// True once the kernel lists a connection to 127.0.0.1:port in CLOSE_WAIT,
// i.e. the client end has received the server's FIN. The table lists the
// sockets of this network namespace; the server port is kernel-assigned, so
// nothing else dials it.
bool ClientSawPeerFin(uint16_t port) {
    std::ifstream table("/proc/net/tcp");
    std::string line;
    std::getline(table, line);  // column headers
    char remote[16];
    // The kernel prints the address as the raw network-order word.
    std::snprintf(remote, sizeof(remote), "%08X:%04X", htonl(INADDR_LOOPBACK),
                  port);
    while (std::getline(table, line)) {
        std::istringstream fields(line);
        std::string slot, local_address, remote_address, state;
        fields >> slot >> local_address >> remote_address >> state;
        if (remote_address == remote && state == "08") return true;
    }
    return false;
}

// A lane whose only connection the peer closed while it sat idle.
struct IdleLaneClosedByPeer {
    Runtime runtime;
    std::array<uint8_t, 1024> remote{};
    std::array<uint8_t, 1024> source{};
    uint64_t registration{0};

    Status submit(uint8_t* local, uint64_t request_id,
                  HighPerformanceTcpOpcode opcode, Completion& completion) {
        return runtime.submit(Operation(
            local, remote.size(), reinterpret_cast<uint64_t>(remote.data()),
            registration, request_id, opcode, &completion, runtime.port));
    }

    // One WRITE completes on the lane's first connection. Then the server end
    // of that idle connection is closed: by cancelAll() with the server still
    // listening (the peer dropped the connection but still accepts new ones),
    // or by stop() (the peer went away). Returns once the client end has seen
    // the FIN, so the next request finds the stream already dead instead of
    // racing the close.
    void warmThenClose(bool keep_listening) {
        runtime.start();
        source.fill(0x5a);
        ASSERT_TRUE(runtime.registry
                        .add(reinterpret_cast<uint64_t>(remote.data()),
                             remote.size(), kGlobalReadWrite, &registration)
                        .ok());
        Completion warm;
        ASSERT_TRUE(
            submit(source.data(), 1, HighPerformanceTcpOpcode::kWrite, warm)
                .ok());
        ASSERT_TRUE(warm.wait());
        ASSERT_EQ(warm.status, COMPLETED);
        ASSERT_EQ(runtime.client.connectionsCreatedForTest(), 1u);
        ASSERT_TRUE((keep_listening ? runtime.server.cancelAll()
                                    : runtime.server.stop())
                        .ok());
        ASSERT_TRUE(WaitUntil([&] { return ClientSawPeerFin(runtime.port); }));
    }
};

TEST(HighPerformanceTcpSocketTest, ReconnectsWhenPeerClosedIdleConnection) {
    if (!std::ifstream("/proc/net/tcp")) GTEST_SKIP() << "no /proc/net/tcp";
    IdleLaneClosedByPeer lane;
    ASSERT_NO_FATAL_FAILURE(lane.warmThenClose(/*keep_listening=*/true));

    // On the dead stream this WRITE would fail with an unknown outcome.
    lane.source.fill(0xa5);
    Completion write;
    ASSERT_TRUE(lane.submit(lane.source.data(), 2,
                            HighPerformanceTcpOpcode::kWrite, write)
                    .ok());
    ASSERT_TRUE(write.wait());
    EXPECT_EQ(write.status, COMPLETED);
    EXPECT_FALSE(write.protocol_status.has_value())
        << "protocol status "
        << static_cast<int>(
               write.protocol_status.value_or(HighPerformanceTcpStatus::kOk));
    EXPECT_TRUE(SocketOrderedEqual(lane.remote, lane.source));

    std::array<uint8_t, 1024> destination{};
    Completion read;
    ASSERT_TRUE(lane.submit(destination.data(), 3,
                            HighPerformanceTcpOpcode::kRead, read)
                    .ok());
    ASSERT_TRUE(read.wait());
    EXPECT_EQ(read.status, COMPLETED);
    EXPECT_TRUE(SocketOrderedEqual(destination, lane.source));
    // One new connection for the closed lane; the READ reuses it.
    EXPECT_EQ(lane.runtime.client.connectionsCreatedForTest(), 2u);
}

TEST(HighPerformanceTcpSocketTest, ReadReconnectsWhenPeerClosedIdleConnection) {
    if (!std::ifstream("/proc/net/tcp")) GTEST_SKIP() << "no /proc/net/tcp";
    IdleLaneClosedByPeer lane;
    ASSERT_NO_FATAL_FAILURE(lane.warmThenClose(/*keep_listening=*/true));

    // On the dead stream this READ would hit end of stream and fail.
    std::array<uint8_t, 1024> destination{};
    Completion read;
    ASSERT_TRUE(lane.submit(destination.data(), 2,
                            HighPerformanceTcpOpcode::kRead, read)
                    .ok());
    ASSERT_TRUE(read.wait());
    EXPECT_EQ(read.status, COMPLETED);
    EXPECT_FALSE(read.protocol_status.has_value());
    EXPECT_TRUE(SocketOrderedEqual(destination, lane.source));
    EXPECT_EQ(lane.runtime.client.connectionsCreatedForTest(), 2u);
}

TEST(HighPerformanceTcpSocketTest, WriteToExitedPeerFailsAsStaleRegistration) {
    if (!std::ifstream("/proc/net/tcp")) GTEST_SKIP() << "no /proc/net/tcp";
    IdleLaneClosedByPeer lane;
    ASSERT_NO_FATAL_FAILURE(lane.warmThenClose(/*keep_listening=*/false));

    // Nothing listens any more, so the reconnect is refused before a byte of
    // the WRITE is sent. That is a stale registration, which lets the engine
    // refresh the peer's metadata, not a WRITE with an unknown outcome.
    Completion write;
    ASSERT_TRUE(lane.submit(lane.source.data(), 2,
                            HighPerformanceTcpOpcode::kWrite, write)
                    .ok());
    ASSERT_TRUE(write.wait());
    EXPECT_EQ(write.status, FAILED);
    EXPECT_EQ(write.protocol_status,
              HighPerformanceTcpStatus::kStaleRegistration);
    EXPECT_EQ(lane.runtime.client.connectionsCreatedForTest(), 1u);
}
#endif

TEST(HighPerformanceTcpSocketTest, IdleClientsReleaseCapacityAndReconnect) {
    std::array<uint8_t, 4> remote{};
    std::array<uint8_t, 4> source{1, 2, 3, 4};
    Runtime runtime(/*max_connections=*/2, /*timeout_ms=*/500,
                    /*idle_timeout_ms=*/500);
    runtime.start();
    uint64_t registration = 0;
    ASSERT_TRUE(runtime.registry
                    .add(reinterpret_cast<uint64_t>(remote.data()),
                         remote.size(), kGlobalReadWrite, &registration)
                    .ok());
    uint64_t request_id = 1;
    auto write = [&](SegmentID peer_id, Completion& completion) {
        auto operation =
            Operation(source.data(), source.size(),
                      reinterpret_cast<uint64_t>(remote.data()), registration,
                      request_id++, HighPerformanceTcpOpcode::kWrite,
                      &completion, runtime.port);
        operation.peer_id = peer_id;
        return runtime.submit(std::move(operation));
    };
    for (SegmentID peer_id : {1, 2}) {
        Completion completion;
        ASSERT_TRUE(write(peer_id, completion).ok());
        ASSERT_TRUE(completion.wait());
        ASSERT_EQ(completion.status, COMPLETED);
    }
    ASSERT_EQ(runtime.server.activeSessionsForTest(), 2u);
    Completion rejected;
    ASSERT_TRUE(write(3, rejected).ok());
    ASSERT_TRUE(rejected.wait());
    EXPECT_EQ(rejected.status, FAILED);

    // Completed historical traffic must eventually give up receiver slots.
    // No server eviction or explicit client shutdown is needed.
    ASSERT_TRUE(
        WaitUntil([&] { return runtime.server.activeSessionsForTest() == 0; }));
    Completion newcomer;
    ASSERT_TRUE(write(3, newcomer).ok());
    ASSERT_TRUE(newcomer.wait());
    ASSERT_EQ(newcomer.status, COMPLETED);
    EXPECT_TRUE(SocketOrderedEqual(remote, source));

    // The original lane remains usable after its socket was reclaimed.
    source.fill(0x5a);
    Completion reconnect;
    ASSERT_TRUE(write(1, reconnect).ok());
    ASSERT_TRUE(reconnect.wait());
    EXPECT_EQ(reconnect.status, COMPLETED);
    EXPECT_EQ(reconnect.bytes, source.size());
    EXPECT_FALSE(reconnect.protocol_status.has_value());
    EXPECT_TRUE(SocketOrderedEqual(remote, source));
}

TEST(HighPerformanceTcpSocketTest, IdleTimerDoesNotExpireActiveOrQueuedWrites) {
    std::array<uint8_t, 4> remote{};
    std::array<uint8_t, 4> source{1, 2, 3, 4};
    Runtime receiver(/*max_connections=*/16, /*timeout_ms=*/1000);
    Runtime sender(/*max_connections=*/16, /*timeout_ms=*/1000,
                   /*idle_timeout_ms=*/100);
    receiver.start();
    sender.start();
    uint64_t registration = 0;
    ASSERT_TRUE(receiver.registry
                    .add(reinterpret_cast<uint64_t>(remote.data()),
                         remote.size(), kGlobalReadWrite, &registration)
                    .ok());
    auto write = [&](uint64_t id, Completion& completion) {
        return sender.submit(Operation(
            source.data(), source.size(),
            reinterpret_cast<uint64_t>(remote.data()), registration, id,
            HighPerformanceTcpOpcode::kWrite, &completion, receiver.port));
    };
    Completion warm;
    ASSERT_TRUE(write(1, warm).ok());
    ASSERT_TRUE(warm.wait());
    ASSERT_EQ(warm.status, COMPLETED);

    // The first accepted session belongs to receiver worker 0. Hold it while
    // the client's old idle deadline passes, with one WRITE awaiting its ACK
    // and another queued. Sender workers and their timers keep running.
    std::promise<void> entered;
    std::promise<void> release;
    auto resume = release.get_future().share();
    asio::post(receiver.workers.ioContext(0), [&] {
        entered.set_value();
        resume.wait();
    });
    const auto entered_status = entered.get_future().wait_for(2s);
    Completion first;
    Completion second;
    const Status submit_first = write(2, first);
    const Status submit_second = write(3, second);
    std::this_thread::sleep_for(200ms);
    const bool prematurely_done = first.done.load(std::memory_order_acquire) ||
                                  second.done.load(std::memory_order_acquire);
    release.set_value();

    ASSERT_EQ(entered_status, std::future_status::ready);
    ASSERT_TRUE(submit_first.ok());
    ASSERT_TRUE(submit_second.ok());
    EXPECT_FALSE(prematurely_done);
    ASSERT_TRUE(first.wait());
    ASSERT_TRUE(second.wait());
    EXPECT_EQ(first.status, COMPLETED);
    EXPECT_EQ(second.status, COMPLETED);
    EXPECT_EQ(sender.client.connectionsCreatedForTest(), 1u);
    EXPECT_TRUE(SocketOrderedEqual(remote, source));
}

TEST(HighPerformanceTcpSocketTest, RejectedWriteBodyCannotBecomeNextFrame) {
    Runtime runtime;
    runtime.start();
    std::array<uint8_t, 64> remote{};
    uint64_t registration = 0;
    ASSERT_TRUE(runtime.registry
                    .add(reinterpret_cast<uint64_t>(remote.data()),
                         remote.size(), kGlobalReadWrite, &registration)
                    .ok());

    asio::io_context io;
    asio::ip::tcp::socket socket(io);
    socket.connect({asio::ip::make_address("127.0.0.1"), runtime.port});
    const auto rejected = EncodeHighPerformanceTcpRequest(
        {HighPerformanceTcpOpcode::kWrite, 20, registration + 1,
         reinterpret_cast<uint64_t>(remote.data()),
         kHighPerformanceTcpRequestSize + 1});
    const auto hidden = EncodeHighPerformanceTcpRequest(
        {HighPerformanceTcpOpcode::kWrite, 21, registration,
         reinterpret_cast<uint64_t>(remote.data()), 1});
    const uint8_t hidden_body = 0x5a;
    asio::write(socket, asio::buffer(rejected));
    asio::write(socket, asio::buffer(hidden));
    asio::write(socket, asio::buffer(&hidden_body, 1));

    std::array<uint8_t, kHighPerformanceTcpResponseSize> response_bytes{};
    ASSERT_EQ(asio::read(socket, asio::buffer(response_bytes)),
              response_bytes.size());
    HighPerformanceTcpResponseFrame response;
    ASSERT_TRUE(DecodeHighPerformanceTcpResponse(
                    response_bytes.data(), response_bytes.size(), &response)
                    .ok());
    EXPECT_EQ(response.status, HighPerformanceTcpStatus::kStaleRegistration);
    EXPECT_EQ(response.request_id, 20u);
    EXPECT_EQ(response.committed_bytes, 0u);
    EXPECT_EQ(remote[0], 0u);
    EXPECT_TRUE(
        WaitUntil([&] { return runtime.server.activeSessionsForTest() == 0; }));
}

TEST(HighPerformanceTcpSocketTest,
     RejectedWritePartialPayloadTimesOutAndReleasesSlot) {
    Runtime runtime(/*max_connections=*/1, /*timeout_ms=*/100);
    runtime.start();
    std::array<uint8_t, 1> remote{};
    uint64_t registration = 0;
    ASSERT_TRUE(runtime.registry
                    .add(reinterpret_cast<uint64_t>(remote.data()),
                         remote.size(), kGlobalReadWrite, &registration)
                    .ok());

    asio::io_context io;
    asio::ip::tcp::socket socket(io);
    socket.connect({asio::ip::make_address("127.0.0.1"), runtime.port});
    const auto rejected = EncodeHighPerformanceTcpRequest(
        {HighPerformanceTcpOpcode::kWrite, 22, registration + 1,
         reinterpret_cast<uint64_t>(remote.data()), 1024});
    const uint8_t one_body_byte = 0;
    asio::write(socket, asio::buffer(rejected));
    asio::write(socket, asio::buffer(&one_body_byte, 1));
    ASSERT_TRUE(
        WaitUntil([&] { return runtime.server.activeSessionsForTest() == 1; }));
    EXPECT_TRUE(
        WaitUntil([&] { return runtime.server.activeSessionsForTest() == 0; }));
    EXPECT_EQ(remote[0], 0u);
}

TEST(HighPerformanceTcpSocketTest, ClientProgressTimeoutCompletesTask) {
    asio::io_context peer_io;
    asio::ip::tcp::acceptor acceptor(peer_io, {asio::ip::tcp::v4(), 0});
    std::thread peer([&] {
        asio::ip::tcp::socket socket(peer_io);
        acceptor.accept(socket);
        std::array<uint8_t, kHighPerformanceTcpRequestSize> request{};
        asio::read(socket, asio::buffer(request));
        std::this_thread::sleep_for(200ms);
    });

    HighPerformanceTcpWorkers workers({.worker_count = 1});
    ASSERT_TRUE(workers.start().ok());
    HighPerformanceTcpClient client({4096, 128, 100, 30, 1}, &workers);
    std::array<uint8_t, 64> local{};
    Completion completion;
    auto operation = Operation(local.data(), local.size(), 0x1000, 1, 3,
                               HighPerformanceTcpOpcode::kRead, &completion,
                               acceptor.local_endpoint().port());
    std::vector<HighPerformanceTcpWorkers::Command> commands;
    commands.push_back({.worker_id = 0,
                        .run =
                            [&](size_t) mutable {
                                client.enqueueOnOwner(0, std::move(operation));
                            },
                        .cancel = {}});
    ASSERT_TRUE(workers.tryCommitBatch(commands, nullptr, 0, 0, [] {}).ok());
    ASSERT_TRUE(completion.wait());
    EXPECT_EQ(completion.status, TIMEOUT);
    EXPECT_FALSE(completion.protocol_status.has_value());
    EXPECT_TRUE(client.cancelAll().ok());
    EXPECT_TRUE(workers.stop().ok());
    peer.join();
}

TEST(HighPerformanceTcpSocketTest, FragmentedReadBodyCompletesAcrossChunkTail) {
    constexpr size_t kChunk = 1 << 20;
    constexpr size_t kLength = kChunk + 17;
    std::array<uint8_t, kLength> payload{};
    std::array<uint8_t, kLength> local{};
    for (size_t i = 0; i < payload.size(); ++i) payload[i] = i % 251;
    Completion completion;
    asio::io_context peer_io;
    asio::ip::tcp::acceptor acceptor(peer_io, {asio::ip::tcp::v4(), 0});
    HighPerformanceTcpWorkers workers({.worker_count = 1});
    ASSERT_TRUE(workers.start().ok());
    HighPerformanceTcpClient client({2 * kChunk, kChunk, 1000, 1000, 1},
                                    &workers);
    auto operation = Operation(local.data(), local.size(), 0x1000, 1, 41,
                               HighPerformanceTcpOpcode::kRead, &completion,
                               acceptor.local_endpoint().port());
    asio::post(workers.ioContext(0),
               [&client, operation = std::move(operation)]() mutable {
                   client.enqueueOnOwner(0, std::move(operation));
               });

    asio::ip::tcp::socket socket(peer_io);
    acceptor.accept(socket);
    std::array<uint8_t, kHighPerformanceTcpRequestSize> request{};
    asio::read(socket, asio::buffer(request));
    const auto response = EncodeHighPerformanceTcpResponse(
        {HighPerformanceTcpStatus::kOk, 41, kLength});
    asio::write(socket, asio::buffer(response));
    asio::write(socket, asio::buffer(payload.data(), 65533));
    std::this_thread::sleep_for(1ms);
    EXPECT_FALSE(completion.done.load(std::memory_order_acquire));
    asio::write(socket, asio::buffer(payload.data() + 65533, 29));
    std::this_thread::sleep_for(1ms);
    asio::write(socket, asio::buffer(payload.data() + 65562, kLength - 65562));
    const bool completed = completion.wait();
    EXPECT_TRUE(client.cancelAll().ok());
    EXPECT_TRUE(workers.stop().ok());
    ASSERT_TRUE(completed);
    EXPECT_EQ(completion.status, COMPLETED);
    EXPECT_EQ(completion.bytes, kLength);
    EXPECT_FALSE(completion.protocol_status.has_value());
    EXPECT_TRUE(SocketOrderedEqual(local, payload));
}

TEST(HighPerformanceTcpSocketTest,
     TruncatedReadBodyTailFailsAfterValidResponse) {
    constexpr size_t kChunk = 1 << 20;
    constexpr size_t kLength = kChunk + 17;
    std::array<uint8_t, kLength> payload{};
    std::array<uint8_t, kLength> local{};
    payload.fill(0x5a);
    Completion completion;
    asio::io_context peer_io;
    asio::ip::tcp::acceptor acceptor(peer_io, {asio::ip::tcp::v4(), 0});
    HighPerformanceTcpWorkers workers({.worker_count = 1});
    ASSERT_TRUE(workers.start().ok());
    HighPerformanceTcpClient client({2 * kChunk, kChunk, 1000, 1000, 1},
                                    &workers);
    auto operation = Operation(local.data(), local.size(), 0x1000, 1, 42,
                               HighPerformanceTcpOpcode::kRead, &completion,
                               acceptor.local_endpoint().port());
    asio::post(workers.ioContext(0),
               [&client, operation = std::move(operation)]() mutable {
                   client.enqueueOnOwner(0, std::move(operation));
               });

    asio::ip::tcp::socket socket(peer_io);
    acceptor.accept(socket);
    std::array<uint8_t, kHighPerformanceTcpRequestSize> request{};
    asio::read(socket, asio::buffer(request));
    const auto response = EncodeHighPerformanceTcpResponse(
        {HighPerformanceTcpStatus::kOk, 42, kLength});
    asio::write(socket, asio::buffer(response));
    asio::write(socket, asio::buffer(payload.data(), kLength - 1));
    socket.shutdown(asio::ip::tcp::socket::shutdown_send);
    const bool completed = completion.wait();
    EXPECT_TRUE(client.cancelAll().ok());
    EXPECT_TRUE(workers.stop().ok());
    ASSERT_TRUE(completed);
    EXPECT_EQ(completion.status, FAILED);
    EXPECT_EQ(completion.bytes, 0u);
    EXPECT_FALSE(completion.protocol_status.has_value());
}

TEST(HighPerformanceTcpSocketTest,
     StalledReadBodyTailTimesOutAfterValidResponse) {
    constexpr size_t kChunk = 1 << 20;
    constexpr size_t kLength = kChunk + 17;
    std::array<uint8_t, kLength> payload{};
    std::array<uint8_t, kLength> local{};
    payload.fill(0x5a);
    Completion completion;
    asio::io_context peer_io;
    asio::ip::tcp::acceptor acceptor(peer_io, {asio::ip::tcp::v4(), 0});
    HighPerformanceTcpWorkers workers({.worker_count = 1});
    ASSERT_TRUE(workers.start().ok());
    HighPerformanceTcpClient client({2 * kChunk, kChunk, 1000, 100, 1},
                                    &workers);
    auto operation = Operation(local.data(), local.size(), 0x1000, 1, 43,
                               HighPerformanceTcpOpcode::kRead, &completion,
                               acceptor.local_endpoint().port());
    asio::post(workers.ioContext(0),
               [&client, operation = std::move(operation)]() mutable {
                   client.enqueueOnOwner(0, std::move(operation));
               });

    asio::ip::tcp::socket socket(peer_io);
    acceptor.accept(socket);
    std::array<uint8_t, kHighPerformanceTcpRequestSize> request{};
    asio::read(socket, asio::buffer(request));
    const auto response = EncodeHighPerformanceTcpResponse(
        {HighPerformanceTcpStatus::kOk, 43, kLength});
    asio::write(socket, asio::buffer(response));
    asio::write(socket, asio::buffer(payload.data(), kChunk + 7));
    // Leave the peer open without the last ten bytes: this must time out,
    // rather than treating the successful response or first chunk as done.
    const bool completed = completion.wait();
    EXPECT_TRUE(client.cancelAll().ok());
    EXPECT_TRUE(workers.stop().ok());
    ASSERT_TRUE(completed);
    EXPECT_EQ(completion.status, TIMEOUT);
    EXPECT_EQ(completion.bytes, 0u);
    EXPECT_FALSE(completion.protocol_status.has_value());
}

// The body still has to arrive whole, across fragments and the chunk tail,
// before the server answers.
TEST(HighPerformanceTcpSocketTest,
     FragmentedWriteBodyCompletesAcrossChunkTail) {
    constexpr size_t kChunk = 1 << 20;
    constexpr size_t kLength = kChunk + 17;
    std::atomic<uint64_t> received_bytes{0};
    std::array<uint8_t, kLength> remote{};
    Runtime runtime(/*max_connections=*/16, /*timeout_ms=*/1000,
                    /*idle_timeout_ms=*/60000, kChunk);
    runtime.server.setWriteBodyBytesCounterForTest(&received_bytes);
    runtime.start();
    std::array<uint8_t, kLength> payload{};
    for (size_t i = 0; i < payload.size(); ++i) payload[i] = i % 251;
    uint64_t registration = 0;
    ASSERT_TRUE(runtime.registry
                    .add(reinterpret_cast<uint64_t>(remote.data()),
                         remote.size(), kGlobalReadWrite, &registration)
                    .ok());

    asio::io_context io;
    asio::ip::tcp::socket socket(io);
    socket.connect({asio::ip::make_address("127.0.0.1"), runtime.port});
    socket.set_option(asio::ip::tcp::no_delay(true));
    const auto request = EncodeHighPerformanceTcpRequest(
        {HighPerformanceTcpOpcode::kWrite, 51, registration,
         reinterpret_cast<uint64_t>(remote.data()), kLength});
    constexpr size_t kPerCallCap = 256 << 10;
    constexpr size_t kFirstFragment = 65533;
    constexpr size_t kSecondFragment = kPerCallCap - 3 - kFirstFragment;
    constexpr size_t kThirdFragment = 29;
    constexpr size_t kPrefixTotal =
        kFirstFragment + kSecondFragment + kThirdFragment;

    asio::write(socket, asio::buffer(request));
    asio::write(socket, asio::buffer(payload.data(), kFirstFragment));
    ASSERT_TRUE(WaitUntil([&] {
        return received_bytes.load(std::memory_order_acquire) >= kFirstFragment;
    }));
    EXPECT_EQ(received_bytes.load(std::memory_order_acquire), kFirstFragment);

    asio::write(socket,
                asio::buffer(payload.data() + kFirstFragment, kSecondFragment));
    ASSERT_TRUE(WaitUntil([&] {
        return received_bytes.load(std::memory_order_acquire) >=
               kFirstFragment + kSecondFragment;
    }));
    EXPECT_EQ(received_bytes.load(std::memory_order_acquire),
              kFirstFragment + kSecondFragment);

    asio::write(socket,
                asio::buffer(payload.data() + kFirstFragment + kSecondFragment,
                             kThirdFragment));
    ASSERT_TRUE(WaitUntil([&] {
        return received_bytes.load(std::memory_order_acquire) >= kPrefixTotal;
    }));
    EXPECT_EQ(received_bytes.load(std::memory_order_acquire), kPrefixTotal);

    asio::write(socket, asio::buffer(payload.data() + kPrefixTotal,
                                     kLength - kPrefixTotal));

    std::array<uint8_t, kHighPerformanceTcpResponseSize> response_bytes{};
    ASSERT_EQ(asio::read(socket, asio::buffer(response_bytes)),
              response_bytes.size());
    HighPerformanceTcpResponseFrame response;
    ASSERT_TRUE(DecodeHighPerformanceTcpResponse(
                    response_bytes.data(), response_bytes.size(), &response)
                    .ok());
    EXPECT_EQ(received_bytes.load(std::memory_order_acquire), kLength);
    EXPECT_EQ(response.status, HighPerformanceTcpStatus::kOk);
    EXPECT_EQ(response.request_id, 51u);
    EXPECT_EQ(response.committed_bytes, kLength);
    EXPECT_TRUE(SocketOrderedEqual(remote, payload));
}

TEST(HighPerformanceTcpSocketTest,
     TruncatedWriteBodyTailClosesWithoutResponse) {
    constexpr size_t kChunk = 1 << 20;
    constexpr size_t kLength = kChunk + 17;
    Runtime runtime(/*max_connections=*/16, /*timeout_ms=*/1000,
                    /*idle_timeout_ms=*/60000, kChunk);
    runtime.start();
    std::array<uint8_t, kLength> remote{};
    std::array<uint8_t, kLength> payload{};
    payload.fill(0x5a);
    uint64_t registration = 0;
    ASSERT_TRUE(runtime.registry
                    .add(reinterpret_cast<uint64_t>(remote.data()),
                         remote.size(), kGlobalReadWrite, &registration)
                    .ok());

    asio::io_context io;
    asio::ip::tcp::socket socket(io);
    socket.connect({asio::ip::make_address("127.0.0.1"), runtime.port});
    const auto request = EncodeHighPerformanceTcpRequest(
        {HighPerformanceTcpOpcode::kWrite, 52, registration,
         reinterpret_cast<uint64_t>(remote.data()), kLength});
    asio::write(socket, asio::buffer(request));
    asio::write(socket, asio::buffer(payload.data(), kLength - 1));
    socket.shutdown(asio::ip::tcp::socket::shutdown_send);

    ASSERT_TRUE(
        WaitUntil([&] { return runtime.server.activeSessionsForTest() == 0; }));
    std::array<uint8_t, kHighPerformanceTcpResponseSize> response_bytes{};
    std::error_code error;
    EXPECT_EQ(asio::read(socket, asio::buffer(response_bytes), error), 0u);
    EXPECT_TRUE(error);
}

TEST(HighPerformanceTcpSocketTest,
     StalledWriteBodyTailTimesOutWithoutResponse) {
    constexpr size_t kChunk = 1 << 20;
    constexpr size_t kLength = kChunk + 17;
    Runtime runtime(/*max_connections=*/16, /*timeout_ms=*/100,
                    /*idle_timeout_ms=*/60000, kChunk);
    runtime.start();
    std::array<uint8_t, kLength> remote{};
    std::array<uint8_t, kLength> payload{};
    payload.fill(0x5a);
    uint64_t registration = 0;
    ASSERT_TRUE(runtime.registry
                    .add(reinterpret_cast<uint64_t>(remote.data()),
                         remote.size(), kGlobalReadWrite, &registration)
                    .ok());

    asio::io_context io;
    asio::ip::tcp::socket socket(io);
    socket.connect({asio::ip::make_address("127.0.0.1"), runtime.port});
    const auto request = EncodeHighPerformanceTcpRequest(
        {HighPerformanceTcpOpcode::kWrite, 53, registration,
         reinterpret_cast<uint64_t>(remote.data()), kLength});
    asio::write(socket, asio::buffer(request));
    asio::write(socket, asio::buffer(payload.data(), kChunk + 7));

    // The peer stays open without the last ten bytes: the session must time
    // out rather than treat the first chunk as the whole body.
    ASSERT_TRUE(
        WaitUntil([&] { return runtime.server.activeSessionsForTest() == 1; }));
    ASSERT_TRUE(
        WaitUntil([&] { return runtime.server.activeSessionsForTest() == 0; }));
    std::array<uint8_t, kHighPerformanceTcpResponseSize> response_bytes{};
    std::error_code error;
    EXPECT_EQ(asio::read(socket, asio::buffer(response_bytes), error), 0u);
    EXPECT_TRUE(error);
}

TEST(HighPerformanceTcpSocketTest, ClientBindsConfiguredSourceAddress) {
    asio::io_context peer_io;
    asio::ip::tcp::acceptor acceptor(peer_io,
                                     {asio::ip::make_address("127.0.0.1"), 0});
    std::string peer_address;
    std::thread peer([&] {
        asio::ip::tcp::socket socket(peer_io);
        acceptor.accept(socket);
        peer_address = socket.remote_endpoint().address().to_string();
        std::array<uint8_t, kHighPerformanceTcpRequestSize> request{};
        asio::read(socket, asio::buffer(request));
        const auto response = EncodeHighPerformanceTcpResponse(
            {HighPerformanceTcpStatus::kOk, 4, 1});
        asio::write(socket, asio::buffer(response));
        const uint8_t payload = 0x5a;
        asio::write(socket, asio::buffer(&payload, 1));
    });

    HighPerformanceTcpWorkers workers({.worker_count = 1});
    ASSERT_TRUE(workers.start().ok());
    HighPerformanceTcpClient client({4096, 128, 1000, 1000, 1}, &workers);
    std::array<uint8_t, 1> local{};
    Completion completion;
    auto operation = Operation(local.data(), local.size(), 0x1000, 1, 4,
                               HighPerformanceTcpOpcode::kRead, &completion,
                               acceptor.local_endpoint().port());
    operation.local_host = "127.0.0.2";
    std::vector<HighPerformanceTcpWorkers::Command> commands;
    commands.push_back({.worker_id = 0,
                        .run =
                            [&](size_t) mutable {
                                client.enqueueOnOwner(0, std::move(operation));
                            },
                        .cancel = {}});
    ASSERT_TRUE(workers.tryCommitBatch(commands, nullptr, 0, 0, [] {}).ok());
    ASSERT_TRUE(completion.wait());
    EXPECT_EQ(completion.status, COMPLETED);
    EXPECT_EQ(local[0], 0x5a);
    EXPECT_TRUE(client.cancelAll().ok());
    EXPECT_TRUE(workers.stop().ok());
    peer.join();
    EXPECT_EQ(peer_address, "127.0.0.2");
}

TEST(HighPerformanceTcpSocketTest,
     WriteWithoutCompletionAckMarksRemoteOutcomeUnknown) {
    asio::io_context peer_io;
    asio::ip::tcp::acceptor acceptor(peer_io, {asio::ip::tcp::v4(), 0});
    std::thread peer([&] {
        asio::ip::tcp::socket socket(peer_io);
        acceptor.accept(socket);
        std::array<uint8_t, kHighPerformanceTcpRequestSize> request{};
        std::array<uint8_t, 64> body{};
        asio::read(socket, asio::buffer(request));
        asio::read(socket, asio::buffer(body));
        socket.close();  // The payload arrived, but no completion ACK did.
    });

    HighPerformanceTcpWorkers workers({.worker_count = 1});
    ASSERT_TRUE(workers.start().ok());
    HighPerformanceTcpClient client({4096, 128, 100, 100, 1}, &workers);
    std::array<uint8_t, 64> local{};
    Completion completion;
    auto operation = Operation(local.data(), local.size(), 0x1000, 1, 31,
                               HighPerformanceTcpOpcode::kWrite, &completion,
                               acceptor.local_endpoint().port());
    std::vector<HighPerformanceTcpWorkers::Command> commands;
    commands.push_back({.worker_id = 0,
                        .run =
                            [&](size_t) mutable {
                                client.enqueueOnOwner(0, std::move(operation));
                            },
                        .cancel = {}});
    ASSERT_TRUE(workers.tryCommitBatch(commands, nullptr, 0, 0, [] {}).ok());
    ASSERT_TRUE(completion.wait());
    EXPECT_EQ(completion.status, FAILED);
    EXPECT_EQ(completion.protocol_status,
              HighPerformanceTcpStatus::kInternalError);
    EXPECT_TRUE(client.cancelAll().ok());
    EXPECT_TRUE(workers.stop().ok());
    peer.join();
}

TEST(HighPerformanceTcpSocketTest, EmptyAndPartialHeadersReleaseSlot) {
    Runtime runtime(/*max_connections=*/1, /*timeout_ms=*/100);
    runtime.start();
    asio::io_context io;
    {
        asio::ip::tcp::socket socket(io);
        socket.connect({asio::ip::make_address("127.0.0.1"), runtime.port});
        ASSERT_TRUE(WaitUntil(
            [&] { return runtime.server.activeSessionsForTest() == 1; }));
        ASSERT_TRUE(WaitUntil(
            [&] { return runtime.server.activeSessionsForTest() == 0; }));
    }
    {
        asio::ip::tcp::socket socket(io);
        socket.connect({asio::ip::make_address("127.0.0.1"), runtime.port});
        const uint8_t byte = 0;
        asio::write(socket, asio::buffer(&byte, 1));
        ASSERT_TRUE(WaitUntil(
            [&] { return runtime.server.activeSessionsForTest() == 1; }));
        ASSERT_TRUE(WaitUntil(
            [&] { return runtime.server.activeSessionsForTest() == 0; }));
    }

    std::array<uint8_t, 8> remote{};
    std::array<uint8_t, 8> local{};
    uint64_t registration = 0;
    ASSERT_TRUE(runtime.registry
                    .add(reinterpret_cast<uint64_t>(remote.data()),
                         remote.size(), kGlobalReadOnly, &registration)
                    .ok());
    Completion completion;
    ASSERT_TRUE(
        runtime
            .submit(Operation(local.data(), local.size(),
                              reinterpret_cast<uint64_t>(remote.data()),
                              registration, 4, HighPerformanceTcpOpcode::kRead,
                              &completion, runtime.port))
            .ok());
    ASSERT_TRUE(completion.wait());
    EXPECT_EQ(completion.status, COMPLETED);
}

TEST(HighPerformanceTcpSocketTest, ClosedSessionsAreReaped) {
    Runtime runtime(/*max_connections=*/2);
    runtime.start();
    for (int i = 0; i < 8; ++i) {
        asio::io_context io;
        asio::ip::tcp::socket socket(io);
        socket.connect({asio::ip::make_address("127.0.0.1"), runtime.port});
        ASSERT_TRUE(WaitUntil(
            [&] { return runtime.server.activeSessionsForTest() == 1; }));
        socket.close();
        ASSERT_TRUE(WaitUntil(
            [&] { return runtime.server.activeSessionsForTest() == 0; }));
    }
}

}  // namespace
}  // namespace mooncake::tent
