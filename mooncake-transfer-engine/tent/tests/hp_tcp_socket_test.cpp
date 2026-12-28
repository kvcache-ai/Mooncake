// Copyright 2026 KVCache.AI
#include <gtest/gtest.h>

#include <asio.hpp>

#include <array>
#include <atomic>
#include <chrono>
#include <future>
#include <optional>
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
                     uint64_t idle_timeout_ms = 60000)
        : workers({.worker_count = 2}),
          client({.max_transfer_bytes = 1 << 20,
                  .chunk_size = 128,
                  .connect_timeout_ms = 500,
                  .progress_timeout_ms = timeout_ms,
                  .connections_per_peer = 2,
                  .idle_connection_timeout_ms = idle_timeout_ms},
                 &workers),
          server({.bind_address = "127.0.0.1",
                  .port = 0,
                  .max_transfer_bytes = 1 << 20,
                  .chunk_size = 128,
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

TEST(HighPerformanceTcpSocketTest, CoalescedSingleAndMultiChunkWriteRead) {
    constexpr size_t kMaxLen = 400;
    std::array<uint8_t, kMaxLen> remote{};
    std::array<uint8_t, kMaxLen> source{};
    std::array<uint8_t, kMaxLen> destination{};
    Runtime runtime(/*max_connections=*/4, /*timeout_ms=*/500);
    runtime.start();
    uint64_t registration = 0;
    ASSERT_TRUE(runtime.registry
                    .add(reinterpret_cast<uint64_t>(remote.data()),
                         remote.size(), kGlobalReadWrite, &registration)
                    .ok());

    // Runtime uses chunk_size = 128, so these cover below-chunk (single
    // gathered write), exact-chunk, and multi-chunk continuation paths on one
    // persistent connection.
    uint64_t request_id = 100;
    for (const size_t length : {size_t{64}, size_t{128}, size_t{400}}) {
        for (size_t i = 0; i < length; ++i) {
            source[i] = static_cast<uint8_t>((i * 31 + length) & 0xffU);
        }
        destination.fill(0);

        Completion write;
        ASSERT_TRUE(
            runtime
                .submit(Operation(source.data(), length,
                                  reinterpret_cast<uint64_t>(remote.data()),
                                  registration, request_id++,
                                  HighPerformanceTcpOpcode::kWrite, &write,
                                  runtime.port))
                .ok());
        ASSERT_TRUE(write.wait());
        ASSERT_EQ(write.status, COMPLETED);
        EXPECT_EQ(write.bytes, length);

        Completion read;
        ASSERT_TRUE(
            runtime
                .submit(Operation(destination.data(), length,
                                  reinterpret_cast<uint64_t>(remote.data()),
                                  registration, request_id++,
                                  HighPerformanceTcpOpcode::kRead, &read,
                                  runtime.port))
                .ok());
        ASSERT_TRUE(read.wait());
        ASSERT_EQ(read.status, COMPLETED);
        EXPECT_EQ(read.bytes, length);
        for (size_t i = 0; i < length; ++i) {
            ASSERT_EQ(destination[i], source[i])
                << "mismatch at offset " << i << " for length " << length;
        }
    }
    EXPECT_EQ(runtime.client.connectionsCreatedForTest(), 1u);
}

TEST(HighPerformanceTcpSocketTest,
     ReusedConnectionProgressTimeoutFiresOnClient) {
    constexpr size_t kPayloadSize = 64;
    std::array<uint8_t, kPayloadSize> local{};
    local.fill(0x3c);
    HighPerformanceTcpWorkers workers({.worker_count = 1});
    ASSERT_TRUE(workers.start().ok());
    HighPerformanceTcpClient client({.max_transfer_bytes = 4096,
                                     .chunk_size = 128,
                                     .connect_timeout_ms = 500,
                                     .progress_timeout_ms = 150,
                                     .connections_per_peer = 1,
                                     .idle_connection_timeout_ms = 60000},
                                    &workers);

    asio::io_context peer_io;
    asio::ip::tcp::acceptor acceptor(peer_io, {asio::ip::tcp::v4(), 0});
    std::promise<void> release_peer;
    auto peer_done = release_peer.get_future();
    std::thread peer([&] {
        asio::ip::tcp::socket socket(peer_io);
        acceptor.accept(socket);
        // Request 1: read full request+body and reply immediately.
        std::array<uint8_t, kHighPerformanceTcpRequestSize> req1{};
        std::array<uint8_t, kPayloadSize> body1{};
        asio::read(socket, asio::buffer(req1));
        asio::read(socket, asio::buffer(body1));
        const auto resp1 = EncodeHighPerformanceTcpResponse(
            {HighPerformanceTcpStatus::kOk, 61, kPayloadSize});
        asio::write(socket, asio::buffer(resp1));

        // Request 2: consume the request+body, then stall without an ACK.
        std::array<uint8_t, kHighPerformanceTcpRequestSize> req2{};
        std::array<uint8_t, kPayloadSize> body2{};
        std::error_code ec;
        asio::read(socket, asio::buffer(req2), ec);
        asio::read(socket, asio::buffer(body2), ec);
        peer_done.wait_for(2s);
    });

    Completion first;
    auto op1 = Operation(local.data(), local.size(), 0x1000, 1, 61,
                         HighPerformanceTcpOpcode::kWrite, &first,
                         acceptor.local_endpoint().port());
    asio::post(workers.ioContext(0), [&client, op1 = std::move(op1)]() mutable {
        client.enqueueOnOwner(0, std::move(op1));
    });
    const bool first_completed = first.wait();

    // Pause before request 2 so the timer armed for request 1 expires while
    // request 2 is waiting for its ACK and must be re-armed to request 2's
    // deadline.
    bool second_completed = false;
    int64_t elapsed_ms = 0;
    Completion second;
    if (first_completed && first.status == COMPLETED) {
        std::this_thread::sleep_for(60ms);
        const auto start_second = std::chrono::steady_clock::now();
        auto op2 = Operation(local.data(), local.size(), 0x1000, 1, 62,
                             HighPerformanceTcpOpcode::kWrite, &second,
                             acceptor.local_endpoint().port());
        asio::post(workers.ioContext(0),
                   [&client, op2 = std::move(op2)]() mutable {
                       client.enqueueOnOwner(0, std::move(op2));
                   });
        second_completed = second.wait();
        elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                         std::chrono::steady_clock::now() - start_second)
                         .count();
    }
    release_peer.set_value();
    EXPECT_TRUE(client.cancelAll().ok());
    EXPECT_TRUE(workers.stop().ok());
    peer.join();

    ASSERT_TRUE(first_completed);
    ASSERT_EQ(first.status, COMPLETED);
    ASSERT_TRUE(second_completed);
    EXPECT_EQ(second.status, TIMEOUT);
    EXPECT_GE(elapsed_ms, 120);
    EXPECT_EQ(client.connectionsCreatedForTest(), 1u);
}

TEST(HighPerformanceTcpSocketTest,
     ReusedServerSessionPartialHeaderTimesOutAfterIdlePeriod) {
    std::array<uint8_t, 16> remote{};
    std::array<uint8_t, 16> payload{};
    payload.fill(0x7e);
    Runtime runtime(/*max_connections=*/1, /*timeout_ms=*/150);
    runtime.start();
    uint64_t registration = 0;
    ASSERT_TRUE(runtime.registry
                    .add(reinterpret_cast<uint64_t>(remote.data()),
                         remote.size(), kGlobalReadWrite, &registration)
                    .ok());

    asio::io_context io;
    asio::ip::tcp::socket socket(io);
    socket.connect({asio::ip::make_address("127.0.0.1"), runtime.port});
    const auto req = EncodeHighPerformanceTcpRequest(
        {HighPerformanceTcpOpcode::kWrite, 71, registration,
         reinterpret_cast<uint64_t>(remote.data()), payload.size()});
    asio::write(socket, asio::buffer(req));
    asio::write(socket, asio::buffer(payload));

    std::array<uint8_t, kHighPerformanceTcpResponseSize> resp_bytes{};
    ASSERT_EQ(asio::read(socket, asio::buffer(resp_bytes)), resp_bytes.size());
    HighPerformanceTcpResponseFrame resp;
    ASSERT_TRUE(DecodeHighPerformanceTcpResponse(resp_bytes.data(),
                                                 resp_bytes.size(), &resp)
                    .ok());
    ASSERT_EQ(resp.status, HighPerformanceTcpStatus::kOk);

    // Let the timer from request 1 expire while the session is idle; the idle
    // session must stay open.
    std::this_thread::sleep_for(250ms);
    ASSERT_EQ(runtime.server.activeSessionsForTest(), 1u);

    // A partial second header must re-arm the progress timeout and close the
    // stalled session.
    const uint8_t partial_byte = 0x01;
    asio::write(socket, asio::buffer(&partial_byte, 1));
    EXPECT_TRUE(
        WaitUntil([&] { return runtime.server.activeSessionsForTest() == 0; }));
}

}  // namespace
}  // namespace mooncake::tent
