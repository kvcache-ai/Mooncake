#include <glog/logging.h>
#include <gtest/gtest.h>

#include <fcntl.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <future>
#include <limits>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "config.h"
#include "transfer_engine.h"
#include "client/shm_helper.h"
#include "client/p2p_client_config_builder.h"

#define private public
#include "client/p2p_client_service.h"
#undef private

#include "real_client_test_helper.h"
#include "client/p2p_dummy_client.h"
#include "client/p2p_uds_transport.h"
#include "environ.h"
#include "test_p2p_server_helpers.h"

namespace mooncake::testing {
namespace {

class ScopedMaxMrSize {
   public:
    explicit ScopedMaxMrSize(size_t value)
        : original_(globalConfig().max_mr_size) {
        globalConfig().max_mr_size = value;
    }
    ~ScopedMaxMrSize() { globalConfig().max_mr_size = original_; }

   private:
    uint64_t original_;
};

void BorrowTcpEngine(ClientConfig& config) {
    auto engine = std::make_shared<TransferEngine>();
    ASSERT_EQ(engine->init("P2PHANDSHAKE", "127.0.0.1:0", "", 0, "tcp"), 0);
    if (!engine->isUsingTent()) {
        ASSERT_NE(engine->installTransport("tcp", nullptr), nullptr);
    }
    config.local_hostname = engine->getLocalIpAndPort();
    config.transfer_engine = std::move(engine);
}

void ExpectRegistration(TransferEngine& engine, void* addr, size_t length) {
    std::vector<SegmentBufferInfo> buffers;
    ASSERT_EQ(engine.getSegmentBuffers(LOCAL_SEGMENT_ID, buffers), 0);
    const auto it = std::find_if(
        buffers.begin(), buffers.end(), [addr](const auto& buffer) {
            return buffer.addr == reinterpret_cast<uintptr_t>(addr);
        });
    if (length == 0) {
        EXPECT_TRUE(it == buffers.end());
    } else {
        ASSERT_TRUE(it != buffers.end());
        EXPECT_EQ(it->length, length);
    }
}

void ExpectFdConsumed(int fd, const struct stat& original) {
    struct stat after{};
    if (fstat(fd, &after) != 0) {
        const int error = errno;
        if (error != EBADF) {
            LOG(ERROR) << "Cannot inspect consumed SHM descriptor: "
                       << strerror(error);
        }
        EXPECT_EQ(error, EBADF);
        return;
    }
    // A background thread may reuse the descriptor number after close().
    const bool original_still_open =
        after.st_dev == original.st_dev && after.st_ino == original.st_ino;
    EXPECT_FALSE(original_still_open);
    if (original_still_open && close(fd) != 0) {
        LOG(ERROR) << "Cannot close leaked SHM test descriptor: "
                   << strerror(errno);
    }
}

class SharedFile {
   public:
    void init() {
        file_.reset(std::tmpfile());
        ASSERT_NE(file_, nullptr);
        ASSERT_EQ(ftruncate(fileno(file_.get()), TEST_SIZE), 0);
        data = mmap(nullptr, TEST_SIZE, PROT_READ | PROT_WRITE, MAP_SHARED,
                    fileno(file_.get()), 0);
        ASSERT_NE(data, MAP_FAILED);
        std::memset(data, 0x5a, TEST_SIZE);
    }
    ~SharedFile() {
        if (data != MAP_FAILED) EXPECT_EQ(munmap(data, TEST_SIZE), 0);
    }
    int fd() const { return fileno(file_.get()); }
    static constexpr size_t TEST_SIZE = 4096;
    void* data = MAP_FAILED;

   private:
    std::unique_ptr<std::FILE, decltype(&std::fclose)> file_{nullptr,
                                                             std::fclose};
};

struct Socket {
    explicit Socket(int value) : fd(value) {}
    ~Socket() {
        if (fd >= 0 && close(fd) != 0) {
            LOG(ERROR) << "Cannot close deployment test socket: "
                       << strerror(errno);
        }
    }
    int fd;
};

TEST(P2PUdsTransportTest, TransfersOneDescriptorAndPreservesIntegerStatus) {
    int sockets[2], pipe_fds[2];
    ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);
    p2p_uds::Connection dummy(sockets[0]), real(sockets[1]);
    ASSERT_EQ(pipe2(pipe_fds, O_CLOEXEC | O_NONBLOCK), 0);
    Socket reader(pipe_fds[0]), writer(pipe_fds[1]);
    ShmRegisterRequest sent{1, 2, 0x100000, 4096, true}, received{};
    ASSERT_TRUE(dummy.send_registration(writer.fd, sent));
    Socket transferred(real.receive_registration(received));
    ASSERT_GE(transferred.fd, 0);
    EXPECT_NE(transferred.fd, writer.fd);
    EXPECT_EQ(received.client_id_first, sent.client_id_first);
    EXPECT_EQ(received.client_id_second, sent.client_id_second);
    EXPECT_EQ(received.dummy_base_addr, sent.dummy_base_addr);
    EXPECT_EQ(received.shm_size, sent.shm_size);
    EXPECT_EQ(received.is_local_buffer, sent.is_local_buffer);
    ASSERT_EQ(write(transferred.fd, "a", 1), 1);
    ASSERT_EQ(write(writer.fd, "b", 1), 1);
    char bytes[2];
    ASSERT_EQ(read(reader.fd, bytes, sizeof(bytes)), 2);
    EXPECT_EQ(std::string(bytes, 2), "ab");

    real.send_status(-37);
    int status = 0;
    ASSERT_TRUE(dummy.receive_status(status));
    EXPECT_EQ(status, -37);
    auto moved = std::move(real);
    EXPECT_EQ(real.fd(), -1);
    moved.close();
    EXPECT_EQ(moved.fd(), -1);
    moved.close();
    EXPECT_FALSE(dummy.send_registration(writer.fd, sent));
}

void CheckRejectedRegistration(size_t length, size_t rights, int socket_type) {
    SCOPED_TRACE(::testing::Message()
                 << "bytes=" << length << " fds=" << rights);
    int sockets[2], pipe_fds[2];
    ASSERT_EQ(socketpair(AF_UNIX, socket_type, 0, sockets), 0);
    Socket sender(sockets[0]);
    p2p_uds::Connection receiver(sockets[1]);
    ASSERT_EQ(pipe2(pipe_fds, O_CLOEXEC | O_NONBLOCK), 0);
    Socket reader(pipe_fds[0]), writer(pipe_fds[1]);
    char payload[sizeof(ShmRegisterRequest) + 1]{};
    ASSERT_LE(length, sizeof(payload));
    iovec iov{payload, length};
    msghdr message{};
    message.msg_iov = &iov;
    message.msg_iovlen = 1;
    int fds[] = {writer.fd, writer.fd, writer.fd};
    ASSERT_LE(rights, sizeof(fds) / sizeof(int));
    alignas(cmsghdr) char control[CMSG_SPACE(sizeof(fds))]{};
    if (rights > 0) {
        const size_t bytes = rights * sizeof(int);
        message.msg_control = control;
        message.msg_controllen = CMSG_SPACE(bytes);
        auto* header = CMSG_FIRSTHDR(&message);
        header->cmsg_level = SOL_SOCKET;
        header->cmsg_type = SCM_RIGHTS;
        header->cmsg_len = CMSG_LEN(bytes);
        std::memcpy(CMSG_DATA(header), fds, bytes);
    }
    ASSERT_EQ(sendmsg(sender.fd, &message, MSG_NOSIGNAL), length);
    ASSERT_EQ(close(std::exchange(writer.fd, -1)), 0);
    // Keep the sender connected. A short request must not wait for EOF.
    ShmRegisterRequest request{};
    Socket unexpected(receiver.receive_registration(request));
    EXPECT_EQ(unexpected.fd, -1);
    // Any leaked copy of the write end would give EAGAIN instead of EOF.
    char byte;
    EXPECT_EQ(read(reader.fd, &byte, 1), 0);
}

TEST(P2PUdsTransportTest, RejectsInvalidFramesAndClosesAllDeliveredRights) {
    constexpr size_t REQUEST_SIZE = sizeof(ShmRegisterRequest);
    CheckRejectedRegistration(REQUEST_SIZE, 0, SOCK_STREAM);
    CheckRejectedRegistration(REQUEST_SIZE - 1, 1, SOCK_STREAM);
    CheckRejectedRegistration(REQUEST_SIZE, 2, SOCK_STREAM);
    CheckRejectedRegistration(REQUEST_SIZE, 3, SOCK_STREAM);  // MSG_CTRUNC
    CheckRejectedRegistration(REQUEST_SIZE + 1, 1,
                              SOCK_SEQPACKET);  // MSG_TRUNC
}

TEST(P2PUdsTransportTest, AccumulatesStatusButRejectsEarlyEof) {
    int sockets[2];
    // Force distinct reads for the two parts of the first acknowledgement.
    ASSERT_EQ(socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sockets), 0);
    p2p_uds::Connection dummy(sockets[0]), real(sockets[1]);
    const int status = -1234;
    const auto* bytes = reinterpret_cast<const char*>(&status);
    ASSERT_EQ(send(real.fd(), bytes, 1, MSG_NOSIGNAL), 1);
    ASSERT_EQ(send(real.fd(), bytes + 1, sizeof(status) - 1, MSG_NOSIGNAL),
              sizeof(status) - 1);
    ASSERT_EQ(send(real.fd(), bytes, 1, MSG_NOSIGNAL), 1);
    real.close();
    int received = 0;
    ASSERT_TRUE(dummy.receive_status(received));
    EXPECT_EQ(received, status);
    EXPECT_FALSE(dummy.receive_status(received));
}

TEST(P2PUdsTransportTest, ResolvesOnlyPositiveListenBacklogs) {
    MapEnvironSource source;
    const Environ env(source);
    EXPECT_EQ(p2p_uds::ListenBacklog(env), 128);
    for (const auto* value : {"", "0", "-1", "8junk", "2147483648"}) {
        source.Set("MOONCAKE_UDS_LISTEN_BACKLOG", value);
        EXPECT_EQ(p2p_uds::ListenBacklog(env), 128) << value;
    }
    source.Set("MOONCAKE_UDS_LISTEN_BACKLOG", "7");
    EXPECT_EQ(p2p_uds::ListenBacklog(env), 7);
}

TEST(P2PUdsTransportTest, RetriesInterruptedRegistrationAndStatusReads) {
    using namespace std::chrono_literals;
    int sockets[2];
    ASSERT_EQ(socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sockets), 0);
    p2p_uds::Connection sender(sockets[0]), receiver(sockets[1]);
    Socket file(open("/dev/null", O_RDONLY | O_CLOEXEC));
    ASSERT_GE(file.fd, 0);
    const timeval timeout{2, 0};
    ASSERT_EQ(setsockopt(receiver.fd(), SOL_SOCKET, SO_RCVTIMEO, &timeout,
                         sizeof(timeout)),
              0);

    // Interrupt the blocking reads without SA_RESTART. Keep the target
    // thread alive until the last signal has been sent.
    static std::atomic_flag interrupted{};
    struct sigaction action{}, previous{};
    action.sa_handler = [](int) { interrupted.test_and_set(); };
    sigemptyset(&action.sa_mask);
    ASSERT_EQ(sigaction(SIGURG, &action, &previous), 0);
    sigset_t mask, original;
    sigemptyset(&mask);
    sigaddset(&mask, SIGURG);
    const int unblocked = pthread_sigmask(SIG_UNBLOCK, &mask, &original);
    if (unblocked != 0) {
        EXPECT_EQ(sigaction(SIGURG, &previous, nullptr), 0);
        FAIL() << "Cannot unblock SIGURG: " << strerror(unblocked);
    }
    const auto target = pthread_self();
    auto interrupt_read = [target](auto read, auto write) {
        interrupted.clear();
        std::jthread writer([&] {
            std::this_thread::sleep_for(20ms);
            EXPECT_EQ(pthread_kill(target, SIGURG), 0);
            std::this_thread::sleep_for(20ms);
            write();
        });
        read();
        writer.join();
        EXPECT_TRUE(interrupted.test());
    };
    interrupt_read(
        [&] {
            ShmRegisterRequest request{};
            Socket received(receiver.receive_registration(request));
            EXPECT_GE(received.fd, 0);
        },
        [&] {
            ShmRegisterRequest request{};
            EXPECT_TRUE(sender.send_registration(file.fd, request));
        });
    interrupt_read(
        [&] {
            int status = 0;
            EXPECT_TRUE(receiver.receive_status(status));
            EXPECT_EQ(status, -9);
        },
        [&] { sender.send_status(-9); });
    EXPECT_EQ(pthread_sigmask(SIG_SETMASK, &original, nullptr), 0);
    EXPECT_EQ(sigaction(SIGURG, &previous, nullptr), 0);
}

TEST(P2PUdsTransportTest, ReceiveTimeoutLetsNextRegistrationProceed) {
    using namespace std::chrono_literals;
    const auto name = "ipc_recv_timeout_" + std::to_string(getpid());
    p2p_uds::Acceptor server;
    ASSERT_TRUE(server.start(name, 2, [](const p2p_uds::Connection& peer) {
        ShmRegisterRequest request{};
        Socket received(peer.receive_registration(request));
        peer.send_status(received.fd < 0 ? -1 : 0);
    }));
    const auto start = std::chrono::steady_clock::now();
    auto idle = p2p_uds::Connect(name);
    ASSERT_GE(idle.fd(), 0);
    auto next = p2p_uds::Connect(name);
    ASSERT_GE(next.fd(), 0);
    Socket file(open("/dev/null", O_RDONLY | O_CLOEXEC));
    ASSERT_GE(file.fd, 0);
    ShmRegisterRequest request{};
    ASSERT_TRUE(next.send_registration(file.fd, request));
    pollfd watch{next.fd(), POLLIN, 0};
    ASSERT_EQ(poll(&watch, 1, 10000), 1);
    EXPECT_GE(std::chrono::steady_clock::now() - start, 4s);
    int status = 0;
    ASSERT_TRUE(idle.receive_status(status));
    EXPECT_EQ(status, -1);
    ASSERT_TRUE(next.receive_status(status));
    EXPECT_EQ(status, 0);
    EXPECT_TRUE(server.stop());
}

TEST(P2PUdsTransportTest, StopWakesPublishedConnectionAndReleasesListener) {
    using namespace std::chrono_literals;
    const auto name = "ipc_recv_stop_" + std::to_string(getpid());
    std::promise<void> entered;
    p2p_uds::Acceptor server;
    auto handler = [&](const p2p_uds::Connection& connection) {
        timeval timeout{};
        socklen_t len = sizeof(timeout);
        EXPECT_EQ(getsockopt(connection.fd(), SOL_SOCKET, SO_RCVTIMEO, &timeout,
                             &len),
                  0);
        EXPECT_EQ(timeout.tv_sec, 5);
        EXPECT_EQ(timeout.tv_usec, 0);
        entered.set_value();
        ShmRegisterRequest request{};
        Socket received(connection.receive_registration(request));
        EXPECT_EQ(received.fd, -1);
    };
    ASSERT_TRUE(server.start(name, 1, handler));
    auto peer = p2p_uds::Connect(name);
    ASSERT_GE(peer.fd(), 0);
    ASSERT_EQ(entered.get_future().wait_for(2s), std::future_status::ready);
    for (int option : {SO_SNDTIMEO, SO_RCVTIMEO}) {
        timeval timeout{};
        socklen_t len = sizeof(timeout);
        ASSERT_EQ(getsockopt(peer.fd(), SOL_SOCKET, option, &timeout, &len), 0);
        EXPECT_EQ(timeout.tv_sec, 0);
        EXPECT_EQ(timeout.tv_usec, 0);
    }
    auto stop = std::async(std::launch::async, [&] { return server.stop(); });
    const auto result = stop.wait_for(2s);
    EXPECT_EQ(result, std::future_status::ready);
    if (result != std::future_status::ready) peer.close();
    EXPECT_TRUE(stop.get());
    EXPECT_FALSE(server.joinable());
    EXPECT_FALSE(server.running());
    EXPECT_TRUE(server.stop());
    ASSERT_TRUE(server.start(name, 1, handler));
    EXPECT_TRUE(server.stop());
}

TEST(P2PUdsTransportTest, FullQueueBoundsConnectAndStopDrainsHandler) {
    using namespace std::chrono_literals;
    const auto name = "ipc_queue_" + std::to_string(getpid());
    std::promise<void> entered, release;
    auto resume = release.get_future();
    p2p_uds::Acceptor server;
    ASSERT_TRUE(server.start(name, 1, [&](const p2p_uds::Connection&) {
        entered.set_value();
        EXPECT_EQ(resume.wait_for(15s), std::future_status::ready);
    }));
    auto active = p2p_uds::Connect(name);
    ASSERT_GE(active.fd(), 0);
    ASSERT_EQ(entered.get_future().wait_for(2s), std::future_status::ready);

    // Linux may allow backlog + 1 queued connections. Keep them open until
    // Stop so that a self-connect wakeup would also hit the full queue.
    std::vector<p2p_uds::Connection> queued;
    for (int i = 0; i < 4; ++i) {
        const auto start = std::chrono::steady_clock::now();
        auto peer = p2p_uds::Connect(name);
        if (peer.fd() < 0) {
            const auto elapsed = std::chrono::steady_clock::now() - start;
            EXPECT_GE(elapsed, 4s);
            EXPECT_LT(elapsed, 10s);
            break;
        }
        queued.push_back(std::move(peer));
    }
    EXPECT_GE(queued.size(), 1u);
    EXPECT_LE(queued.size(), 2u);
    auto stop = std::async(std::launch::async, [&] { return server.stop(); });
    pollfd watch{active.fd(), POLLIN, 0};
    EXPECT_EQ(poll(&watch, 1, 2000), 1);
    EXPECT_NE(watch.revents & (POLLIN | POLLHUP), 0);
    EXPECT_EQ(stop.wait_for(0s), std::future_status::timeout);
    release.set_value();
    EXPECT_TRUE(stop.get());
    EXPECT_FALSE(server.joinable());
}

struct ClientOwner {
    std::shared_ptr<RealClient> client = RealClient::create();
    ~ClientOwner() {
        EXPECT_EQ(client->tear_down_all(), 0);
        client.reset();
    }
};

// Synthetic entries exercise heartbeat counts without registering memory.
void AddShmContext(RealClient& rc, const UUID& id, size_t mapped_count = 0) {
    SharedMutexLocker lock(&RealClientTestHelper::shm_mutex(rc));
    auto context = std::make_shared<RealClientTestHelper::ShmContext>();
    context->mapped_shms.resize(mapped_count);
    RealClientTestHelper::shm_contexts(rc)[id] = std::move(context);
}

void EraseShmContext(RealClient& rc, const UUID& id) {
    SharedMutexLocker lock(&RealClientTestHelper::shm_mutex(rc));
    RealClientTestHelper::shm_contexts(rc).erase(id);
}

// Pause a real native batch read at its Master RPC, after native admission.
// The rest of the endpoint delegates to the existing in-process Master.
class PausedReadMaster {
   public:
    using Service = P2PMasterRpcService;
    using ReadRequest = const P2PBatchGetReadRouteRequest&;
    using ReadResponse = P2PBatchGetReadRouteResponse;

    explicit PausedReadMaster(Service& service)
        : service_(service),
          reached_(entered_.get_future()),
          released_(release_.get_future().share()) {
        server_.register_handler<
            &Service::service_ready, &Service::heartbeat_service_ready,
            &Service::register_client, &Service::unregister_client,
            &Service::heartbeat, &Service::batch_sync_routes,
            &Service::publish_route, &Service::withdraw_route,
            &Service::batch_withdraw_route, &Service::batch_query_ip,
            &Service::mount_segment, &Service::unmount_segment,
            &Service::exist_key, &Service::batch_exist_key>(&service_);
        server_.register_handler<&PausedReadMaster::read>(
            this, coro_rpc::func_id<&Service::batch_get_read_route>());
    }

    ~PausedReadMaster() {
        release();
        server_.stop();
    }

    bool start() { return !server_.async_start().hasResult(); }
    std::string address() const {
        return "127.0.0.1:" + std::to_string(server_.port());
    }
    bool wait_for_read() {
        return reached_.wait_for(std::chrono::seconds(5)) ==
               std::future_status::ready;
    }
    void release() {
        std::call_once(release_once_, [this] { release_.set_value(); });
    }

    ReadResponse read(ReadRequest request) {
        const auto& keys = request.keys;
        if (std::find(keys.begin(), keys.end(), "paused_read") != keys.end()) {
            // A timeout/retry may produce another call for the same key.
            std::call_once(enter_once_, [this] { entered_.set_value(); });
            released_.wait();
        }
        return service_.batch_get_read_route(request);
    }

   private:
    Service& service_;
    coro_rpc::coro_rpc_server server_{4, 0, "127.0.0.1"};
    std::promise<void> entered_, release_;
    std::future<void> reached_;
    std::shared_future<void> released_;
    std::once_flag enter_once_, release_once_;
};

struct DummyDeployment {
    ClientOwner real;
    DummyClient dummy;
    char* host_buffer = nullptr;

    void init(ClientConfig config) {
        const auto id = GenerateUuid();
        config.ipc_socket_path = "dummy_deployment_" +
                                 std::to_string(getpid()) + "_" +
                                 std::to_string(id.first);
        config.local_buffer_size = 0;
        ASSERT_TRUE(real.client->setup_internal(
            config, /*enable_dummy_service=*/true, 4, 0));
        const auto port = RealClientTestHelper::dummy_rpc_port(*real.client);
        ASSERT_NE(port, 0);
        auto dummy_config = P2PClientConfigBuilder::build_dummy(
            4 * 1024 * 1024, 4 * 1024 * 1024,
            "127.0.0.1:" + std::to_string(port), config.ipc_socket_path);
        ASSERT_EQ(dummy.setup(dummy_config), 0);
        // This segment models application-owned host pages, separate from the
        // Dummy local_buffer allocator used by ordinary put/get.
        host_buffer = reinterpret_cast<char*>(
            dummy.alloc_from_mem_pool(SharedFile::TEST_SIZE));
        ASSERT_NE(host_buffer, nullptr);
        ASSERT_EQ(dummy.register_buffer(host_buffer, SharedFile::TEST_SIZE), 0);
        std::memset(host_buffer, 0x5a, SharedFile::TEST_SIZE);
    }

    std::pair<UUID, std::shared_ptr<RealClientTestHelper::ShmContext>>
    get_dummy_context(size_t expected_count) const {
        SharedMutexLocker lock(&RealClientTestHelper::shm_mutex(*real.client),
                               SHARED_LOCK);
        const auto& contexts = RealClientTestHelper::shm_contexts(*real.client);
        EXPECT_EQ(contexts.size(), 1u);
        if (contexts.size() != 1) return {};
        const auto id = contexts.begin()->first;
        lock.unlock();
        auto context = RealClientTestHelper::find_shm_context(*real.client, id);
        if (!context) return {};
        SharedMutexLocker reader(&context->mutex, SHARED_LOCK);
        EXPECT_EQ(context->mapped_shms.size(), expected_count);
        return {id, context};
    }

    ~DummyDeployment() {
        // Real may already be closed; failure of the final unmap RPC is legal.
        dummy.tear_down_all();
        EXPECT_EQ(real.client->tear_down_all(), 0);
        EXPECT_TRUE(ShmHelper::get_instance()->cleanup());
    }
};

inline int ConnectIpc(const std::string& path) {
    if (path.size() > sizeof(sockaddr_un{}.sun_path) - 2) {
        LOG(ERROR) << "Deployment IPC name is too long";
        return -1;
    }
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    do {
        const int fd = socket(AF_UNIX, SOCK_STREAM, 0);
        if (fd < 0) {
            LOG(ERROR) << "Cannot create deployment test socket: "
                       << strerror(errno);
            return -1;
        }
        sockaddr_un address{};
        address.sun_family = AF_UNIX;
        std::memcpy(address.sun_path + 1, path.data(), path.size());
        if (connect(fd, reinterpret_cast<sockaddr*>(&address),
                    sizeof(sa_family_t) + 1 + path.size()) == 0) {
            timeval timeout{5, 0};
            if (setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout,
                           sizeof(timeout)) == 0)
                return fd;
            LOG(ERROR) << "Cannot set deployment receive timeout: "
                       << strerror(errno);
            close(fd);
            return -1;
        }
        close(fd);
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    } while (std::chrono::steady_clock::now() < deadline);
    LOG(ERROR) << "Deployment IPC listener did not become ready: " << path;
    return -1;
}

inline void SendRegistrationRequest(int socket_fd, int memory_fd,
                                    const ShmRegisterRequest& request,
                                    size_t request_size) {
    iovec payload{const_cast<ShmRegisterRequest*>(&request), request_size};
    alignas(cmsghdr) char control[CMSG_SPACE(sizeof(int))]{};
    msghdr message{};
    message.msg_iov = &payload;
    message.msg_iovlen = 1;
    message.msg_control = control;
    message.msg_controllen = sizeof(control);
    auto* header = CMSG_FIRSTHDR(&message);
    header->cmsg_level = SOL_SOCKET;
    header->cmsg_type = SCM_RIGHTS;
    header->cmsg_len = CMSG_LEN(sizeof(int));
    std::memcpy(CMSG_DATA(header), &memory_fd, sizeof(memory_fd));
    ASSERT_EQ(sendmsg(socket_fd, &message, MSG_NOSIGNAL), request_size);
}

inline void SendRegistration(int socket_fd, int memory_fd,
                             const ShmRegisterRequest& request,
                             size_t request_size, int& response) {
    ASSERT_NO_FATAL_FAILURE(
        SendRegistrationRequest(socket_fd, memory_fd, request, request_size));
    // EOF makes a short request deterministic without extending the protocol.
    ASSERT_EQ(shutdown(socket_fd, SHUT_WR), 0);
    ASSERT_EQ(recv(socket_fd, &response, sizeof(response), MSG_WAITALL),
              sizeof(response));
}

void RegisterShm(const std::string& path, int fd, const UUID& id, uint64_t base,
                 bool local = false) {
    Socket peer(ConnectIpc(path));
    ASSERT_GE(peer.fd, 0);
    ShmRegisterRequest request{id.first, id.second, base, SharedFile::TEST_SIZE,
                               local};
    int response = -1;
    ASSERT_NO_FATAL_FAILURE(
        SendRegistration(peer.fd, fd, request, sizeof(request), response));
    ASSERT_EQ(response, 0);
}

// Use the production RPC registrations without Dummy's heartbeat/reconnect
// loop. Concurrent calls use separate peers, all for the same known UUID.
class ShmRpcPeer {
   public:
    bool connect(uint16_t port) {
        auto error = async_simple::coro::syncAwait(peer_.connect(
            "127.0.0.1", std::to_string(port), std::chrono::seconds(5)));
        if (error) {
            LOG(ERROR) << "Cannot connect SHM RPC peer: " << error.message();
        }
        return !error;
    }

    auto ping(const UUID& id,
              std::chrono::milliseconds timeout = std::chrono::seconds(5)) {
        return async_simple::coro::syncAwait(
            peer_.call_for<&RealClient::ping>(timeout, id));
    }

    auto read(const std::vector<std::string>& keys,
              const std::vector<uint64_t>& buffers,
              const std::vector<size_t>& sizes, const UUID& id) {
        return async_simple::coro::syncAwait(
            peer_.call<&RealClient::batch_get_into_dummy_helper>(
                keys, buffers, sizes, std::optional<ReadConfig>{}, id));
    }

    auto unmap(const UUID& id) {
        return async_simple::coro::syncAwait(
            peer_.call<&RealClient::unmap_shm_internal>(id));
    }

    void expect_status(const UUID& id, DummyClientStatus status,
                       uint64_t count) {
        auto response = ping(id);
        ASSERT_TRUE(response) << response.error().msg;
        ASSERT_TRUE(*response);
        EXPECT_EQ((*response)->status, status);
        EXPECT_EQ((*response)->mapped_shm_count, count);
    }

   private:
    coro_rpc::coro_rpc_client peer_;
};

template <typename Config>
void CheckIpcRecovery(Config config, const WriteConfig& write_config) {
    SharedFile file;
    ASSERT_NO_FATAL_FAILURE(file.init());
    const auto id = GenerateUuid();
    config.ipc_socket_path = "real_deployment_" + std::to_string(getpid()) +
                             "_" + std::to_string(id.first);
    ClientOwner owner;
    ASSERT_TRUE(owner.client->setup_internal(
        config, /*enable_dummy_service=*/true, 4, 0));
    ShmRpcPeer rpc;
    ASSERT_TRUE(
        rpc.connect(RealClientTestHelper::dummy_rpc_port(*owner.client)));
    ShmRegisterRequest request{id.first, id.second, 0x100000,
                               SharedFile::TEST_SIZE, false};
    {
        Socket peer(ConnectIpc(config.ipc_socket_path));
        ASSERT_GE(peer.fd, 0);
        int response = 0;
        ASSERT_NO_FATAL_FAILURE(SendRegistration(
            peer.fd, file.fd(), request, sizeof(request) / 2, response));
        EXPECT_NE(response, 0);
        ASSERT_NO_FATAL_FAILURE(
            rpc.expect_status(id, DummyClientStatus::HEALTH, 0));
    }
    {
        Socket peer(ConnectIpc(config.ipc_socket_path));
        ASSERT_GE(peer.fd, 0);
        auto invalid = request;
        invalid.shm_size = 0;
        int response = 0;
        ASSERT_NO_FATAL_FAILURE(SendRegistration(peer.fd, file.fd(), invalid,
                                                 sizeof(invalid), response));
        EXPECT_NE(response, 0);
        ASSERT_NO_FATAL_FAILURE(
            rpc.expect_status(id, DummyClientStatus::HEALTH, 0));
    }
    Socket peer(ConnectIpc(config.ipc_socket_path));
    ASSERT_GE(peer.fd, 0);
    int response = -1;
    ASSERT_NO_FATAL_FAILURE(SendRegistration(peer.fd, file.fd(), request,
                                             sizeof(request), response));
    ASSERT_EQ(response, 0);
    ASSERT_NO_FATAL_FAILURE(
        rpc.expect_status(id, DummyClientStatus::HEALTH, 1));
    const std::string first("ipc\0first", 9);
    const std::string second("ipc\0second", 10);
    ASSERT_EQ(owner.client->put_batch({"ipc_a", "ipc_b"}, {first, second},
                                      write_config),
              0);
    auto response_read =
        rpc.read({"ipc_a", "ipc_b"},
                 {request.dummy_base_addr, request.dummy_base_addr + 128},
                 {128, 128}, id);
    ASSERT_TRUE(response_read) << response_read.error().msg;
    const auto& reads = *response_read;
    ASSERT_EQ(reads.size(), 2);
    ASSERT_TRUE(reads[0]);
    ASSERT_TRUE(reads[1]);
    EXPECT_EQ(*reads[0], first.size());
    EXPECT_EQ(*reads[1], second.size());
    EXPECT_EQ(std::string(static_cast<char*>(file.data), first.size()), first);
    EXPECT_EQ(std::string(static_cast<char*>(file.data) + 128, second.size()),
              second);
    auto unmapped = rpc.unmap(id);
    ASSERT_TRUE(unmapped) << unmapped.error().msg;
    ASSERT_TRUE(*unmapped);
    ASSERT_NO_FATAL_FAILURE(
        rpc.expect_status(id, DummyClientStatus::HEALTH, 0));
}

template <typename Config>
void CheckUnmapWaitsForContext(Config config, const WriteConfig& write_config,
                               PausedReadMaster& master) {
    SharedFile file;
    ASSERT_NO_FATAL_FAILURE(file.init());
    // A separate owner prevents P2P's local-hit path from bypassing the Master
    // pause point. The reader has neither a local copy nor a cached route.
    ClientOwner source;
    ASSERT_EQ(source.client->setup(config), 0);
    const std::string value = "read while SHM is being unmapped";
    ASSERT_EQ(source.client->put("paused_read", value, write_config), 0);
    ClientOwner owner;
    const auto id = GenerateUuid();
    config.ipc_socket_path = "ipc_unmap_" + std::to_string(getpid()) + "_" +
                             std::to_string(id.first);
    ASSERT_TRUE(owner.client->setup_internal(
        config, /*enable_dummy_service=*/true, 4, 0));
    ASSERT_NO_FATAL_FAILURE(
        RegisterShm(config.ipc_socket_path, file.fd(), id, 0x100000));
    const auto port = RealClientTestHelper::dummy_rpc_port(*owner.client);
    ShmRpcPeer reader, unmapper, observer;
    ASSERT_TRUE(reader.connect(port));
    ASSERT_TRUE(unmapper.connect(port));
    ASSERT_TRUE(observer.connect(port));
    ASSERT_NO_FATAL_FAILURE(
        observer.expect_status(id, DummyClientStatus::HEALTH, 1));
    // Observe the old context after detachment without holding its lock.
    const auto context =
        RealClientTestHelper::find_shm_context(*owner.client, id);
    ASSERT_NE(context, nullptr);
    auto read = std::async(std::launch::async, [&] {
        return reader.read({"paused_read"}, {0x100000}, {SharedFile::TEST_SIZE},
                           id);
    });
    if (!master.wait_for_read()) {
        master.release();
        read.get();
        FAIL() << "SHM read did not enter the native Master RPC";
    }
    // The real read holds the context lock across its native call. Unmap must
    // wait for that reader, not just for a lock held by the test thread.
    auto unmap =
        std::async(std::launch::async, [&] { return unmapper.unmap(id); });
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    bool detached = false;
    while (std::chrono::steady_clock::now() < deadline) {
        // A ping that found the context just before detachment can wait behind
        // unmap's writer lock. A fresh probe can observe the now-absent UUID.
        ShmRpcPeer probe;
        if (!probe.connect(port)) {
            ADD_FAILURE() << "Cannot connect SHM detachment probe";
            break;
        }
        auto ping = probe.ping(id, std::chrono::milliseconds(100));
        if (!ping) {
            if (ping.error().code == coro_rpc::errc::timed_out) {
                LOG(ERROR) << "SHM detachment ping timed out: "
                           << ping.error().msg
                           << "; probing again before releasing the read";
                continue;
            }
            ADD_FAILURE() << "SHM detachment ping failed: " << ping.error().msg;
            break;
        }
        if (!*ping) {
            ADD_FAILURE() << "SHM detachment ping was rejected: "
                          << (*ping).error();
            break;
        }
        if ((*ping)->mapped_shm_count == 0) {
            EXPECT_EQ((*ping)->status, DummyClientStatus::HEALTH);
            detached = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_TRUE(detached);
    EXPECT_EQ(unmap.wait_for(std::chrono::milliseconds(100)),
              std::future_status::timeout);
    // A concurrent replay must not acknowledge an unfinished cleanup.
    auto replay = std::async(std::launch::async, [&] {
        return owner.client->unregister_shm_buffer_internal(0x100000, id);
    });
    EXPECT_EQ(replay.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    // Release the read before collecting the futures, including on failure.
    master.release();
    auto repeated = replay.get();
    EXPECT_FALSE(repeated);
    if (!repeated) {
        EXPECT_EQ(repeated.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    auto unmapped = unmap.get();
    auto response_read = read.get();
    ASSERT_TRUE(unmapped) << unmapped.error().msg;
    EXPECT_TRUE(*unmapped);
    ASSERT_TRUE(response_read) << response_read.error().msg;
    const auto& results = *response_read;
    ASSERT_EQ(results.size(), 1);
    ASSERT_TRUE(results[0]);
    EXPECT_EQ(*results[0], value.size());
    EXPECT_EQ(std::string(static_cast<char*>(file.data), value.size()), value);
    EXPECT_TRUE(RealClientTestHelper::shm_mappings_empty(*context));
    ASSERT_NO_FATAL_FAILURE(
        observer.expect_status(id, DummyClientStatus::HEALTH, 0));
    // Once detached, a new read must fail without modifying shared memory.
    std::memset(file.data, 0x5a, SharedFile::TEST_SIZE);
    auto response_late =
        reader.read({"paused_read"}, {0x100000}, {SharedFile::TEST_SIZE}, id);
    ASSERT_TRUE(response_late) << response_late.error().msg;
    const auto& late = *response_late;
    ASSERT_EQ(late.size(), 1);
    ASSERT_FALSE(late.front());
    EXPECT_EQ(late.front().error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(std::string(static_cast<char*>(file.data), SharedFile::TEST_SIZE),
              std::string(SharedFile::TEST_SIZE, 0x5a));
}

}  // namespace

class RealClientDeploymentTest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() {
        google::InitGoogleLogging("RealClientDeploymentTest");
        FLAGS_logtostderr = 1;
        ResourceTracker::get_instance();
    }

    static void TearDownTestSuite() { google::ShutdownGoogleLogging(); }

    void SetUp() override { ASSERT_TRUE(master_.start()); }

    void TearDown() override { master_.stop(); }

    auto deployment_config_() {
        auto config =
            P2PClientConfigBuilder::build_p2p_real_client(
                "127.0.0.1", "P2PHANDSHAKE", "tcp", std::nullopt,
                master_.master_address(),
                R"({"tiers":[{"type":"DRAM","capacity":67108864,"priority":100}]})",
                4 * 1024 * 1024, nullptr, "", 0)
                .value();
        config.enable_http_server = false;
        config.enable_metric_collection = false;
        config.async_sender_thread_count = 0;
        config.te_async_poll_worker_num = 2;
        return config;
    }

    WriteConfig local_write_config_() {
        WriteConfig config;
        config.remote_weight = 0.0;
        return config;
    }

    InProcP2PMaster master_;
};

// Availability stays healthy while only this Dummy's mapping count changes.
TEST_F(RealClientDeploymentTest, PingTracksShmMappingChanges) {
    ClientOwner owner;
    ASSERT_EQ(owner.client->setup(deployment_config_()), 0);
    auto& rc = *owner.client;
    const UUID id{5, 6};
    const auto expect_count = [&](uint64_t count) {
        auto ping = rc.ping(id);
        ASSERT_TRUE(ping);
        EXPECT_EQ(ping->status, DummyClientStatus::HEALTH);
        EXPECT_EQ(ping->mapped_shm_count, count);
    };

    expect_count(0);  // No context before the first registration.
    AddShmContext(rc, id);
    expect_count(0);  // An empty context is also valid.
    AddShmContext(rc, id, 2);
    expect_count(2);
    EraseShmContext(rc, id);
    expect_count(0);
    AddShmContext(rc, id, 1);
    expect_count(1);
}

// Mapped and unmapped clients are reported independently.
TEST_F(RealClientDeploymentTest, PingCountsArePerClient) {
    ClientOwner owner;
    ASSERT_EQ(owner.client->setup(deployment_config_()), 0);
    auto& rc = *owner.client;
    UUID mapped{1, 2};
    UUID absent{3, 4};

    AddShmContext(rc, mapped, 1);
    EXPECT_EQ(rc.ping(mapped).value().mapped_shm_count, 1u);
    EXPECT_EQ(rc.ping(absent).value().mapped_shm_count, 0u);
}

// ping() must finish while another reader holds the shared map lock.
// Release the reader before checking or collecting the async result,
// including when the wait times out.
TEST_F(RealClientDeploymentTest, PingNotBlockedByConcurrentReader) {
    ClientOwner owner;
    ASSERT_EQ(owner.client->setup(deployment_config_()), 0);
    auto& rc = *owner.client;
    UUID id{7, 8};

    // Keep the future outside the lock scope so unwinding unlocks first.
    std::future<tl::expected<DummyHeartbeatResponse, ErrorCode>> pending;
    std::future_status status;
    {
        SharedMutexLocker reader(&RealClientTestHelper::shm_mutex(rc),
                                 SHARED_LOCK);
        pending = std::async(std::launch::async, [&] { return rc.ping(id); });
        status = pending.wait_for(std::chrono::seconds(5));
    }

    EXPECT_EQ(status, std::future_status::ready);
    auto result = pending.get();
    EXPECT_TRUE(result.has_value());
}

// Concurrent map/ping smoke test; TSan checks races on the executed paths.
// Each thread owns its UUID, so its expected mapping count is deterministic.
TEST_F(RealClientDeploymentTest, PingConcurrentWithMapMutation) {
    ClientOwner owner;
    ASSERT_EQ(owner.client->setup(deployment_config_()), 0);
    auto& rc = *owner.client;
    constexpr int THREADS = 8;
    constexpr int ITERS = 2000;

    std::vector<std::thread> threads;
    for (int t = 0; t < THREADS; ++t) {
        threads.emplace_back([&rc, t] {
            UUID id{static_cast<uint64_t>(t), 0};
            for (int i = 0; i < ITERS; ++i) {
                if (i & 1) {
                    AddShmContext(rc, id, 1);
                } else {
                    EraseShmContext(rc, id);
                }
                auto r = rc.ping(id);
                ASSERT_TRUE(r.has_value());
                EXPECT_EQ(r->status, DummyClientStatus::HEALTH);
                EXPECT_EQ(r->mapped_shm_count, (i & 1) ? 1u : 0u);
            }
        });
    }
    for (auto& th : threads) th.join();
    SUCCEED();
}

TEST_F(RealClientDeploymentTest,
       RejectedShmRegistrationClosesFdAndLeavesNoContext) {
    auto client = RealClient::create();
    auto config = deployment_config_();
    ASSERT_EQ(client->setup(config), 0);
    std::unique_ptr<std::FILE, decltype(&std::fclose)> file(std::tmpfile(),
                                                            std::fclose);
    ASSERT_NE(file, nullptr);
    const int fd = fileno(file.get());
    ASSERT_GE(fd, 0);
    ASSERT_EQ(ftruncate(fd, 4096), 0);
    struct stat original{};
    ASSERT_EQ(fstat(fd, &original), 0);
    // Reject registration after mmap, before the new mapping is published.
    ASSERT_TRUE(RealClientTestHelper::native_client(*client)
                    ->local_inflight_tracker_.close());
    const int passed_fd = dup(fd);
    ASSERT_GE(passed_fd, 0);
    auto result = RealClientTestHelper::map_shm(*client, passed_fd, 0x100000,
                                                4096, false, {1, 2});
    ExpectFdConsumed(passed_fd, original);
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error(), ErrorCode::SHUTTING_DOWN);
    EXPECT_EQ(RealClientTestHelper::find_shm_context(*client, {1, 2}), nullptr);
    auto ping = client->ping({1, 2});
    ASSERT_TRUE(ping);
    EXPECT_EQ(ping->status, DummyClientStatus::HEALTH);
    EXPECT_EQ(ping->mapped_shm_count, 0);
    EXPECT_EQ(client->tear_down_all(), 0);
}

TEST_F(RealClientDeploymentTest, CompetingShmPoolsPublishExactlyOne) {
    SharedFile file;
    ASSERT_NO_FATAL_FAILURE(file.init());
    ClientOwner owner;
    ASSERT_EQ(owner.client->setup(deployment_config_()), 0);
    const auto id = GenerateUuid();
    auto attempt = [&](uint64_t base) {
        return RealClientTestHelper::map_shm(*owner.client, dup(file.fd()),
                                             base, SharedFile::TEST_SIZE, true,
                                             id);
    };
    auto first = std::async(std::launch::async, attempt, 0x100000);
    auto second = attempt(0x200000);
    auto result = first.get();
    ASSERT_NE(result.has_value(), second.has_value());
    EXPECT_EQ(result ? second.error() : result.error(),
              ErrorCode::OBJECT_ALREADY_EXISTS);
    const uint64_t winner = result ? 0x100000 : 0x200000;
    // A duplicate is idempotent. A different pool must fail before TE checks.
    ASSERT_TRUE(RealClientTestHelper::native_client(*owner.client)
                    ->local_inflight_tracker_.close());
    EXPECT_TRUE(attempt(winner));
    const auto conflict = attempt(0x300000);
    ASSERT_FALSE(conflict);
    EXPECT_EQ(conflict.error(), ErrorCode::OBJECT_ALREADY_EXISTS);
    auto context = RealClientTestHelper::find_shm_context(*owner.client, id);
    ASSERT_NE(context, nullptr);
    SharedMutexLocker lock(&context->mutex, SHARED_LOCK);
    ASSERT_EQ(context->mapped_shms.size(), 1u);
    EXPECT_EQ(context->mapped_shms.front().dummy_base_addr, winner);
}

TEST_F(RealClientDeploymentTest, ShmBatchBoundsOnFirstLookupAndCacheHit) {
    SharedFile file;
    ASSERT_NO_FATAL_FAILURE(file.init());
    ClientOwner owner;
    ASSERT_EQ(owner.client->setup(deployment_config_()), 0);
    const auto id = GenerateUuid();
    constexpr uint64_t DUMMY_BASE = 0x100000;
    constexpr size_t REQUESTED_BYTES = 3073;
    // Probe extreme ranges before exercising them through the batch calls.
    // A regression must not submit huge transfers or touch invalid memory.
    RealClientTestHelper::MappedShm range;
    range.shm_buffer = file.data;
    range.shm_size = SharedFile::TEST_SIZE;
    range.requested_size = REQUESTED_BYTES;
    range.dummy_base_addr = DUMMY_BASE;
    ASSERT_EQ(range.translate(std::numeric_limits<uint64_t>::max() - 1, 4),
              nullptr);
    ASSERT_EQ(
        range.translate(DUMMY_BASE + 1, std::numeric_limits<size_t>::max()),
        nullptr);
    ASSERT_TRUE(RealClientTestHelper::map_shm(
        *owner.client, dup(file.fd()), DUMMY_BASE, REQUESTED_BYTES, false, id));
    const std::vector<std::string> keys{"shm_first", "shm_cached"};
    const std::vector<uint64_t> addresses{DUMMY_BASE,
                                          DUMMY_BASE + REQUESTED_BYTES - 16};
    const std::vector<size_t> sizes{16, 16};
    auto* data = static_cast<char*>(file.data);
    std::memset(data + REQUESTED_BYTES - 16, 'z', 16);
    auto writes = owner.client->batch_put_from_dummy_helper(
        keys, addresses, sizes, local_write_config_(), id);
    ASSERT_EQ(writes.size(), keys.size());
    ASSERT_TRUE(writes[0]);
    ASSERT_TRUE(writes[1]);
    std::memset(data, 0, REQUESTED_BYTES);
    auto reads = owner.client->batch_get_into_dummy_helper(
        keys, addresses, sizes, std::nullopt, id);
    ASSERT_EQ(reads.size(), keys.size());
    ASSERT_TRUE(reads[0]);
    ASSERT_TRUE(reads[1]);
    EXPECT_EQ(std::string(data, 16), std::string(16, 0x5a));
    EXPECT_EQ(std::string(data + REQUESTED_BYTES - 16, 16),
              std::string(16, 'z'));

    auto expect_rejected = [&](const auto& results) {
        ASSERT_EQ(results.size(), keys.size());
        for (const auto& result : results) {
            ASSERT_FALSE(result);
            EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
        }
    };
    for (size_t index : {0u, 1u}) {
        auto reject = [&](uint64_t address, size_t length) {
            auto bad_addresses = addresses;
            auto bad_sizes = sizes;
            bad_addresses[index] = address;
            bad_sizes[index] = length;
            expect_rejected(owner.client->batch_put_from_dummy_helper(
                keys, bad_addresses, bad_sizes, local_write_config_(), id));
            expect_rejected(owner.client->batch_get_into_dummy_helper(
                keys, bad_addresses, bad_sizes, std::nullopt, id));
        };
        reject(DUMMY_BASE - 1, 1);
        reject(DUMMY_BASE + REQUESTED_BYTES - 16, 17);
        reject(DUMMY_BASE + REQUESTED_BYTES, 1);
        reject(std::numeric_limits<uint64_t>::max() - 1, 4);
        reject(DUMMY_BASE + 1, std::numeric_limits<size_t>::max());
    }
    EXPECT_EQ(std::string(data + REQUESTED_BYTES,
                          SharedFile::TEST_SIZE - REQUESTED_BYTES),
              std::string(SharedFile::TEST_SIZE - REQUESTED_BYTES, 0x5a));

    // The cached segment can miss while another segment satisfies the range.
    SharedFile other;
    ASSERT_NO_FATAL_FAILURE(other.init());
    constexpr uint64_t OTHER_DUMMY_BASE = 0x200000;
    ASSERT_TRUE(RealClientTestHelper::map_shm(*owner.client, dup(other.fd()),
                                              OTHER_DUMMY_BASE, REQUESTED_BYTES,
                                              false, id));
    auto cross = owner.client->batch_get_into_dummy_helper(
        keys, {DUMMY_BASE, OTHER_DUMMY_BASE + REQUESTED_BYTES - 16}, sizes,
        std::nullopt, id);
    ASSERT_EQ(cross.size(), keys.size());
    ASSERT_TRUE(cross[0]);
    ASSERT_TRUE(cross[1]);
    EXPECT_EQ(
        std::string(static_cast<char*>(other.data) + REQUESTED_BYTES - 16, 16),
        std::string(16, 'z'));
}

TEST_F(RealClientDeploymentTest, TcpIgnoresMrLimitForPoolAndUserBuffer) {
    SharedFile file;
    ASSERT_NO_FATAL_FAILURE(file.init());
    ScopedMaxMrSize limit(1);
    ClientOwner owner;
    auto config = deployment_config_();
    ASSERT_EQ(owner.client->setup(config), 0);
    auto native = RealClientTestHelper::native_client(*owner.client);
    auto& engine = *native->transfer_engine_;
    ASSERT_NE(native->local_buffer_allocator_, nullptr);
    void* pool_base = native->local_buffer_allocator_->get_base();
    ExpectRegistration(engine, pool_base, config.local_buffer_size);

    const int invalid = ToInt(ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(owner.client->register_buffer(nullptr, 1), invalid);
    EXPECT_EQ(owner.client->register_buffer(file.data, 0), invalid);
    EXPECT_EQ(owner.client->register_buffer(file.data,
                                            std::numeric_limits<size_t>::max()),
              invalid);
    EXPECT_EQ(owner.client->unregister_buffer(nullptr), invalid);
    ASSERT_EQ(owner.client->register_buffer(file.data, SharedFile::TEST_SIZE),
              0);
    ExpectRegistration(engine, file.data, SharedFile::TEST_SIZE);
    ASSERT_EQ(owner.client->unregister_buffer(file.data), 0);
    ExpectRegistration(engine, file.data, 0);
    auto observer = native->transfer_engine_;
    native.reset();
    ASSERT_EQ(owner.client->tear_down_all(), 0);
    ExpectRegistration(*observer, pool_base, 0);
}

namespace {

struct TestMapping {
    uint64_t base;
    UUID id = GenerateUuid();
    std::shared_ptr<RealClientTestHelper::ShmContext> context = nullptr;
    void* address = nullptr;

    void map(RealClient& real, const SharedFile& file, bool pool = false) {
        constexpr size_t REQUESTED_BYTES = 3073;
        ASSERT_TRUE(RealClientTestHelper::map_shm(real, dup(file.fd()), base,
                                                  REQUESTED_BYTES, pool, id));
        context = RealClientTestHelper::find_shm_context(real, id);
        ASSERT_NE(context, nullptr);
        SharedMutexLocker lock(&context->mutex, SHARED_LOCK);
        ASSERT_EQ(context->mapped_shms.size(), 1u);
        address = context->mapped_shms.front().shm_buffer;
        if (pool) {
            ASSERT_NE(context->client_buffer_allocator, nullptr);
            EXPECT_EQ(context->client_buffer_allocator->size(),
                      REQUESTED_BYTES);
            EXPECT_EQ(context->client_buffer_allocator->get_base(), address);
        }
    }
};

void* ShmAddress(const RealClientTestHelper::ShmContext& context,
                 size_t index) {
    SharedMutexLocker lock(&context.mutex, SHARED_LOCK);
    if (index >= context.mapped_shms.size()) return nullptr;
    return context.mapped_shms[index].shm_buffer;
}

struct MunmapFailure {
    void* address = nullptr;
    size_t length = 0;

    // Linux rejects a zero-length munmap after TE has released the address.
    void inject(RealClientTestHelper::ShmContext& context, size_t index) {
        SharedMutexLocker lock(&context.mutex);
        ASSERT_LT(index, context.mapped_shms.size());
        auto& segment = context.mapped_shms[index];
        address = segment.shm_buffer;
        length = std::exchange(segment.shm_size, 0);
    }

    void restore(RealClient& real) const {
        MutexLocker lock(&RealClientTestHelper::quarantine_mutex(real));
        auto& pending = RealClientTestHelper::quarantined_shms(real);
        ASSERT_EQ(pending.size(), 1u);
        ASSERT_EQ(pending.front().shm_buffer, address);
        EXPECT_FALSE(pending.front().te_registered);
        pending.front().shm_size = length;
    }
};

size_t QuarantineSize(RealClient& real) {
    MutexLocker lock(&RealClientTestHelper::quarantine_mutex(real));
    return RealClientTestHelper::quarantined_shms(real).size();
}

}  // namespace

TEST_F(RealClientDeploymentTest, ShmRetriesAfterClassicTcpUnregisterError) {
    ClientOwner owner;
    auto& real = *owner.client;
    ASSERT_EQ(real.setup(deployment_config_()), 0);
    auto service = RealClientTestHelper::native_client(real);
    auto engine = service->transfer_engine_;
    if (engine->isUsingTent()) {
        GTEST_SKIP() << "TENT treats an absent registration as success";
    }
    SharedFile file;
    ASSERT_NO_FATAL_FAILURE(file.init());
    TestMapping mapping{0x100000};
    ASSERT_NO_FATAL_FAILURE(mapping.map(real, file));
    // An isolated TCP engine has no such registration. Its nonzero return
    // must not invalidate the original engine's still-registered address.
    auto other = deployment_config_();
    ASSERT_NO_FATAL_FAILURE(BorrowTcpEngine(other));
    service->transfer_engine_ = other.transfer_engine;
    const auto result =
        real.unregister_shm_buffer_internal(mapping.base, mapping.id);
    // A lost reply can lead to a replay while the TE error persists.
    const auto replay =
        real.unregister_shm_buffer_internal(mapping.base, mapping.id);
    service->transfer_engine_ = engine;
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error(), ErrorCode::INTERNAL_ERROR);
    EXPECT_TRUE(replay);
    unsigned char resident;
    ASSERT_EQ(mincore(mapping.address, 1, &resident), 0);
    ExpectRegistration(*engine, mapping.address, SharedFile::TEST_SIZE);
    EXPECT_TRUE(RealClientTestHelper::shm_mappings_empty(*mapping.context));
    {
        MutexLocker lock(&RealClientTestHelper::quarantine_mutex(real));
        const auto& pending = RealClientTestHelper::quarantined_shms(real);
        ASSERT_EQ(pending.size(), 1u);
        EXPECT_TRUE(pending.front().te_registered);
        EXPECT_EQ(pending.front().shm_buffer, mapping.address);
    }
    ASSERT_TRUE(real.unregister_shm_buffer_internal(mapping.base, mapping.id));
    ExpectRegistration(*engine, mapping.address, 0);
    EXPECT_TRUE(RealClientTestHelper::shm_mappings_empty(*mapping.context));
}

TEST_F(RealClientDeploymentTest, ShmDetachedOnErrorIsRetriedByRealOnly) {
    DummyDeployment deployment;
    ASSERT_NO_FATAL_FAILURE(deployment.init(deployment_config_()));
    auto& dummy = deployment.dummy;
    auto& real = *deployment.real.client;
    auto* helper = ShmHelper::get_instance();
    auto* other = reinterpret_cast<void*>(dummy.alloc_from_mem_pool(3073));
    ASSERT_NE(other, nullptr);
    ASSERT_EQ(dummy.register_buffer(other, 3073), 0);
    auto* host = deployment.host_buffer;
    auto shm = helper->get_shm(host);
    ASSERT_NE(shm, nullptr);
    auto [id, context] = deployment.get_dummy_context(3);
    ASSERT_NE(context, nullptr);
    auto* address = ShmAddress(*context, 1);
    ASSERT_NE(address, nullptr);

    // Local argument rejection never reaches Real and must keep the flag.
    EXPECT_NE(dummy.unregister_buffer(host + 1), 0);
    ASSERT_TRUE(shm->registered);

    // Real detaches the mapping before the service detects the missing TE.
    auto service = RealClientTestHelper::native_client(real);
    auto engine = service->transfer_engine_;
    {
        SharedMutexLocker lock(&context->mutex);
        service->transfer_engine_.reset();
    }
    const int failure = dummy.unregister_buffer(host);
    {
        SharedMutexLocker lock(&RealClientTestHelper::shm_mutex(real));
        service->transfer_engine_ = engine;
    }
    ASSERT_EQ(failure, ToInt(ErrorCode::INTERNAL_ERROR));
    EXPECT_FALSE(shm->registered);
    EXPECT_EQ(helper->get_shm(host), shm);
    EXPECT_EQ(helper->count_registered(), 2u);
    EXPECT_EQ(helper->get_registered_snapshot().size(), 2u);
    EXPECT_LT(dummy.batch_get_into({"late"}, {host + 1}, {1})[0], 0);
    ExpectRegistration(*engine, address, shm->size);
    unsigned char resident;
    EXPECT_EQ(mincore(address, 1, &resident), 0);
    const auto base = reinterpret_cast<uint64_t>(host);
    EXPECT_FALSE(real.batch_put_from_dummy_helper(
        {"late"}, {base}, {1}, local_write_config_(), id)[0]);
    const std::string value = "other";
    EXPECT_TRUE(
        real.put_dummy_helper("other", value, local_write_config_(), id));

    // The same Dummy address can be mapped again while the old Real
    // address is still registered with TE.
    ASSERT_EQ(dummy.register_buffer(host, shm->requested_size), 0);
    auto* replacement = ShmAddress(*context, 2);
    ASSERT_NE(replacement, nullptr);
    ASSERT_NE(replacement, address);
    ExpectRegistration(*engine, address, shm->size);
    ExpectRegistration(*engine, replacement, shm->size);

    // A different unregister retries only the detached address.
    ASSERT_EQ(dummy.unregister_buffer(other), 0);
    ExpectRegistration(*engine, address, 0);
    ExpectRegistration(*engine, replacement, shm->size);
    EXPECT_TRUE(shm->registered);
    EXPECT_EQ(real.ping(id).value().mapped_shm_count, 2u);
    auto read = dummy.batch_get_into({"other"}, {host}, {shm->requested_size});
    ASSERT_EQ(read.size(), 1u);
    ASSERT_EQ(read.front(), static_cast<int64_t>(value.size()));
    EXPECT_EQ(std::string(host, value.size()), value);
    EXPECT_EQ(dummy.unregister_buffer(host), 0);
}

TEST_F(RealClientDeploymentTest, ShmUnconfirmedUnregisterKeepsDummyFlag) {
    DummyDeployment deployment;
    auto& real = *deployment.real.client;
    // No service is available to confirm detachment before setup.
    auto early = real.unregister_shm_buffer_internal(0x100000, GenerateUuid());
    ASSERT_FALSE(early);
    EXPECT_EQ(early.error(), ErrorCode::RPC_FAIL);

    ASSERT_NO_FATAL_FAILURE(deployment.init(deployment_config_()));
    auto* host = deployment.host_buffer;
    auto shm = ShmHelper::get_instance()->get_shm(host);
    ASSERT_NE(shm, nullptr);
    ASSERT_TRUE(shm->registered);
    ASSERT_EQ(real.tear_down_all(), 0);
    EXPECT_EQ(deployment.dummy.unregister_buffer(host),
              ToInt(ErrorCode::RPC_FAIL));
    EXPECT_TRUE(shm->registered);

    // A missing RPC reply is not confirmation that the group is absent.
    EXPECT_EQ(deployment.dummy.tear_down_all(), ToInt(ErrorCode::RPC_FAIL));
    EXPECT_FALSE(deployment.dummy.is_initialized());
    EXPECT_EQ(deployment.dummy.tear_down_all(), 0);
}

TEST_F(RealClientDeploymentTest, DummyCloseReportsFailureAndRealRetriesUnmap) {
    DummyDeployment deployment;
    ASSERT_NO_FATAL_FAILURE(deployment.init(deployment_config_()));
    auto& real = *deployment.real.client;
    auto& dummy = deployment.dummy;
    auto [id, context] = deployment.get_dummy_context(2);
    ASSERT_NE(context, nullptr);
    auto service = RealClientTestHelper::native_client(real);
    auto engine = service->transfer_engine_;
    auto* pool = ShmAddress(*context, 0);
    ASSERT_NE(pool, nullptr);
    MunmapFailure fault;
    ASSERT_NO_FATAL_FAILURE(fault.inject(*context, 1));

    ASSERT_EQ(dummy.tear_down_all(), ToInt(ErrorCode::INTERNAL_ERROR));
    EXPECT_FALSE(dummy.is_initialized());
    EXPECT_EQ(real.ping(id).value().mapped_shm_count, 0u);
    ExpectRegistration(*engine, pool, 0);
    ExpectRegistration(*engine, fault.address, 0);
    EXPECT_TRUE(RealClientTestHelper::shm_mappings_empty(*context));
    EXPECT_EQ(RealClientTestHelper::find_shm_context(real, id), nullptr);
    ASSERT_NO_FATAL_FAILURE(fault.restore(real));
    // Dummy close is terminal. A second call must not retry the RPC.
    EXPECT_EQ(dummy.tear_down_all(), 0);
    ASSERT_EQ(QuarantineSize(real), 1u);
    // Real only needs munmap. Calling TE again would fail here.
    service->transfer_engine_.reset();
    auto result = real.unmap_shm_internal(id);
    service->transfer_engine_ = engine;
    ASSERT_TRUE(result);
    EXPECT_EQ(QuarantineSize(real), 0u);
    EXPECT_TRUE(real.unmap_shm_internal(id));
}

TEST_F(RealClientDeploymentTest, DummyRemountsWhileOldPoolIsQuarantined) {
    DummyDeployment deployment;
    ASSERT_NO_FATAL_FAILURE(deployment.init(deployment_config_()));
    auto& real = *deployment.real.client;
    auto& dummy = deployment.dummy;
    auto [id, old] = deployment.get_dummy_context(2);
    ASSERT_NE(old, nullptr);
    MunmapFailure fault;
    ASSERT_NO_FATAL_FAILURE(fault.inject(*old, 0));
    // Invoke the same group removal as the expiry monitor, without stopping
    // Dummy. Keep the old mapping alive across the actual heartbeat replay.
    auto removed = real.unmap_shm_internal(id);
    ASSERT_FALSE(removed);
    EXPECT_EQ(removed.error(), ErrorCode::INTERNAL_ERROR);
    EXPECT_TRUE(RealClientTestHelper::shm_mappings_empty(*old));
    ASSERT_NO_FATAL_FAILURE(fault.restore(real));

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(8);
    void* new_pool = nullptr;
    while (std::chrono::steady_clock::now() < deadline) {
        auto current = RealClientTestHelper::find_shm_context(real, id);
        if (current && current != old) {
            SharedMutexLocker lock(&current->mutex, SHARED_LOCK);
            if (current->mapped_shms.size() == 2 &&
                current->client_buffer_allocator) {
                new_pool = current->client_buffer_allocator->get_base();
                break;
            }
        }
        std::this_thread::yield();
    }
    ASSERT_NE(new_pool, nullptr);
    ASSERT_NE(new_pool, fault.address);
    const std::string value = "remounted";
    auto write = [&] {
        return dummy.put("remount", value, local_write_config_());
    };
    std::future<int> result;
    {
        // Neither lookup nor a normal write may need the quarantine lock.
        MutexLocker lock(&RealClientTestHelper::quarantine_mutex(real));
        EXPECT_EQ(RealClientTestHelper::quarantined_shms(real).size(), 1u);
        result = std::async(std::launch::async, write);
        EXPECT_EQ(result.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
    }
    ASSERT_EQ(result.get(), 0);
    ASSERT_EQ(dummy.unregister_buffer(deployment.host_buffer), 0);
    EXPECT_EQ(QuarantineSize(real), 0u);
    auto service = RealClientTestHelper::native_client(real);
    ExpectRegistration(*service->transfer_engine_, new_pool, fault.length);
    EXPECT_EQ(dummy.put("after_retry", value, local_write_config_()), 0);
}

TEST_F(RealClientDeploymentTest, PendingShmDoesNotFailAnotherClientCleanup) {
    SharedFile file;
    ASSERT_NO_FATAL_FAILURE(file.init());
    ClientOwner owner;
    auto& real = *owner.client;
    ASSERT_EQ(real.setup(deployment_config_()), 0);
    TestMapping first{0x100000}, other{0x200000};
    ASSERT_NO_FATAL_FAILURE(first.map(real, file));
    ASSERT_NO_FATAL_FAILURE(other.map(real, file));
    MunmapFailure fault;
    ASSERT_NO_FATAL_FAILURE(fault.inject(*first.context, 0));
    ASSERT_FALSE(real.unmap_shm_internal(first.id));

    // An unrelated request retries the old segment, which still fails.
    ASSERT_TRUE(real.unregister_shm_buffer_internal(other.base, other.id));
    ASSERT_NO_FATAL_FAILURE(fault.restore(real));
    ASSERT_TRUE(real.unmap_shm_internal(other.id));
    EXPECT_EQ(QuarantineSize(real), 0u);
}

TEST_F(RealClientDeploymentTest, ShmCloseRetriesEarlierUnregisterFailure) {
    SharedFile file;
    ASSERT_NO_FATAL_FAILURE(file.init());
    ClientOwner owner;
    auto& real = *owner.client;
    auto config = deployment_config_();
    ASSERT_NO_FATAL_FAILURE(BorrowTcpEngine(config));
    ASSERT_EQ(real.setup(config), 0);
    TestMapping pool{0x100000};
    ASSERT_NO_FATAL_FAILURE(pool.map(real, file, true));
    auto* address = pool.address;
    auto service = RealClientTestHelper::native_client(real);
    service->transfer_engine_.reset();
    auto result = real.unmap_shm_internal(pool.id);
    service->transfer_engine_ = config.transfer_engine;
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error(), ErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(RealClientTestHelper::find_shm_context(real, pool.id), nullptr);
    EXPECT_EQ(real.ping(pool.id).value().mapped_shm_count, 0u);
    std::weak_ptr<RealClientTestHelper::ShmContext> old = pool.context;
    pool.context.reset();
    EXPECT_TRUE(old.expired());

    // Recreate the same pool while its old registration is quarantined.
    ASSERT_NO_FATAL_FAILURE(pool.map(real, file, true));
    ASSERT_NE(pool.address, address);
    EXPECT_EQ(real.ping(pool.id).value().mapped_shm_count, 1u);
    ExpectRegistration(*config.transfer_engine, address, SharedFile::TEST_SIZE);
    ExpectRegistration(*config.transfer_engine, pool.address,
                       SharedFile::TEST_SIZE);

    std::weak_ptr<ClientServiceImpl> lifetime = service;
    service.reset();
    ASSERT_EQ(real.tear_down_all(), 0);
    EXPECT_TRUE(lifetime.expired());
    ExpectRegistration(*config.transfer_engine, address, 0);
    ExpectRegistration(*config.transfer_engine, pool.address, 0);
}

TEST_F(RealClientDeploymentTest, ShmCloseFailureDoesNotKeepServiceAlive) {
    SharedFile file;
    ASSERT_NO_FATAL_FAILURE(file.init());
    auto config = deployment_config_();
    config.local_buffer_size = 0;
    ASSERT_NO_FATAL_FAILURE(BorrowTcpEngine(config));
    auto real = RealClient::create();
    ASSERT_TRUE(real->setup_internal(config, true, 2, 0));
    TestMapping mapping{0x100000};
    ASSERT_NO_FATAL_FAILURE(mapping.map(*real, file));
    auto* address = mapping.address;
    mapping.context.reset();

    // Simulate a failed unregister on the final pass. The test owns the
    // borrowed engine and must release the retained mapping after teardown.
    auto service = RealClientTestHelper::native_client(*real);
    std::weak_ptr<ClientServiceImpl> lifetime = service;
    service->transfer_engine_.reset();
    const int result = real->tear_down_all();
    service->transfer_engine_ = config.transfer_engine;
    service.reset();
    EXPECT_EQ(result, ToInt(ErrorCode::INTERNAL_ERROR));
    EXPECT_TRUE(lifetime.expired());
    EXPECT_FALSE(real->is_initialized());
    EXPECT_FALSE(real->unmap_shm_internal(mapping.id));
    EXPECT_EQ(real->wait_dummy_rpc_server(), ToInt(ErrorCode::INTERNAL_ERROR));
    real.reset();

    ExpectRegistration(*config.transfer_engine, address, SharedFile::TEST_SIZE);
    unsigned char resident;
    ASSERT_EQ(mincore(address, 1, &resident), 0);
    ASSERT_EQ(config.transfer_engine->unregisterLocalMemory(address, true), 0);
    EXPECT_EQ(munmap(address, SharedFile::TEST_SIZE), 0);
}

TEST_F(RealClientDeploymentTest, RealAndDummyRespectLogicalShmBounds) {
    DummyDeployment deployment;
    ASSERT_NO_FATAL_FAILURE(deployment.init(deployment_config_()));
    auto& dummy = deployment.dummy;
    auto& real = *deployment.real.client;
    auto native = RealClientTestHelper::native_client(real);
    auto* buffer = reinterpret_cast<char*>(
        dummy.alloc_from_mem_pool(SharedFile::TEST_SIZE));
    ASSERT_NE(buffer, nullptr);
    auto shm = ShmHelper::get_instance()->get_shm(buffer);
    ASSERT_NE(shm, nullptr);
    // Also exercise the padding checks on hosts with regular pages only.
    constexpr size_t REQUESTED_BYTES = 3073;
    shm->requested_size = REQUESTED_BYTES;
    EXPECT_EQ(ShmHelper::get_instance()->get_shm(buffer + REQUESTED_BYTES),
              nullptr);
    EXPECT_NE(dummy.register_buffer(buffer, REQUESTED_BYTES - 1), 0);
    EXPECT_NE(dummy.register_buffer(buffer, REQUESTED_BYTES + 1), 0);
    EXPECT_NE(dummy.register_buffer(buffer + 1, REQUESTED_BYTES), 0);
    EXPECT_NE(dummy.register_buffer(buffer, SIZE_MAX), 0);
    for (const auto size : {REQUESTED_BYTES, shm->size}) {
        ASSERT_EQ(dummy.register_buffer(buffer, size), 0);
        EXPECT_NE(dummy.unregister_buffer(buffer + 1), 0);
        ASSERT_EQ(dummy.unregister_buffer(buffer), 0);
    }

    const int invalid = ToInt(ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(real.register_buffer(buffer, 0), invalid);
    EXPECT_EQ(real.register_buffer(buffer, REQUESTED_BYTES + 1), invalid);
    EXPECT_EQ(real.register_buffer(buffer + REQUESTED_BYTES, 1), invalid);
    EXPECT_EQ(real.register_buffer(buffer + 1, REQUESTED_BYTES), invalid);
    // A shorter registration at the base still starts at the same address.
    for (const auto length : {REQUESTED_BYTES, REQUESTED_BYTES / 2}) {
        ASSERT_EQ(real.register_buffer(buffer, length), 0);
        const auto expected =
            ShmHelper::get_instance()->is_hugepage() ? shm->size : length;
        ExpectRegistration(*native->transfer_engine_, buffer, expected);
        ASSERT_EQ(real.unregister_buffer(buffer), 0);
        ExpectRegistration(*native->transfer_engine_, buffer, 0);
    }
    // An interior registration keeps both its own address and its length.
    ASSERT_EQ(real.register_buffer(buffer + 1, REQUESTED_BYTES - 1), 0);
    ExpectRegistration(*native->transfer_engine_, buffer + 1,
                       REQUESTED_BYTES - 1);
    EXPECT_EQ(real.unregister_buffer(buffer + 1), 0);
    ExpectRegistration(*native->transfer_engine_, buffer + 1, 0);
}

TEST_F(RealClientDeploymentTest, FailedLocalPoolRegistrationRejectsSetup) {
    auto config = deployment_config_();
    ASSERT_NO_FATAL_FAILURE(BorrowTcpEngine(config));
    {
        P2PClientService service(config.metadata_connstring, 0, false, {},
                                 false);
        ASSERT_TRUE(service.local_inflight_tracker_.close());
        EXPECT_EQ(service.init(config), ErrorCode::SHUTTING_DOWN);
        EXPECT_EQ(service.local_buffer_allocator_, nullptr);
    }
    // The borrowed engine remains usable after the failed setup.
    ClientOwner owner;
    ASSERT_EQ(owner.client->setup(config), 0);
}

TEST_F(RealClientDeploymentTest, IpcRecoveryAndClose) {
    CheckIpcRecovery(deployment_config_(), local_write_config_());
}

TEST_F(RealClientDeploymentTest, UnmapWaitsForContext) {
    PausedReadMaster master(master_.get_wrapped());
    ASSERT_TRUE(master.start());
    auto config = deployment_config_();
    config.master_server_entry = master.address();
    CheckUnmapWaitsForContext(config, local_write_config_(), master);
}

TEST_F(RealClientDeploymentTest, DeploymentModeIsIndependentOfReadiness) {
    constexpr auto EXPECTED_MODE = DeploymentMode::P2P;
    ClientOwner owner;
    EXPECT_EQ(owner.client->get_deployment_mode(), EXPECTED_MODE);
    EXPECT_FALSE(owner.client->is_initialized());
    auto readiness = owner.client->service_ready_internal();
    ASSERT_FALSE(readiness);
    EXPECT_EQ(readiness.error(), ErrorCode::INTERNAL_ERROR);
    const auto dummy_id = GenerateUuid();
    auto ping = owner.client->ping(dummy_id);
    ASSERT_FALSE(ping);
    EXPECT_EQ(ping.error(), ErrorCode::INTERNAL_ERROR);

    ASSERT_EQ(owner.client->setup(deployment_config_()), 0);
    EXPECT_EQ(owner.client->get_deployment_mode(), EXPECTED_MODE);
    EXPECT_TRUE(owner.client->is_initialized());
    readiness = owner.client->service_ready_internal();
    ASSERT_TRUE(readiness);
    EXPECT_EQ(readiness.value(), EXPECTED_MODE);
    ping = owner.client->ping(dummy_id);
    ASSERT_TRUE(ping);
    EXPECT_EQ(ping->status, DummyClientStatus::HEALTH);
    EXPECT_EQ(ping->mapped_shm_count, 0u);

    EXPECT_EQ(owner.client->tear_down_all(), 0);
    EXPECT_EQ(owner.client->get_deployment_mode(), EXPECTED_MODE);
    EXPECT_FALSE(owner.client->is_initialized());
    readiness = owner.client->service_ready_internal();
    ASSERT_FALSE(readiness);
    EXPECT_EQ(readiness.error(), ErrorCode::SHUTTING_DOWN);
    ping = owner.client->ping(dummy_id);
    ASSERT_FALSE(ping);
    EXPECT_EQ(ping.error(), ErrorCode::SHUTTING_DOWN);
    // Repeated close after completion is covered here.
    EXPECT_EQ(owner.client->tear_down_all(), 0);
}

namespace {

void CheckIpcStop(ClientConfig config, bool connect_peer,
                  bool partial_request) {
    const auto id = GenerateUuid();
    config.ipc_socket_path =
        "ipc_stop_" + std::to_string(getpid()) + "_" + std::to_string(id.first);
    ClientOwner owner;
    ASSERT_EQ(owner.client->setup(config), 0);
    ASSERT_TRUE(RealClientTestHelper::ipc_thread_joinable(*owner.client));
    Socket peer(connect_peer ? ConnectIpc(config.ipc_socket_path) : -1);
    if (connect_peer) ASSERT_GE(peer.fd, 0);
    if (partial_request) {
        // No SCM_RIGHTS: ancillary data can make MSG_WAITALL return early.
        const char prefix = 'x';
        ASSERT_EQ(send(peer.fd, &prefix, sizeof(prefix), MSG_NOSIGNAL), 1);
    }
    // This covers the shutdown outcome with an idle/partial peer. Socket
    // connect/send completion does not prove the worker has entered recvmsg.
    auto closed = std::async(std::launch::async,
                             [&] { return owner.client->tear_down_all(); });
    // Allow time for native/monitor shutdown and thread scheduling. The
    // transport suite separately checks the active connection wakeup.
    const auto status = closed.wait_for(std::chrono::seconds(15));
    EXPECT_EQ(status, std::future_status::ready);
    if (status != std::future_status::ready && peer.fd >= 0) {
        // Let a broken implementation finish so the test can report failure.
        EXPECT_EQ(shutdown(peer.fd, SHUT_RDWR), 0);
    }
    EXPECT_EQ(closed.get(), 0);
    EXPECT_FALSE(RealClientTestHelper::ipc_thread_joinable(*owner.client));
    EXPECT_FALSE(owner.client->is_initialized());
    // The closed object stays alive while a fresh one reuses the IPC name.
    ClientOwner recovered;
    ASSERT_EQ(recovered.client->setup(config), 0);
    Socket probe(ConnectIpc(config.ipc_socket_path));
    ASSERT_GE(probe.fd, 0);
}

class PausedDummyRead {
   public:
    PausedDummyRead(RealClient& client, UUID id, bool after_native)
        : client_(client),
          id_(id),
          after_native_(after_native),
          released_(release.get_future()) {}

    int64_t read() {
        if (!after_native_) pause_();
        auto result = client_.batch_get_into_dummy_helper(
            {"drain_key"}, {0x100000}, {SharedFile::TEST_SIZE}, std::nullopt,
            id_);
        if (after_native_) pause_();
        EXPECT_EQ(result.size(), 1);
        int64_t value = ToInt(ErrorCode::INTERNAL_ERROR);
        if (result.size() == 1) {
            value = result.front() ? *result.front()
                                   : ToInt(result.front().error());
        } else {
            LOG(ERROR) << "Dummy drain read returned " << result.size()
                       << " results for one key";
        }
        finished.set_value(value);
        return value;
    }

    std::promise<void> reached;
    std::promise<void> release;
    std::promise<int64_t> finished;

   private:
    void pause_() {
        reached.set_value();
        released_.wait();
    }
    RealClient& client_;
    UUID id_;
    bool after_native_;
    std::future<void> released_;
};

void CheckDummyRpcDrain(ClientConfig config, const WriteConfig& write_config,
                        bool after_native) {
    SharedFile file;
    ASSERT_NO_FATAL_FAILURE(file.init());
    SharedFile local_buffer;
    ASSERT_NO_FATAL_FAILURE(local_buffer.init());
    const auto id = GenerateUuid();
    config.ipc_socket_path = "ipc_drain_" + std::to_string(getpid()) + "_" +
                             std::to_string(id.first);
    ClientOwner owner;
    ASSERT_EQ(owner.client->setup(config), 0);
    ASSERT_NO_FATAL_FAILURE(
        RegisterShm(config.ipc_socket_path, file.fd(), id, 0x100000));
    ASSERT_NO_FATAL_FAILURE(RegisterShm(config.ipc_socket_path,
                                        local_buffer.fd(), id, 0x200000, true));
    const std::string value = "drain the complete Dummy handler";
    ASSERT_EQ(owner.client->put("drain_key", value, write_config), 0);
    auto context = RealClientTestHelper::find_shm_context(*owner.client, id);
    // Retain the native object: close must call stop(), not rely on
    // destruction.
    ASSERT_NE(context, nullptr);
    auto native = RealClientTestHelper::native_client(*owner.client);
    std::weak_ptr<ClientServiceImpl> native_lifetime = native;
    PausedDummyRead handler(*owner.client, id, after_native);
    auto reached = handler.reached.get_future();
    auto finished = handler.finished.get_future();
    auto exited = RealClientTestHelper::start_paused_dummy_read_server(
        *owner.client, handler);
    ASSERT_FALSE(exited.hasResult());
    const auto port = RealClientTestHelper::dummy_rpc_port(*owner.client);
    auto response = std::async(std::launch::async, [&] {
        coro_rpc::coro_rpc_client peer;
        auto connected = async_simple::coro::syncAwait(
            peer.connect("127.0.0.1", std::to_string(port)));
        EXPECT_FALSE(connected);
        return async_simple::coro::syncAwait(
            peer.call<&PausedDummyRead::read>());
    });
    const auto entered = reached.wait_for(std::chrono::seconds(5));
    if (entered != std::future_status::ready) {
        handler.release.set_value();
        EXPECT_EQ(owner.client->tear_down_all(), 0);
        response.get();
        FAIL() << "Dummy handler did not reach its pause point";
    }
    auto closed = std::async(std::launch::async,
                             [&] { return owner.client->tear_down_all(); });
    EXPECT_EQ(closed.wait_for(std::chrono::milliseconds(100)),
              std::future_status::timeout);
    // Acceptor shutdown happens after native Stop has completed.
    const auto stop_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!exited.hasResult() &&
           std::chrono::steady_clock::now() < stop_deadline) {
        std::this_thread::yield();
    }
    EXPECT_TRUE(exited.hasResult());
    auto late = native->is_exist("late");
    EXPECT_FALSE(late);
    if (!late) EXPECT_EQ(late.error(), ErrorCode::SHUTTING_DOWN);
    // Dummy SHM must survive native Stop until the complete handler exits.
    EXPECT_EQ(RealClientTestHelper::find_shm_context(*owner.client, id),
              context);
    {
        SharedMutexLocker lock(&context->mutex, SHARED_LOCK);
        EXPECT_EQ(context->mapped_shms.size(), 2);
        EXPECT_NE(context->client_buffer_allocator, nullptr);
        EXPECT_NE(context->client_buffer_allocator,
                  native->local_buffer_allocator_);
    }
    // Exercise the common rejection matrix once; both cases keep their own
    // handler-lifetime and read-result assertions.
    std::future<void> late_requests;
    if (!after_native) {
        late_requests = std::async(std::launch::async, [&] {
            const auto expect_shutdown = [](const auto& result) {
                EXPECT_FALSE(result);
                if (!result) {
                    EXPECT_EQ(result.error(), ErrorCode::SHUTTING_DOWN);
                }
            };
            EXPECT_NE(owner.client->get_deployment_mode(),
                      DeploymentMode::UNKNOWN);
            EXPECT_FALSE(owner.client->is_initialized());
            expect_shutdown(owner.client->service_ready_internal());
            expect_shutdown(owner.client->unmap_shm_internal(id));
            struct stat original{};
            ASSERT_EQ(fstat(file.fd(), &original), 0);
            const int rejected_fd = dup(file.fd());
            ASSERT_GE(rejected_fd, 0);
            expect_shutdown(RealClientTestHelper::map_shm(
                *owner.client, rejected_fd, 0x100000, SharedFile::TEST_SIZE,
                false, id));
            ExpectFdConsumed(rejected_fd, original);
            EXPECT_EQ(RealClientTestHelper::find_shm_context(*owner.client, id),
                      context);

            const std::span<const char> payload(value.data(), value.size());
            expect_shutdown(owner.client->put_dummy_helper("late_put", payload,
                                                           write_config, id));
            expect_shutdown(owner.client->put_batch_dummy_helper(
                {"late_batch_put"}, {payload}, write_config, id));
            expect_shutdown(owner.client->put_parts_dummy_helper(
                "late_put_parts", {payload}, write_config, id));
            auto late_writes = owner.client->batch_put_from_dummy_helper(
                {"late_put_from"}, {0x100000}, {value.size()}, write_config,
                id);
            EXPECT_EQ(late_writes.size(), 1);
            for (const auto& result : late_writes) expect_shutdown(result);
            auto late_reads = owner.client->batch_get_into_dummy_helper(
                {"drain_key"}, {0x100000}, {SharedFile::TEST_SIZE},
                std::nullopt, id);
            EXPECT_EQ(late_reads.size(), 1);
            for (const auto& result : late_reads) expect_shutdown(result);
            expect_shutdown(
                owner.client->get_dummy_helper("drain_key", std::nullopt, id));
            {
                SharedMutexLocker lock(&context->mutex, SHARED_LOCK);
                if (context->client_buffer_allocator) {
                    // All temporary write buffers must have been returned.
                    auto whole_pool =
                        context->client_buffer_allocator->allocate(
                            SharedFile::TEST_SIZE);
                    EXPECT_TRUE(whole_pool.has_value());
                }
            }
        });
        EXPECT_EQ(late_requests.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
    }
    native.reset();
    // Release the handler before collecting a timed-out or failed task.
    handler.release.set_value();
    if (!after_native) late_requests.get();
    // stop() may close the response connection; server-side completion matters.
    response.get();
    EXPECT_EQ(closed.get(), 0);
    if (after_native) {
        EXPECT_EQ(finished.get(), static_cast<int64_t>(value.size()));
        EXPECT_EQ(std::string(static_cast<char*>(file.data), value.size()),
                  value);
    } else {
        EXPECT_EQ(finished.get(), ToInt(ErrorCode::SHUTTING_DOWN));
        EXPECT_EQ(
            std::string(static_cast<char*>(file.data), SharedFile::TEST_SIZE),
            std::string(SharedFile::TEST_SIZE, 0x5a));
    }
    EXPECT_TRUE(native_lifetime.expired());
    EXPECT_TRUE(context->mapped_shms.empty());
    EXPECT_EQ(context->client_buffer_allocator, nullptr);
    EXPECT_EQ(RealClientTestHelper::find_shm_context(*owner.client, id),
              nullptr);
    if (!after_native) {
        auto ping = owner.client->ping(id);
        EXPECT_FALSE(ping);
        if (!ping) EXPECT_EQ(ping.error(), ErrorCode::SHUTTING_DOWN);
    }
}

}  // namespace

TEST_F(RealClientDeploymentTest, ByteBatchFailureReleasesAllTemporaryBuffers) {
    ClientOwner owner;
    auto config = deployment_config_();
    config.enable_metric_collection = true;
    auto& real = *owner.client;
    ASSERT_EQ(real.setup(config), 0);
    auto service = RealClientTestHelper::native_client(real);
    ASSERT_NE(service, nullptr);
    ASSERT_NE(service->get_metrics(), nullptr);
    auto& metrics = service->get_metrics()->total_request;
    const auto local = local_write_config_();
    const std::string full(config.local_buffer_size, 'a');
    const std::string next = "second value";
    const std::vector<std::string> keys{"first", "second"};
    const auto before = metrics.put_requests.value();
    EXPECT_EQ(real.put_batch(keys, {full, next}, local),
              ToInt(ErrorCode::INVALID_PARAMS));
    EXPECT_EQ(metrics.inflight.value(), 0);
    EXPECT_EQ(metrics.put_requests.value(), before + 2);
    EXPECT_EQ(real.batch_is_exist(keys), std::vector<int>(2, 0));
    const auto& pool = service->local_buffer_allocator_;
    ASSERT_NE(pool, nullptr);
    EXPECT_TRUE(pool->allocate(pool->size()).has_value());
    ASSERT_EQ(real.put_parts("merged", {next, next}, local), 0);
    auto result = service->get("merged");
    ASSERT_TRUE(result);
    EXPECT_EQ(
        std::string(static_cast<char*>((*result)->ptr()), (*result)->size()),
        next + next);
    EXPECT_EQ(metrics.inflight.value(), 0);
}

TEST_F(RealClientDeploymentTest, BatchPutConcatenatesVariableLengthParts) {
    ClientOwner owner;
    auto config = deployment_config_();
    config.start_local_only = true;
    ASSERT_EQ(owner.client->setup(config), 0);
    auto service = RealClientTestHelper::native_client(*owner.client);
    ASSERT_NE(service, nullptr);

    const std::string a = "one", b("t\0wo", 4), c = "three";
    const std::span<const char> first[] = {a, b, c};
    const std::span<const char> second[] = {b};
    const ClientServiceImpl::ValueParts values[] = {first, second};
    auto writes =
        service->batch_put({"first", "second"}, values, local_write_config_());
    ASSERT_EQ(writes.size(), 2u);
    ASSERT_TRUE(writes[0]);
    ASSERT_TRUE(writes[1]);
    const auto reads = owner.client->batch_get_buffer({"first", "second"});
    ASSERT_EQ(reads.size(), 2u);
    ASSERT_NE(reads[0], nullptr);
    ASSERT_NE(reads[1], nullptr);
    EXPECT_EQ(
        std::string(static_cast<char*>(reads[0]->ptr()), reads[0]->size()),
        a + b + c);
    EXPECT_EQ(
        std::string(static_cast<char*>(reads[1]->ptr()), reads[1]->size()), b);
}

TEST_F(RealClientDeploymentTest, MetadataBatchAbortsOnAllocationFailure) {
    ClientOwner owner;
    auto config = deployment_config_();
    config.start_local_only = true;
    config.enable_metric_collection = true;
    auto& real = *owner.client;
    ASSERT_EQ(real.setup(config), 0);

    const std::vector<std::string> keys{"first", "too_big", "empty"};
    const std::string header("m\0", 2);
    const std::string value = "data";
    // The second value fits by itself but not while the first is held.
    const std::string too_big(config.local_buffer_size - header.size(), 'x');
    const auto local = local_write_config_();
    auto results = real.batch_put_with_metadata(
        keys, {header, header, header},
        {value, too_big, std::span<const char>{}}, local);
    EXPECT_EQ(results,
              std::vector<int>(keys.size(), ToInt(ErrorCode::INVALID_PARAMS)));
    EXPECT_EQ(real.batch_is_exist(keys), std::vector<int>(keys.size(), 0));
    {
        auto service = RealClientTestHelper::native_client(real);
        ASSERT_NE(service, nullptr);
        ASSERT_NE(service->get_metrics(), nullptr);
        auto& metrics = service->get_metrics()->total_request;
        EXPECT_EQ(metrics.put_requests.value(), 3);
        EXPECT_EQ(metrics.put_failures.value(), 3);
        EXPECT_EQ(metrics.put_bytes.value(), 0);
        const auto& pool = service->local_buffer_allocator_;
        ASSERT_NE(pool, nullptr);
        auto held = pool->allocate(pool->size());
        ASSERT_TRUE(held);
        EXPECT_EQ(
            real.batch_put_with_metadata({"blocked"}, {header}, {value}, local),
            std::vector<int>{ToInt(ErrorCode::INVALID_PARAMS)});
        EXPECT_EQ(metrics.put_requests.value(), 4);
        EXPECT_EQ(metrics.put_failures.value(), 4);
        EXPECT_EQ(metrics.put_bytes.value(), 0);
        EXPECT_EQ(metrics.inflight.value(), 0);
    }
    EXPECT_EQ(real.is_exist("blocked"), 0);
    // Retry a valid batch after the failed allocations have been released.
    const std::vector<std::string> retry_keys{keys[0], keys[2]};
    results = real.batch_put_with_metadata(
        retry_keys, {header, header}, {value, std::span<const char>{}}, local);
    ASSERT_EQ(results, std::vector<int>(retry_keys.size(), 0));
    auto reads = real.batch_get_buffer(retry_keys);
    ASSERT_EQ(reads.size(), 2u);
    ASSERT_NE(reads[0], nullptr);
    ASSERT_NE(reads[1], nullptr);
    EXPECT_EQ(
        std::string(static_cast<char*>(reads[0]->ptr()), reads[0]->size()),
        header + value);
    EXPECT_EQ(
        std::string(static_cast<char*>(reads[1]->ptr()), reads[1]->size()),
        header);

    ASSERT_EQ(real.tear_down_all(), 0);
    EXPECT_EQ(real.batch_put_with_metadata({"late"}, {header}, {value}, local),
              std::vector<int>{ToInt(ErrorCode::SHUTTING_DOWN)});
}

TEST_F(RealClientDeploymentTest, DummyBytesUseShmWhenTheRealPoolIsFull) {
    SharedFile file;
    ASSERT_NO_FATAL_FAILURE(file.init());
    const auto id = GenerateUuid();
    ClientOwner owner;
    auto& real = *owner.client;
    auto config = deployment_config_();
    config.start_local_only = true;
    config.ipc_socket_path = "ipc_external_pool_" + std::to_string(id.first);
    ASSERT_EQ(real.setup(config), 0);
    constexpr uint64_t DUMMY_BASE = 0x100000;
    ASSERT_NO_FATAL_FAILURE(
        RegisterShm(config.ipc_socket_path, file.fd(), id, DUMMY_BASE, true));
    auto service = RealClientTestHelper::native_client(real);
    ASSERT_NE(service, nullptr);
    const auto& pool = service->local_buffer_allocator_;
    ASSERT_NE(pool, nullptr);
    auto held = pool->allocate(pool->size());
    ASSERT_TRUE(held);
    const std::string value = "SHM data";
    const std::span<const char> bytes(value);
    const auto local = local_write_config_();
    EXPECT_EQ(real.put("full", bytes, local), ToInt(ErrorCode::INVALID_PARAMS));
    ASSERT_TRUE(real.put_dummy_helper("single", bytes, local, id));
    ASSERT_TRUE(real.put_batch_dummy_helper({"batch"}, {bytes}, local, id));
    ASSERT_TRUE(
        real.put_parts_dummy_helper("parts", {bytes, bytes}, local, id));
    auto result = real.get_dummy_helper("parts", std::nullopt, id);
    ASSERT_TRUE(result);
    EXPECT_EQ(*result, value + value);
    auto batch = real.get_batch_dummy_helper({"single", "missing", "batch"},
                                             std::nullopt, id);
    ASSERT_EQ(batch.size(), 3u);
    ASSERT_TRUE(batch[0]);
    EXPECT_FALSE(batch[1]);
    ASSERT_TRUE(batch[2]);
    ASSERT_TRUE(real.unmap_shm_internal(id));
    // Overwrite the backing file after detachment. Replies own their bytes.
    std::memset(file.data, 0, SharedFile::TEST_SIZE);
    EXPECT_EQ(*result, value + value);
    EXPECT_EQ(*batch[0], value);
    EXPECT_EQ(*batch[2], value);
}

TEST_F(RealClientDeploymentTest,
       CloseBeforeAdmissionRejectsBytesAndKeepsReadHandle) {
    ClientOwner owner;
    auto config = deployment_config_();
    config.enable_metric_collection = true;
    auto& real = *owner.client;
    ASSERT_EQ(real.setup(config), 0);
    const std::string value = "still readable after close";
    const auto local = local_write_config_();
    ASSERT_EQ(real.put("before", value, local), 0);
    auto handle = real.get_buffer("before");
    ASSERT_NE(handle, nullptr);

    // A caller can hold the Service reference without having entered it yet.
    auto service = RealClientTestHelper::native_client(real);
    ASSERT_NE(service, nullptr);
    ASSERT_NE(service->get_metrics(), nullptr);
    EXPECT_EQ(service->get_metrics()->total_request.inflight.value(), 0);
    EXPECT_EQ(real.tear_down_all(), 0);
    EXPECT_EQ(service->get_health_status(), "STOPPED");
    EXPECT_EQ(RealClientTestHelper::native_client(real), nullptr);
    EXPECT_EQ(real.get_hostname(), "");
    EXPECT_EQ(real.put("late", value, local), ToInt(ErrorCode::SHUTTING_DOWN));
    EXPECT_EQ(real.batch_is_exist({"late", "before"}),
              std::vector<int>(2, ToInt(ErrorCode::SHUTTING_DOWN)));

    const std::span<const char> bytes(value);
    auto late = service->put("late", {&bytes, 1}, local);
    ASSERT_FALSE(late);
    EXPECT_EQ(late.error(), ErrorCode::SHUTTING_DOWN);
    auto writes = service->batch_put({"one", "two"}, {bytes, bytes}, local);
    const std::span<const char> parts[] = {bytes, bytes};
    const ClientServiceImpl::ValueParts values[] = {parts, parts};
    auto segmented = service->batch_put({"one", "two"}, values, local);
    auto reads = service->batch_get({"before", "late"});
    ASSERT_EQ(writes.size(), 2u);
    ASSERT_EQ(segmented.size(), 2u);
    ASSERT_EQ(reads.size(), 2u);
    for (size_t i = 0; i < writes.size(); ++i) {
        ASSERT_FALSE(writes[i]);
        ASSERT_FALSE(segmented[i]);
        ASSERT_FALSE(reads[i]);
        EXPECT_EQ(writes[i].error(), ErrorCode::SHUTTING_DOWN);
        EXPECT_EQ(segmented[i].error(), ErrorCode::SHUTTING_DOWN);
        EXPECT_EQ(reads[i].error(), ErrorCode::SHUTTING_DOWN);
    }
    EXPECT_EQ(service->get_metrics()->total_request.inflight.value(), 0);
    std::weak_ptr<ClientServiceImpl> lifetime = service;
    service.reset();
    EXPECT_TRUE(lifetime.expired());
    EXPECT_EQ(std::string(static_cast<char*>(handle->ptr()), handle->size()),
              value);
}

TEST_F(RealClientDeploymentTest, OnlyServiceCountsAndDrainsRealRead) {
    PausedReadMaster master(master_.get_wrapped());
    ASSERT_TRUE(master.start());
    ClientOwner owner;
    auto config = deployment_config_();
    config.master_server_entry = master.address();
    config.enable_metric_collection = true;
    auto& real = *owner.client;
    ASSERT_EQ(real.setup(config), 0);
    auto native = RealClientTestHelper::native_client(real);
    ASSERT_NE(native, nullptr);
    ASSERT_NE(native->get_metrics(), nullptr);
    auto& inflight = native->get_metrics()->total_request.inflight;
    auto invalid = local_write_config_();
    invalid.local_write_waterline = 0.0;
    EXPECT_EQ(real.put("invalid", std::string("payload"), invalid),
              ToInt(ErrorCode::INVALID_PARAMS));
    EXPECT_EQ(inflight.value(), 0);

    auto read = std::async(std::launch::async,
                           [&] { return real.get_buffer("paused_read"); });
    if (!master.wait_for_read()) {
        master.release();
        read.get();
        FAIL() << "Real read did not reach Master";
    }
    EXPECT_EQ(inflight.value(), 1);
    auto closed =
        std::async(std::launch::async, [&] { return real.tear_down_all(); });
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    // STOPPING is published just before the tracker closes admission.
    while (native->local_inflight_tracker_.is_running() &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    EXPECT_FALSE(native->local_inflight_tracker_.is_running());
    EXPECT_EQ(native->get_health_status(), "STOPPING");
    // The public reference is gone even while the old service is draining.
    EXPECT_EQ(RealClientTestHelper::native_client(real), nullptr);
    auto late = std::async(std::launch::async, [&] {
        EXPECT_EQ(real.is_exist("late"), ToInt(ErrorCode::SHUTTING_DOWN));
        auto result = native->get("late");
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::SHUTTING_DOWN);
    });
    EXPECT_EQ(late.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    EXPECT_EQ(closed.wait_for(std::chrono::milliseconds(0)),
              std::future_status::timeout);
    master.release();
    late.get();
    EXPECT_EQ(read.get(), nullptr);
    EXPECT_EQ(closed.get(), 0);
    EXPECT_EQ(inflight.value(), 0);
}

TEST_F(RealClientDeploymentTest, CloseKeepsShmUntilPendingRpcLeaves) {
    SharedFile file;
    ASSERT_NO_FATAL_FAILURE(file.init());
    const auto id = GenerateUuid();
    ClientOwner owner;
    auto& real = *owner.client;
    auto config = deployment_config_();
    config.start_local_only = true;
    config.enable_metric_collection = true;
    config.ipc_socket_path = "ipc_lookup_" + std::to_string(id.first);
    ASSERT_TRUE(real.setup_internal(config, true, 2, 0));
    ASSERT_NO_FATAL_FAILURE(
        RegisterShm(config.ipc_socket_path, file.fd(), id, 0x100000));
    auto native = RealClientTestHelper::native_client(real);
    ASSERT_NE(native, nullptr);
    ASSERT_NE(native->get_metrics(), nullptr);
    ShmRpcPeer peer;
    ASSERT_TRUE(peer.connect(RealClientTestHelper::dummy_rpc_port(real)));
    const auto context = RealClientTestHelper::find_shm_context(real, id);
    ASSERT_NE(context, nullptr);

    // This peer has no heartbeat. Only the reader can take another reference
    // before it blocks on the context lock, before address translation.
    std::unique_lock<SharedMutex> pause(context->mutex);
    const auto owners = context.use_count();
    auto read = std::async(std::launch::async, [&] {
        return peer.read({"late"}, {0x100000}, {SharedFile::TEST_SIZE}, id);
    });
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (context.use_count() == owners &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    EXPECT_GT(context.use_count(), owners);
    EXPECT_EQ(native->get_metrics()->total_request.inflight.value(), 0);
    auto closed =
        std::async(std::launch::async, [&] { return real.tear_down_all(); });
    const auto stop_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (native->get_health_status() != "STOPPED" &&
           std::chrono::steady_clock::now() < stop_deadline) {
        std::this_thread::yield();
    }
    EXPECT_EQ(native->get_health_status(), "STOPPED");
    EXPECT_EQ(closed.wait_for(std::chrono::milliseconds(0)),
              std::future_status::timeout);
    EXPECT_EQ(RealClientTestHelper::find_shm_context(real, id), context);
    EXPECT_EQ(context->mapped_shms.size(), 1);
    pause.unlock();
    // Closing the connection may discard the rejection response.
    auto response = read.get();
    EXPECT_EQ(closed.get(), 0);
    if (response) {
        ASSERT_EQ(response->size(), 1u);
        ASSERT_FALSE(response->front());
        EXPECT_EQ(response->front().error(), ErrorCode::SHUTTING_DOWN);
    }
    EXPECT_TRUE(RealClientTestHelper::shm_mappings_empty(*context));
    EXPECT_EQ(std::string(static_cast<char*>(file.data), SharedFile::TEST_SIZE),
              std::string(SharedFile::TEST_SIZE, 0x5a));
}

TEST_F(RealClientDeploymentTest, DummyRpcStopWaitsBeforeNativeEntry) {
    CheckDummyRpcDrain(deployment_config_(), local_write_config_(), false);
}

TEST_F(RealClientDeploymentTest, DummyRpcStopWaitsAfterNativeReturn) {
    CheckDummyRpcDrain(deployment_config_(), local_write_config_(), true);
}

TEST_F(RealClientDeploymentTest, DummyGetIntoRespectsCapacityAndShmBounds) {
    DummyDeployment deployment;
    ASSERT_NO_FATAL_FAILURE(deployment.init(deployment_config_()));
    auto& dummy = deployment.dummy;
    const std::string key = "dummy_get_into";
    const std::string value(512, 'v');
    ASSERT_EQ(dummy.put(key, value, local_write_config_()), 0);

    auto* buffer = reinterpret_cast<char*>(
        dummy.alloc_from_mem_pool(SharedFile::TEST_SIZE));
    ASSERT_NE(buffer, nullptr);
    auto shm = ShmHelper::get_instance()->get_shm(buffer);
    ASSERT_NE(shm, nullptr);
    // Model page padding even on hosts without HugeTLB pages.
    constexpr size_t REQUESTED_BYTES = 3073;
    shm->requested_size = REQUESTED_BYTES;
    const std::string sentinel(SharedFile::TEST_SIZE, 0x5a);
    std::memcpy(buffer, sentinel.data(), sentinel.size());
    const int invalid = ToInt(ErrorCode::INVALID_PARAMS);
    ASSERT_EQ(dummy.get_into(key, buffer, value.size()), invalid);
    ASSERT_EQ(dummy.register_buffer(buffer, shm->size), 0);

    constexpr size_t BUFFER_OFFSET = 256;
    auto* destination = buffer + BUFFER_OFFSET;
    ASSERT_EQ(dummy.get_into(key, destination, 1024), value.size());
    auto expected = sentinel;
    expected.replace(BUFFER_OFFSET, value.size(), value);
    EXPECT_EQ(std::string(buffer, sentinel.size()), expected);

    std::memcpy(buffer, sentinel.data(), sentinel.size());
    ASSERT_EQ(dummy.get_into(key, destination, 511), invalid);
    ASSERT_EQ(dummy.get_into(key, destination, 0), invalid);
    ASSERT_EQ(dummy.get_into("missing", destination, 1024),
              ToInt(ErrorCode::OBJECT_NOT_FOUND));
    ASSERT_EQ(dummy.get_into("missing", destination, 0),
              ToInt(ErrorCode::OBJECT_NOT_FOUND));
    ASSERT_EQ(dummy.get_into(key, nullptr, value.size()), invalid);
    ASSERT_EQ(dummy.get_into(key, destination, SIZE_MAX), invalid);
    ASSERT_EQ(dummy.get_into(key, buffer + REQUESTED_BYTES, value.size()),
              invalid);
    auto* last = buffer + REQUESTED_BYTES - value.size();
    ASSERT_EQ(dummy.get_into(key, last, value.size() + 1), invalid);
    EXPECT_EQ(std::string(buffer, sentinel.size()), sentinel);

    ASSERT_EQ(dummy.get_into(key, last, value.size()), value.size());
    EXPECT_EQ(std::string(last, value.size()), value);
    ASSERT_EQ(dummy.unregister_buffer(buffer), 0);
    EXPECT_EQ(dummy.get_into(key, buffer, value.size()), invalid);
}

TEST_F(RealClientDeploymentTest, DummyGetIntoForwardsReadConfig) {
    auto config = deployment_config_();
    ClientOwner peer;
    ASSERT_EQ(peer.client->setup(config), 0);
    DummyDeployment deployment;
    config.runtime_config_json["read"]["p2p_config"]["priority_limit"] = 101;
    ASSERT_NO_FATAL_FAILURE(deployment.init(config));
    auto service = RealClientTestHelper::native_client(*deployment.real.client);
    auto remote = RealClientTestHelper::native_client(*peer.client);
    ASSERT_NE(service, nullptr);
    ASSERT_NE(remote, nullptr);
    ASSERT_TRUE(WaitForRoutableClient(service->get_master_client(),
                                      remote->get_client_id()));

    // Seed only the priority-100 peer so a local hit cannot bypass filtering.
    const std::string key = "dummy_remote_get_into";
    const std::string value = "remote";
    ASSERT_EQ(peer.client->put(key, value, local_write_config_()), 0);
    auto& dummy = deployment.dummy;
    auto* target = deployment.host_buffer;
    ASSERT_EQ(dummy.get_into(key, target, 64),
              ToInt(ErrorCode::REPLICA_IS_NOT_READY));
    ASSERT_EQ(dummy.get_into(key, target, value.size() - 1, ReadConfig{}),
              ToInt(ErrorCode::INVALID_PARAMS));
    EXPECT_EQ(std::string(target, 64), std::string(64, 0x5a));
    ASSERT_EQ(dummy.get_into(key, target, 64, ReadConfig{}), value.size());
    EXPECT_EQ(std::string(target, 64),
              value + std::string(64 - value.size(), 0x5a));
}

TEST(DummyBatchExistsTest, ReturnsRpcErrorsPerKey) {
    DummyClient dummy;
    EXPECT_EQ(dummy.batch_is_exist({"one", "two"}),
              std::vector<int>(2, ToInt(ErrorCode::RPC_FAIL)));
}

TEST(DummyGetIntoTest, RejectsMalformedBatchReplies) {
    struct StubDummy : DummyClient {
        std::vector<int64_t> reply;
        std::vector<int64_t> batch_get_into(
            const std::vector<std::string>&, const std::vector<void*>&,
            const std::vector<size_t>&,
            const std::optional<ReadConfig>&) override {
            return reply;
        }
    } dummy;

    char target = 0;
    const int failure = ToInt(ErrorCode::RPC_FAIL);
    EXPECT_EQ(dummy.get_into("key", &target, 1), failure);
    dummy.reply = {1, 1};
    EXPECT_EQ(dummy.get_into("key", &target, 1), failure);
    dummy.reply = {2};
    EXPECT_EQ(dummy.get_into("key", &target, 1), failure);
    dummy.reply = {ToInt(ErrorCode::SHUTTING_DOWN)};
    EXPECT_EQ(dummy.get_into("key", &target, 1),
              ToInt(ErrorCode::SHUTTING_DOWN));
}

TEST_F(RealClientDeploymentTest, DummyPutFromKeepsExistingLocalValue) {
    DummyDeployment deployment;
    ASSERT_NO_FATAL_FAILURE(deployment.init(deployment_config_()));
    auto& dummy = deployment.dummy;
    const auto local = local_write_config_();
    const std::string key = "dummy_put_from";
    const std::string first = "first_value";
    const std::string second = "second_value_longer";
    auto* source = deployment.host_buffer + 128;
    auto* target = deployment.host_buffer + 256;

    std::memcpy(source, first.data(), first.size());
    ASSERT_EQ(dummy.put_from(key, source, first.size(), local), 0);
    std::memcpy(source, second.data(), second.size());
    ASSERT_EQ(dummy.put_from(key, source, second.size(), local), 0);
    ASSERT_EQ(dummy.get_into(key, target, second.size()), first.size());
    EXPECT_EQ(std::string(target, first.size()), first);
}

TEST_F(RealClientDeploymentTest, DummyPutFromChecksLengthAndShmBounds) {
    DummyDeployment deployment;
    ASSERT_NO_FATAL_FAILURE(deployment.init(deployment_config_()));
    auto& dummy = deployment.dummy;
    auto* buffer = reinterpret_cast<char*>(
        dummy.alloc_from_mem_pool(SharedFile::TEST_SIZE));
    ASSERT_NE(buffer, nullptr);
    auto shm = ShmHelper::get_instance()->get_shm(buffer);
    ASSERT_NE(shm, nullptr);
    constexpr size_t REQUESTED_BYTES = 3073;
    shm->requested_size = REQUESTED_BYTES;
    const auto local = local_write_config_();
    const int invalid = ToInt(ErrorCode::INVALID_PARAMS);
    const std::string key = "dummy_put_from_invalid";
    ASSERT_EQ(dummy.put_from(key, buffer, 1, local), invalid);
    ASSERT_EQ(dummy.register_buffer(buffer, shm->size), 0);
    ASSERT_EQ(dummy.put_from(key, buffer, 0, local), invalid);
    ASSERT_EQ(dummy.put_from(key, nullptr, 1, local), invalid);
    ASSERT_EQ(dummy.put_from(key, buffer + 1, SIZE_MAX, local), invalid);
    ASSERT_EQ(dummy.put_from(key, buffer + REQUESTED_BYTES, 1, local), invalid);
    auto* last = buffer + REQUESTED_BYTES - 1;
    ASSERT_EQ(dummy.put_from(key, last, 2, local), invalid);
    EXPECT_EQ(dummy.is_exist(key), 0);

    *last = 'v';
    ASSERT_EQ(dummy.put_from("last_byte", last, 1, local), 0);
    ASSERT_EQ(dummy.get_into("last_byte", deployment.host_buffer, 1), 1);
    EXPECT_EQ(*deployment.host_buffer, 'v');
    ASSERT_EQ(dummy.unregister_buffer(buffer), 0);
    EXPECT_EQ(dummy.put_from(key, buffer, 1, local), invalid);
}

TEST_F(RealClientDeploymentTest, DummyPutFromForwardsWriteConfig) {
    auto config = deployment_config_();
    ClientOwner peer;
    auto peer_config = config;
    peer_config.tiered_backend_config["tiers"][0]["tags"].append("peer");
    ASSERT_EQ(peer.client->setup(peer_config), 0);
    DummyDeployment deployment;
    config.runtime_config_json["write"]["remote_weight"] = 1.0;
    ASSERT_NO_FATAL_FAILURE(deployment.init(config));
    auto service = RealClientTestHelper::native_client(*deployment.real.client);
    auto remote = RealClientTestHelper::native_client(*peer.client);
    ASSERT_NE(service, nullptr);
    ASSERT_NE(remote, nullptr);
    ASSERT_TRUE(WaitForRoutableClient(service->get_master_client(),
                                      remote->get_client_id()));

    auto& dummy = deployment.dummy;
    auto* source = deployment.host_buffer;
    const std::string value = "remote";
    std::memcpy(source, value.data(), value.size());
    ASSERT_EQ(dummy.put_from("remote", source, value.size()), 0);
    auto descriptors = peer.client->get_replica_desc("remote");
    ASSERT_EQ(descriptors.size(), 1u);
    EXPECT_EQ(descriptors.front().client_id, remote->get_client_id());
    auto result = peer.client->get_buffer("remote");
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(std::string(static_cast<char*>(result->ptr()), result->size()),
              value);

    ASSERT_EQ(dummy.put_from("local", source, value.size(), WriteConfig{}), 0);
    descriptors = deployment.real.client->get_replica_desc("local");
    ASSERT_EQ(descriptors.size(), 1u);
    EXPECT_EQ(descriptors.front().client_id, service->get_client_id());

    WriteConfig filtered;
    filtered.remote_weight = 1.0;
    filtered.tag_filters = {"peer"};
    EXPECT_EQ(dummy.put_from("filtered", source, value.size(), filtered),
              ToInt(ErrorCode::NO_AVAILABLE_CANDIDATE));
    auto invalid = local_write_config_();
    invalid.local_write_waterline = 0.0;
    EXPECT_EQ(dummy.put_from("invalid", source, value.size(), invalid),
              ToInt(ErrorCode::INVALID_PARAMS));
    EXPECT_EQ(dummy.put_from("remote", source, 0),
              ToInt(ErrorCode::INVALID_PARAMS));
}

TEST(DummyPutFromTest, ReturnsFirstBatchResultOrMinusOne) {
    struct StubDummy : DummyClient {
        std::vector<int> reply;
        std::vector<int> batch_put_from(
            const std::vector<std::string>&, const std::vector<void*>&,
            const std::vector<size_t>&,
            const std::optional<WriteConfig>&) override {
            return reply;
        }
    } dummy;

    char source = 'v';
    EXPECT_EQ(dummy.put_from("key", &source, 1), -1);
    dummy.reply = {0, ToInt(ErrorCode::INVALID_PARAMS)};
    EXPECT_EQ(dummy.put_from("key", &source, 1), 0);
    dummy.reply = {ToInt(ErrorCode::RPC_FAIL)};
    EXPECT_EQ(dummy.put_from("key", &source, 1), ToInt(ErrorCode::RPC_FAIL));
}

TEST_F(RealClientDeploymentTest, DummyBatchIoUsesCurrentRealClientConfig) {
    const auto config = deployment_config_();
    ClientOwner peer;
    ASSERT_EQ(peer.client->setup(config), 0);
    DummyDeployment deployment;
    ASSERT_NO_FATAL_FAILURE(deployment.init(config));
    auto service = RealClientTestHelper::native_client(*deployment.real.client);
    auto remote = RealClientTestHelper::native_client(*peer.client);
    ASSERT_NE(service, nullptr);
    ASSERT_NE(remote, nullptr);
    ASSERT_TRUE(WaitForRoutableClient(service->get_master_client(),
                                      remote->get_client_id()));

    // Both clients have a single priority-100 tier. Force writes through
    // the master and keep reads remote so local hits cannot bypass the filter.
    auto& runtime = service->get_runtime_config_store();
    Json::Value patch;
    patch["write"]["remote_weight"] = 1.0;
    patch["write"]["priority_limit"] = 101;
    patch["read"]["p2p_config"]["priority_limit"] = 101;
    ASSERT_TRUE(runtime.load_from_json(patch));

    auto& dummy = deployment.dummy;
    auto* source = deployment.host_buffer;
    auto* destination = source + 64;
    std::memcpy(source, "onetwo", 6);
    const std::vector<void*> sources{source, source + 3};
    const std::vector<void*> targets{destination, destination + 3};
    const std::vector<size_t> sizes{3, 3};
    const std::vector<std::string> keys{"first", "second"};
    const std::vector<int> no_route(2,
                                    ToInt(ErrorCode::NO_AVAILABLE_CANDIDATE));
    const std::vector<int64_t> filtered(2,
                                        ToInt(ErrorCode::REPLICA_IS_NOT_READY));
    const std::vector<int> written(2, 0);
    const std::vector<int64_t> bytes_read{3, 3};

    EXPECT_EQ(dummy.batch_put_from(keys, sources, sizes), no_route);
    EXPECT_EQ(dummy.batch_put_from(keys, sources, sizes, std::nullopt),
              no_route);
    ASSERT_EQ(dummy.batch_put_from({"local-a", "local-b"}, sources, sizes,
                                   WriteConfig{}),
              written);
    WriteConfig remote_only;
    remote_only.remote_weight = 1.0;
    ASSERT_EQ(dummy.batch_put_from(keys, sources, sizes, remote_only), written);
    EXPECT_EQ(dummy.batch_get_into(keys, targets, sizes), filtered);
    EXPECT_EQ(dummy.batch_get_into(keys, targets, sizes, std::nullopt),
              filtered);
    ASSERT_EQ(dummy.batch_get_into(keys, targets, sizes, ReadConfig{}),
              bytes_read);
    EXPECT_EQ(std::string(destination, 6), "onetwo");

    // Use fresh keys after the update to avoid reusing a cached route.
    patch["write"]["priority_limit"] = 0;
    patch["read"]["p2p_config"]["priority_limit"] = 0;
    ASSERT_TRUE(runtime.load_from_json(patch));
    const std::vector<std::string> updated{"third", "fourth"};
    ASSERT_EQ(dummy.batch_put_from(updated, sources, sizes), written);
    ReadConfig restrictive;
    restrictive.priority_limit = 101;
    EXPECT_EQ(dummy.batch_get_into(updated, targets, sizes, restrictive),
              filtered);
    std::memset(destination, 0, 6);
    ASSERT_EQ(dummy.batch_get_into(updated, targets, sizes), bytes_read);
    EXPECT_EQ(std::string(destination, 6), "onetwo");
}

TEST_F(RealClientDeploymentTest, CloseDrainsNativeReadBeforeStoppingDummyRpc) {
    PausedReadMaster master(master_.get_wrapped());
    ASSERT_TRUE(master.start());
    auto config = deployment_config_();
    config.master_server_entry = master.address();
    DummyDeployment deployment;
    ASSERT_NO_FATAL_FAILURE(deployment.init(config));
    auto& real = *deployment.real.client;
    auto& dummy = deployment.dummy;
    const auto local = local_write_config_();
    const std::string part = "part";
    // Exercise both write RPCs before shutdown and again during drain.
    ASSERT_EQ(dummy.put_parts("parts", {part, part}, local), 0);
    ASSERT_EQ(dummy.batch_put_from({"buffer"}, {deployment.host_buffer},
                                   {part.size()}, local),
              std::vector<int>{0});

    auto read = std::async(std::launch::async, [&] {
        return dummy.batch_get_into({"paused_read"},
                                    {deployment.host_buffer + part.size()},
                                    {SharedFile::TEST_SIZE - part.size()});
    });
    if (!master.wait_for_read()) {
        master.release();
        read.get();
        FAIL() << "Dummy read did not enter the native Master RPC";
    }
    auto closed =
        std::async(std::launch::async, [&] { return real.tear_down_all(); });
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (real.is_initialized() &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    EXPECT_FALSE(real.is_initialized());
    EXPECT_EQ(closed.wait_for(std::chrono::milliseconds(100)),
              std::future_status::timeout);
    // A late production RPC must still return a business rejection while
    // native drain is blocked; a stopped server would fail at the transport.
    auto late = std::async(std::launch::async, [&] {
        const auto rejected = ToInt(ErrorCode::SHUTTING_DOWN);
        EXPECT_EQ(dummy.is_exist("late"), rejected);
        EXPECT_EQ(dummy.put_parts("late_parts", {part, part}, local), rejected);
        EXPECT_EQ(
            dummy.batch_put_from({"late_buffer"}, {deployment.host_buffer},
                                 {part.size()}, local),
            std::vector<int>{rejected});
    });
    EXPECT_EQ(late.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    // Release the native request even if a regression blocked the late call.
    master.release();
    late.get();
    auto results = read.get();
    EXPECT_EQ(closed.get(), 0);
    ASSERT_EQ(results.size(), 1);
    // The key is absent. RPC shutdown may also discard the response. This
    // checks drain ordering, not SHM lifetime during a successful transfer.
    EXPECT_LT(results.front(), 0);
    EXPECT_EQ(std::string(deployment.host_buffer, SharedFile::TEST_SIZE),
              std::string(SharedFile::TEST_SIZE, 0x5a));
}

TEST_F(RealClientDeploymentTest,
       SameDummyRunsReadsWritesAndQueriesConcurrently) {
    PausedReadMaster master(master_.get_wrapped());
    ASSERT_TRUE(master.start());
    auto config = deployment_config_();
    config.master_server_entry = master.address();
    DummyDeployment deployment;
    ASSERT_NO_FATAL_FAILURE(deployment.init(config));
    auto& dummy = deployment.dummy;
    auto* source = deployment.host_buffer;
    auto* write_source = source + 1024;
    auto* destination = source + 2048;
    auto* paused_destination = source + 3072;
    const std::string seed(64, 'r'), written(64, 'w');
    std::memcpy(source, seed.data(), seed.size());
    std::memcpy(write_source, written.data(), written.size());
    const auto write_config = local_write_config_();
    ASSERT_EQ(
        dummy.batch_put_from({"seed"}, {source}, {seed.size()}, write_config),
        std::vector<int>{0});
    auto paused = std::async(std::launch::async, [&] {
        return dummy.batch_get_into({"paused_read"}, {paused_destination},
                                    {64});
    });
    if (!master.wait_for_read()) {
        master.release();
        paused.get();
        FAIL() << "Dummy read did not reach the native pause point";
    }

    std::promise<void> start;
    auto ready = start.get_future().share();
    auto reader = std::async(std::launch::async, [&] {
        ready.wait();
        for (int i = 0; i < 8; ++i) {
            const auto result =
                dummy.batch_get_into({"seed"}, {destination}, {seed.size()});
            if (result !=
                    std::vector<int64_t>{static_cast<int64_t>(seed.size())} ||
                std::memcmp(destination, seed.data(), seed.size()) != 0) {
                return false;
            }
        }
        return true;
    });
    auto writer = std::async(std::launch::async, [&] {
        ready.wait();
        for (int i = 0; i < 8; ++i) {
            if (dummy.batch_put_from({"written_" + std::to_string(i)},
                                     {write_source}, {written.size()},
                                     write_config) != std::vector<int>{0}) {
                return false;
            }
        }
        return true;
    });
    auto queries = std::async(std::launch::async, [&] {
        ready.wait();
        for (int i = 0; i < 8; ++i) {
            if (dummy.is_exist("seed") != 1) return false;
        }
        return true;
    });
    start.set_value();
    // These must finish while another read on the very same Dummy is paused.
    // A global business lock would block them behind that read.
    for (auto* call : {&reader, &writer, &queries}) {
        const auto status = call->wait_for(std::chrono::seconds(5));
        EXPECT_EQ(status, std::future_status::ready);
        if (status != std::future_status::ready) master.release();
    }
    master.release();
    EXPECT_TRUE(reader.get());
    EXPECT_TRUE(writer.get());
    EXPECT_TRUE(queries.get());
    auto missing = paused.get();
    ASSERT_EQ(missing.size(), 1);
    EXPECT_LT(missing.front(), 0);
    EXPECT_EQ(std::string(paused_destination, 64), std::string(64, 0x5a));
    for (int i = 0; i < 8; ++i) {
        ASSERT_EQ(dummy.batch_get_into({"written_" + std::to_string(i)},
                                       {destination}, {written.size()}),
                  std::vector<int64_t>{static_cast<int64_t>(written.size())});
        EXPECT_EQ(std::string(destination, written.size()), written);
    }
    EXPECT_EQ(std::string(source, seed.size()), seed);
    EXPECT_EQ(std::string(write_source, written.size()), written);
    EXPECT_EQ(dummy.tear_down_all(), 0);
}

TEST_F(RealClientDeploymentTest, IpcStopWithoutConnections) {
    CheckIpcStop(deployment_config_(), false, false);
}

TEST_F(RealClientDeploymentTest, IpcStopWithEmptyRequest) {
    CheckIpcStop(deployment_config_(), true, false);
}

TEST_F(RealClientDeploymentTest, IpcStopWithPartialRequest) {
    CheckIpcStop(deployment_config_(), true, true);
}

TEST_F(RealClientDeploymentTest, CloseWaitsForRegisteredShmPublication) {
    SharedFile file;
    ASSERT_NO_FATAL_FAILURE(file.init());
    auto config = deployment_config_();
    ASSERT_NO_FATAL_FAILURE(BorrowTcpEngine(config));
    const auto id = GenerateUuid();
    config.ipc_socket_path = "ipc_publish_" + std::to_string(getpid()) + "_" +
                             std::to_string(id.first);
    ClientOwner owner;
    ASSERT_EQ(owner.client->setup(config), 0);
    std::weak_ptr<ClientServiceImpl> native =
        RealClientTestHelper::native_client(*owner.client);
    std::weak_ptr<TransferEngine> engine = config.transfer_engine;
    std::vector<SegmentBufferInfo> before;
    ASSERT_EQ(
        config.transfer_engine->getSegmentBuffers(LOCAL_SEGMENT_ID, before), 0);
    config.transfer_engine.reset();
    Socket peer(ConnectIpc(config.ipc_socket_path));
    ASSERT_GE(peer.fd, 0);

    // Shared access lets the initial context lookup finish but blocks insertion
    // after mmap and TE registration. No production test hook is required.
    std::shared_lock<SharedMutex> pause_publish(
        RealClientTestHelper::shm_mutex(*owner.client));
    ShmRegisterRequest request{id.first, id.second, 0x100000,
                               SharedFile::TEST_SIZE, false};
    ASSERT_NO_FATAL_FAILURE(
        SendRegistrationRequest(peer.fd, file.fd(), request, sizeof(request)));
    uint64_t registered_addr = 0;
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (registered_addr == 0 &&
           std::chrono::steady_clock::now() < deadline) {
        // Classic and TENT expose the same snapshot. Drop the observation
        // reference before starting close so only native code owns the TE.
        auto observer = engine.lock();
        ASSERT_NE(observer, nullptr);
        std::vector<SegmentBufferInfo> current;
        ASSERT_EQ(observer->getSegmentBuffers(LOCAL_SEGMENT_ID, current), 0);
        for (const auto& buffer : current) {
            if (buffer.length == SharedFile::TEST_SIZE &&
                std::none_of(
                    before.begin(), before.end(),
                    [&](const auto& old) { return old.addr == buffer.addr; })) {
                registered_addr = buffer.addr;
                break;
            }
        }
        if (registered_addr == 0) std::this_thread::yield();
    }
    if (registered_addr == 0) {
        pause_publish.unlock();
        EXPECT_EQ(owner.client->tear_down_all(), 0);
        FAIL() << "IPC registration did not become visible in TE metadata";
    }
    EXPECT_TRUE(RealClientTestHelper::shm_contexts(*owner.client).empty());
    auto closed = std::async(std::launch::async,
                             [&] { return owner.client->tear_down_all(); });
    EXPECT_EQ(closed.wait_for(std::chrono::milliseconds(100)),
              std::future_status::timeout);
    const auto stop_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (RealClientTestHelper::ipc_running(*owner.client) &&
           std::chrono::steady_clock::now() < stop_deadline) {
        std::this_thread::yield();
    }
    EXPECT_FALSE(RealClientTestHelper::ipc_running(*owner.client));
    EXPECT_FALSE(native.expired());
    EXPECT_FALSE(engine.expired());
    pause_publish.unlock();
    EXPECT_EQ(closed.get(), 0);
    EXPECT_FALSE(RealClientTestHelper::ipc_thread_joinable(*owner.client));
    EXPECT_EQ(RealClientTestHelper::find_shm_context(*owner.client, id),
              nullptr);
    EXPECT_TRUE(native.expired());
    EXPECT_TRUE(engine.expired());
}

TEST_F(RealClientDeploymentTest, RpcWaitReturnsAfterShmCleanup) {
    SharedFile file;
    ASSERT_NO_FATAL_FAILURE(file.init());
    auto config = deployment_config_();
    const auto id = GenerateUuid();
    config.ipc_socket_path =
        "ipc_wait_" + std::to_string(getpid()) + "_" + std::to_string(id.first);
    ClientOwner owner;
    ASSERT_TRUE(owner.client->setup_internal(
        config, /*enable_dummy_service=*/true, 2, 0));
    ASSERT_NE(RealClientTestHelper::dummy_rpc_port(*owner.client), 0);
    ASSERT_NO_FATAL_FAILURE(
        RegisterShm(config.ipc_socket_path, file.fd(), id, 0x100000));
    auto context = RealClientTestHelper::find_shm_context(*owner.client, id);
    ASSERT_NE(context, nullptr);
    std::unique_lock<SharedMutex> held(context->mutex);
    auto serving = std::async(std::launch::async, [&] {
        return owner.client->wait_dummy_rpc_server();
    });
    auto closed = std::async(std::launch::async,
                             [&] { return owner.client->tear_down_all(); });
    const auto close_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    // The listener is already stopped when close detaches this context.
    while (RealClientTestHelper::find_shm_context(*owner.client, id) &&
           std::chrono::steady_clock::now() < close_deadline) {
        std::this_thread::yield();
    }
    EXPECT_EQ(RealClientTestHelper::find_shm_context(*owner.client, id),
              nullptr);
    EXPECT_EQ(serving.wait_for(std::chrono::milliseconds(100)),
              std::future_status::timeout);
    held.unlock();
    EXPECT_EQ(closed.get(), 0);
    EXPECT_EQ(serving.get(), 0);
    EXPECT_TRUE(context->mapped_shms.empty());
}

TEST_F(RealClientDeploymentTest, RpcBindFailureClosesClient) {
    coro_rpc::coro_rpc_server occupied(1, 0, "127.0.0.1");
    auto exited = occupied.async_start();
    ASSERT_FALSE(exited.hasResult());
    const auto rpc_port = occupied.port();
    auto config = deployment_config_();
    const auto id = GenerateUuid();
    config.ipc_socket_path = "ipc_rollback_" + std::to_string(getpid()) + "_" +
                             std::to_string(id.first);
    ClientOwner owner;
    auto result = owner.client->setup_internal(
        config, /*enable_dummy_service=*/true, 1, rpc_port);
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error(), ErrorCode::RPC_FAIL);
    EXPECT_FALSE(owner.client->is_initialized());
    // Address reuse alone cannot prove worker joins or native-owner release.
    EXPECT_FALSE(RealClientTestHelper::dummy_monitor_joinable(*owner.client));
    EXPECT_FALSE(RealClientTestHelper::ipc_thread_joinable(*owner.client));
    EXPECT_EQ(RealClientTestHelper::native_client(*owner.client), nullptr);

    // Keep the failed client alive without an explicit teardown: setup rollback
    // must release its IPC listener. A fresh deployment reuses both addresses.
    occupied.stop();
    ClientOwner recovered;
    ASSERT_TRUE(recovered.client->setup_internal(
        config, /*enable_dummy_service=*/true, 1, rpc_port));
    EXPECT_TRUE(recovered.client->is_initialized());
    ShmRpcPeer rpc;
    ASSERT_TRUE(rpc.connect(rpc_port));
    ASSERT_NO_FATAL_FAILURE(
        rpc.expect_status(id, DummyClientStatus::HEALTH, 0));
    {
        Socket peer(ConnectIpc(config.ipc_socket_path));
        EXPECT_GE(peer.fd, 0);
    }
    EXPECT_EQ(recovered.client->tear_down_all(), 0);
    EXPECT_EQ(owner.client->tear_down_all(), 0);
}

}  // namespace mooncake::testing
