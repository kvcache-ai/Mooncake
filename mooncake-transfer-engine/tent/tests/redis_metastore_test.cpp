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

// Tests RedisMetaStore without a live server: a fake runCommand() feeds the
// real get()/set()/remove() paths fabricated replies. Covers the two fixes:
// (1) client_mutex_ serializes concurrent ops; (2) get() keeps embedded NULs.
//
// The RedisMetaStoreReconnectTest cases run the real hiredis client against a
// small server in this process that drops connections, goes away or stops
// answering.

#include <arpa/inet.h>
#include <glog/logging.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdarg>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <functional>
#include <future>
#include <iterator>
#include <map>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "tent/metastore/redis.h"

namespace mooncake {
namespace tent {
namespace {

// Heap redisReply that freeReplyObject() can release: it frees str and the
// struct with malloc/free, so allocate the same way; calloc zeros the rest.
redisReply *makeStringReply(const std::string &data) {
    auto *reply = static_cast<redisReply *>(std::calloc(1, sizeof(redisReply)));
    reply->type = REDIS_REPLY_STRING;
    reply->len = data.size();
    reply->str = static_cast<char *>(std::malloc(data.size() + 1));
    std::memcpy(reply->str, data.data(), data.size());
    reply->str[data.size()] = '\0';
    return reply;
}

redisReply *makeStatusReply(const char *status) {
    auto *reply = static_cast<redisReply *>(std::calloc(1, sizeof(redisReply)));
    reply->type = REDIS_REPLY_STATUS;
    const size_t len = std::strlen(status);
    reply->len = len;
    reply->str = static_cast<char *>(std::malloc(len + 1));
    std::memcpy(reply->str, status, len + 1);
    return reply;
}

// Fake store: runCommand() fabricates replies and flags if two commands are
// ever in flight at once. Without client_mutex_ the widened window overlaps.
class FakeRedisMetaStore : public RedisMetaStore {
   public:
    // connected_ is protected; client_ stays nullptr (redisFree() tolerates
    // it).
    FakeRedisMetaStore() { connected_ = true; }

    std::atomic<int> in_flight_{0};
    std::atomic<bool> saw_concurrent_{false};
    std::atomic<int> command_count_{0};

    // Embedded NUL proves get() does not truncate at the first '\0'.
    const std::string stored_value_ = std::string("seg\0desc", 8);

   protected:
    redisReply *runCommand(const char *format, va_list /*ap*/) override {
        command_count_.fetch_add(1, std::memory_order_relaxed);
        if (in_flight_.fetch_add(1, std::memory_order_acq_rel) + 1 > 1) {
            saw_concurrent_.store(true, std::memory_order_relaxed);
        }
        // Widen the critical section so a missing lock reliably overlaps.
        std::this_thread::sleep_for(std::chrono::microseconds(200));
        in_flight_.fetch_sub(1, std::memory_order_acq_rel);

        if (std::strncmp(format, "GET", 3) == 0) {
            return makeStringReply(stored_value_);
        }
        return makeStatusReply("OK");
    }
};

// get() must preserve the full binary value, including embedded NULs.
TEST(RedisMetaStore, GetPreservesEmbeddedNul) {
    FakeRedisMetaStore store;
    std::string value;
    Status status = store.get("segment/key", value);
    ASSERT_TRUE(status.ok()) << status.ToString();
    EXPECT_EQ(value.size(), store.stored_value_.size());
    EXPECT_EQ(value, store.stored_value_);
}

// client_mutex_ must serialize concurrent get()/set()/remove() so that the
// shared redisContext is never used from two threads at once.
TEST(RedisMetaStore, ConcurrentAccessIsSerialized) {
    FakeRedisMetaStore store;
    constexpr int kThreads = 8;
    constexpr int kItersPerThread = 40;

    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&store] {
            for (int i = 0; i < kItersPerThread; ++i) {
                std::string value;
                store.get("segment/key", value);
                store.set("segment/key", "payload");
                store.remove("segment/key");
            }
        });
    }
    for (auto &thread : threads) {
        thread.join();
    }

    EXPECT_FALSE(store.saw_concurrent_.load())
        << "client_mutex_ failed to serialize access to the shared client";
    EXPECT_EQ(store.command_count_.load(), kThreads * kItersPerThread * 3);
}

// A Redis stand-in on a loopback port, served by one thread. It knows the five
// commands RedisMetaStore sends.
class FakeRedisServer {
   public:
    // kError answers every command with an error, kSilent does not answer.
    // kReset closes and resets a connection when a command begins to arrive.
    enum class Mode { kAnswer, kError, kSilent, kReset };

    ~FakeRedisServer() { stop(); }

    // Listens on a free port or, after stop(), on the same one again.
    bool start() {
        address_.sin_family = AF_INET;
        address_.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        for (int attempt = 0; attempt < 50; ++attempt) {
            listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
            const int enable = 1;
            ::setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &enable,
                         sizeof(enable));
            socklen_t length = sizeof(address_);
            if (::bind(listen_fd_, address(), length) == 0 &&
                ::listen(listen_fd_, 16) == 0 &&
                ::getsockname(listen_fd_, address(), &length) == 0) {
                serving_ = true;
                worker_ = std::thread([this] { serve(); });
                return true;
            }
            stop();
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        return false;
    }

    void stop() {
        stopServing();
        for (int fd : waiting_) ::close(fd);
        waiting_.clear();
        ::close(listen_fd_);
        listen_fd_ = -1;
    }

    // Closes every connection. New ones are still accepted.
    void dropConnections() {
        std::lock_guard<std::mutex> lock(mutex_);
        for (auto &[fd, input] : inputs_) ::shutdown(fd, SHUT_RDWR);
    }

    // Sends an error to every connection and closes it, as a server does that
    // gives up on a client. Returns once that is done: the client then has the
    // error and the end of the stream before it sends its next command.
    bool closeWithError() { return closeAll(Close::kWithError); }

    // Closes every connection and then resets it. A client is left like this
    // when the server closed its connection a while ago and has forgotten it,
    // and a TCP keepalive probe of the client has been answered with a reset.
    // Returns once that is done.
    bool closeThenReset() { return closeAll(Close::kThenReset); }

    // Closes every connection and ignores new ones, as if the host were gone:
    // once the accept queue is full, the kernel drops further SYNs. Returns
    // false if that did not happen.
    bool becomeUnreachable() {
        stopServing();
        ::listen(listen_fd_, 0);
        for (int i = 0; i < 8; ++i) {
            const int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
            waiting_.push_back(fd);
            ::connect(fd, address(), sizeof(address_));
            pollfd connected{fd, POLLOUT, 0};
            if (::poll(&connected, 1, 200) == 0) return true;
        }
        return false;
    }

    void setMode(Mode mode) { mode_ = mode; }
    int acceptedConnections() const { return accepted_; }

    // The commands received so far, words separated by spaces, and "(reset)"
    // for every connection that was reset instead of closed. After
    // dropConnections() that entry may be missing.
    std::vector<std::string> commands() {
        std::lock_guard<std::mutex> lock(mutex_);
        return commands_;
    }

    std::string endpoint() const {
        return "127.0.0.1:" + std::to_string(ntohs(address_.sin_port));
    }

   private:
    enum class Close { kNone, kWithError, kThenReset };

    sockaddr *address() { return reinterpret_cast<sockaddr *>(&address_); }

    // Has the worker close every connection, and waits until it has.
    bool closeAll(Close how) {
        close_request_ = how;
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (close_request_ != Close::kNone) {
            if (std::chrono::steady_clock::now() >= deadline) return false;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return true;
    }

    void stopServing() {
        serving_ = false;
        if (worker_.joinable()) worker_.join();
    }

    void serve() {
        while (serving_) {
            std::vector<pollfd> fds{{listen_fd_, POLLIN, 0}};
            for (auto &[fd, input] : inputs_) fds.push_back({fd, POLLIN, 0});
            ::poll(fds.data(), fds.size(), 10);
            std::lock_guard<std::mutex> lock(mutex_);
            if (close_request_ != Close::kNone) {
                const std::string reply = "-ERR closed by the test\r\n";
                for (auto &[fd, input] : inputs_) {
                    if (close_request_ == Close::kWithError) {
                        ::send(fd, reply.data(), reply.size(), MSG_NOSIGNAL);
                    } else {
                        endStream(fd);
                    }
                    ::close(fd);
                }
                inputs_.clear();
                close_request_ = Close::kNone;
                continue;
            }
            if (fds[0].revents) {
                inputs_.emplace(::accept(listen_fd_, nullptr, nullptr), "");
                ++accepted_;
            }
            for (size_t i = 1; i < fds.size(); ++i) {
                if (!fds[i].revents || handleInput(fds[i].fd)) continue;
                ::close(fds[i].fd);
                inputs_.erase(fds[i].fd);
            }
        }
        std::lock_guard<std::mutex> lock(mutex_);
        for (auto &[fd, input] : inputs_) ::close(fd);
        inputs_.clear();
    }

    // Ends the stream to the client. The close() that has to follow then resets
    // the connection.
    static void endStream(int fd) {
        ::shutdown(fd, SHUT_WR);
        const linger reset{1, 0};
        ::setsockopt(fd, SOL_SOCKET, SO_LINGER, &reset, sizeof(reset));
    }

    // Returns false if the connection has to be closed.
    bool handleInput(int fd) {
        if (mode_ == Mode::kReset) {
            endStream(fd);
            return false;
        }
        char chunk[4096];
        const ssize_t received = ::recv(fd, chunk, sizeof(chunk), 0);
        if (received < 0) commands_.push_back("(reset)");
        if (received <= 0) return false;
        const std::string reply = execute(inputs_[fd].append(chunk, received));
        ::send(fd, reply.data(), reply.size(), MSG_NOSIGNAL);
        return true;
    }

    // Runs the command in input ("*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n") once it is
    // complete. The client waits for the reply before it sends the next one,
    // and no argument here is empty or contains white space.
    std::string execute(std::string &input) {
        std::istringstream stream(input);
        const std::vector<std::string> words{
            std::istream_iterator<std::string>(stream), {}};
        const size_t count = std::atoi(words[0].c_str() + 1);
        if (words.size() < 1 + 2 * count || input.back() != '\n') return "";
        input.clear();
        std::string line = words[2];
        for (size_t i = 4; i < words.size(); i += 2) line += " " + words[i];
        commands_.push_back(line);

        if (mode_ == Mode::kSilent) return "";
        if (mode_ == Mode::kError) return "-ERR rejected by the test\r\n";
        const std::string &name = words[2], &key = words[4];
        if (name == "SET") values_[key] = words[5] + "\r\n" + words[6] + "\r\n";
        if (name == "GET") return values_.count(key) ? values_[key] : "$-1\r\n";
        if (name == "DEL") return values_.erase(key) ? ":1\r\n" : ":0\r\n";
        return "+OK\r\n";
    }

    sockaddr_in address_{};
    int listen_fd_ = -1;
    std::vector<int> waiting_;  // connections that fill the accept queue
    std::thread worker_;
    std::atomic<bool> serving_{false};
    std::atomic<Mode> mode_{Mode::kAnswer};
    std::atomic<int> accepted_{0};
    std::atomic<Close> close_request_{Close::kNone};
    std::mutex mutex_;                           // guards the rest
    std::map<int, std::string> inputs_;          // changed by worker_ only
    std::map<std::string, std::string> values_;  // as the reply to GET
    std::vector<std::string> commands_;
};

// The log messages of this process while the object exists.
class LogCollector : public google::LogSink {
   public:
    LogCollector() : old_minloglevel_(FLAGS_minloglevel) {
        FLAGS_minloglevel = google::INFO;
        google::AddLogSink(this);
    }
    ~LogCollector() override {
        google::RemoveLogSink(this);
        FLAGS_minloglevel = old_minloglevel_;
    }

    void send(google::LogSeverity, const char *, const char *, int,
              const std::tm *, const char *message, size_t length) override {
        std::lock_guard<std::mutex> lock(mutex_);
        messages_.emplace_back(message, length);
    }

    // The number of messages that contain text.
    size_t count(const std::string &text) {
        std::lock_guard<std::mutex> lock(mutex_);
        return std::count_if(messages_.begin(), messages_.end(),
                             [&](const std::string &message) {
                                 return message.find(text) != std::string::npos;
                             });
    }

   private:
    int old_minloglevel_;
    std::mutex mutex_;
    std::vector<std::string> messages_;
};

// Puts the action for SIGPIPE and this thread's signal mask back when a test
// ends, also when a failed assertion ends it early. A SIGPIPE that is still
// pending then is taken first, so that restoring the mask does not deliver it.
class SigpipeStateRestorer {
   public:
    SigpipeStateRestorer() {
        sigaction(SIGPIPE, nullptr, &action_);
        pthread_sigmask(SIG_SETMASK, nullptr, &mask_);
    }
    ~SigpipeStateRestorer() {
        sigset_t sigpipe;
        sigemptyset(&sigpipe);
        sigaddset(&sigpipe, SIGPIPE);
        pthread_sigmask(SIG_BLOCK, &sigpipe, nullptr);
        const timespec no_wait{0, 0};
        sigtimedwait(&sigpipe, nullptr, &no_wait);
        sigaction(SIGPIPE, &action_, nullptr);
        pthread_sigmask(SIG_SETMASK, &mask_, nullptr);
    }

   private:
    struct sigaction action_{};
    sigset_t mask_;
};

class RedisMetaStoreReconnectTest : public ::testing::Test {
   protected:
    using Clock = std::chrono::steady_clock;
    using Seconds = std::chrono::duration<double>;

    static constexpr const char *kKey = "segment/key";

    void SetUp() override { ASSERT_TRUE(server_.start()); }

    void connectStore(const std::string &username = "",
                      const std::string &password = "", uint8_t db_index = 0) {
        Status status =
            store_.connect(server_.endpoint(), username, password, db_index);
        ASSERT_TRUE(status.ok()) << status.ToString();
        status = store_.set(kKey, "value");
        ASSERT_TRUE(status.ok()) << status.ToString();
    }

    bool getSucceeds() {
        std::string value;
        return store_.get(kKey, value).ok() && value == "value";
    }

    // Installs a handler for SIGPIPE, as an application may have one, that
    // notes whether the signal reached it.
    void watchSigpipe() {
        struct sigaction watch{};
        watch.sa_handler = noteSigpipe;
        sigemptyset(&watch.sa_mask);
        sigpipe_delivered_ = 0;
        ASSERT_EQ(sigaction(SIGPIPE, &watch, nullptr), 0);
    }

    // The signal did not reach the application, its handler is still the one
    // installed, and the caller is left with the signal mask it had and with
    // no SIGPIPE pending.
    void expectSigpipeKeptAway(const sigset_t &mask_before) {
        EXPECT_EQ(sigpipe_delivered_, 0);
        struct sigaction now{};
        ASSERT_EQ(sigaction(SIGPIPE, nullptr, &now), 0);
        EXPECT_TRUE(now.sa_handler == noteSigpipe);
        sigset_t mask_after;
        sigset_t pending;
        ASSERT_EQ(pthread_sigmask(SIG_SETMASK, nullptr, &mask_after), 0);
        EXPECT_EQ(sigismember(&mask_after, SIGPIPE),
                  sigismember(&mask_before, SIGPIPE));
        ASSERT_EQ(sigpending(&pending), 0);
        EXPECT_EQ(sigismember(&pending, SIGPIPE), 0);
    }

    static void noteSigpipe(int) { sigpipe_delivered_ = 1; }
    static inline volatile std::sig_atomic_t sigpipe_delivered_ = 0;

    // Seconds a get() took that is expected to fail.
    double timeFailingGet() {
        const auto start = Clock::now();
        EXPECT_FALSE(getSucceeds());
        return Seconds(Clock::now() - start).count();
    }

    // Expects get() to fail within limit. If it is still blocked by then, that
    // is a failure too, and stopping the server ends the call. Returns false in
    // that case.
    bool getFailsWithin(std::chrono::seconds limit) {
        auto call =
            std::async(std::launch::async, [this] { return getSucceeds(); });
        const bool returned = call.wait_for(limit) == std::future_status::ready;
        EXPECT_TRUE(returned)
            << "get() was still blocked after " << limit.count() << " s";
        if (!returned) server_.stop();
        EXPECT_FALSE(call.get());
        return returned;
    }

    // Whether get() fails without waiting for the server, as it must during the
    // pause. On a slow machine, the pause may be over before the first call.
    bool getFailsAtOnce() {
        return waitFor(std::chrono::seconds(10),
                       [this] { return timeFailingGet() < 1; });
    }

    // The last count entries of commands().
    std::vector<std::string> lastCommands(size_t count) {
        std::vector<std::string> commands = server_.commands();
        if (commands.size() <= count) return commands;
        return {commands.end() - count, commands.end()};
    }

    // Polls until done() is true. Returns false if that takes longer than
    // limit.
    static bool waitFor(std::chrono::seconds limit,
                        const std::function<bool()> &done) {
        const auto deadline = Clock::now() + limit;
        while (!done()) {
            if (Clock::now() >= deadline) return false;
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        return true;
    }

    FakeRedisServer server_;
    RedisMetaStore store_;
};

TEST_F(RedisMetaStoreReconnectTest, GetAfterDroppedConnection) {
    ASSERT_NO_FATAL_FAILURE(connectStore());
    server_.dropConnections();
    EXPECT_TRUE(getSucceeds());
    EXPECT_EQ(server_.acceptedConnections(), 2);
}

TEST_F(RedisMetaStoreReconnectTest, SetAndRemoveAfterDroppedConnection) {
    ASSERT_NO_FATAL_FAILURE(connectStore());
    server_.dropConnections();
    EXPECT_TRUE(store_.set("segment/other", "value").ok());
    server_.dropConnections();
    EXPECT_TRUE(store_.remove(kKey).ok());
    std::string value;
    EXPECT_TRUE(store_.get("segment/other", value).ok());
    EXPECT_EQ(value, "value");
    EXPECT_TRUE(store_.get(kKey, value).IsInvalidEntry());
}

TEST_F(RedisMetaStoreReconnectTest, SetAndGetAfterServerRestart) {
    ASSERT_NO_FATAL_FAILURE(connectStore());
    server_.stop();
    ASSERT_TRUE(server_.start());
    EXPECT_TRUE(store_.set(kKey, "value").ok());
    EXPECT_TRUE(getSucceeds());
}

// The server has answered, so sending the command again cannot help.
TEST_F(RedisMetaStoreReconnectTest, ErrorReplyIsNotRetried) {
    ASSERT_NO_FATAL_FAILURE(connectStore());
    const size_t received = server_.commands().size();
    server_.setMode(FakeRedisServer::Mode::kError);
    EXPECT_FALSE(store_.set(kKey, "other").ok());
    EXPECT_EQ(server_.commands().size(), received + 1);
    server_.setMode(FakeRedisServer::Mode::kAnswer);
    EXPECT_TRUE(getSucceeds());
    EXPECT_EQ(server_.acceptedConnections(), 1);
}

// A server at its client limit accepts a connection, answers with an error and
// closes it. The next reconnect must wait then, too.
TEST_F(RedisMetaStoreReconnectTest, RejectedConnectionIsNotRetriedAtOnce) {
    ASSERT_NO_FATAL_FAILURE(connectStore());
    server_.setMode(FakeRedisServer::Mode::kError);
    server_.dropConnections();
    const auto start = Clock::now();
    EXPECT_FALSE(getSucceeds());
    server_.dropConnections();
    server_.setMode(FakeRedisServer::Mode::kAnswer);
    EXPECT_TRUE(
        waitFor(std::chrono::seconds(10), [this] { return getSucceeds(); }));
    EXPECT_GE(Seconds(Clock::now() - start).count(), 1);
}

// A server that stays at its client limit rejects every new connection. The
// pauses must grow then, and the log must not report a reconnect before a
// command has succeeded.
TEST_F(RedisMetaStoreReconnectTest,
       RejectedConnectionsAreRetriedLessAndLessOften) {
    ASSERT_NO_FATAL_FAILURE(connectStore());
    LogCollector log;
    server_.setMode(FakeRedisServer::Mode::kError);
    server_.dropConnections();
    const auto start = Clock::now();
    // Two new connections are rejected: one at once, one after a pause of 1 s.
    ASSERT_TRUE(waitFor(std::chrono::seconds(10), [this] {
        EXPECT_FALSE(getSucceeds());
        server_.dropConnections();
        return server_.acceptedConnections() >= 3;
    }));
    EXPECT_EQ(log.count("Reconnected to Redis"), 0u);
    server_.setMode(FakeRedisServer::Mode::kAnswer);
    EXPECT_TRUE(
        waitFor(std::chrono::seconds(10), [this] { return getSucceeds(); }));
    // The pauses were 1 s and 2 s. With two equal pauses it would be 2 s.
    EXPECT_GE(Seconds(Clock::now() - start).count(), 3);
    EXPECT_EQ(log.count("Reconnected to Redis"), 1u);

    // The reply has ended the backoff: the next pause is 1 s again, not 4 s.
    server_.setMode(FakeRedisServer::Mode::kError);
    server_.dropConnections();
    EXPECT_FALSE(getSucceeds());
    EXPECT_EQ(log.count("no reconnect for 1 s"), 2u);
    EXPECT_EQ(log.count("no reconnect for 2 s"), 1u);
    EXPECT_EQ(log.count("no reconnect for"), 3u);
}

// An error reply on a new connection may leave the connection usable. It is
// kept then, the reconnect is reported once a command has succeeded on it, and
// that reply ends the pause as well.
TEST_F(RedisMetaStoreReconnectTest, ErrorOnNewConnectionThenSuccess) {
    ASSERT_NO_FATAL_FAILURE(connectStore());
    LogCollector log;
    server_.setMode(FakeRedisServer::Mode::kError);
    server_.dropConnections();
    EXPECT_FALSE(getSucceeds());  // on a new connection
    EXPECT_FALSE(getSucceeds());  // on the same one
    EXPECT_EQ(server_.acceptedConnections(), 2);
    EXPECT_EQ(log.count("Reconnected to Redis"), 0u);

    server_.setMode(FakeRedisServer::Mode::kAnswer);
    EXPECT_TRUE(getSucceeds());
    EXPECT_TRUE(getSucceeds());
    EXPECT_EQ(server_.acceptedConnections(), 2);
    EXPECT_EQ(log.count("Reconnected to Redis"), 1u);

    // The pause of 1 s that the error reply has started is over, too. On a
    // machine that takes longer than that to get here, this checks nothing.
    server_.dropConnections();
    EXPECT_TRUE(getSucceeds());
    EXPECT_EQ(server_.acceptedConnections(), 3);
    EXPECT_EQ(log.count("Reconnected to Redis"), 2u);
}

// hiredis writes without MSG_NOSIGNAL, so a write to a connection that the
// server has closed can raise SIGPIPE. In the tests below it does. The signal
// must not reach the application: not a handler of its own, and not the
// default action, which would end the process. Nor may the store change the
// handler or the caller's signal mask to get there.

// The server sends an error and closes the connection while the store is idle.
// The next command reads that error, so the store keeps the connection, and
// the command after it is written to a closed socket.
TEST_F(RedisMetaStoreReconnectTest, WriteToClosedConnectionKeepsSigpipeAway) {
    SigpipeStateRestorer restorer;
    // Taken before the store has done anything, connect() included.
    sigset_t mask_before;
    ASSERT_EQ(pthread_sigmask(SIG_SETMASK, nullptr, &mask_before), 0);
    ASSERT_NO_FATAL_FAILURE(watchSigpipe());
    ASSERT_NO_FATAL_FAILURE(connectStore());

    ASSERT_TRUE(server_.closeWithError());
    EXPECT_FALSE(getSucceeds());  // reads the error that was waiting
    EXPECT_TRUE(getSucceeds());   // the write fails, the store reconnects
    EXPECT_EQ(server_.acceptedConnections(), 2);
    expectSigpipeKeptAway(mask_before);
}

// The server closes the connection while the store is idle, and the connection
// is reset before the store uses it again, as a keepalive probe leaves it. The
// first command is then written to a closed socket already.
TEST_F(RedisMetaStoreReconnectTest, FirstWriteAfterResetKeepsSigpipeAway) {
    SigpipeStateRestorer restorer;
    sigset_t mask_before;
    ASSERT_EQ(pthread_sigmask(SIG_SETMASK, nullptr, &mask_before), 0);
    ASSERT_NO_FATAL_FAILURE(watchSigpipe());
    ASSERT_NO_FATAL_FAILURE(connectStore());

    ASSERT_TRUE(server_.closeThenReset());
    EXPECT_TRUE(getSucceeds());  // the write fails, the store reconnects
    EXPECT_EQ(server_.acceptedConnections(), 2);
    expectSigpipeKeptAway(mask_before);

    // Once more for a caller that has blocked SIGPIPE itself. The signal must
    // not be left pending for it either.
    sigset_t sigpipe;
    sigemptyset(&sigpipe);
    sigaddset(&sigpipe, SIGPIPE);
    ASSERT_EQ(pthread_sigmask(SIG_BLOCK, &sigpipe, nullptr), 0);
    ASSERT_TRUE(server_.closeThenReset());
    EXPECT_TRUE(getSucceeds());
    EXPECT_EQ(server_.acceptedConnections(), 3);
    expectSigpipeKeptAway(sigpipe);
}

// AUTH and SELECT are not sent by runCommand(). This password does not fit into
// the socket buffers, so the store is still writing AUTH when the server, which
// has seen the beginning of it, closes and resets the connection. The rest of
// AUTH is then written to a closed socket.
TEST_F(RedisMetaStoreReconnectTest, AuthToClosedConnectionKeepsSigpipeAway) {
    SigpipeStateRestorer restorer;
    sigset_t mask_before;
    ASSERT_EQ(pthread_sigmask(SIG_SETMASK, nullptr, &mask_before), 0);
    ASSERT_NO_FATAL_FAILURE(watchSigpipe());

    server_.setMode(FakeRedisServer::Mode::kReset);
    const std::string password(16 << 20, 'x');
    const Status status = store_.connect(server_.endpoint(), password, 0);
    EXPECT_NE(status.ToString().find("did not answer AUTH"), std::string::npos)
        << status.ToString();
    expectSigpipeKeptAway(mask_before);
}

// A SIGPIPE that the application has blocked and not taken yet is its own: the
// store must leave it pending.
TEST_F(RedisMetaStoreReconnectTest, PendingSigpipeOfTheApplicationIsKept) {
    SigpipeStateRestorer restorer;
    ASSERT_NO_FATAL_FAILURE(connectStore());
    sigset_t sigpipe;
    sigemptyset(&sigpipe);
    sigaddset(&sigpipe, SIGPIPE);
    ASSERT_EQ(pthread_sigmask(SIG_BLOCK, &sigpipe, nullptr), 0);
    ASSERT_EQ(pthread_kill(pthread_self(), SIGPIPE), 0);

    // This command raises no signal itself, so what is pending after it can
    // only be the one from above.
    EXPECT_TRUE(getSucceeds());
    sigset_t pending;
    ASSERT_EQ(sigpending(&pending), 0);
    EXPECT_EQ(sigismember(&pending, SIGPIPE), 1);

    ASSERT_TRUE(server_.closeThenReset());
    EXPECT_TRUE(getSucceeds());
    EXPECT_EQ(server_.acceptedConnections(), 2);
    ASSERT_EQ(sigpending(&pending), 0);
    EXPECT_EQ(sigismember(&pending, SIGPIPE), 1);
}

// connect() after disconnect() is not a reconnect, whatever the state of the
// connection before.
TEST_F(RedisMetaStoreReconnectTest, NoReconnectReportedAfterDisconnect) {
    ASSERT_NO_FATAL_FAILURE(connectStore());
    LogCollector log;
    server_.setMode(FakeRedisServer::Mode::kError);
    server_.dropConnections();
    EXPECT_FALSE(getSucceeds());  // reconnected, but no command has succeeded
    ASSERT_TRUE(store_.disconnect().ok());
    server_.setMode(FakeRedisServer::Mode::kAnswer);
    ASSERT_NO_FATAL_FAILURE(connectStore());
    EXPECT_TRUE(getSucceeds());
    EXPECT_EQ(log.count("Reconnected to Redis"), 0u);
}

TEST_F(RedisMetaStoreReconnectTest, RecoversOnceTheServerIsBack) {
    ASSERT_NO_FATAL_FAILURE(connectStore());
    server_.stop();
    EXPECT_LT(timeFailingGet(), 10);
    EXPECT_LT(timeFailingGet(), 1);
    ASSERT_TRUE(server_.start());
    EXPECT_TRUE(
        waitFor(std::chrono::seconds(10), [this] { return getSucceeds(); }));
}

TEST_F(RedisMetaStoreReconnectTest, AuthAndSelectAreReplayed) {
    ASSERT_NO_FATAL_FAILURE(connectStore("user", "secret", 3));
    server_.dropConnections();
    EXPECT_TRUE(getSucceeds());
    EXPECT_EQ(lastCommands(3),
              (std::vector<std::string>{"AUTH user secret", "SELECT 3",
                                        "GET segment/key"}));
}

// Without SELECT, the command would run on database 0.
TEST_F(RedisMetaStoreReconnectTest, NoCommandAfterRejectedSelect) {
    ASSERT_NO_FATAL_FAILURE(connectStore("", "", 3));
    server_.setMode(FakeRedisServer::Mode::kError);
    server_.dropConnections();
    EXPECT_FALSE(getSucceeds());
    EXPECT_EQ(lastCommands(1), std::vector<std::string>{"SELECT 3"});
}

TEST_F(RedisMetaStoreReconnectTest, ConcurrentCallersOfDroppedConnection) {
    ASSERT_NO_FATAL_FAILURE(connectStore());
    constexpr int kThreads = 8;
    constexpr int kCallsPerThread = 200;
    std::atomic<int> calls{0};
    std::atomic<int> failures{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&] {
            for (int i = 0; i < kCallsPerThread; ++i) {
                if (!getSucceeds()) ++failures;
                // Halfway, at least four threads have calls left.
                if (++calls == kThreads * kCallsPerThread / 2) {
                    server_.dropConnections();
                }
            }
        });
    }
    for (auto &thread : threads) thread.join();

    EXPECT_EQ(failures, 0);
    EXPECT_TRUE(getSucceeds());
    EXPECT_EQ(server_.acceptedConnections(), 2);
}

TEST_F(RedisMetaStoreReconnectTest, NoReconnectAfterDisconnect) {
    ASSERT_NO_FATAL_FAILURE(connectStore());
    ASSERT_TRUE(store_.disconnect().ok());
    EXPECT_FALSE(getSucceeds());
    ASSERT_NO_FATAL_FAILURE(connectStore());
    EXPECT_EQ(server_.acceptedConnections(), 2);
}

// The server accepts connections and commands but never answers, so every
// attempt runs into the command timeout. Attempts must get rarer.
TEST_F(RedisMetaStoreReconnectTest, SilentServerIsRetriedLessAndLessOften) {
    ASSERT_NO_FATAL_FAILURE(connectStore());
    server_.setMode(FakeRedisServer::Mode::kSilent);
    const auto start = Clock::now();
    if (!getFailsWithin(std::chrono::seconds(15))) return;
    // The command was sent once more. The resets keep TCP from delivering
    // either of the two late, after a newer command.
    const std::vector<std::string> expected{"SET segment/key value",
                                            "GET segment/key", "(reset)",
                                            "GET segment/key", "(reset)"};
    waitFor(std::chrono::seconds(5),
            [&] { return lastCommands(5) == expected; });
    EXPECT_EQ(lastCommands(5), expected);

    EXPECT_TRUE(getFailsAtOnce());
    ASSERT_TRUE(waitFor(std::chrono::seconds(10), [this] {
        EXPECT_FALSE(getSucceeds());
        return server_.acceptedConnections() >= 3;
    }));
    server_.setMode(FakeRedisServer::Mode::kAnswer);
    EXPECT_TRUE(
        waitFor(std::chrono::seconds(12), [this] { return getSucceeds(); }));
    // Three timeouts of 3 s and pauses of 1 s and 2 s take 12 s. With two equal
    // pauses it would be 11 s.
    EXPECT_GT(Seconds(Clock::now() - start).count(), 11.9);

    // The reply has ended the backoff: the next pause is 1 s again, not 4 s.
    server_.stop();
    EXPECT_FALSE(getSucceeds());
    ASSERT_TRUE(server_.start());
    EXPECT_TRUE(
        waitFor(std::chrono::seconds(3), [this] { return getSucceeds(); }));
}

// AUTH needs a time limit as well.
TEST_F(RedisMetaStoreReconnectTest, SilentServerDuringAuth) {
    ASSERT_NO_FATAL_FAILURE(connectStore("user", "secret", 3));
    server_.setMode(FakeRedisServer::Mode::kSilent);
    server_.dropConnections();
    getFailsWithin(std::chrono::seconds(10));
}

TEST_F(RedisMetaStoreReconnectTest, UnreachableServerDoesNotBlockForLong) {
    ASSERT_NO_FATAL_FAILURE(connectStore());
    if (!server_.becomeUnreachable()) {
        GTEST_SKIP() << "the kernel still answers new connections";
    }
    if (getFailsWithin(std::chrono::seconds(10))) {
        EXPECT_TRUE(getFailsAtOnce());
    }
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
