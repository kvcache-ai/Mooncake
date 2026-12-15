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

#include <gtest/gtest.h>

#ifdef __linux__
#include <dirent.h>
#include <fcntl.h>
#include <poll.h>
#include <sys/epoll.h>
#include <unistd.h>
#endif

#include <atomic>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "transfer_engine.h"

namespace mooncake {
namespace {

class ScopedEnvVar {
   public:
    ScopedEnvVar(const char* name, const char* value) : name_(name) {
        const char* prev = std::getenv(name);
        if (prev) prev_ = prev;
        if (value)
            ::setenv(name, value, 1);
        else
            ::unsetenv(name);
    }

    ~ScopedEnvVar() {
        if (prev_)
            ::setenv(name_.c_str(), prev_->c_str(), 1);
        else
            ::unsetenv(name_.c_str());
    }

   private:
    std::string name_;
    std::optional<std::string> prev_;
};

#ifdef __linux__
size_t countOpenEventFds() {
    DIR* dir = ::opendir("/proc/self/fd");
    if (!dir) return 0;
    size_t count = 0;
    char link_target[128];
    while (struct dirent* entry = ::readdir(dir)) {
        if (entry->d_name[0] == '.') continue;
        std::string path = std::string("/proc/self/fd/") + entry->d_name;
        ssize_t n =
            ::readlink(path.c_str(), link_target, sizeof(link_target) - 1);
        if (n > 0) {
            link_target[n] = '\0';
            if (std::strcmp(link_target, "anon_inode:[eventfd]") == 0) {
                ++count;
            }
        }
    }
    ::closedir(dir);
    return count;
}

bool waitEpollReadable(int fd, int timeout_ms) {
    int epfd = ::epoll_create1(EPOLL_CLOEXEC);
    if (epfd < 0) return false;
    epoll_event ev{};
    ev.events = EPOLLIN;
    ev.data.fd = fd;
    if (::epoll_ctl(epfd, EPOLL_CTL_ADD, fd, &ev) != 0) {
        ::close(epfd);
        return false;
    }
    epoll_event out{};
    int rc = ::epoll_wait(epfd, &out, 1, timeout_ms);
    ::close(epfd);
    return rc == 1 && (out.events & EPOLLIN);
}
#endif

TEST(TentFacadeCompletionFdTest, UnifiedTransferEngineUnderMcUseTent) {
#if !defined(__linux__) || !defined(USE_TENT)
    GTEST_SKIP() << "Requires Linux and USE_TENT";
#else
    ScopedEnvVar use_tent("MC_USE_TENT", "1");
    ScopedEnvVar force_tcp("MC_FORCE_TCP", "1");

    int saved_client_fd = -1;
    {
        TransferEngine server(false);
        TransferEngine client(false);
        ASSERT_TRUE(server.isUsingTent());
        ASSERT_TRUE(client.isUsingTent());

        // Before init(), completionFd() is -1 and drain/enable report
        // CompletionNotificationUnsupported (or InvalidArgument for bad id).
        EXPECT_EQ(client.completionFd(), -1);
        std::vector<BatchCompletion> pre_done;
        EXPECT_TRUE(client.drainCompletions(pre_done)
                        .IsCompletionNotificationUnsupported());
        EXPECT_TRUE(
            client.enableBatchCompletionNotification(0).IsInvalidArgument());
        EXPECT_TRUE(client.enableBatchCompletionNotification(INVALID_BATCH_ID)
                        .IsInvalidArgument());

        ASSERT_EQ(
            server.init("P2PHANDSHAKE", "127.0.0.1:0", "127.0.0.1", 0, "tcp"),
            0);
        ASSERT_EQ(
            client.init("P2PHANDSHAKE", "127.0.0.1:0", "127.0.0.1", 0, "tcp"),
            0);
        saved_client_fd = client.completionFd();
        ASSERT_GE(saved_client_fd, 0);

        constexpr size_t kLen = 4096;
        std::vector<char> src(kLen, 'T');
        std::vector<char> remote(kLen, 0);
        std::vector<char> dst(kLen, 0);
        ASSERT_EQ(server.registerLocalMemory(remote.data(), remote.size()), 0);
        ASSERT_EQ(client.registerLocalMemory(src.data(), src.size()), 0);
        ASSERT_EQ(client.registerLocalMemory(dst.data(), dst.size()), 0);

        SegmentHandle peer = client.openSegment(server.getLocalIpAndPort());
        ASSERT_NE(peer, static_cast<SegmentHandle>(-1));

        // Validation through unified facade preserves classic status codes.
        BatchID batch = client.allocateBatchID(2);
        ASSERT_NE(batch, INVALID_BATCH_ID);
        ASSERT_TRUE(client.enableBatchCompletionNotification(batch).ok());
        // Duplicate opt-in before submit is idempotent (Classic TE parity).
        EXPECT_TRUE(client.enableBatchCompletionNotification(batch).ok());
        EXPECT_TRUE(client.submitTransfer(batch, {}).IsInvalidArgument());

        TransferRequest wreq{};
        wreq.opcode = TransferRequest::WRITE;
        wreq.source = src.data();
        wreq.target_id = peer;
        wreq.target_offset = reinterpret_cast<uint64_t>(remote.data());
        wreq.length = kLen;

        TransferMetadata::NotifyDesc notify{"peer", "hello"};
        EXPECT_TRUE(client.submitTransferWithNotify(batch, {wreq}, notify)
                        .IsInvalidArgument());

        ASSERT_TRUE(client.submitTransfer(batch, {wreq}).ok());
        EXPECT_TRUE(client.submitTransfer(batch, {wreq}).IsInvalidArgument());

        ASSERT_TRUE(waitEpollReadable(client.completionFd(), 10000));
        std::vector<BatchCompletion> done;
        ASSERT_TRUE(client.drainCompletions(done).ok());
        ASSERT_EQ(done.size(), 1u);
        EXPECT_EQ(done[0].batch_id, batch);
        EXPECT_EQ(done[0].status.s, TransferStatusEnum::COMPLETED);
        EXPECT_EQ(done[0].status.transferred_bytes, kLen);
        EXPECT_EQ(std::memcmp(src.data(), remote.data(), kLen), 0);

        TransferStatus queried{};
        ASSERT_TRUE(client.getBatchTransferStatus(batch, queried).ok());
        EXPECT_EQ(queried.s, TransferStatusEnum::COMPLETED);
        EXPECT_EQ(queried.transferred_bytes, kLen);
        ASSERT_TRUE(client.freeBatchID(batch).ok());

        // READ round-trip + freeBatchID before drain drops queued record.
        BatchID read_batch = client.allocateBatchID(1);
        ASSERT_NE(read_batch, INVALID_BATCH_ID);
        ASSERT_TRUE(client.enableBatchCompletionNotification(read_batch).ok());
        TransferRequest rreq{};
        rreq.opcode = TransferRequest::READ;
        rreq.source = dst.data();
        rreq.target_id = peer;
        rreq.target_offset = reinterpret_cast<uint64_t>(remote.data());
        rreq.length = kLen;
        ASSERT_TRUE(client.submitTransfer(read_batch, {rreq}).ok());
        ASSERT_TRUE(waitEpollReadable(client.completionFd(), 10000));
        ASSERT_TRUE(client.freeBatchID(read_batch).ok());
        ASSERT_TRUE(client.drainCompletions(done).ok());
        EXPECT_TRUE(done.empty());
        EXPECT_EQ(std::memcmp(src.data(), dst.data(), kLen), 0);

        ASSERT_EQ(client.closeSegment(peer), 0);
    }

    // Verify the engine's completion eventfd was closed on teardown and that
    // repeated create/destroy cycles leak zero eventfds (immune to unrelated
    // background socket closure).
    EXPECT_EQ(::fcntl(saved_client_fd, F_GETFD), -1);
    EXPECT_EQ(errno, EBADF);

    const size_t baseline_eventfds = countOpenEventFds();
    for (int i = 0; i < 4; ++i) {
        int probe_fd = -1;
        {
            TransferEngine probe(false);
            ASSERT_TRUE(probe.isUsingTent());
            ASSERT_EQ(probe.init("P2PHANDSHAKE", "127.0.0.1:0", "127.0.0.1", 0,
                                 "tcp"),
                      0);
            probe_fd = probe.completionFd();
            ASSERT_GE(probe_fd, 0);
            EXPECT_GE(countOpenEventFds(), baseline_eventfds + 1);
        }
        EXPECT_EQ(::fcntl(probe_fd, F_GETFD), -1);
        EXPECT_EQ(errno, EBADF);
    }
    EXPECT_EQ(countOpenEventFds(), baseline_eventfds);
#endif
}

}  // namespace
}  // namespace mooncake
