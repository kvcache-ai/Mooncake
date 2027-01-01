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

#include <fcntl.h>
#include <gtest/gtest.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "config.h"
#include "mock_urma_init.h"
#include "transfer_metadata.h"
#include "transport/kunpeng_transport/ub_transport.h"
#include "transport/kunpeng_transport/urma/urma_endpoint.h"

namespace mooncake {

class UbTransportTestPeer {
   public:
    static void bindMetadata(UbTransport& transport,
                             std::shared_ptr<TransferMetadata> metadata,
                             std::string local_server_name) {
        transport.metadata_ = std::move(metadata);
        transport.local_server_name_ = std::move(local_server_name);
    }
};

namespace {

using mock_urma::InitFailure;

// An epoll registration identifies both the number and the open file
// description. A new file using the same number cannot match this entry.
class EventFdWatch {
   public:
    EventFdWatch() = default;
    EventFdWatch(const EventFdWatch&) = delete;
    EventFdWatch& operator=(const EventFdWatch&) = delete;
    ~EventFdWatch() {
        if (observer_ >= 0) close(observer_);
    }

    void watch(int fd) {
        ASSERT_GE(observer_, 0);
        ASSERT_GE(fd, 0);
        fd_ = fd;
        epoll_event event{};
        event.events = EPOLLIN;
        ASSERT_EQ(epoll_ctl(observer_, EPOLL_CTL_ADD, fd_, &event), 0);
    }

    void expectClosed() const {
        ASSERT_GE(fcntl(observer_, F_GETFD), 0);
        const int result = epoll_ctl(observer_, EPOLL_CTL_DEL, fd_, nullptr);
        const int error = errno;
        ASSERT_EQ(result, -1) << "Context leaked epoll fd " << fd_;
        // Unused number, different pollable file, or non-pollable file.
        EXPECT_TRUE(error == EBADF || error == ENOENT || error == EPERM)
            << "Unexpected epoll_ctl errno: " << error;
    }

   private:
    const int observer_ = epoll_create1(EPOLL_CLOEXEC);
    int fd_ = -1;
};

// Seed the allocator's free list for arrays of `count` pointers with non-zero
// bytes so an uninitialized `new urma_jfce_t*[count]` exposes stale pointers
// during partial-init teardown.
void poisonPointerArrayHeap(size_t count) {
    std::vector<urma_jfce_t**> blocks;
    blocks.reserve(8);
    for (int i = 0; i < 8; ++i) {
        auto** arr = new urma_jfce_t*[count];
        std::memset(arr, 0x5a, sizeof(urma_jfce_t*) * count);
        asm volatile("" : : "r"(arr) : "memory");
        blocks.push_back(arr);
    }
    for (auto** arr : blocks) {
        delete[] arr;
    }
}

class UbContextCleanupTest : public ::testing::Test {
   protected:
    void SetUp() override {
        saved_config_ = globalConfig();
        globalConfig().num_jfce_per_ctx = 2;
        globalConfig().num_jfc_per_ctx = 2;
        globalConfig().eid_index = 0;
        mock_urma::failCreation(InitFailure::None, 0);
        ASSERT_TRUE(UrmaContext::init());
        transport_ = std::make_unique<UbTransport>();
        UbTransportTestPeer::bindMetadata(
            *transport_, std::make_shared<TransferMetadata>(P2PHANDSHAKE),
            "ub-context-cleanup-test:0");
    }

    void TearDown() override {
        mock_urma::failCreation(InitFailure::None, 0);
        transport_.reset();
        UrmaContext::uninit();
        globalConfig() = saved_config_;
    }

    void expectSafeEventFdTeardown(InitFailure stage, int fail_call) {
        auto config = globalConfig();
        mock_urma::failCreation(stage, fail_call);

        EventFdWatch event_watch;
        int canary_fd = -1;
        {
            UrmaContext ctx(*transport_, "mock_urma_device", 4);
            ASSERT_NE(ctx.doConstruct(config), 0);
            EXPECT_TRUE(mock_urma::failureTriggered());

            event_watch.watch(ctx.eventFd());
            // Open an unrelated fd before ~UrmaContext() runs. If construct()
            // closed event_fd_ without invalidating it, the kernel reuses that
            // fd number here and deconstruct() then closes canary_fd.
            canary_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
            ASSERT_GE(canary_fd, 0);
        }

        EXPECT_NE(fcntl(canary_fd, F_GETFD), -1)
            << "UrmaContext teardown closed reused fd " << canary_fd;
        event_watch.expectClosed();
        close(canary_fd);
        EXPECT_TRUE(mock_urma::contextResourcesReleased());
    }

    GlobalConfig saved_config_;
    std::unique_ptr<UbTransport> transport_;
};

TEST_F(UbContextCleanupTest, FirstJfceFailureDeletesZeroHandles) {
    auto config = globalConfig();
    config.num_jfce_per_ctx = 5;
    poisonPointerArrayHeap(config.num_jfce_per_ctx);

    mock_urma::failCreation(InitFailure::Jfce, 1);
    {
        UrmaContext ctx(*transport_, "mock_urma_device", 4);
        ASSERT_NE(ctx.doConstruct(config), 0);
        EXPECT_TRUE(mock_urma::failureTriggered());
    }
    EXPECT_EQ(mock_urma::jfceDeleteCalls(), 0);
    EXPECT_TRUE(mock_urma::contextResourcesReleased());
}

TEST_F(UbContextCleanupTest, SecondJfceFailureDeletesOnlyFirstHandle) {
    auto config = globalConfig();
    config.num_jfce_per_ctx = 5;
    poisonPointerArrayHeap(config.num_jfce_per_ctx);

    mock_urma::failCreation(InitFailure::Jfce, 2);
    {
        UrmaContext ctx(*transport_, "mock_urma_device", 4);
        ASSERT_NE(ctx.doConstruct(config), 0);
        EXPECT_TRUE(mock_urma::failureTriggered());
    }
    EXPECT_EQ(mock_urma::jfceDeleteCalls(), 1);
    EXPECT_TRUE(mock_urma::contextResourcesReleased());
}

TEST_F(UbContextCleanupTest, EpollRegistrationFailureDoesNotDoubleCloseFd) {
    expectSafeEventFdTeardown(InitFailure::EpollRegistration, 1);
}

TEST_F(UbContextCleanupTest, SendJfcFailureDoesNotDoubleCloseFd) {
    expectSafeEventFdTeardown(InitFailure::Jfc, 1);
    expectSafeEventFdTeardown(InitFailure::Jfc, 2);
}

TEST_F(UbContextCleanupTest, RecvJfcFailureDoesNotDoubleCloseFd) {
    // num_jfc_per_ctx == 2: calls 1..2 create send JFCs, call 3 creates the
    // first receive JFC, call 4 creates the second receive JFC.
    expectSafeEventFdTeardown(InitFailure::Jfc, 3);
    expectSafeEventFdTeardown(InitFailure::Jfc, 4);
}

TEST_F(UbContextCleanupTest, JfrFailureDoesNotDoubleCloseFd) {
    expectSafeEventFdTeardown(InitFailure::Jfr, 1);
    expectSafeEventFdTeardown(InitFailure::Jfr, 2);
}

TEST_F(UbContextCleanupTest,
       ReinitSucceedsAfterFailureAndReleasesAllResources) {
    expectSafeEventFdTeardown(InitFailure::Jfr, 1);

    auto config = globalConfig();
    mock_urma::failCreation(InitFailure::None, 0);
    EventFdWatch event_watch;
    {
        UrmaContext ctx(*transport_, "mock_urma_device", 4);
        ASSERT_EQ(ctx.doConstruct(config), 0);
        event_watch.watch(ctx.eventFd());
    }
    event_watch.expectClosed();
    EXPECT_EQ(mock_urma::jfceDeleteCalls(),
              static_cast<int>(config.num_jfce_per_ctx));
    EXPECT_TRUE(mock_urma::contextResourcesReleased());
}

}  // namespace
}  // namespace mooncake
