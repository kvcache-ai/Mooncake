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
#include <sys/eventfd.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "config.h"
#include "mock_urma_init.h"
#include "transfer_metadata.h"
#include "transfer_metadata_plugin.h"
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

        int saved_event_fd = -1;
        int canary_fd = -1;
        {
            UrmaContext ctx(*transport_, "mock_urma_device", 4);
            ASSERT_NE(ctx.doConstruct(config), 0);
            EXPECT_TRUE(mock_urma::failureTriggered());

            saved_event_fd = ctx.eventFd();
            // Open an unrelated fd before ~UrmaContext() runs. If construct()
            // closed event_fd_ without invalidating it, the kernel reuses that
            // fd number here and deconstruct() then closes canary_fd.
            canary_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
            ASSERT_GE(canary_fd, 0);
        }

        EXPECT_NE(fcntl(canary_fd, F_GETFD), -1)
            << "UrmaContext teardown closed reused fd " << canary_fd;
        if (saved_event_fd >= 0 && saved_event_fd != canary_fd) {
            errno = 0;
            EXPECT_EQ(fcntl(saved_event_fd, F_GETFD), -1);
            EXPECT_EQ(errno, EBADF);
        }
        close(canary_fd);
        EXPECT_TRUE(mock_urma::contextResourcesReleased());
    }

    GlobalConfig saved_config_;
    std::unique_ptr<UbTransport> transport_;
};

class InMemoryMetadataStoragePlugin : public MetadataStoragePlugin {
   public:
    bool get(const std::string& key, Json::Value& value) override {
        ++get_calls;
        auto it = values_.find(key);
        if (it == values_.end()) return false;
        value = it->second;
        return true;
    }

    bool set(const std::string& key, const Json::Value& value) override {
        values_[key] = value;
        return true;
    }

    bool remove(const std::string& key) override {
        return values_.erase(key) != 0;
    }

    int get_calls = 0;

   private:
    std::map<std::string, Json::Value> values_;
};

class TestableTransferMetadata : public TransferMetadata {
   public:
    explicit TestableTransferMetadata(
        std::shared_ptr<MetadataStoragePlugin> storage_plugin)
        : TransferMetadata(std::move(storage_plugin)) {}
};

class UbPassiveHandshakeTest : public ::testing::Test {
   protected:
    void SetUp() override {
        saved_config_ = globalConfig();
        globalConfig().metacache = true;
        globalConfig().te_metadata_refresh_interval_seconds = 0;
        globalConfig().num_jfce_per_ctx = 2;
        globalConfig().num_jfc_per_ctx = 2;
        globalConfig().eid_index = 0;
        mock_urma::failCreation(InitFailure::None, 0);
        ASSERT_TRUE(UrmaContext::init());
        transport_ = std::make_unique<UbTransport>();
    }

    void TearDown() override {
        transport_.reset();
        UrmaContext::uninit();
        globalConfig() = saved_config_;
    }

    void bindMetadata(std::shared_ptr<TransferMetadata> metadata,
                      const std::string& local_server_name) {
        UbTransportTestPeer::bindMetadata(*transport_, std::move(metadata),
                                          local_server_name);
    }

    static std::shared_ptr<TransferMetadata::SegmentDesc> makeSegmentDesc(
        const std::string& name, const std::string& nic,
        const std::string& eid) {
        auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
        desc->name = name;
        desc->protocol = "ub";
        TransferMetadata::DeviceDesc device;
        device.name = nic;
        device.eid = eid;
        desc->devices.push_back(device);
        return desc;
    }

    GlobalConfig saved_config_;
    std::unique_ptr<UbTransport> transport_;
};

TEST_F(UbPassiveHandshakeTest,
       ExternalMetadataRefreshesRepublishedNicOnPassiveHandshake) {
    const std::string local_server = "127.0.0.1:19560";
    const std::string peer_server = "127.0.0.1:19561";
    const std::string peer_nic = "mock_urma_device";
    const std::string peer_nic_path = MakeNicPath(peer_server, peer_nic);
    const std::string eid = "01:02:03:04:05:06:07:08:09:0a:0b:0c:0d:0e:0f:10";

    auto store = std::make_shared<InMemoryMetadataStoragePlugin>();
    auto local_metadata = std::make_shared<TestableTransferMetadata>(store);
    auto publisher = std::make_shared<TestableTransferMetadata>(store);
    bindMetadata(local_metadata, local_server);

    ASSERT_EQ(publisher->updateSegmentDesc(
                  peer_server, *makeSegmentDesc(peer_server, "stale-nic", eid)),
              0);
    // Prime the local metacache with the stale descriptor.
    ASSERT_NE(local_metadata->getSegmentDescByName(peer_server), nullptr);

    ASSERT_EQ(publisher->updateSegmentDesc(
                  peer_server, *makeSegmentDesc(peer_server, peer_nic, eid)),
              0);
    store->get_calls = 0;

    UrmaContext context(*transport_, "mock_urma_device", 4);
    ASSERT_EQ(context.doConstruct(globalConfig()), 0);
    UrmaEndpoint endpoint(&context);
    ASSERT_EQ(endpoint.construct(globalConfig()), 0);
    endpoint.setPeerNicPath(peer_nic_path);

    UrmaEndpoint::HandShakeDesc peer_desc;
    peer_desc.peer_nic_path = context.nicPath();
    peer_desc.local_nic_path = peer_nic_path;
    peer_desc.jetty_num = {1};
    UrmaEndpoint::HandShakeDesc local_desc;
    EXPECT_EQ(endpoint.setupConnectionsByPassive(peer_desc, local_desc), 0);
    EXPECT_TRUE(endpoint.connected());
    EXPECT_GE(store->get_calls, 1);
}

TEST_F(UbPassiveHandshakeTest,
       P2PWarmCachePassiveHandshakeDoesNotIssueReverseMetadataRpc) {
    const std::string local_server = "127.0.0.1:19560";
    const std::string peer_server = "127.0.0.1:19561";
    const std::string peer_nic = "mock_urma_device";
    const std::string peer_nic_path = MakeNicPath(peer_server, peer_nic);
    const std::string eid = "01:02:03:04:05:06:07:08:09:0a:0b:0c:0d:0e:0f:10";

    auto metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    bindMetadata(metadata, local_server);
    ASSERT_EQ(metadata->addLocalSegment(
                  2, peer_server, makeSegmentDesc(peer_server, peer_nic, eid)),
              0);

    UrmaContext context(*transport_, "mock_urma_device", 4);
    ASSERT_EQ(context.doConstruct(globalConfig()), 0);
    UrmaEndpoint endpoint(&context);
    ASSERT_EQ(endpoint.construct(globalConfig()), 0);
    endpoint.setPeerNicPath(peer_nic_path);

    UrmaEndpoint::HandShakeDesc peer_desc;
    peer_desc.peer_nic_path = context.nicPath();
    peer_desc.local_nic_path = peer_nic_path;
    peer_desc.jetty_num = {1};
    UrmaEndpoint::HandShakeDesc local_desc;
    EXPECT_EQ(endpoint.setupConnectionsByPassive(peer_desc, local_desc), 0);
    EXPECT_TRUE(endpoint.connected());
}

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
    int event_fd = -1;
    {
        UrmaContext ctx(*transport_, "mock_urma_device", 4);
        ASSERT_EQ(ctx.doConstruct(config), 0);
        event_fd = ctx.eventFd();
        EXPECT_GE(event_fd, 0);
        EXPECT_NE(fcntl(event_fd, F_GETFD), -1);
    }
    errno = 0;
    EXPECT_EQ(fcntl(event_fd, F_GETFD), -1);
    EXPECT_EQ(errno, EBADF);
    EXPECT_EQ(mock_urma::jfceDeleteCalls(),
              static_cast<int>(config.num_jfce_per_ctx));
    EXPECT_TRUE(mock_urma::contextResourcesReleased());
}

}  // namespace
}  // namespace mooncake
