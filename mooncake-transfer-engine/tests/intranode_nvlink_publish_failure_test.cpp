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

#include <atomic>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "transfer_metadata_plugin.h"
#include "transport/intranode_nvlink_transport/intranode_nvlink_transport.h"

namespace mooncake {
namespace {

constexpr size_t kAllocationBytes = 2 << 20;
constexpr size_t kRegionBytes = 1 << 20;

class FakeMetadataStoragePlugin : public MetadataStoragePlugin {
   public:
    bool get(const std::string& key, Json::Value& value) override {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = store_.find(key);
        if (it == store_.end()) return false;
        value = it->second;
        return true;
    }

    bool set(const std::string& key, const Json::Value& value) override {
        ++set_calls_;
        if (fail_next_set_.exchange(false)) return false;
        std::lock_guard<std::mutex> lock(mutex_);
        store_[key] = value;
        return true;
    }

    bool remove(const std::string& key) override {
        std::lock_guard<std::mutex> lock(mutex_);
        store_.erase(key);
        return true;
    }

    void failNextSet() { fail_next_set_ = true; }
    int setCalls() const { return set_calls_.load(); }

   private:
    std::mutex mutex_;
    std::map<std::string, Json::Value> store_;
    std::atomic<bool> fail_next_set_{false};
    std::atomic<int> set_calls_{0};
};

class TestMetadata : public TransferMetadata {
   public:
    explicit TestMetadata(std::shared_ptr<MetadataStoragePlugin> plugin)
        : TransferMetadata(std::move(plugin)) {}
};

class TestTransport : public IntraNodeNvlinkTransport {
   public:
    int init(std::shared_ptr<TransferMetadata> metadata) {
        std::string name = "intranode-publish-failure-test";
        return install(name, std::move(metadata), nullptr);
    }
    using IntraNodeNvlinkTransport::registerLocalMemory;
    using IntraNodeNvlinkTransport::unregisterLocalMemory;
    using IntraNodeNvlinkTransport::unregisterLocalMemoryBatch;
};

class IntraNodeNvlinkPublishFailureTest : public ::testing::Test {
   protected:
    void SetUp() override {
        ASSERT_EQ(cudaSetDevice(0), cudaSuccess);
        ASSERT_EQ(cudaMalloc(&base_, kAllocationBytes), cudaSuccess);
        plugin_ = std::make_shared<FakeMetadataStoragePlugin>();
        metadata_ = std::make_shared<TestMetadata>(plugin_);
        transport_ = std::make_unique<TestTransport>();
        ASSERT_EQ(transport_->init(metadata_), 0);
    }

    void TearDown() override {
        transport_.reset();
        metadata_.reset();
        plugin_.reset();
        if (base_) cudaFree(base_);
    }

    int registerAlias(void* addr) {
        return transport_->registerLocalMemory(addr, kRegionBytes, "cuda:0",
                                               true, false);
    }

    bool hasLocalBuffer(void* addr) {
        auto desc = metadata_->getSegmentDescByID(LOCAL_SEGMENT_ID);
        if (!desc) return false;
        for (const auto& buffer : desc->buffers) {
            if (buffer.addr == reinterpret_cast<uint64_t>(addr)) return true;
        }
        return false;
    }

    void* base_ = nullptr;
    void* aliasA() const { return base_; }
    void* aliasB() const { return static_cast<char*>(base_) + kRegionBytes; }
    void* unknown() const {
        return static_cast<char*>(base_) + kAllocationBytes;
    }

    std::shared_ptr<FakeMetadataStoragePlugin> plugin_;
    std::shared_ptr<TransferMetadata> metadata_;
    std::unique_ptr<TestTransport> transport_;
};

TEST_F(IntraNodeNvlinkPublishFailureTest,
       SingleAliasPublishFailureCanRetryAndRegisterAgain) {
    ASSERT_EQ(registerAlias(aliasA()), 0);
    ASSERT_TRUE(hasLocalBuffer(aliasA()));

    plugin_->failNextSet();
    EXPECT_EQ(transport_->unregisterLocalMemory(aliasA(), true), ERR_METADATA);
    EXPECT_FALSE(hasLocalBuffer(aliasA()))
        << "local removal is committed before the failed publication";
    const int calls_after_failure = plugin_->setCalls();

    EXPECT_EQ(transport_->unregisterLocalMemory(aliasA(), true), 0);
    EXPECT_GT(plugin_->setCalls(), calls_after_failure)
        << "retry must publish the committed removal";
    EXPECT_EQ(transport_->unregisterLocalMemory(aliasA(), true),
              ERR_ADDRESS_NOT_REGISTERED);

    ASSERT_EQ(registerAlias(aliasA()), 0);
    EXPECT_EQ(transport_->unregisterLocalMemory(aliasA(), false), 0);
}

TEST_F(IntraNodeNvlinkPublishFailureTest,
       SharedAliasesBatchPublishFailureCanRetry) {
    ASSERT_EQ(registerAlias(aliasA()), 0);
    ASSERT_EQ(registerAlias(aliasB()), 0);
    ASSERT_TRUE(hasLocalBuffer(aliasA()));

    plugin_->failNextSet();
    EXPECT_EQ(transport_->unregisterLocalMemoryBatch({aliasA(), aliasB()}),
              ERR_METADATA);
    EXPECT_FALSE(hasLocalBuffer(aliasA()));
    const int calls_after_failure = plugin_->setCalls();

    EXPECT_EQ(transport_->unregisterLocalMemoryBatch({aliasA(), aliasB()}), 0);
    EXPECT_GT(plugin_->setCalls(), calls_after_failure);
    EXPECT_EQ(transport_->unregisterLocalMemory(aliasA(), true),
              ERR_ADDRESS_NOT_REGISTERED);
    EXPECT_EQ(transport_->unregisterLocalMemory(aliasB(), true),
              ERR_ADDRESS_NOT_REGISTERED);
}

TEST_F(IntraNodeNvlinkPublishFailureTest,
       PartiallyUnknownBatchPreservesErrorButAllowsKnownRetry) {
    ASSERT_EQ(registerAlias(aliasA()), 0);
    ASSERT_EQ(registerAlias(aliasB()), 0);

    EXPECT_EQ(transport_->unregisterLocalMemoryBatch({aliasA(), unknown()}),
              ERR_ADDRESS_NOT_REGISTERED);
    // A's cleanup completed, but the engine keeps its region after the batch
    // error. The pending record must let A finish without hiding unknown().
    EXPECT_EQ(transport_->unregisterLocalMemory(aliasA(), true), 0);
    EXPECT_EQ(transport_->unregisterLocalMemory(unknown(), true),
              ERR_ADDRESS_NOT_REGISTERED);
    EXPECT_EQ(transport_->unregisterLocalMemory(aliasB(), true), 0);
}

TEST_F(IntraNodeNvlinkPublishFailureTest,
       ReRegisterBeforeRetrySupersedesPendingCleanup) {
    ASSERT_EQ(registerAlias(aliasA()), 0);
    plugin_->failNextSet();
    ASSERT_EQ(transport_->unregisterLocalMemory(aliasA(), true), ERR_METADATA);

    // Re-registration succeeds before the old publication is retried. The old
    // pending record must not make the next unregister a publication-only
    // no-op.
    ASSERT_EQ(registerAlias(aliasA()), 0);
    EXPECT_EQ(transport_->unregisterLocalMemory(aliasA(), true), 0);
    EXPECT_FALSE(hasLocalBuffer(aliasA()));
    EXPECT_EQ(transport_->unregisterLocalMemory(aliasA(), true),
              ERR_ADDRESS_NOT_REGISTERED);
}

TEST_F(IntraNodeNvlinkPublishFailureTest,
       ReRegisterSharedAliasBeforeRetryPreservesRefcount) {
    ASSERT_EQ(registerAlias(aliasA()), 0);
    ASSERT_EQ(registerAlias(aliasB()), 0);
    ASSERT_EQ(transport_->unregisterLocalMemoryBatch({aliasA(), unknown()}),
              ERR_ADDRESS_NOT_REGISTERED);

    // A completed a kKeepBase cleanup and has a pending record. Reusing the
    // shared base for a new A registration must supersede that old record.
    ASSERT_EQ(registerAlias(aliasA()), 0);
    EXPECT_EQ(transport_->unregisterLocalMemory(aliasA(), true), 0);
    EXPECT_TRUE(hasLocalBuffer(aliasA())) << "B still owns the shared base";
    EXPECT_EQ(transport_->unregisterLocalMemory(aliasB(), true), 0);
    EXPECT_FALSE(hasLocalBuffer(aliasA()));
    EXPECT_EQ(transport_->unregisterLocalMemory(aliasA(), true),
              ERR_ADDRESS_NOT_REGISTERED);
}

}  // namespace
}  // namespace mooncake
