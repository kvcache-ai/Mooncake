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

// Store over the OBMM backend of UbTransport, without OBMM hardware. Each
// client maps a sparse file as its exported device and mounts its segment
// there. The reader runs as another "host" (127.0.0.2) and reaches the
// provider's device through a mirror entry that names the same file, which is
// what an imported OBMM device exposes.

#include <fcntl.h>
#include <gflags/gflags.h>
#include <glog/logging.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "allocator.h"
#include "client_service.h"
#include "default_config.h"
#include "test_server_helpers.h"

namespace mooncake {
namespace testing {
namespace {

constexpr size_t kDeviceSize = 64 << 20;
constexpr size_t kSegmentSize = 32 << 20;
constexpr size_t kBufferSize = 32 << 20;

std::string makeDevice() {
    char path[] = "/tmp/obmm_store_testXXXXXX";
    int fd = mkstemp(path);
    if (fd < 0 || ftruncate(fd, kDeviceSize) != 0) return "";
    close(fd);
    return path;
}

std::string pattern(size_t len, int seed) {
    std::string out(len, '\0');
    for (size_t i = 0; i < len; ++i) out[i] = static_cast<char>(i * 13 + seed);
    return out;
}

}  // namespace

class UbObmmClientTest : public ::testing::Test {
   protected:
    static std::shared_ptr<Client> CreateClient(const std::string& host,
                                                const std::string& device) {
        setenv("MC_UB_OBMM_DEV_PATH", device.c_str(), 1);
        auto client = Client::Create(host, "P2PHANDSHAKE", "ub", std::nullopt,
                                     master_address_);
        EXPECT_TRUE(client.has_value()) << "cannot create client " << host;
        return client.value_or(nullptr);
    }

    static void SetUpTestSuite() {
        google::InitGoogleLogging("UbObmmClientTest");
        FLAGS_logtostderr = 1;
        provider_device_ = makeDevice();
        reader_device_ = makeDevice();
        ASSERT_FALSE(provider_device_.empty());
        ASSERT_FALSE(reader_device_.empty());

        setenv("MC_UB_BACKEND", "obmm", 1);
        // Only the reader needs the mirror; the provider ignores entries
        // naming other readers.
        setenv(
            "MC_UB_OBMM_PEER_MAP",
            ("127.0.0.1:" + provider_device_ + "=" + provider_device_).c_str(),
            1);

        ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
        master_address_ = master_.master_address();

        provider_ = CreateClient("127.0.0.1:17901", provider_device_);
        reader_ = CreateClient("127.0.0.2:17902", reader_device_);
        ASSERT_NE(provider_, nullptr);
        ASSERT_NE(reader_, nullptr);

        // The provider's segment sits at the start of its exported device.
        provider_segment_ = provider_->GetObmmDevice().first;
        ASSERT_NE(provider_segment_, nullptr);
        ASSERT_EQ(provider_->GetObmmDevice().second, kDeviceSize);
        ASSERT_TRUE(
            provider_->MountSegment(provider_segment_, kSegmentSize, "ub")
                .has_value());

        for (auto* client : {provider_.get(), reader_.get()}) {
            auto allocator = std::make_unique<SimpleAllocator>(kBufferSize);
            ASSERT_TRUE(client
                            ->RegisterLocalMemory(allocator->getBase(),
                                                  kBufferSize, "cpu:0", false,
                                                  false)
                            .has_value());
            allocators_.push_back(std::move(allocator));
        }
    }

    static void TearDownTestSuite() {
        if (provider_ && provider_segment_) {
            provider_->UnmountSegment(provider_segment_, kSegmentSize);
        }
        reader_.reset();
        provider_.reset();
        allocators_.clear();
        master_.Stop();
        unlink(provider_device_.c_str());
        unlink(reader_device_.c_str());
        google::ShutdownGoogleLogging();
    }

    static SimpleAllocator& providerBuffer() { return *allocators_[0]; }
    static SimpleAllocator& readerBuffer() { return *allocators_[1]; }

    static InProcMaster master_;
    static std::string master_address_;
    static std::string provider_device_;
    static std::string reader_device_;
    static std::shared_ptr<Client> provider_;
    static std::shared_ptr<Client> reader_;
    static void* provider_segment_;
    static std::vector<std::unique_ptr<SimpleAllocator>> allocators_;
};

InProcMaster UbObmmClientTest::master_;
std::string UbObmmClientTest::master_address_;
std::string UbObmmClientTest::provider_device_;
std::string UbObmmClientTest::reader_device_;
std::shared_ptr<Client> UbObmmClientTest::provider_;
std::shared_ptr<Client> UbObmmClientTest::reader_;
void* UbObmmClientTest::provider_segment_ = nullptr;
std::vector<std::unique_ptr<SimpleAllocator>> UbObmmClientTest::allocators_;

// The provider writes into its own device; the reader on another host reads
// every key back through the mirror in one grouped BatchGet.
TEST_F(UbObmmClientTest, BatchPutOnProviderBatchGetThroughMirror) {
    constexpr int kKeys = 32;
    constexpr size_t kValueSize = 64 << 10;
    std::vector<std::string> keys, values;
    std::vector<std::vector<Slice>> put_slices;
    std::vector<void*> put_buffers;
    for (int i = 0; i < kKeys; ++i) {
        keys.push_back("obmm_batch_" + std::to_string(i));
        values.push_back(pattern(kValueSize, i));
        void* buffer = providerBuffer().allocate(kValueSize);
        ASSERT_NE(buffer, nullptr);
        memcpy(buffer, values.back().data(), kValueSize);
        put_buffers.push_back(buffer);
        put_slices.push_back({Slice{buffer, kValueSize}});
    }
    ReplicateConfig config;
    config.replica_num = 1;
    for (const auto& result : provider_->BatchPut(keys, put_slices, config)) {
        ASSERT_TRUE(result.has_value()) << toString(result.error());
    }

    std::unordered_map<std::string, std::vector<Slice>> get_slices;
    std::vector<void*> get_buffers;
    for (const auto& key : keys) {
        void* buffer = readerBuffer().allocate(kValueSize);
        ASSERT_NE(buffer, nullptr);
        memset(buffer, 0, kValueSize);
        get_buffers.push_back(buffer);
        get_slices[key] = {Slice{buffer, kValueSize}};
    }
    auto results = reader_->BatchGet(keys, get_slices);
    ASSERT_EQ(results.size(), keys.size());
    for (int i = 0; i < kKeys; ++i) {
        ASSERT_TRUE(results[i].has_value())
            << keys[i] << ": " << toString(results[i].error());
        EXPECT_EQ(memcmp(get_buffers[i], values[i].data(), kValueSize), 0)
            << keys[i];
    }

    for (void* buffer : put_buffers)
        providerBuffer().deallocate(buffer, kValueSize);
    for (void* buffer : get_buffers)
        readerBuffer().deallocate(buffer, kValueSize);
}

// A put from the reader goes into the provider's device through the mirror,
// and the provider reads it back locally.
TEST_F(UbObmmClientTest, PutThroughMirrorGetOnProvider) {
    const std::string key = "obmm_remote_put";
    const std::string value = pattern(64 << 10, 7);
    void* src = readerBuffer().allocate(value.size());
    ASSERT_NE(src, nullptr);
    memcpy(src, value.data(), value.size());
    std::vector<Slice> put{Slice{src, value.size()}};
    ReplicateConfig config;
    config.replica_num = 1;
    auto put_result = reader_->Put(key, put, config);
    ASSERT_TRUE(put_result.has_value()) << toString(put_result.error());

    void* dst = providerBuffer().allocate(value.size());
    ASSERT_NE(dst, nullptr);
    std::vector<Slice> get{Slice{dst, value.size()}};
    auto get_result = provider_->Get(key, get);
    ASSERT_TRUE(get_result.has_value()) << toString(get_result.error());
    EXPECT_EQ(memcmp(dst, value.data(), value.size()), 0);

    readerBuffer().deallocate(src, value.size());
    providerBuffer().deallocate(dst, value.size());
}

}  // namespace testing
}  // namespace mooncake

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    gflags::ParseCommandLineFlags(&argc, &argv, true);
    return RUN_ALL_TESTS();
}
