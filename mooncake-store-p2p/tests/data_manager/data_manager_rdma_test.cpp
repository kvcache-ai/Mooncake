#include <glog/logging.h>
#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include <async_simple/coro/SyncAwait.h>

#include "common/client_buffer_allocation.h"
#include "topology.h"
#include "data_manager_test_helper.h"

namespace mooncake {

class DataManagerRdmaTest : public ::testing::Test {
   protected:
    static constexpr size_t kSize = 16U << 20;

    static void SetUpTestSuite() {
        static std::once_flag once;
        std::call_once(once, [] {
            google::InitGoogleLogging("DataManagerRdmaTest");
            FLAGS_logtostderr = 1;
        });
    }

    void SetUp() override {
        engine_ = std::make_shared<TransferEngine>(false);
        auto topology = engine_->getLocalTopology();
        ASSERT_NE(topology, nullptr);
        ASSERT_EQ(topology->discover(), 0);
        if (topology->getHcaList().empty()) {
            GTEST_SKIP() << "No accessible RDMA device with an active port";
        }

        ASSERT_EQ(engine_->init("P2PHANDSHAKE", "127.0.0.1:0"), 0);
        ASSERT_NE(engine_->installTransport("rdma", nullptr), nullptr);
        buffer_ = allocate_buffer_allocator_memory(kSize);
        ASSERT_NE(buffer_, nullptr);
        const int rc = engine_->registerLocalMemory(buffer_, kSize, "cpu:0");
        registered_ = rc == 0;
        ASSERT_EQ(rc, 0) << "Failed to register RDMA test buffer";

        auto manager = CreateDramDataManager(engine_, 1ULL << 30,
                                             /*register_memory=*/true);
        ASSERT_TRUE(manager) << manager.error();
        manager_ = std::move(*manager);
        payload_.resize(kSize);
        for (size_t i = 0; i < kSize; ++i) {
            payload_[i] = static_cast<char>(i % 251);
        }
    }

    void TearDown() override {
        // Drain all transfers before releasing the registered memory.
        manager_.reset();
        if (registered_) {
            const int rc = engine_->unregisterLocalMemory(buffer_);
            if (rc != 0) {
                LOG(ERROR) << "Failed to unregister RDMA test buffer: " << rc;
            }
            EXPECT_EQ(rc, 0);
        }
        engine_.reset();
        if (buffer_) free_memory("", buffer_);
    }

    std::vector<RemoteBufferDesc> Buffers(size_t count, bool fail_last) {
        const auto endpoint = engine_->getLocalIpAndPort();
        const size_t size = kSize / count;
        std::vector<RemoteBufferDesc> buffers;
        for (size_t i = 0; i < count; ++i) {
            // Port zero cannot be a listening peer.
            const auto peer =
                fail_last && i + 1 == count ? "127.0.0.1:0" : endpoint;
            buffers.push_back(
                {peer, reinterpret_cast<uint64_t>(buffer_) + i * size, size});
        }
        return buffers;
    }

    void Read(size_t count, bool fail_last) {
        std::vector<Slice> slices{{payload_.data(), payload_.size()}};
        auto put = manager_->Put("read", slices);
        ASSERT_TRUE(put);
        ASSERT_TRUE((*put)->Wait());
        ASSERT_TRUE(manager_->Exist("read"));
        std::memset(buffer_, 0, kSize);
        auto buffers = Buffers(count, fail_last);
        auto result = async_simple::coro::syncAwait(
            manager_->ReadRemoteDataAsync("read", buffers));
        if (fail_last) {
            ASSERT_FALSE(result);
            EXPECT_EQ(result.error(), ErrorCode::TRANSFER_FAIL);
            return;
        }
        ASSERT_TRUE(result) << result.error();
        EXPECT_EQ(std::memcmp(buffer_, payload_.data(), kSize), 0);
    }

    void Write(bool fail_last) {
        std::memcpy(buffer_, payload_.data(), kSize);
        auto buffers = Buffers(4, fail_last);
        auto result = async_simple::coro::syncAwait(
            manager_->WriteRemoteDataAsync("write", buffers));
        if (fail_last) {
            ASSERT_FALSE(result);
            EXPECT_EQ(result.error(), ErrorCode::TRANSFER_FAIL);
            EXPECT_FALSE(manager_->Exist("write"));
            return;
        }
        ASSERT_TRUE(result) << result.error();
        std::string actual(kSize, '\0');
        std::vector<Slice> slices{{actual.data(), actual.size()}};
        auto read = manager_->Get("write", slices);
        ASSERT_TRUE(read);
        ASSERT_TRUE(read->task_handle->Wait());
        EXPECT_EQ(std::memcmp(actual.data(), payload_.data(), kSize), 0);
    }

    std::shared_ptr<TransferEngine> engine_;
    std::unique_ptr<DataManager> manager_;
    void* buffer_ = nullptr;
    bool registered_ = false;
    std::string payload_;
};

TEST_F(DataManagerRdmaTest, LoopbackRead) { Read(1, false); }
TEST_F(DataManagerRdmaTest, ScatterRead) { Read(4, false); }
TEST_F(DataManagerRdmaTest, PartialReadFailure) { Read(4, true); }
TEST_F(DataManagerRdmaTest, GatherWrite) { Write(false); }
TEST_F(DataManagerRdmaTest, PartialWriteDoesNotCommit) { Write(true); }

}  // namespace mooncake
