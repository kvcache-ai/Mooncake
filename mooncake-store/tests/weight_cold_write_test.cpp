#include <gtest/gtest.h>

#include <chrono>
#include <atomic>
#include <cerrno>
#include <filesystem>
#include <future>
#include <memory>
#include <vector>

#include <unistd.h>

#include "client_rpc_service.h"
#include "real_client.h"
#include "file_storage.h"
#include "test_server_helpers.h"

namespace {
std::atomic<bool> fail_cold_pwrite{false};
std::atomic<unsigned> failed_cold_pwrite_calls{0};
}  // namespace

extern "C" ssize_t __real_pwrite(int fd, const void* data, size_t size,
                                 off_t offset);

extern "C" ssize_t __wrap_pwrite(int fd, const void* data, size_t size,
                                 off_t offset) {
    if (fail_cold_pwrite.exchange(false)) {
        failed_cold_pwrite_calls.fetch_add(1);
        errno = EIO;
        return -1;
    }
    return __real_pwrite(fd, data, size, offset);
}

namespace mooncake::testing {
namespace {

int64_t NowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

class WeightColdWriteTest : public ::testing::Test {
   protected:
    void SetUp() override {
        auto pattern = (std::filesystem::temp_directory_path() /
                        "weight-cold-write-XXXXXX")
                           .string();
        ASSERT_NE(mkdtemp(pattern.data()), nullptr);
        directory_ = pattern;
        ASSERT_TRUE(server_.Start(
            InProcMasterConfigBuilder().set_enable_offload(true).build()));
        auto ports = getFreeTcpPorts(1);
        ASSERT_EQ(ports.size(), 1u);
        owner_ = std::make_unique<RealClient>();
        ASSERT_EQ(
            owner_->setup_real("127.0.0.1:" + std::to_string(ports.front()),
                               server_.metadata_url(), 0, 1024 * 1024, "tcp",
                               "", server_.master_address(), nullptr, "", true,
                               directory_.string()),
            0);
        writer_id_ = generate_uuid();
        writer_ = std::make_unique<MasterClient>(writer_id_);
        ASSERT_EQ(writer_->Connect(server_.master_address()), ErrorCode::OK);
    }

    void TearDown() override {
        fail_cold_pwrite = false;
        if (source_registered_) {
            EXPECT_EQ(owner_->unregister_buffer(source_buffer_.data()), 0);
        }
        owner_.reset();
        writer_.reset();
        server_.Stop();
        if (!directory_.empty()) std::filesystem::remove_all(directory_);
    }

    void Reserve(int64_t deadline_ms, unsigned index = 0) {
        identity_ = {.tenant_id = "default",
                     .name_space = "cold-writer",
                     .resource_id = "model",
                     .revision = std::to_string(index),
                     .weight_generation = 1};
        const auto key = "cold-payload-" + std::to_string(index);
        std::vector<WeightAffinityMappingEntry> layout{{key, 4096, "tensor"}};
        auto begin = writer_->BeginWeightImport({
            .identity = identity_,
            .expected_payload_count = 1,
            .expected_logical_bytes = 4096,
            .policy = WeightStoragePolicy{.preferred_residency =
                                              WeightResidencyState::COLD},
            .affinity_summary = {.affinity_count = 1,
                                 .affinity_digest =
                                     ComputeWeightAffinityMappingSha256(
                                         layout)},
            .payload_layout = layout,
        });
        ASSERT_TRUE(begin && *begin);
        generation_ = (*begin)->metadata_generation;
        ReplicateConfig config;
        config.data_type = ObjectDataType::WEIGHT;
        config.group_ids = {
            std::vector<std::string>{(*begin)->manifest.payload_group_id}};
        config.residency_affinity_ids = {std::vector<std::string>{"tensor"}};
        auto reserved = writer_->PutStart(key, {4096}, config);
        ASSERT_TRUE(reserved);
        ASSERT_EQ(reserved->size(), 1u);
        ASSERT_TRUE(reserved->front().is_local_disk_replica());
        const auto& disk = reserved->front().get_local_disk_descriptor();
        endpoint_ = disk.transport_endpoint;
        request_ = {
            writer_id_, disk.client_id, reserved->front().id, "default",
            key,        4096,           deadline_ms,          std::nullopt};
    }

    InProcMaster server_;
    std::unique_ptr<RealClient> owner_;
    std::unique_ptr<MasterClient> writer_;
    UUID writer_id_{};
    WeightRevisionIdentity identity_;
    uint64_t generation_{0};
    ColdWriteRequest request_;
    std::string endpoint_;
    std::filesystem::path directory_;
    std::vector<char> source_buffer_;
    bool source_registered_{false};
};

TEST(ColdWriteBufferTest, EnforcesAndReleasesDiskBudgetOnEveryPath) {
    auto pattern =
        (std::filesystem::current_path() / "cold-buffer-XXXXXX").string();
    ASSERT_NE(mkdtemp(pattern.data()), nullptr);
    const std::filesystem::path path(pattern);
    {
        auto config = FileStorageConfig::FromEnvironment();
        config.storage_filepath = path.string();
        config.local_buffer_size = 1024 * 1024;
        config.use_uring = false;
        FileStorage storage(config, nullptr, "");
        storage.config_.total_size_limit = 8192;
        auto first = storage.CreateColdWriteBuffer(4096);
        auto second = storage.CreateColdWriteBuffer(4096);
        ASSERT_TRUE(first);
        ASSERT_TRUE(second);
        auto full = storage.CreateColdWriteBuffer(1);
        ASSERT_FALSE(full);
        EXPECT_EQ(full.error(), ErrorCode::NO_AVAILABLE_HANDLE);
        first->reset();
        auto replacement = storage.CreateColdWriteBuffer(4096);
        ASSERT_TRUE(replacement);
        replacement->reset();
        second->reset();
        std::filesystem::remove_all(path);
        EXPECT_FALSE(storage.CreateColdWriteBuffer(8192));
        std::filesystem::create_directory(path);
        EXPECT_TRUE(storage.CreateColdWriteBuffer(8192));
    }
    std::filesystem::remove_all(path);
}

TEST_F(WeightColdWriteTest,
       RangedSessionsExpireAndRevokeWithoutHoldingAdmission) {
    ClientRequester requester;
    const auto deadline = NowMs() + 2000;
    for (unsigned index = 0; index < 8; ++index) {
        ASSERT_NO_FATAL_FAILURE(Reserve(deadline, index));
        request_.ranged = true;
        ASSERT_TRUE(requester.cold_write_begin(endpoint_, request_));
    }
    ASSERT_NO_FATAL_FAILURE(Reserve(NowMs() + 30000, 8));
    request_.ranged = true;
    auto full = requester.cold_write_begin(endpoint_, request_);
    ASSERT_FALSE(full);
    EXPECT_EQ(full.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    std::this_thread::sleep_until(std::chrono::system_clock::time_point(
        std::chrono::milliseconds(deadline + 10)));
    ASSERT_TRUE(requester.cold_write_begin(endpoint_, request_));
    EXPECT_TRUE(requester.cold_write_cancel(endpoint_, request_));
    EXPECT_TRUE(requester.cold_write_cancel(endpoint_, request_));
    auto ended = requester.cold_write_finish(endpoint_, request_);
    EXPECT_FALSE(ended);
}

TEST_F(WeightColdWriteTest, ExpiredOwnerRequestCannotBeginOrPublish) {
    ASSERT_NO_FATAL_FAILURE(Reserve(NowMs() - 1));
    ClientRequester requester;
    auto begun = requester.cold_write_begin(endpoint_, request_);
    ASSERT_FALSE(begun);
    EXPECT_EQ(begun.error(), ErrorCode::INVALID_WRITE);
    EXPECT_FALSE(writer_->FinishColdWrite(request_));
}

TEST_F(WeightColdWriteTest, RangedCancelRemainsIdempotentAfterSessionGc) {
    ASSERT_NO_FATAL_FAILURE(Reserve(NowMs() + 30000));
    request_.ranged = true;
    const auto original = request_;
    const auto original_endpoint = endpoint_;
    ClientRequester requester;
    ASSERT_TRUE(requester.cold_write_begin(original_endpoint, original));
    ASSERT_TRUE(requester.cold_write_cancel(original_endpoint, original));

    // Admitting another key collects the completed original session.
    ASSERT_NO_FATAL_FAILURE(Reserve(NowMs() + 30000, 1));
    request_.ranged = true;
    ASSERT_NE(request_.reservation, original.reservation);
    ASSERT_TRUE(requester.cold_write_begin(endpoint_, request_));
    EXPECT_TRUE(requester.cold_write_cancel(original_endpoint, original));
    EXPECT_TRUE(requester.cold_write_cancel(endpoint_, request_));
}

TEST_F(WeightColdWriteTest, AbortFencesAnAlreadyStartedOwnerStream) {
    ASSERT_NO_FATAL_FAILURE(Reserve(NowMs() + 30000));
    ClientRequester requester;
    ASSERT_TRUE(requester.cold_write_begin(endpoint_, request_));
    auto aborted = writer_->AbortWeightImport(
        {.identity = identity_, .expected_metadata_generation = generation_});
    ASSERT_TRUE(aborted && *aborted);
    ColdWriteChunk chunk{request_, "unused-source", 1, 0, 4096};
    EXPECT_FALSE(requester.cold_write_chunk(endpoint_, chunk));
    EXPECT_TRUE(requester.cold_write_cancel(endpoint_, request_));
    EXPECT_FALSE(writer_->FinishColdWrite(request_));
}

TEST_F(WeightColdWriteTest, ShutdownCancelsAndJoinsAnUnfinishedOwnerStream) {
    ASSERT_NO_FATAL_FAILURE(Reserve(NowMs() + 30000));
    ClientRequester requester;
    ASSERT_TRUE(requester.cold_write_begin(endpoint_, request_));
    auto started = std::chrono::steady_clock::now();
    EXPECT_EQ(owner_->tearDownAll(), 0);
    EXPECT_LT(std::chrono::steady_clock::now() - started,
              std::chrono::seconds(5));
}

TEST_F(WeightColdWriteTest, ConcurrentBeginCannotInstallAWorkerAfterShutdown) {
    ASSERT_NO_FATAL_FAILURE(Reserve(NowMs() + 30000));
    ClientRequester requester;
    auto begun = std::async(std::launch::async, [&] {
        return requester.cold_write_begin(endpoint_, request_);
    });
    auto started = std::chrono::steady_clock::now();
    EXPECT_EQ(owner_->tearDownAll(), 0);
    EXPECT_LT(std::chrono::steady_clock::now() - started,
              std::chrono::seconds(5));
    EXPECT_EQ(begun.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    auto result = begun.get();
    // Either admission or shutdown may win; both outcomes must be drained.
    owner_.reset();
}

TEST_F(WeightColdWriteTest,
       BusyOwnerRejectsAnotherStreamWithoutBlockingRpcWorkers) {
    ASSERT_NO_FATAL_FAILURE(Reserve(NowMs() + 30000));
    ClientRequester requester;
    const auto first = request_;
    ASSERT_TRUE(requester.cold_write_begin(endpoint_, first));
    ASSERT_NO_FATAL_FAILURE(Reserve(NowMs() + 30000, 1));
    auto started = std::chrono::steady_clock::now();
    auto second = requester.cold_write_begin(endpoint_, request_);
    ASSERT_FALSE(second);
    EXPECT_EQ(second.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_LT(std::chrono::steady_clock::now() - started,
              std::chrono::seconds(2));
    EXPECT_TRUE(requester.cold_write_cancel(endpoint_, first));
}

TEST_F(WeightColdWriteTest, FailedRangedChunksReleaseAdmissionWithoutCancel) {
    source_buffer_.assign(4096, 'c');
    ASSERT_EQ(
        owner_->register_buffer(source_buffer_.data(), source_buffer_.size()),
        0);
    source_registered_ = true;
    failed_cold_pwrite_calls = 0;
    ClientRequester requester;
    // Exceed the eight slots without waiting for deadlines or sending Cancel.
    for (unsigned index = 0; index < 9; ++index) {
        SCOPED_TRACE(index);
        ASSERT_NO_FATAL_FAILURE(Reserve(NowMs() + 60000, index));
        request_.ranged = true;
        auto begun = requester.cold_write_begin(endpoint_, request_);
        ASSERT_TRUE(begun.has_value());
        ColdWriteChunk chunk{request_, owner_->get_hostname(),
                             reinterpret_cast<uint64_t>(source_buffer_.data()),
                             0, source_buffer_.size()};
        fail_cold_pwrite = true;
        auto written = requester.cold_write_chunk(endpoint_, chunk);
        fail_cold_pwrite = false;
        ASSERT_FALSE(written.has_value());
        EXPECT_EQ(written.error(), ErrorCode::FILE_WRITE_FAIL);
        EXPECT_EQ(failed_cold_pwrite_calls.load(), index + 1);
    }
}

TEST_F(WeightColdWriteTest, SharedMainListenerServesColdWriteRpcHandlers) {
    auto ports = getFreeTcpPorts(2);
    ASSERT_EQ(ports.size(), 2u);
    const auto main_dir = directory_ / "main-rpc";
    std::filesystem::create_directories(main_dir);
    RealClient main_owner;
    ASSERT_TRUE(main_owner.setup_internal(
        "127.0.0.1", server_.metadata_url(), 0, 1024 * 1024, "tcp", "",
        server_.master_address(), nullptr, "", ports[1],
        /*enable_ssd_offload=*/true, /*start_offload_rpc_server=*/false,
        main_dir.string(), "default", false, DEFAULT_CLIENT_HTTP_PORT,
        /*enable_embedded_master=*/false));
    coro_rpc::coro_rpc_server main_server(1, ports[1], "127.0.0.1");
    RegisterClientRpcService(main_server, main_owner);
    main_server.async_start();
    ASSERT_FALSE(main_server.get_errc());

    const std::string main_endpoint = "127.0.0.1:" + std::to_string(ports[1]);
    const ColdWriteRequest invalid{generate_uuid(), generate_uuid(), 1,
                                   "default",       "missing",       4096,
                                   NowMs() + 30000, std::nullopt};
    ClientRequester requester;
    const auto begun = requester.cold_write_begin(main_endpoint, invalid);
    ASSERT_FALSE(begun);
    EXPECT_EQ(begun.error(), ErrorCode::INVALID_WRITE);
    const ColdWriteChunk chunk{invalid, "127.0.0.1:1", 0, 0, 4096};
    const auto chunked = requester.cold_write_chunk(main_endpoint, chunk);
    ASSERT_FALSE(chunked);
    EXPECT_EQ(chunked.error(), ErrorCode::INVALID_WRITE);
    EXPECT_TRUE(requester.cold_write_cancel(main_endpoint, invalid));
    const auto finished = requester.cold_write_finish(main_endpoint, invalid);
    ASSERT_FALSE(finished);
    EXPECT_EQ(finished.error(), ErrorCode::INVALID_WRITE);

    main_server.stop();
    EXPECT_EQ(main_owner.tearDownAll(), 0);
}

}  // namespace
}  // namespace mooncake::testing
