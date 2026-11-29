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

#include <algorithm>
#include <atomic>
#include <chrono>
#include <future>
#include <thread>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <string>
#include <unistd.h>
#include <vector>

#include "tent/common/config.h"
#include "tent/common/gds_batch.h"
#include "tent/transport/gds/gds_transport.h"

namespace {

std::vector<CUfileIOEvents_t> reported_events;
std::atomic<bool> suppress_events{false};
std::atomic<unsigned> poll_calls{0};
bool fail_next_poll = false;
bool fail_next_submit = false;
bool fail_next_buffer_deregister = false;
size_t batch_destroy_call_count = 0;
size_t cancel_call_count = 0;
size_t handle_register_call_count = 0;
size_t handle_deregister_call_count = 0;
size_t failed_handle_register_count = 0;
size_t batch_submit_call_count = 0;
size_t buf_register_call_count = 0;
size_t buf_deregister_call_count = 0;

}  // namespace

extern "C" CUfileError_t __wrap_cuFileDriverOpen() {
    CUfileError_t result{};
    result.err = CU_FILE_SUCCESS;
    return result;
}

#ifndef USE_XPU_GDS
extern "C" CUfileError_t __wrap_cuFileDriverGetProperties(
    CUfileDrvProps_t* properties) {
    properties->max_batch_io_size = 32;
    return {};
}
#endif

extern "C" CUfileError_t __wrap_cuFileBatchIOSetUp(CUfileBatchHandle_t* handle,
                                                   unsigned) {
    *handle = reinterpret_cast<CUfileBatchHandle_t>(1);
    return {};
}

extern "C" void __wrap_cuFileBatchIODestroy(CUfileBatchHandle_t) {
    ++batch_destroy_call_count;
}

extern "C" CUfileError_t __wrap_cuFileBatchIOGetStatus(CUfileBatchHandle_t,
                                                       unsigned,
                                                       unsigned* num_events,
                                                       CUfileIOEvents_t* events,
                                                       timespec*) {
    ++poll_calls;
    if (fail_next_poll) {
        fail_next_poll = false;
        CUfileError_t result{};
        result.err = CU_FILE_INTERNAL_ERROR;
        return result;
    }
    const auto count =
        suppress_events ? 0
                        : std::min<size_t>(*num_events, reported_events.size());
    std::copy_n(reported_events.begin(), count, events);
    *num_events = static_cast<unsigned>(count);

    CUfileError_t result{};
    result.err = CU_FILE_SUCCESS;
    return result;
}

extern "C" CUfileError_t __wrap_cuFileBatchIOCancel(CUfileBatchHandle_t) {
    ++cancel_call_count;
    CUfileError_t result{};
    result.err = CU_FILE_SUCCESS;
    return result;
}

extern "C" CUfileError_t __wrap_cuFileBatchIOSubmit(CUfileBatchHandle_t,
                                                    unsigned, CUfileIOParams_t*,
                                                    unsigned) {
    ++batch_submit_call_count;
    CUfileError_t result{};
    result.err = fail_next_submit ? CU_FILE_INTERNAL_ERROR : CU_FILE_SUCCESS;
    fail_next_submit = false;
    return result;
}

extern "C" CUfileError_t __wrap_cuFileHandleRegister(CUfileHandle_t* handle,
                                                     CUfileDescr_t*) {
    ++handle_register_call_count;
    CUfileError_t result{};
    if (failed_handle_register_count > 0) {
        --failed_handle_register_count;
        *handle = reinterpret_cast<CUfileHandle_t>(1);
        result.err = CU_FILE_INVALID_VALUE;
        return result;
    }
    *handle = reinterpret_cast<CUfileHandle_t>(1);
    result.err = CU_FILE_SUCCESS;
    return result;
}

extern "C" CUfileError_t __wrap_cuFileHandleDeregister(CUfileHandle_t) {
    ++handle_deregister_call_count;
    CUfileError_t result{};
    result.err = CU_FILE_SUCCESS;
    return result;
}

extern "C" CUfileError_t __wrap_cuFileBufRegister(const void*, size_t, int) {
    ++buf_register_call_count;
    CUfileError_t result{};
    result.err = CU_FILE_SUCCESS;
    return result;
}

extern "C" CUfileError_t __wrap_cuFileBufDeregister(const void*) {
    ++buf_deregister_call_count;
    CUfileError_t result{};
    result.err =
        fail_next_buffer_deregister ? CU_FILE_INTERNAL_ERROR : CU_FILE_SUCCESS;
    fail_next_buffer_deregister = false;
    return result;
}

namespace mooncake {
namespace tent {

class GdsTransportTestPeer {
   public:
    static std::shared_ptr<GdsFileContext> getOrCreate(
        GdsTransport& transport, SegmentID target_id, const std::string& path) {
        return transport.getOrCreateFileContext(target_id, path);
    }

    static std::shared_ptr<GdsFileContext> find(GdsTransport& transport,
                                                SegmentID target_id) {
        return transport.findFileContext(target_id);
    }

    static bool canPool(const GdsSubBatch& batch) {
        return GdsTransport::canPoolHandle(&batch);
    }

    static TransferStatus aggregate(const std::vector<CUfileIOEvents_t>& events,
                                    bool& all_terminal) {
        return GdsTransport::aggregateTransferStatus(events, 0, events.size(),
                                                     all_terminal);
    }
};

namespace {

CUfileIOEvents_t makeEvent(CUfileStatus_t status, int64_t bytes = 0,
                           size_t slice_id = 0) {
    CUfileIOEvents_t event{};
    event.status = status;
    event.ret = bytes;
    event.cookie = reinterpret_cast<void*>(slice_id + 1);
    return event;
}

#ifdef USE_XPU_GDS
constexpr const char* kGdsDeviceLocation = "xpu:0";
constexpr const char* kOtherDeviceLocation = "cuda:0";
#else
constexpr const char* kGdsDeviceLocation = "cuda:0";
constexpr const char* kOtherDeviceLocation = "xpu:0";
#endif

TEST(GdsTransportStatusTest, DetectsFailureWhileSiblingIsActive) {
    bool all_terminal = true;
    auto status = GdsTransportTestPeer::aggregate(
        {makeEvent(CUFILE_FAILED), makeEvent(CUFILE_WAITING)}, all_terminal);

    EXPECT_EQ(status.s, FAILED);
    EXPECT_FALSE(all_terminal);
}

TEST(GdsTransportStatusTest, UnrecognizedEventDoesNotProveCompletion) {
    bool all_terminal = true;
    auto status = GdsTransportTestPeer::aggregate(
        {makeEvent(static_cast<CUfileStatus_t>(0))}, all_terminal);
    EXPECT_EQ(status.s, PENDING);
    EXPECT_FALSE(all_terminal);
}

TEST(GdsTransportStatusTest, ReportsPendingWhenNoFailureIsKnown) {
    bool all_terminal = true;
    auto status = GdsTransportTestPeer::aggregate(
        {makeEvent(CUFILE_COMPLETE, 1024), makeEvent(CUFILE_PENDING)},
        all_terminal);

    EXPECT_EQ(status.s, PENDING);
    EXPECT_EQ(status.transferred_bytes, 1024);
    EXPECT_FALSE(all_terminal);
}

TEST(GdsTransportStatusTest, PublicStatusReportsCompletedBytesWhilePending) {
    GdsTransport transport;
    std::string segment = "gds-status";
    ASSERT_TRUE(transport.install(segment, nullptr, nullptr).ok());
    GdsSubBatch batch;
    BatchHandle batch_handle{};
    batch.batch_handle = &batch_handle;
    batch.io_params.resize(2);
    for (auto& param : batch.io_params) param.u.batch.size = 1024;
    batch.io_events.resize(2);
    batch.cached_events = {makeEvent(CUFILE_PENDING, 0, 0),
                           makeEvent(CUFILE_PENDING, 0, 1)};
    batch.io_param_ranges.push_back(IOParamRange{0, 2, 0, PENDING, PENDING});
    reported_events = {makeEvent(CUFILE_COMPLETE, 1024, 0),
                       makeEvent(CUFILE_PENDING, 0, 1)};

    TransferStatus status{INITIAL, 0};
    ASSERT_TRUE(transport.getTransferStatus(&batch, 0, status).ok());
    EXPECT_EQ(status.s, PENDING);
    EXPECT_EQ(status.transferred_bytes, 1024);
    EXPECT_EQ(batch.io_param_ranges[0].transferred_bytes, 1024);
}

TEST(GdsTransportStatusTest, KeepsFailurePendingUntilEverySliceIsTerminal) {
    GdsTransport transport;
    std::string segment = "gds-status";
    ASSERT_TRUE(transport.install(segment, nullptr, nullptr).ok());
    GdsSubBatch batch;
    BatchHandle batch_handle{};
    batch.batch_handle = &batch_handle;
    batch.io_params.resize(2);
    for (auto& param : batch.io_params) param.u.batch.size = 1024;
    batch.io_events.resize(2);
    batch.cached_events = {makeEvent(CUFILE_PENDING, 0, 0),
                           makeEvent(CUFILE_PENDING, 0, 1)};
    batch.io_param_ranges.push_back(IOParamRange{0, 2, 0, PENDING, PENDING});
    reported_events = {makeEvent(CUFILE_FAILED, 0, 0),
                       makeEvent(CUFILE_PENDING, 0, 1)};
    cancel_call_count = 0;

    TransferStatus status{INITIAL, 0};
    ASSERT_TRUE(transport.getTransferStatus(&batch, 0, status).ok());
    EXPECT_EQ(status.s, PENDING);
    EXPECT_EQ(batch.io_param_ranges[0].known_failure, FAILED);
    EXPECT_FALSE(GdsTransportTestPeer::canPool(batch));
    EXPECT_EQ(cancel_call_count, 1);

    ASSERT_TRUE(transport.getTransferStatus(&batch, 0, status).ok());
    EXPECT_EQ(status.s, PENDING);
    EXPECT_EQ(cancel_call_count, 1);

    reported_events = {makeEvent(CUFILE_FAILED, 0, 0),
                       makeEvent(CUFILE_CANCELED, 0, 1)};
    ASSERT_TRUE(transport.getTransferStatus(&batch, 0, status).ok());
    EXPECT_EQ(status.s, FAILED);
    EXPECT_FALSE(GdsTransportTestPeer::canPool(batch));
    EXPECT_EQ(cancel_call_count, 1);
}

TEST(GdsTransportStatusTest, CancellationDoesNotMaskOriginalFailure) {
    GdsTransport transport;
    std::string segment = "gds-status";
    ASSERT_TRUE(transport.install(segment, nullptr, nullptr).ok());
    GdsSubBatch batch;
    BatchHandle batch_handle{};
    batch.batch_handle = &batch_handle;
    batch.io_params.resize(2);
    for (auto& param : batch.io_params) param.u.batch.size = 1024;
    batch.io_events.resize(2);
    batch.cached_events = {makeEvent(CUFILE_PENDING, 0, 0),
                           makeEvent(CUFILE_PENDING, 0, 1)};
    batch.io_param_ranges.push_back(IOParamRange{0, 2, 0, PENDING, PENDING});
    reported_events = {makeEvent(CUFILE_INVALID, 0, 0),
                       makeEvent(CUFILE_PENDING, 0, 1)};
    cancel_call_count = 0;

    TransferStatus status{INITIAL, 0};
    ASSERT_TRUE(transport.getTransferStatus(&batch, 0, status).ok());
    EXPECT_EQ(status.s, PENDING);
    EXPECT_EQ(batch.io_param_ranges[0].known_failure, INVALID);

    reported_events = {makeEvent(CUFILE_INVALID, 0, 0),
                       makeEvent(CUFILE_CANCELED, 0, 1)};
    ASSERT_TRUE(transport.getTransferStatus(&batch, 0, status).ok());
    EXPECT_EQ(status.s, INVALID);
    EXPECT_EQ(cancel_call_count, 1);
}

TEST(GdsTransportStatusTest, ReusesHandleOnlyAfterWholeBatchIsTerminal) {
    GdsTransport transport;
    std::string segment = "gds-status";
    ASSERT_TRUE(transport.install(segment, nullptr, nullptr).ok());
    GdsSubBatch batch;
    BatchHandle batch_handle{};
    batch.batch_handle = &batch_handle;
    batch.io_params.resize(2);
    for (auto& param : batch.io_params) param.u.batch.size = 1024;
    batch.io_events.resize(2);
    batch.cached_events = {makeEvent(CUFILE_PENDING, 0, 0),
                           makeEvent(CUFILE_PENDING, 0, 1)};
    batch.io_param_ranges = {IOParamRange{0, 1, 0, PENDING, PENDING},
                             IOParamRange{1, 1, 0, PENDING, PENDING}};
    reported_events = {makeEvent(CUFILE_FAILED, 0, 0),
                       makeEvent(CUFILE_PENDING, 0, 1)};
    cancel_call_count = 0;

    TransferStatus status{INITIAL, 0};
    ASSERT_TRUE(transport.getTransferStatus(&batch, 0, status).ok());
    EXPECT_EQ(status.s, FAILED);
    EXPECT_FALSE(GdsTransportTestPeer::canPool(batch));
    EXPECT_EQ(cancel_call_count, 0);

    reported_events = {makeEvent(CUFILE_FAILED, 0, 0),
                       makeEvent(CUFILE_COMPLETE, 1024, 1)};
    ASSERT_TRUE(transport.getTransferStatus(&batch, 1, status).ok());
    EXPECT_EQ(status.s, COMPLETED);
    EXPECT_FALSE(GdsTransportTestPeer::canPool(batch));
}

TEST(GdsTransportStatusTest, AggregatesCompletedBytes) {
    bool all_terminal = false;
    auto status = GdsTransportTestPeer::aggregate(
        {makeEvent(CUFILE_COMPLETE, 1024), makeEvent(CUFILE_COMPLETE, 2048)},
        all_terminal);

    EXPECT_EQ(status.s, COMPLETED);
    EXPECT_EQ(status.transferred_bytes, 3072);
    EXPECT_TRUE(all_terminal);
}

TEST(GdsTransportStatusTest, FailedFileOpenReturnsNoContext) {
    char path[] = "/tmp/tent-gds-open-failure-XXXXXX";
    int fd = mkstemp(path);
    ASSERT_GE(fd, 0);
    ASSERT_EQ(close(fd), 0);
    ASSERT_EQ(unlink(path), 0);

    GdsTransport transport;
    EXPECT_EQ(GdsTransportTestPeer::getOrCreate(transport, 100, path), nullptr);
}

TEST(GdsTransportStatusTest, FailedHandleRegistrationCanBeRetried) {
    char path[] = "/tmp/tent-gds-registration-retry-XXXXXX";
    int fd = mkstemp(path);
    ASSERT_GE(fd, 0);
    ASSERT_EQ(close(fd), 0);

    handle_register_call_count = 0;
    handle_deregister_call_count = 0;
    failed_handle_register_count = 1;
    {
        GdsTransport transport;
        auto failed = GdsTransportTestPeer::getOrCreate(transport, 101, path);
        EXPECT_EQ(failed, nullptr);
        EXPECT_EQ(handle_register_call_count, 1);
        EXPECT_EQ(handle_deregister_call_count, 0);

        auto recovered =
            GdsTransportTestPeer::getOrCreate(transport, 101, path);
        ASSERT_NE(recovered, nullptr);
        EXPECT_EQ(handle_register_call_count, 2);
        EXPECT_EQ(GdsTransportTestPeer::getOrCreate(transport, 101, path),
                  recovered);
        EXPECT_EQ(handle_register_call_count, 2);
    }
    EXPECT_EQ(handle_deregister_call_count, 1);
    EXPECT_EQ(unlink(path), 0);
}

TEST(GdsTransportStatusTest, KeepsFileContextAliveDuringUninstall) {
    char path[] = "/tmp/tent-gds-context-lifetime-XXXXXX";
    int fd = mkstemp(path);
    ASSERT_GE(fd, 0);
    ASSERT_EQ(close(fd), 0);

    handle_deregister_call_count = 0;
    GdsTransport transport;
    std::string local_segment_name = "gds-context-lifetime";
    ASSERT_TRUE(transport
                    .install(local_segment_name, nullptr, nullptr,
                             std::make_shared<Config>())
                    .ok());
    auto created = GdsTransportTestPeer::getOrCreate(transport, 102, path);
    ASSERT_NE(created, nullptr);
    auto found = GdsTransportTestPeer::find(transport, 102);
    ASSERT_NE(found, nullptr);

    ASSERT_TRUE(transport.uninstall().ok());
    EXPECT_EQ(handle_deregister_call_count, 0);

    found.reset();
    EXPECT_EQ(handle_deregister_call_count, 0);
    created.reset();
    EXPECT_EQ(handle_deregister_call_count, 1);
    EXPECT_EQ(unlink(path), 0);
}

TEST(GdsTransportStatusTest, SubmittedBatchKeepsFileContextDuringUninstall) {
    char path[] = "/tmp/tent-gds-submitted-context-XXXXXX";
    int fd = mkstemp(path);
    ASSERT_GE(fd, 0);
    ASSERT_EQ(close(fd), 0);

    handle_deregister_call_count = 0;
    batch_submit_call_count = 0;
    GdsTransport transport;
    std::string local_segment_name = "gds-submitted-context";
    ASSERT_TRUE(transport
                    .install(local_segment_name, nullptr, nullptr,
                             std::make_shared<Config>())
                    .ok());
    auto context = GdsTransportTestPeer::getOrCreate(transport, 103, path);
    ASSERT_NE(context, nullptr);
    context.reset();

    {
        BufferDesc desc{};
        desc.addr = 0x1000;
        desc.length = 4096;
        desc.location = kGdsDeviceLocation;
        ASSERT_TRUE(transport.addMemoryBuffer(desc, MemoryOptions{}).ok());
        GdsSubBatch batch;
        BatchHandle batch_handle{};
        batch.batch_handle = &batch_handle;
        Request request{};
        request.source = reinterpret_cast<void*>(0x1000);
        request.opcode = Request::WRITE;
        request.target_id = 103;
        request.length = 1;
        ASSERT_TRUE(transport.submitTransferTasks(&batch, {request}).ok());
        EXPECT_EQ(batch_submit_call_count, 1);

        ASSERT_TRUE(transport.uninstall().ok());
        EXPECT_EQ(handle_deregister_call_count, 0);
    }

    EXPECT_EQ(handle_deregister_call_count, 1);
    EXPECT_EQ(unlink(path), 0);
}

TEST(GdsTransportStatusTest, FailurePrecedenceIsCompletionOrderIndependent) {
    bool all_terminal = false;
    auto first = GdsTransportTestPeer::aggregate(
        {makeEvent(CUFILE_CANCELED), makeEvent(CUFILE_FAILED)}, all_terminal);
    EXPECT_EQ(first.s, FAILED);
    EXPECT_TRUE(all_terminal);

    auto second = GdsTransportTestPeer::aggregate(
        {makeEvent(CUFILE_FAILED), makeEvent(CUFILE_CANCELED)}, all_terminal);
    EXPECT_EQ(second.s, FAILED);
    EXPECT_TRUE(all_terminal);
}

TEST(GdsTransportStatusTest, RegistersOnlyGdsDeviceBuffers) {
    GdsTransport transport;
    std::string segment = "gds-registration";
    ASSERT_TRUE(transport.install(segment, nullptr, nullptr).ok());
    buf_register_call_count = 0;
    buf_deregister_call_count = 0;

    for (const char* location : {"cpu:0", kOtherDeviceLocation}) {
        BufferDesc desc{};
        desc.addr = 0x1000;
        desc.length = 4096;
        desc.location = location;
        MemoryOptions options;
        options.location = kGdsDeviceLocation;
        ASSERT_TRUE(transport.addMemoryBuffer(desc, options).ok()) << location;
        EXPECT_TRUE(desc.transports.empty()) << location;
        ASSERT_TRUE(transport.removeMemoryBuffer(desc).ok()) << location;
    }
    EXPECT_EQ(buf_register_call_count, 0);
    EXPECT_EQ(buf_deregister_call_count, 0);

    BufferDesc desc{};
    desc.addr = 0x1000;
    desc.length = 4096;
    desc.location = kGdsDeviceLocation;
    MemoryOptions options;
    ASSERT_TRUE(transport.addMemoryBuffer(desc, options).ok());
    EXPECT_EQ(buf_register_call_count, 1);
    EXPECT_TRUE(desc.transports.empty());
    EXPECT_TRUE(transport.tracksLocalBuffer(desc));
    ASSERT_TRUE(transport.addMemoryBuffer(desc, options).ok());
    EXPECT_EQ(buf_register_call_count, 1);
    BufferDesc subrange = desc;
    subrange.length /= 2;
    EXPECT_FALSE(transport.tracksLocalBuffer(subrange));
    EXPECT_FALSE(transport.addMemoryBuffer(subrange, options).ok());
    EXPECT_TRUE(transport.removeMemoryBuffer(subrange).ok());
    EXPECT_EQ(buf_deregister_call_count, 0);
    ASSERT_TRUE(transport.removeMemoryBuffer(desc).ok());
    EXPECT_EQ(buf_deregister_call_count, 1);
    EXPECT_FALSE(transport.tracksLocalBuffer(desc));
}

TEST(GdsTransportStatusTest, UninstallRetriesOnlyFailedBufferDeregistrations) {
    GdsTransport transport;
    std::string segment = "gds-unregister-retry";
    ASSERT_TRUE(transport.install(segment, nullptr, nullptr).ok());
    BufferDesc first{};
    first.location = kGdsDeviceLocation;
    first.addr = 0x10000;
    first.length = 4096;
    auto second = first;
    second.addr += first.length;
    MemoryOptions options;
    ASSERT_TRUE(transport.addMemoryBuffer(first, options).ok());
    ASSERT_TRUE(transport.addMemoryBuffer(second, options).ok());
    const auto before = buf_deregister_call_count;
    fail_next_buffer_deregister = true;
    EXPECT_FALSE(transport.uninstall().ok());
    EXPECT_TRUE(transport.tracksLocalBuffer(first));
    EXPECT_FALSE(transport.tracksLocalBuffer(second));
    EXPECT_EQ(buf_deregister_call_count, before + 2);
    EXPECT_TRUE(transport.uninstall().ok());
    EXPECT_EQ(buf_deregister_call_count, before + 3);
}

class GdsLifecycleTest : public ::testing::Test {
   protected:
    void SetUp() override {
        int fd = mkstemp(path);
        ASSERT_GE(fd, 0);
        ASSERT_EQ(close(fd), 0);
        std::string segment = "gds-lifecycle";
        ASSERT_TRUE(transport.install(segment, nullptr, nullptr).ok());
        ASSERT_NE(GdsTransportTestPeer::getOrCreate(transport, 42, path),
                  nullptr);
        ASSERT_TRUE(transport.allocateSubBatch(batch, 32).ok());
        desc.addr = 0x4000;
        desc.length = 8192;
        desc.location = kGdsDeviceLocation;
        MemoryOptions options;
        options.location = kGdsDeviceLocation;
        ASSERT_TRUE(transport.addMemoryBuffer(desc, options).ok());
        request.source = reinterpret_cast<void*>(desc.addr + 4096);
        request.target_id = 42;
        request.opcode = Request::READ;
        request.length = 4096;
        reported_events.clear();
        suppress_events = false;
        fail_next_submit = false;
        fail_next_poll = false;
    }
    void TearDown() override {
        // Make cleanup independent of whether a test assertion failed.
        suppress_events = false;
        reported_events.clear();
        for (size_t i = 0; i < 32; ++i)
            reported_events.push_back(makeEvent(CUFILE_COMPLETE, 4096, i));
        if (batch) EXPECT_TRUE(transport.freeSubBatch(batch).ok());
        EXPECT_TRUE(transport.uninstall().ok());
        EXPECT_EQ(unlink(path), 0);
    }

    GdsTransport transport;
    Transport::SubBatchRef batch = nullptr;
    BufferDesc desc{};
    Request request{};
    char path[64] = "/tmp/tent-gds-lifecycle-XXXXXX";
};

TEST_F(GdsLifecycleTest, ValidationLeavesExistingSubmissionIntact) {
    ASSERT_TRUE(transport.submitTransferTasks(batch, {request}).ok());
    auto* gds = static_cast<GdsSubBatch*>(batch);
    const auto submitted = batch_submit_call_count;
    for (int invalid = 0; invalid < 3; ++invalid) {
        auto bad = request;
        if (invalid == 0) bad.target_id = 43;
        if (invalid == 1) bad.source = reinterpret_cast<void*>(desc.addr - 1);
        if (invalid == 2)
            bad.source = reinterpret_cast<void*>(desc.addr + desc.length - 1);
        EXPECT_FALSE(transport.submitTransferTasks(batch, {request, bad}).ok());
        EXPECT_EQ(submitted, batch_submit_call_count);
        EXPECT_EQ(gds->file_contexts.size(), 1u);
        EXPECT_EQ(gds->io_params.size(), 1u);
        EXPECT_EQ(gds->cached_events.size(), 1u);
        EXPECT_EQ(gds->size(), 1u);
    }
    EXPECT_EQ(gds->io_params[0].u.batch.devPtr_base,
              reinterpret_cast<void*>(desc.addr));
    EXPECT_EQ(gds->io_params[0].u.batch.devPtr_offset, 4096);
    ASSERT_TRUE(transport.submitTransferTasks(batch, {request}).ok());
    EXPECT_EQ(gds->io_params[1].cookie, reinterpret_cast<void*>(2));
}

TEST_F(GdsLifecycleTest,
       UncertainSubmissionWaitsForEveryCookieAndNeverReusesHandle) {
    fail_next_submit = true;
    const auto submits = batch_submit_call_count;
    const auto cancels = cancel_call_count;
    ASSERT_TRUE(transport.submitTransferTasks(batch, {request, request}).ok());
    EXPECT_EQ(submits + 1, batch_submit_call_count);
    EXPECT_EQ(cancels + 1, cancel_call_count);
    reported_events = {makeEvent(CUFILE_COMPLETE, 4096, 0)};
    TransferStatus status{};
    ASSERT_TRUE(transport.getTransferStatus(batch, 0, status).ok());
    EXPECT_EQ(status.s, PENDING);
    EXPECT_FALSE(transport.submitTransferTasks(batch, {request}).ok());
    reported_events = {makeEvent(CUFILE_CANCELED, 0, 1)};
    ASSERT_TRUE(transport.getTransferStatus(batch, 0, status).ok());
    EXPECT_EQ(status.s, FAILED);
    ASSERT_TRUE(transport.getTransferStatus(batch, 1, status).ok());
    EXPECT_EQ(status.s, FAILED);
    EXPECT_EQ(submits + 1, batch_submit_call_count);
    const auto destroyed = batch_destroy_call_count;
    EXPECT_TRUE(transport.freeSubBatch(batch).ok());
    EXPECT_EQ(destroyed + 1, batch_destroy_call_count);
}

TEST_F(GdsLifecycleTest, PollErrorKeepsBuffersLiveAndShortCompletionFails) {
    ASSERT_TRUE(transport.submitTransferTasks(batch, {request}).ok());
    fail_next_poll = true;
    TransferStatus status{};
    ASSERT_TRUE(transport.getTransferStatus(batch, 0, status).ok());
    EXPECT_EQ(status.s, PENDING);
    reported_events = {makeEvent(CUFILE_COMPLETE, 2048, 0)};
    ASSERT_TRUE(transport.getTransferStatus(batch, 0, status).ok());
    EXPECT_EQ(status.s, FAILED);
}

TEST_F(GdsLifecycleTest, QuiescePollsToTerminalAndClosesAdmission) {
    ASSERT_TRUE(transport.submitTransferTasks(batch, {request}).ok());
    reported_events = {makeEvent(CUFILE_COMPLETE, 4096, 0)};
    suppress_events = true;
    auto polls = poll_calls.load();
    auto quiesced =
        std::async(std::launch::async, [&] { return transport.quiesce(); });
    const auto until =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (poll_calls.load() == polls &&
           std::chrono::steady_clock::now() < until)
        std::this_thread::yield();
    EXPECT_GT(poll_calls.load(), polls);
    EXPECT_EQ(quiesced.wait_for(std::chrono::milliseconds(10)),
              std::future_status::timeout);
    suppress_events = false;
    EXPECT_TRUE(quiesced.get().ok());
    EXPECT_FALSE(transport.submitTransferTasks(batch, {request}).ok());
    Transport::SubBatchRef extra = nullptr;
    EXPECT_FALSE(transport.allocateSubBatch(extra, 1).ok());
    EXPECT_TRUE(transport.removeMemoryBuffer(desc).ok());
}

TEST_F(GdsLifecycleTest, DeregisterWaitsForAnInFlightInteriorPointer) {
    ASSERT_TRUE(transport.submitTransferTasks(batch, {request}).ok());
    reported_events = {makeEvent(CUFILE_COMPLETE, 4096, 0)};
    suppress_events = true;
    auto polls = poll_calls.load();
    auto removed = std::async(
        std::launch::async, [&] { return transport.removeMemoryBuffer(desc); });
    const auto until =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (poll_calls.load() == polls &&
           std::chrono::steady_clock::now() < until)
        std::this_thread::yield();
    EXPECT_GT(poll_calls.load(), polls);
    EXPECT_EQ(removed.wait_for(std::chrono::milliseconds(10)),
              std::future_status::timeout);
    suppress_events = false;
    EXPECT_TRUE(removed.get().ok());
    EXPECT_FALSE(transport.tracksLocalBuffer(desc));
}

TEST(GdsTransportStatusTest, ConfiguredDepthLimitsEntriesAfterSplitting) {
    auto config = std::make_shared<Config>();
    std::string segment = "gds-depth";
    for (int depth : {1, 2, 32}) {
        GdsTransport transport;
        config->set("transports/gds/io_batch_depth", depth);
        ASSERT_TRUE(transport.install(segment, nullptr, nullptr, config).ok());
        EXPECT_EQ(transport.capabilities().max_batch_entries,
                  static_cast<size_t>(depth));
        GdsSubBatch batch;
        Request request{};
        request.length = depth * kGdsMaxEntryBytes + 1;
        EXPECT_TRUE(transport.submitTransferTasks(&batch, {request})
                        .IsTooManyRequests());
        EXPECT_TRUE(batch.io_params.empty());
        EXPECT_TRUE(batch.io_param_ranges.empty());
    }
    GdsTransport transport;
#ifndef USE_XPU_GDS
    config->set("transports/gds/io_batch_depth", 128);
    ASSERT_TRUE(transport.install(segment, nullptr, nullptr, config).ok());
    EXPECT_EQ(transport.capabilities().max_batch_entries, 32u);
    ASSERT_TRUE(transport.uninstall().ok());
#endif
    config->set("transports/gds/io_batch_depth", 0);
    EXPECT_FALSE(transport.install(segment, nullptr, nullptr, config).ok());
}

TEST(GdsTransportStatusTest, FileCapabilitiesMatchCuFileLibrary) {
    GdsTransport transport;
    std::string local_segment_name = "gds-capabilities";
    ASSERT_TRUE(transport
                    .install(local_segment_name, nullptr, nullptr,
                             std::make_shared<Config>())
                    .ok());
    EXPECT_TRUE(transport.capabilities().gpu_to_file);
#ifdef USE_XPU_GDS
    EXPECT_FALSE(transport.capabilities().dram_to_file);
#else
    EXPECT_TRUE(transport.capabilities().dram_to_file);
#endif
    ASSERT_TRUE(transport.uninstall().ok());
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
