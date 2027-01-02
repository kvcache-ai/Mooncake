// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#include "gather_read.h"
#include "gather_read_directory.h"
#include "gather_read_wire.h"
#include "real_client.h"
#include "http_metadata_server.h"
#include "test_server_helpers.h"
#include <gtest/gtest.h>
#include <ylt/coro_rpc/coro_rpc_server.hpp>
#include <ylt/struct_pack/md5_constexpr.hpp>
#include <cstdlib>
#include <cstring>
#include <numeric>
#include <string_view>
#include <atomic>
#include <thread>

#ifdef MOONCAKE_GATHER_TEST_WRAPPED_SUBMIT
namespace {
std::atomic<size_t> test_writes{0}, fail_submission{0}, fail_completion{0};
std::atomic<uint64_t> last_write_destination{0};
std::atomic<mooncake::BatchID> failed_batch{mooncake::INVALID_BATCH_ID};
struct ScopedWriteFailure {
    ScopedWriteFailure(size_t submission, size_t completion = 0) {
        test_writes = 0;
        failed_batch = mooncake::INVALID_BATCH_ID;
        fail_submission = submission;
        fail_completion = completion;
    }
    ~ScopedWriteFailure() {
        fail_submission = 0;
        fail_completion = 0;
        failed_batch = mooncake::INVALID_BATCH_ID;
    }
};
}  // namespace
extern "C" mooncake::Status
real_gather_submit(mooncake::TransferEngine*, mooncake::BatchID, const std::vector<mooncake::TransferRequest>&) asm(
    "__real__ZN8mooncake14TransferEngine14submitTransferEmRKSt6vectorINS_"
    "9Transport15TransferRequestESaIS3_EE");
extern "C" mooncake::Status
wrapped_gather_submit(mooncake::TransferEngine*, mooncake::BatchID, const std::vector<mooncake::TransferRequest>&) asm(
    "__wrap__ZN8mooncake14TransferEngine14submitTransferEmRKSt6vectorINS_"
    "9Transport15TransferRequestESaIS3_EE");
extern "C" mooncake::Status wrapped_gather_submit(
    mooncake::TransferEngine* engine, mooncake::BatchID batch,
    const std::vector<mooncake::TransferRequest>& entries) {
    if (entries.size() == 1 &&
        entries[0].opcode == mooncake::TransferRequest::WRITE)
        last_write_destination = entries[0].target_offset;
    if ((fail_submission || fail_completion) && entries.size() == 1 &&
        entries[0].opcode == mooncake::TransferRequest::WRITE) {
        const auto write = ++test_writes;
        if (write == fail_submission)
            return mooncake::Status::Memory(
                "injected gather submission failure");
        if (write == fail_completion) failed_batch = batch;
    }
    return real_gather_submit(engine, batch, entries);
}
extern "C" mooncake::Status
real_gather_status(mooncake::TransferEngine*, mooncake::BatchID, size_t, mooncake::TransferStatus&) asm(
    "__real__ZN8mooncake14TransferEngine17getTransferStatusEmmRNS_"
    "9Transport14TransferStatusE");
extern "C" mooncake::Status
wrapped_gather_status(mooncake::TransferEngine*, mooncake::BatchID, size_t, mooncake::TransferStatus&) asm(
    "__wrap__ZN8mooncake14TransferEngine17getTransferStatusEmmRNS_"
    "9Transport14TransferStatusE");
extern "C" mooncake::Status wrapped_gather_status(
    mooncake::TransferEngine* engine, mooncake::BatchID batch, size_t index,
    mooncake::TransferStatus& progress) {
    auto status = real_gather_status(engine, batch, index, progress);
    // Report a drained data failure only after real DMA has completed.
    if (status.ok() && batch == failed_batch &&
        progress.s == mooncake::TransferStatusEnum::COMPLETED)
        progress.s = mooncake::TransferStatusEnum::FAILED;
    return status;
}
#endif

namespace mooncake::store {
class GatherReadTest : public ::testing::Test {
   protected:
    std::shared_ptr<TransferEngine> owner, reader;
    std::shared_ptr<void> source, destination;
    std::unique_ptr<GatherReadService> service;
    std::unique_ptr<GatherReadClient> client;
    static constexpr size_t size = 4 << 20;
    std::string protocol = "tcp";
    std::shared_ptr<TransferEngine> makeEngine(
        const std::string& metadata = P2PHANDSHAKE,
        const std::string& name = "127.0.0.1:0") {
        auto engine = std::make_shared<TransferEngine>(false);
        if (engine->init(metadata, name))
            throw std::runtime_error("test engine initialization");
        std::string topology;
        if (protocol == "rdma") {
            const std::string device = std::getenv("MC_GATHER_TEST_DEVICE");
            topology = "{\"cpu:0\": [[\"" + device + "\"], []]}";
        }
        void* args[] = {topology.data()};
        if (!engine->installTransport(protocol,
                                      topology.empty() ? nullptr : args))
            throw std::runtime_error("test transport initialization");
        return engine;
    }
    static std::shared_ptr<void> allocate() {
        void* p = nullptr;
        if (posix_memalign(&p, 4096, size)) throw std::bad_alloc();
        return std::shared_ptr<void>(p, std::free);
    }
    virtual GatherReadOptions Configure() {
        GatherReadOptions options;
        options.chunk_bytes = 4096;
        options.workers = 2;
        return options;
    }
    void SetUp() override {
        owner = makeEngine();
        reader = makeEngine();
        source = allocate();
        // Direct owner-push writes go out from the source region itself, so the
        // owner must hold a local MR over it (MountSegment does this in
        // production) rather than relying on the staging buffer.
        void* raw_source = source.get();
        ASSERT_EQ(owner->registerLocalMemory(raw_source, size), 0);
        // Keep the original allocation alive inside the deleter: assigning the
        // wrapper releases the previous shared_ptr, which must not free the
        // buffer before unregistering it.
        auto allocation = source;
        source = std::shared_ptr<void>(
            raw_source, [engine = owner, allocation](void*) {
                EXPECT_EQ(engine->unregisterLocalMemory(allocation.get()), 0);
            });
        for (size_t i = 0; i < size; ++i)
            static_cast<uint8_t*>(source.get())[i] = (i * 17 + i / 251) % 253;
        auto memory = allocate();
        ASSERT_EQ(reader->registerLocalMemory(memory.get(), size), 0);
        destination = std::shared_ptr<void>(
            memory.get(), [engine = reader, memory](void* p) {
                EXPECT_EQ(engine->unregisterLocalMemory(p), 0);
            });
        std::memset(destination.get(), 0xa5, size);
        GatherReadOptions options = Configure();
        service = std::make_unique<GatherReadService>(owner, options);
        service->addSource(source.get(), size);
        service->start("127.0.0.1");
        client = std::make_unique<GatherReadClient>(
            reader, "127.0.0.1:" + std::to_string(service->port()));
    }
    void TearDown() override {
        client.reset();
        service.reset();
        destination.reset();
        source.reset();
        reader.reset();
        owner.reset();
    }
    GatherReadOperation submit(const std::vector<GatherReadRange>& ranges,
                               size_t capacity = size - 64,
                               bool direct = false) {
        return client->submitGatherRead(
            addresses(ranges), static_cast<char*>(destination.get()) + 32,
            capacity, destination, direct);
    }
    std::vector<GatherReadRange> addresses(
        std::vector<GatherReadRange> ranges) {
        for (auto& r : ranges) {
            if (r.offset <=
                UINT64_MAX - reinterpret_cast<uintptr_t>(source.get()))
                r.offset += reinterpret_cast<uintptr_t>(source.get());
        }
        return ranges;
    }
    void verify(const std::vector<GatherReadRange>& ranges) {
        size_t offset = 32;
        for (const auto& range : ranges) {
            EXPECT_EQ(memcmp(static_cast<char*>(destination.get()) + offset,
                             static_cast<char*>(source.get()) + range.offset,
                             range.length),
                      0);
            offset += range.length;
        }
        for (size_t i = 0; i < 32; ++i)
            EXPECT_EQ(static_cast<uint8_t*>(destination.get())[i], 0xa5);
        EXPECT_EQ(static_cast<uint8_t*>(destination.get())[offset], 0xa5);
    }
};
class GatherReadRdmaTest : public GatherReadTest {
    void SetUp() override {
        if (!std::getenv("MC_GATHER_TEST_DEVICE"))
            GTEST_SKIP()
                << "Set MC_GATHER_TEST_DEVICE to an RDMA NIC to run data tests";
        protocol = "rdma";
        GatherReadTest::SetUp();
    }
};
TEST_F(GatherReadRdmaTest, ConcatenatesUnalignedDuplicateAndCrossChunkRanges) {
    std::vector<GatherReadRange> ranges{
        {91, 3}, {100000, 20000}, {91, 3},    {size - 123, 123},
        {0, 0},  {size, 0},       {300, 8193}};
    auto result = submit(ranges).wait();
    ASSERT_TRUE(result.ok()) << result.error;
    EXPECT_TRUE(result.drained());
    verify(ranges);
}

TEST_F(GatherReadRdmaTest, DirectModeSkipsZeroLengthRanges) {
    std::vector<GatherReadRange> ranges{
        {0, 0}, {123, 64}, {size, 0}, {500, 32}};
    auto result = submit(ranges, size - 64, /*direct=*/true).wait();
    ASSERT_TRUE(result.ok()) << result.error;
    EXPECT_TRUE(result.drained());
    verify(ranges);
}

TEST_F(GatherReadRdmaTest, ReusesConnectionWithChangingRanges) {
    for (size_t i = 0; i < 20; ++i) {
        std::vector<GatherReadRange> ranges{{i * 997, 264}, {size - 513, 513}};
        auto result = submit(ranges).wait();
        ASSERT_TRUE(result.ok()) << result.error;
        // The destination after this fixed-size output remains untouched.
        verify(ranges);
    }
}

TEST_F(GatherReadRdmaTest, OpensWithOwnerNameNotGatherAddress) {
    // Regression: the production client used to pass the resolved gather RPC
    // address as expected_owner. That address has a different port than the
    // owner's store endpoint, so open() always returned an empty session and
    // every read degraded to the READ fallback after the queue timeout.
    auto local = owner->getMetadata()->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_TRUE(local);
    auto named = std::make_unique<GatherReadClient>(
        reader, "127.0.0.1:" + std::to_string(service->port()),
        std::chrono::seconds(5), local->name);
    memset(destination.get(), 0xa5, size);
    auto result = named
                      ->submitGatherRead(addresses({{0, 64}}),
                                         destination.get(), size, destination)
                      .wait();
    ASSERT_TRUE(result.ok()) << result.error;
    EXPECT_EQ(memcmp(destination.get(), source.get(), 64), 0);
    EXPECT_EQ(static_cast<uint8_t*>(destination.get())[64], 0xa5);
}

TEST_F(GatherReadRdmaTest, DirectWriteLargeContiguousRange) {
    std::vector<GatherReadRange> ranges{{0, size - 64}};
    auto result = submit(ranges, size - 64, /*direct=*/true).wait();
    ASSERT_TRUE(result.ok()) << result.error;
    EXPECT_TRUE(result.drained());
    verify(ranges);
}

TEST_F(GatherReadRdmaTest, BatchWritesMultipleTargetsInOneRpc) {
    std::vector<GatherReadTarget> targets{
        {reinterpret_cast<uint64_t>(static_cast<char*>(destination.get()) + 32),
         size - 64, addresses({{0, 4096}}), 1},
        {reinterpret_cast<uint64_t>(static_cast<char*>(destination.get()) +
                                    100000),
         size - 100000, addresses({{5000, 8192}}), 1}};
    auto result = client->submitGatherReadBatch(targets, destination).wait();
    ASSERT_TRUE(result.ok()) << result.error;
    ASSERT_EQ(result.targets.size(), 2);
    EXPECT_TRUE(result.targets[0].ok());
    EXPECT_TRUE(result.targets[1].ok());
    EXPECT_EQ(memcmp(static_cast<char*>(destination.get()) + 32,
                     static_cast<char*>(source.get()) + 0, 4096),
              0);
    EXPECT_EQ(memcmp(static_cast<char*>(destination.get()) + 100000,
                     static_cast<char*>(source.get()) + 5000, 8192),
              0);
}

TEST_F(GatherReadRdmaTest, DirectWriteMultipleRangesAcrossChunks) {
    std::vector<GatherReadRange> ranges{
        {91, 3}, {100000, 20000}, {size - 123, 123}};
    auto result = submit(ranges, size - 64, /*direct=*/true).wait();
    ASSERT_TRUE(result.ok()) << result.error;
    EXPECT_TRUE(result.drained());
    verify(ranges);
}

// Direct writes with an odd chunk size do not divide the payload and run with
// a deeper pipeline than the default, which exercises slot recycling and the
// chunk index bookkeeping that maps completions back to destinations.
class GatherReadDirectOddChunkTest : public GatherReadRdmaTest {
   protected:
    GatherReadOptions Configure() override {
        GatherReadOptions options;
        options.chunk_bytes = 3000;
        options.pipeline_depth = 4;
        options.workers = 3;
        return options;
    }
};

TEST_F(GatherReadDirectOddChunkTest, DirectWriteWholePayload) {
    std::vector<GatherReadRange> ranges{{0, size - 64}};
    auto result = submit(ranges, size - 64, /*direct=*/true).wait();
    ASSERT_TRUE(result.ok()) << result.error;
    EXPECT_TRUE(result.drained());
    verify(ranges);
}

TEST_F(GatherReadDirectOddChunkTest, DirectWriteManyRunsAcrossOddChunks) {
    std::vector<GatherReadRange> ranges{
        {91, 3}, {100000, 20000}, {size - 123, 123}, {17, 99991}};
    auto result = submit(ranges, size - 64, /*direct=*/true).wait();
    ASSERT_TRUE(result.ok()) << result.error;
    EXPECT_TRUE(result.drained());
    verify(ranges);
}

TEST_F(GatherReadDirectOddChunkTest, DirectWriteRepeatedPoisonedDestinations) {
    for (size_t i = 0; i < 5; ++i) {
        std::memset(destination.get(), 0xa5, size);
        std::vector<GatherReadRange> ranges{{i * 7919, size / 2 - 64}};
        auto result = submit(ranges, size / 2 - 64, /*direct=*/true).wait();
        ASSERT_TRUE(result.ok()) << result.error;
        verify(ranges);
    }
}

// A chunk larger than the payload must turn into a single direct write.
class GatherReadDirectLargeChunkTest : public GatherReadRdmaTest {
   protected:
    GatherReadOptions Configure() override {
        GatherReadOptions options;
        options.chunk_bytes = 8 << 20;
        options.pipeline_depth = 2;
        options.workers = 2;
        return options;
    }
};

TEST_F(GatherReadDirectLargeChunkTest, SingleWriteWhenChunkExceedsPayload) {
    std::vector<GatherReadRange> ranges{{0, size - 64}};
    auto result = submit(ranges, size - 64, /*direct=*/true).wait();
    ASSERT_TRUE(result.ok()) << result.error;
    EXPECT_TRUE(result.drained());
    verify(ranges);
}
#ifdef MOONCAKE_GATHER_TEST_WRAPPED_SUBMIT
TEST_F(GatherReadRdmaTest, LaterSubmissionFailurePreservesCompletedPrefix) {
    ScopedWriteFailure fault(2);
    auto result = submit({{0, 3 * 4096}}).wait();
    ASSERT_EQ(result.completion, GatherReadCompletion::FailedDrained);
    ASSERT_EQ(test_writes, 2);
    EXPECT_EQ(result.bytes, 4096);
    EXPECT_TRUE(result.completedRange(0, 4096));
    EXPECT_FALSE(result.completedRange(4095, 2));
    EXPECT_FALSE(result.completedRange(4096, 1));
    EXPECT_EQ(
        memcmp(static_cast<char*>(destination.get()) + 32, source.get(), 4096),
        0);
    EXPECT_EQ(static_cast<uint8_t*>(destination.get())[32 + 4096], 0xa5);
}
TEST_F(GatherReadRdmaTest, FailedEarlierSlotKeepsLaterSuccessfulChunk) {
    ScopedWriteFailure fault(0, 1);
    auto result = submit({{0, 3 * 4096}}).wait();
    ASSERT_EQ(result.completion, GatherReadCompletion::FailedDrained);
    ASSERT_EQ(test_writes, 2);
    EXPECT_EQ(result.bytes, 4096);
    EXPECT_FALSE(result.completedRange(0, 1));
    EXPECT_TRUE(result.completedRange(4096, 4096));
    EXPECT_FALSE(result.completedRange(4095, 2));
    EXPECT_FALSE(result.completedRange(8192, 1));
    EXPECT_EQ(memcmp(static_cast<char*>(destination.get()) + 32 + 4096,
                     static_cast<char*>(source.get()) + 4096, 4096),
              0);
}
#endif

TEST_F(GatherReadTest, RejectsWholeRequestBeforeWritingAnyValidPrefix) {
    auto result = submit({{0, 64}, {size - 1, 2}}).wait();
    EXPECT_EQ(result.completion, GatherReadCompletion::Rejected);
    EXPECT_TRUE(result.drained());
    for (size_t i = 0; i < 128; ++i)
        EXPECT_EQ(static_cast<uint8_t*>(destination.get())[i], 0xa5);
}
TEST_F(GatherReadTest, RejectsDestinationOverflowAndMissingLease) {
    EXPECT_EQ(submit({{0, 128}}, 127).wait().completion,
              GatherReadCompletion::Rejected);
    EXPECT_EQ(client->submitGatherRead({{0, 4}}, destination.get(), size, {})
                  .wait()
                  .completion,
              GatherReadCompletion::Rejected);
    EXPECT_EQ(submit({{UINT64_MAX, 2}}).wait().completion,
              GatherReadCompletion::Rejected);
}
TEST_F(GatherReadTest, RejectsUnregisteredDestination) {
    auto memory = allocate();
    auto result =
        client
            ->submitGatherRead(addresses({{0, 64}}), memory.get(), size, memory)
            .wait();
    EXPECT_EQ(result.completion, GatherReadCompletion::Rejected);
    EXPECT_TRUE(result.drained());
}
TEST_F(GatherReadTest, EmptyReadNeedsNoDestination) {
    auto result = client->submitGatherRead({}, nullptr, 0, {}).wait();
    EXPECT_TRUE(result.ok());
    EXPECT_EQ(result.bytes, 0);
}
TEST_F(GatherReadTest, ReportsOwnerInFlightWindow) {
    // Base fixture: workers=2, chunk_bytes=4096, pipeline_depth=2.
    const auto window = client->ownerWindowBytes();
    ASSERT_TRUE(window.has_value());
    EXPECT_EQ(*window, 2 * 4096 * 2);
}

namespace {
// Use the private gather service's wire names so we can omit or fail info
// without injecting faults into the production service.
struct GatherHandshakeStub {
    std::atomic<unsigned> opens{0};
    std::atomic<coro_rpc::errc> error{coro_rpc::errc::ok};
    std::atomic<uint64_t> window{16384};
    coro_rpc::coro_rpc_server server{1, 0, "127.0.0.1"};

    static constexpr uint32_t Key(std::string_view name) {
        return struct_pack::MD5::MD5Hash32Constexpr(name.data(), name.size());
    }

    std::string Open(const std::string&) {
        ++opens;
        return "session";
    }
    void Close(std::string) {}
    void Info(coro_rpc::context<GatherServiceInfo> reply) {
        const auto failure = error.load();
        if (failure != coro_rpc::errc::ok)
            reply.response_error(failure);
        else
            reply.response_msg(GatherServiceInfo{window.load(), 2, 2, 4096});
    }

    std::string Start(bool legacy) {
        server.register_handler<&GatherHandshakeStub::Open>(
            this, Key("mooncake::store::GatherReadService::Impl::open"));
        server.register_handler<&GatherHandshakeStub::Close>(
            this, Key("mooncake::store::GatherReadService::Impl::close"));
        if (!legacy)
            server.register_handler<&GatherHandshakeStub::Info>(
                this, Key("mooncake::store::GatherReadService::Impl::info"));
        server.async_start();
        EXPECT_FALSE(server.get_errc());
        return "127.0.0.1:" + std::to_string(server.port());
    }
};
}  // namespace

TEST_F(GatherReadTest, InfoFailuresRejectSetupAndNextConnectionRecovers) {
    GatherHandshakeStub stub;
    const auto endpoint = stub.Start(/*legacy=*/false);
    for (auto error : {coro_rpc::errc::timed_out, coro_rpc::errc::io_error}) {
        stub.error = error;
        EXPECT_THROW(GatherReadClient(reader, endpoint), std::runtime_error);
    }
    stub.error = coro_rpc::errc::ok;
    stub.window = 0;
    EXPECT_THROW(GatherReadClient(reader, endpoint), std::runtime_error);
    EXPECT_EQ(stub.opens.load(), 0u);

    stub.window = 16384;
    GatherReadClient retry(reader, endpoint);
    EXPECT_EQ(retry.ownerWindowBytes(), 16384u);
    EXPECT_EQ(stub.opens.load(), 1u);
}

TEST_F(GatherReadTest, MissingInfoStillOpensLegacySession) {
    GatherHandshakeStub stub;
    GatherReadClient legacy(reader, stub.Start(/*legacy=*/true));
    EXPECT_FALSE(legacy.ownerWindowBytes().has_value());
    EXPECT_EQ(stub.opens.load(), 1u);
}

TEST_F(GatherReadTest, MissingRdmaTransportRejectsBeforeWrite) {
    auto disconnected = std::make_shared<TransferEngine>(false);
    ASSERT_EQ(disconnected->init(P2PHANDSHAKE, "127.0.0.1:0"), 0);
    auto descriptor = std::make_shared<TransferMetadata::SegmentDesc>();
    descriptor->name = disconnected->getLocalIpAndPort();
    descriptor->protocol = "tcp";
    ASSERT_EQ(disconnected->getMetadata()->addLocalSegment(
                  LOCAL_SEGMENT_ID, disconnected->getLocalIpAndPort(),
                  std::move(descriptor)),
              0);
    // Publish a control service without installing any data transport.
    GatherReadService unavailable(disconnected);
    unavailable.addSource(source.get(), size);
    unavailable.start("127.0.0.1");
    GatherReadClient request(reader,
                             "127.0.0.1:" + std::to_string(unavailable.port()));
    auto operation = request.submitGatherRead(
        addresses({{0, 64}}), destination.get(), size, destination);
    auto result = operation.waitFor(std::chrono::seconds(5));
    EXPECT_EQ(result.completion, GatherReadCompletion::Rejected)
        << result.error;
    EXPECT_TRUE(result.drained());
    for (size_t i = 0; i < 128; ++i)
        EXPECT_EQ(static_cast<uint8_t*>(destination.get())[i], 0xa5);
}
TEST_F(GatherReadRdmaTest, RefreshesPeerAfterNewDestinationRegistration) {
    ASSERT_TRUE(submit({{0, 64}}).wait().ok());
    auto memory = allocate();
    ASSERT_EQ(reader->registerLocalMemory(memory.get(), size), 0);
    auto result = client
                      ->submitGatherRead(addresses({{123, 4096}}), memory.get(),
                                         size, memory)
                      .wait();
    EXPECT_TRUE(result.ok()) << result.error;
    EXPECT_EQ(
        memcmp(memory.get(), static_cast<char*>(source.get()) + 123, 4096), 0);
    EXPECT_EQ(reader->unregisterLocalMemory(memory.get()), 0);
}
TEST_F(GatherReadTest, RejectsRangeCountLimit) {
    std::vector<GatherReadRange> ranges(131073, {0, 1});
    EXPECT_EQ(submit(ranges).wait().completion, GatherReadCompletion::Rejected);
}
TEST_F(GatherReadRdmaTest, OperationRetainsClientAndDestinationRegistration) {
    auto operation = submit({{0, 1 << 20}});
    std::weak_ptr<void> weak = destination;
    client.reset();
    destination.reset();
    ASSERT_FALSE(weak.expired());
    EXPECT_TRUE(operation.wait().ok());
    EXPECT_FALSE(weak.expired());
}
TEST_F(GatherReadRdmaTest, DestroyedClientDoesNotAbortFencing) {
    // A gather client handle may be dropped (the pool clears it when the
    // owner endpoint moves) while its operation is still in flight. Recovery
    // must still fence and report the drained result instead of quarantining
    // a destination the owner already settled.
    client = std::make_unique<GatherReadClient>(
        reader, "127.0.0.1:" + std::to_string(service->port()),
        std::chrono::milliseconds(1));
    std::vector<GatherReadRange> ranges{{0, 3 << 20}};
    auto operation = submit(ranges);
    client.reset();
    auto result = operation.waitFor(std::chrono::seconds(10));
    ASSERT_NE(result.completion, GatherReadCompletion::Pending)
        << "recovery fence did not finish";
    ASSERT_TRUE(result.drained()) << result.error;
    if (result.ok()) verify(ranges);
}
TEST_F(GatherReadRdmaTest, IndependentClientsRunConcurrently) {
    GatherReadClient other(reader,
                           "127.0.0.1:" + std::to_string(service->port()));
    auto first = submit({{0, 500000}});
    auto second = other.submitGatherRead(
        addresses({{123, 500000}}),
        static_cast<char*>(destination.get()) + 1000000, 500000, destination);
    EXPECT_TRUE(first.wait().ok());
    EXPECT_TRUE(second.wait().ok());
    EXPECT_EQ(memcmp(static_cast<char*>(destination.get()) + 1000000,
                     static_cast<char*>(source.get()) + 123, 500000),
              0);
}
TEST_F(GatherReadTest, InvalidOptionsFailBeforeStartingService) {
    GatherReadOptions options;
    options.pipeline_depth = 0;
    EXPECT_THROW(GatherReadService(owner, options), std::invalid_argument);
}
TEST_F(GatherReadTest, RemovedSourceIsRejectedBeforeWrite) {
    service->removeSource(source.get());
    EXPECT_EQ(submit({{0, 64}}).wait().completion,
              GatherReadCompletion::Rejected);
    EXPECT_EQ(static_cast<uint8_t*>(destination.get())[32], 0xa5);
}
TEST_F(GatherReadRdmaTest, ControlTimeoutFencesBeforeReturning) {
    client = std::make_unique<GatherReadClient>(
        reader, "127.0.0.1:" + std::to_string(service->port()),
        std::chrono::milliseconds(1));
    std::vector<GatherReadRange> ranges{{0, 3 << 20}};
    auto operation = submit(ranges);
    // Bound the wait: a data timeout shorter than one control round trip used
    // to retry fencing forever.
    auto result = operation.waitFor(std::chrono::seconds(10));
    ASSERT_NE(result.completion, GatherReadCompletion::Pending)
        << "recovery fence did not finish";
    ASSERT_TRUE(result.drained());
    if (result.ok()) verify(ranges);
}
TEST_F(GatherReadRdmaTest, WaitTimeoutDoesNotCancelTransfer) {
    std::vector<GatherReadRange> ranges(65536, {13, 16});
    auto operation = submit(ranges);
    auto result = operation.waitFor(std::chrono::milliseconds(0));
    EXPECT_TRUE(result.completion == GatherReadCompletion::Pending ||
                result.ok());
    EXPECT_TRUE(operation.wait().ok());
    verify(ranges);
}

TEST_F(GatherReadTest, TcpIsRejectedBeforeWriting) {
    auto result = submit({{0, 64}}).wait();
    EXPECT_EQ(result.completion, GatherReadCompletion::Rejected);
    EXPECT_EQ(result.error,
              "gather requires an owner-push destination and transport");
    for (size_t i = 0; i < size; ++i)
        EXPECT_EQ(static_cast<uint8_t*>(destination.get())[i], 0xa5);
}

TEST_F(GatherReadTest, BatchRejectsBeforeWritingAnyTarget) {
    std::vector<GatherReadTarget> targets{
        {reinterpret_cast<uint64_t>(static_cast<char*>(destination.get()) + 32),
         size - 64, addresses({{0, 64}}), 0}};
    auto result = client->submitGatherReadBatch(targets, destination).wait();
    EXPECT_EQ(result.completion, GatherReadCompletion::Rejected);
    ASSERT_EQ(result.targets.size(), 1);
    EXPECT_EQ(result.targets[0].error,
              "gather requires an owner-push destination and transport");
    EXPECT_EQ(static_cast<uint8_t*>(destination.get())[32], 0xa5);
}
#ifdef USE_HTTP
TEST_F(GatherReadTest, NonP2PUsesRegisteredSegmentName) {
    HttpMetadataServer metadata(0, "127.0.0.1");
    ASSERT_TRUE(metadata.start());
    const auto url =
        "http://127.0.0.1:" + std::to_string(metadata.port()) + "/metadata";
    auto http_owner = makeEngine(url, "gather-owner");
    auto http_reader = makeEngine(url, "gather-reader");
    auto output = allocate();
    ASSERT_EQ(http_reader->registerLocalMemory(output.get(), size), 0);
    GatherReadService http_service(http_owner);
    http_service.addSource(source.get(), size);
    http_service.start("127.0.0.1");
    GatherReadClient http_client(
        http_reader, "127.0.0.1:" + std::to_string(http_service.port()),
        std::chrono::seconds(5), "gather-owner");
    auto result =
        http_client
            .submitGatherRead(addresses({{0, 64}}), output.get(), size, output)
            .wait();
    // Reaching the transport gate proves the registered destination was found.
    EXPECT_EQ(result.error,
              "gather requires an owner-push destination and transport");
    EXPECT_TRUE(result.rejected());
    EXPECT_EQ(http_reader->unregisterLocalMemory(output.get()), 0);
}
#endif
TEST_F(GatherReadTest, RetiredSessionsDoNotExhaustCapacity) {
    std::vector<std::unique_ptr<GatherReadClient>> clients;
    const auto endpoint = "127.0.0.1:" + std::to_string(service->port());
    for (size_t i = 0; i < 4096; ++i)
        clients.push_back(std::make_unique<GatherReadClient>(reader, endpoint));
    auto result = submit({{0, 64}}).wait();
    EXPECT_EQ(result.completion, GatherReadCompletion::SessionExpired);
    EXPECT_TRUE(result.rejected());
    EXPECT_TRUE(client->retired());
    EXPECT_FALSE(client->available());
    auto fresh = clients.back()
                     ->submitGatherRead(addresses({{0, 64}}), destination.get(),
                                        size, destination)
                     .wait();
    EXPECT_EQ(fresh.completion, GatherReadCompletion::Rejected);
    EXPECT_FALSE(clients.back()->retired());
}

struct LegacyGatherReadResult {
    GatherReadCompletion completion;
    std::string error;
    uint64_t bytes;
};
namespace {
class ScopedGatherEnv {
   public:
    ScopedGatherEnv(const char* name, const char* value) : name_(name) {
        if (const char* old = std::getenv(name_)) {
            had_ = true;
            old_ = old;
        }
        if (value)
            setenv(name_, value, 1);
        else
            unsetenv(name_);
        ResetGatherReadConfigForTest();
    }
    ~ScopedGatherEnv() {
        if (had_)
            setenv(name_, old_.c_str(), 1);
        else
            unsetenv(name_);
        ResetGatherReadConfigForTest();
    }
    ScopedGatherEnv(const ScopedGatherEnv&) = delete;
    ScopedGatherEnv& operator=(const ScopedGatherEnv&) = delete;

   private:
    const char* name_;
    bool had_ = false;
    std::string old_;
};
}  // namespace

// No-fallback (strict) semantics require BOTH switches: otherwise a rejected
// owner-push request would still be allowed to use the reader-initiated READ.
TEST(GatherReadPolicyTest, NoFallbackRequiresBothSwitches) {
    ScopedGatherEnv write("MC_STORE_READ_VIA_WRITE", nullptr);
    ScopedGatherEnv strict("MC_STORE_READ_VIA_WRITE_STRICT", nullptr);
    EXPECT_FALSE(ForceReadViaWriteNoFallback());
    setenv("MC_STORE_READ_VIA_WRITE", "1", 1);
    ResetGatherReadConfigForTest();
    EXPECT_TRUE(ForceReadViaWrite());
    EXPECT_FALSE(ForceReadViaWriteNoFallback());
    setenv("MC_STORE_READ_VIA_WRITE_STRICT", "1", 1);
    ResetGatherReadConfigForTest();
    EXPECT_TRUE(ForceReadViaWriteNoFallback());
    setenv("MC_STORE_READ_VIA_WRITE", "0", 1);
    ResetGatherReadConfigForTest();
    EXPECT_FALSE(ForceReadViaWriteNoFallback());
}

TEST(GatherReadPolicyTest, InvalidTimeoutUsesDefault) {
    ScopedGatherEnv exec("MC_STORE_OWNER_PUSH_EXEC_MS", "999999999999999999");
    EXPECT_EQ(OwnerPushExecTimeout(), std::chrono::milliseconds(30000));
}

TEST(GatherReadPolicyTest, OwnerPushSettingsAreTypedAndBounded) {
    ScopedGatherEnv batch("MC_STORE_RANGES_BATCH", "true");
    ScopedGatherEnv clients("MC_STORE_OWNER_PUSH_CLIENTS", "-1");
    ScopedGatherEnv workers("MC_STORE_OWNER_PUSH_PREWARM_THREADS", "128");
    ScopedGatherEnv chunk("MC_STORE_OWNER_PUSH_CHUNK", "-4096");
    ScopedGatherEnv depth("MC_STORE_OWNER_PUSH_DEPTH", "15");
    ScopedGatherEnv wait("MC_STORE_OWNER_PUSH_WAIT_MS", "9223372036854775807");
    auto config = GetOwnerPushSettings();
    EXPECT_TRUE(config.batch_ranges);
    EXPECT_EQ(config.clients, 8);
    EXPECT_EQ(config.prewarm_threads, 64);
    EXPECT_EQ(config.service.chunk_bytes, GatherReadOptions{}.chunk_bytes);
    EXPECT_EQ(config.service.pipeline_depth, 8);
    EXPECT_EQ(config.wait_timeout, std::chrono::milliseconds(5000));
    setenv("MC_STORE_RANGES_BATCH", "false", 1);
    setenv("MC_STORE_OWNER_PUSH_WAIT_MS", "31", 1);
    setenv("MC_STORE_OWNER_PUSH_CHUNK", "10", 1);
    ResetGatherReadConfigForTest();
    config = GetOwnerPushSettings();
    EXPECT_FALSE(config.batch_ranges);
    EXPECT_EQ(config.wait_timeout, std::chrono::milliseconds(31));
    EXPECT_EQ(config.service.chunk_bytes, 4096);
}

// A failed owner-push submission must surface as a terminal error future, not
// as an empty optional that callers could mistake for "nothing to do".
TEST(GatherReadPolicyTest, FailedFutureCarriesError) {
    auto future = MakeFailedReadFuture(ErrorCode::TRANSFER_FAIL);
    ASSERT_TRUE(future.has_value());
    EXPECT_EQ(future->get(), ErrorCode::TRANSFER_FAIL);
}

namespace {
class ControlledOperationState : public mooncake::OperationState {
   public:
    bool is_completed() override { return completed_.load(); }
    void wait_for_completion() override {
        while (!completed_.load()) std::this_thread::yield();
    }
    mooncake::TransferStrategy get_strategy() const override {
        return mooncake::TransferStrategy::TRANSFER_ENGINE;
    }
    void Complete(mooncake::ErrorCode code) {
        {
            std::lock_guard lock(mutex_);
            result_ = code;
        }
        completed_.store(true);
    }

   private:
    std::atomic<bool> completed_{false};
};
}  // namespace

TEST_F(GatherReadTest, BatchRejectionFallsBackToTcpRead) {
    ScopedGatherEnv write("MC_STORE_READ_VIA_WRITE", "1");
    ScopedGatherEnv strict("MC_STORE_READ_VIA_WRITE_STRICT", "0");
    ScopedGatherEnv transport("MC_STORE_OWNER_PUSH_PROTOCOL", "tcp");
    ScopedGatherEnv memcpy_disabled("MC_STORE_MEMCPY", "0");
    std::shared_ptr<StorageBackend> backend;
    TransferSubmitter submitter(*reader, backend, reader->getLocalIpAndPort());
    int attempts = 0;
    submitter.setWriteReadBatchSubmitter(
        [&](const auto&, const auto&, const auto& fallback) {
            ++attempts;
            auto rejected = client->submitGatherReadBatch({}, destination);
            return MakeWriteReadBatchFuture(std::move(rejected), fallback);
        });
    Replica::Descriptor replica{};
    replica.status = ReplicaStatus::COMPLETE;
    auto& handle = replica.get_memory_descriptor().buffer_descriptor;
    handle.buffer_address_ = reinterpret_cast<uint64_t>(source.get());
    handle.size_ = 128;
    handle.protocol_ = "tcp";
    handle.transport_endpoint_ = owner->getLocalIpAndPort();
    std::vector<std::vector<Slice>> slices{{{destination.get(), 128}}};
    auto future =
        submitter.submit_batch({replica}, slices, TransferRequest::READ);
    ASSERT_TRUE(future);
    EXPECT_EQ(future->get(), ErrorCode::OK);
    EXPECT_EQ(attempts, 1);
    EXPECT_EQ(std::memcmp(destination.get(), source.get(), 128), 0);
}

TEST_F(GatherReadTest, StagedReadPublishesOnceToBorrowedMemory) {
    ScopedGatherEnv protocol_override("MC_STORE_OWNER_PUSH_PROTOCOL", "tcp");
    auto pool = std::make_shared<GatherReadStagingPool>(reader);
    auto seed = pool->acquire(128);
    ASSERT_TRUE(seed);
    auto* first = seed.get();
    seed.reset();
    std::vector<char> output(128, 0);
    const auto address = reinterpret_cast<uint64_t>(output.data());
    ASSERT_TRUE(client->tryReserve());
    auto operation = client->submitReservedStagedBatch(
        {{address, 64, addresses({{32, 64}}), 1},
         {address + 64, 64, addresses({{0, 64}}), 1}},
        *pool);
    auto concurrent = pool->acquire(128);
    ASSERT_TRUE(concurrent);
    EXPECT_NE(first, concurrent.get());
    auto result = operation.wait();
    ASSERT_TRUE(result.ok()) << result.error;
    // The first operation is still live, but publication released its lease.
    auto reused = pool->acquire(128);
    EXPECT_EQ(first, reused.get());
    EXPECT_EQ(
        std::memcmp(output.data(), static_cast<char*>(source.get()) + 32, 64),
        0);
    EXPECT_EQ(std::memcmp(output.data() + 64, source.get(), 64), 0);
    output[0] = 42;
    EXPECT_TRUE(operation.wait().ok());
    EXPECT_EQ(output[0], 42);
    ASSERT_TRUE(client->tryReserve());
    auto rejected = client->submitReservedStagedBatch(
        {{address, 64, addresses({{0, 65}}), 1}}, *pool);
    EXPECT_TRUE(rejected.wait().rejected());
    EXPECT_EQ(output[0], 42);
    EXPECT_TRUE(client->available());
}

TEST_F(GatherReadTest, SharedFallbackRunsOnlyOnce) {
    auto operation = client->submitGatherRead(
        addresses({{0, 64}}), destination.get(), 1, destination);
    ASSERT_EQ(operation.wait().completion, GatherReadCompletion::Rejected);

    auto fallback_state = std::make_shared<ControlledOperationState>();
    std::atomic<int> fallback_calls{0};
    auto future = MakeWriteReadFuture(std::move(operation),
                                      [&]() -> std::optional<TransferFuture> {
                                          ++fallback_calls;
                                          return TransferFuture(fallback_state);
                                      });
    ASSERT_TRUE(future.has_value());
    auto shared = future->share();

    // Neither waiter may block inside isReady(), and only one may submit the
    // fallback READ for a shared future.
    std::thread first([&] { EXPECT_FALSE(future->isReady()); });
    std::thread second([&] { EXPECT_FALSE(shared.isReady()); });
    first.join();
    second.join();
    EXPECT_EQ(fallback_calls.load(), 1);

    fallback_state->Complete(ErrorCode::OK);
    EXPECT_TRUE(future->isReady());
    EXPECT_EQ(future->get(), ErrorCode::OK);
}

TEST(GatherReadResultTest,
     PartialCompletionIsWireCompatibleAndRequiresWholeSpan) {
    LegacyGatherReadResult legacy{GatherReadCompletion::FailedDrained, "failed",
                                  0};
    auto upgraded = struct_pack::deserialize<GatherReadResult>(
        struct_pack::serialize(legacy));
    ASSERT_TRUE(upgraded.has_value());
    EXPECT_FALSE(upgraded->completed_ranges.has_value());
    EXPECT_FALSE(upgraded->completedRange(0, 1));
    GatherReadResult partial{GatherReadCompletion::FailedDrained, "failed",
                             8192};
    partial.completed_ranges =
        std::vector<GatherReadRange>{{0, 4096}, {8192, 4096}};
    auto encoded = struct_pack::serialize(partial);
    auto restored = struct_pack::deserialize<GatherReadResult>(encoded);
    ASSERT_TRUE(restored.has_value());
    EXPECT_TRUE(restored->completedRange(0, 4096));
    EXPECT_TRUE(restored->completedRange(8192, 4096));
    EXPECT_FALSE(restored->completedRange(4095, 2));
    EXPECT_FALSE(restored->completedRange(4096, 1));
    EXPECT_FALSE(restored->completedRange(12287, 2));
    auto downgraded = struct_pack::deserialize<LegacyGatherReadResult>(encoded);
    ASSERT_TRUE(downgraded.has_value());
    EXPECT_EQ(downgraded->completion, GatherReadCompletion::FailedDrained);
    EXPECT_EQ(downgraded->bytes, 8192);
}

namespace {
struct LegacyGatherRequest {
    std::string session;
    uint64_t sequence;
    std::string destination_segment;
    uint64_t destination;
    uint64_t capacity;
    std::vector<GatherReadRange> ranges;
};

}  // namespace

// The upgraded side must be the real request type: a mirror struct in the
// test would drift from gather_read_wire.h without failing.
TEST(GatherReadWireTest, StrategyFieldIsRollingUpgradeCompatible) {
    LegacyGatherRequest legacy{"session", 7,    "destination",
                               0x1000,    4096, {{0, 64}}};
    auto upgraded =
        struct_pack::deserialize<GatherRequest>(struct_pack::serialize(legacy));
    ASSERT_TRUE(upgraded.has_value());
    EXPECT_EQ(upgraded->session, "session");
    EXPECT_EQ(upgraded->sequence, 7u);
    EXPECT_EQ(upgraded->destination, 0x1000u);
    EXPECT_EQ(upgraded->capacity, 4096u);
    ASSERT_EQ(upgraded->ranges.size(), 1u);
    EXPECT_EQ(upgraded->ranges[0].length, 64u);
    EXPECT_FALSE(upgraded->strategy.has_value());
    EXPECT_EQ(upgraded->strategy.value_or(0), 0);

    GatherRequest current{"session", 8,    "destination",
                          0x2000,    8192, {{0, 128}}};
    current.strategy = 1;
    auto downgraded = struct_pack::deserialize<LegacyGatherRequest>(
        struct_pack::serialize(current));
    ASSERT_TRUE(downgraded.has_value());
    EXPECT_EQ(downgraded->sequence, 8u);
    ASSERT_EQ(downgraded->ranges.size(), 1u);
    EXPECT_EQ(downgraded->ranges[0].length, 128u);
}

struct OwnedRanges {
    decltype(TransferRequest::READ) opcode = TransferRequest::READ;
    std::string remote_segment;
    uint64_t remote_base_offset = 0, remote_size = 0;
    void* local_buffer = nullptr;
    size_t local_capacity = 0;
    std::vector<size_t> remote_offsets, local_offsets, lengths;
    operator TransferEngine::ScatterTransferRange() const {
        return {.opcode = opcode,
                .remote_segment = remote_segment,
                .remote_base_offset = remote_base_offset,
                .remote_size = remote_size,
                .local_buffer = local_buffer,
                .local_capacity = local_capacity,
                .local_offsets = local_offsets,
                .remote_offsets = remote_offsets,
                .lengths = lengths,
                .on_fragment_complete = {}};
    }
};
static OwnedRanges ranges(size_t count = 512, size_t length = 264) {
    OwnedRanges t;
    t.opcode = TransferRequest::READ;
    t.remote_segment = "owner";
    t.remote_base_offset = 0x10000000;
    t.remote_size = 1 << 24;
    t.local_buffer = reinterpret_cast<void*>(0x20000000);
    t.local_capacity = 1 << 24;
    for (size_t i = 0; i < count; ++i) {
        t.remote_offsets.push_back(i * 8192);
        t.local_offsets.push_back(i * length);
        t.lengths.push_back(length);
    }
    return t;
}
TEST(GatherReadPlannerTest, ManySmallRangesSelectGather) {
    auto plans = PlanGatherReads({ranges()}, {"owner:1"});
    ASSERT_EQ(plans.size(), 1);
    EXPECT_EQ(plans[0].bytes, 512 * 264);
    EXPECT_EQ(plans[0].ranges.front().offset, 0x10000000);
}
TEST(GatherReadPlannerTest, SmallLargeAndContiguousSourcesUseScatter) {
    EXPECT_TRUE(PlanGatherReads({ranges(24)}, {"owner:1"}).empty());
    EXPECT_TRUE(PlanGatherReads({ranges(512, 4096)}, {"owner:1"}).empty());
    auto t = ranges();
    t.remote_offsets = t.local_offsets;
    EXPECT_TRUE(PlanGatherReads({t}, {"owner:1"}).empty());
}
TEST(GatherReadPlannerTest, GapsOverlapsAndBoundsUseScatter) {
    auto t = ranges();
    t.local_offsets[100]++;
    EXPECT_TRUE(PlanGatherReads({t}, {"owner:1"}).empty());
    t = ranges();
    t.local_offsets[100] = t.local_offsets[99];
    EXPECT_TRUE(PlanGatherReads({t}, {"owner:1"}).empty());
    t = ranges();
    t.remote_offsets[100] = t.remote_size;
    EXPECT_TRUE(PlanGatherReads({t}, {"owner:1"}).empty());
    t = ranges();
    t.local_offsets[100] = t.local_capacity;
    EXPECT_TRUE(PlanGatherReads({t}, {"owner:1"}).empty());
    t = ranges();
    t.lengths.pop_back();
    EXPECT_TRUE(PlanGatherReads({t}, {"owner:1"}).empty());
}
TEST(GatherReadPlannerTest, InterleavedKeysAreGatheredInDestinationOrder) {
    auto a = ranges(256), b = ranges(256);
    for (size_t i = 0; i < 256; ++i) {
        a.local_offsets[i] = i * 528;
        b.local_offsets[i] = i * 528 + 264;
    }
    b.remote_base_offset += 1 << 24;
    auto plans = PlanGatherReads({b, a}, {"owner:1", "owner:1"});
    ASSERT_EQ(plans.size(), 1);
    EXPECT_EQ(plans[0].ranges[0].offset, a.remote_base_offset);
    EXPECT_EQ(plans[0].ranges[1].offset, b.remote_base_offset);
    EXPECT_EQ(plans[0].bytes, 512 * 264);
    // Split owners cannot form this contiguous destination individually.
    EXPECT_TRUE(PlanGatherReads({a, b}, {"owner:1", "owner:2"}).empty());
}
TEST(GatherReadPlannerTest, OldOwnersAndIndependentDestinations) {
    EXPECT_TRUE(PlanGatherReads({ranges()}, {""}).empty());
    auto a = ranges(), b = ranges();
    b.local_buffer = reinterpret_cast<void*>(0x30000000);
    EXPECT_EQ(PlanGatherReads({a, b}, {"owner:1", "owner:1"}).size(), 2);
}
TEST(GatherReadPlannerTest, RespectsDestinationOrdering) {
    auto t = ranges();
    std::reverse(t.local_offsets.begin(), t.local_offsets.end());
    auto plans = PlanGatherReads({t}, {"owner:1"});
    ASSERT_EQ(plans.size(), 1);
    EXPECT_EQ(plans[0].ranges.front().offset,
              t.remote_base_offset + t.remote_offsets.back());
}

TEST(StoreGatherPoolTest, StrictLocalRangesUseMemcpyIncludingSnapshots) {
    ScopedGatherEnv write("MC_STORE_READ_VIA_WRITE", "1");
    ScopedGatherEnv strict("MC_STORE_READ_VIA_WRITE_STRICT", "1");
    ScopedGatherEnv local("MC_STORE_MEMCPY", "1");
    mooncake::testing::InProcMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder().build()));
    auto owner = RealClient::create();
    ASSERT_EQ(owner->setup_real("127.0.0.1:0", P2PHANDSHAKE, 16 << 20, 8 << 20,
                                "tcp", "", master.master_address()),
              0);
    std::vector<char> value(4096, 'a'), output(32, 'z');
    value[7] = 'b';
    ASSERT_EQ(owner->put("local-range", value), 0);
    ASSERT_EQ(owner->register_buffer(output.data(), output.size()), 0);
    auto snapshot = owner->prepare_get_into_ranges_snapshot({"local-range"});
    for (bool cached : {false, true}) {
        std::fill(output.begin(), output.end(), 'z');
        auto results =
            cached ? owner->get_into_ranges_from_snapshot(
                         {output.data()}, {{"local-range"}}, {{{3}}}, {{{7}}},
                         {{{8}}}, snapshot.query_result_cache)
                   : owner->get_into_ranges({output.data()}, {{"local-range"}},
                                            {{{3}}}, {{{7}}}, {{{8}}});
        EXPECT_EQ(results.at(0).at(0).at(0), 8);
        EXPECT_EQ(memcmp(output.data() + 3, value.data() + 7, 8), 0);
        EXPECT_EQ(output[2], 'z');
        EXPECT_EQ(output[11], 'z');
    }
    EXPECT_EQ(owner->unregister_buffer(output.data()), 0);
}

TEST(StoreGatherPoolTest, ConcurrentStrictReadsShareOneTcpSession) {
    ScopedGatherEnv transport("MC_STORE_OWNER_PUSH_PROTOCOL", "tcp");
    ScopedGatherEnv write("MC_STORE_READ_VIA_WRITE", "1");
    ScopedGatherEnv strict("MC_STORE_READ_VIA_WRITE_STRICT", "1");
    ScopedGatherEnv memcpy_disabled("MC_STORE_MEMCPY", "0");
    ScopedGatherEnv clients("MC_STORE_OWNER_PUSH_CLIENTS", "1");
    mooncake::testing::InProcMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder().build()));
    auto owner = RealClient::create(), reader = RealClient::create();
    ASSERT_EQ(owner->setup_real("127.0.0.1:0", P2PHANDSHAKE, 16 << 20, 8 << 20,
                                "tcp", "", master.master_address()),
              0);
    ASSERT_EQ(reader->setup_real("127.0.0.2:0", P2PHANDSHAKE, 0, 8 << 20, "tcp",
                                 "", master.master_address()),
              0);
    std::vector<char> value(4096, 'p');
    ASSERT_EQ(owner->put("pool-key", value), 0);
    auto handle = reader->get_buffer("pool-key");
    ASSERT_TRUE(handle);
    EXPECT_EQ(std::memcmp(handle->ptr(), value.data(), value.size()), 0);
#ifdef MOONCAKE_GATHER_TEST_WRAPPED_SUBMIT
    EXPECT_EQ(last_write_destination.load(),
              reinterpret_cast<uint64_t>(handle->ptr()));
#endif
    auto handles = reader->batch_get_buffer({"pool-key", "pool-key"});
    ASSERT_EQ(handles.size(), 2);
    for (const auto& item : handles) {
        ASSERT_TRUE(item);
        EXPECT_EQ(std::memcmp(item->ptr(), value.data(), value.size()), 0);
    }
    std::vector<char> outputs(4 * value.size());
    ASSERT_EQ(reader->register_buffer(outputs.data(), outputs.size()), 0);
    std::vector<std::thread> workers;
    for (size_t i = 0; i < 4; ++i) {
        workers.emplace_back([&, i] {
            char* output = outputs.data() + i * value.size();
            EXPECT_EQ(reader->get_into("pool-key", output, value.size()),
                      static_cast<int64_t>(value.size()));
            EXPECT_EQ(std::memcmp(output, value.data(), value.size()), 0);
        });
    }
    for (auto& worker : workers) worker.join();
    EXPECT_EQ(reader->unregister_buffer(outputs.data()), 0);
}

class StoreGatherReadTest : public ::testing::TestWithParam<std::string> {};
TEST_P(StoreGatherReadTest, InterleavedKeysSnapshotAndScatterFallback) {
    const auto& protocol = GetParam();
    const char* device = std::getenv("MC_GATHER_TEST_DEVICE");
    if (protocol == "rdma" && !device)
        GTEST_SKIP()
            << "Set MC_GATHER_TEST_DEVICE to run the RDMA Store integration";
    setenv("MC_STORE_MEMCPY", "0", 1);
    // Pin a comfortable lease TTL: CI sets DEFAULT_KV_LEASE_TTL=500ms globally,
    // and get_into_ranges_from_snapshot deliberately never renews the snapshot
    // lease across the four 512-fragment transfer passes below.
    mooncake::testing::InProcMaster master;
    ASSERT_TRUE(master.Start(
        InProcMasterConfigBuilder().set_default_kv_lease_ttl(5000).build()));
    auto owner = RealClient::create(), reader = RealClient::create();
    ASSERT_EQ(owner->setup_real("127.0.0.1:0", P2PHANDSHAKE, 16 << 20, 8 << 20,
                                protocol, device ? device : "",
                                master.master_address()),
              0);
    ASSERT_EQ(
        reader->setup_real("127.0.0.2:0", P2PHANDSHAKE, 0, 8 << 20, protocol,
                           device ? device : "", master.master_address()),
        0);
    std::vector<char> a(1 << 20), b(1 << 20);
    for (size_t i = 0; i < a.size(); ++i) {
        a[i] = i % 251;
        b[i] = (i * 7) % 253;
    }
    ASSERT_EQ(owner->put("gather-a", a), 0);
    ASSERT_EQ(owner->put("gather-b", b), 0);
    auto snapshot =
        reader->prepare_get_into_ranges_snapshot({"gather-a", "gather-b"});
    ASSERT_TRUE(snapshot.query_result_cache.at("gather-a").has_value());
    MasterClient discovery(generate_uuid());
    ASSERT_EQ(discovery.Connect(master.master_address()), ErrorCode::OK);
    const auto owner_endpoint = snapshot.query_result_cache.at("gather-a")
                                    ->replicas[0]
                                    .get_memory_descriptor()
                                    .buffer_descriptor.transport_endpoint_;
    auto service_endpoint = discovery.ResolveGatherEndpoint(owner_endpoint);
    ASSERT_TRUE(service_endpoint.has_value());
    EXPECT_EQ(service_endpoint->empty(), protocol == "tcp");

    std::vector<char> newer(a.size(), 'q');
    ASSERT_EQ(owner->upsert("gather-a", newer), 0);
    std::vector<char> output(512 * 264 + 128, '\0');
    ASSERT_EQ(reader->register_buffer(output.data(), output.size()), 0);
    std::vector<std::vector<std::vector<size_t>>> dst{{{}, {}}}, src{{{}, {}}},
        sizes{{{}, {}}};
    for (size_t i = 0; i < 256; ++i)
        for (size_t k = 0; k < 2; ++k) {
            dst[0][k].push_back(64 + (i * 2 + k) * 264);
            src[0][k].push_back((i * 3593) % (a.size() - 264));
            sizes[0][k].push_back(264);
        }
    for (const char* mode : {"1", "0"}) {
        setenv("MC_STORE_GATHER_READ", mode, 1);
        ResetGatherReadConfigForTest();
        for (bool cached : {false, true}) {
            std::fill(output.begin(), output.end(), 'z');
            auto results =
                cached ? reader->get_into_ranges_from_snapshot(
                             {output.data()}, {{"gather-a", "gather-b"}}, dst,
                             src, sizes, snapshot.query_result_cache)
                       : reader->get_into_ranges({output.data()},
                                                 {{"gather-a", "gather-b"}},
                                                 dst, src, sizes);
            ASSERT_EQ(results[0].size(), 2);
            for (size_t k = 0; k < 2; ++k)
                for (size_t i = 0; i < 256; ++i) {
                    ASSERT_EQ(results[0][k][i], 264);
                    EXPECT_EQ(memcmp(output.data() + dst[0][k][i],
                                     (k ? b : (cached ? a : newer)).data() +
                                         src[0][k][i],
                                     264),
                              0);
                }
            EXPECT_EQ(output.front(), 'z');
            EXPECT_EQ(output.back(), 'z');
        }
    }
    setenv("MC_STORE_GATHER_READ", "1", 1);
    ResetGatherReadConfigForTest();
    // One invalid fragment must retain the existing per-fragment error API.
    src[0][0][7] = a.size();
    auto results = reader->get_into_ranges(
        {output.data()}, {{"gather-a", "gather-b"}}, dst, src, sizes);
    EXPECT_LT(results[0][0][7], 0);
    EXPECT_EQ(results[0][1][0], 264);
    EXPECT_EQ(reader->unregister_buffer(output.data()), 0);
    reader->tearDownAll();
    owner->tearDownAll();
    master.Stop();
}

// Hold the first session open that this read has already admitted. The
// stall lasts one full lease TTL, so a successful read cannot be explained by
// the lease granted before submission. The owner's heartbeat keeps publishing
// the real endpoint; the stall does not depend on replacing it.
struct SessionOpenStall {
    static inline SessionOpenStall* active = nullptr;
    std::atomic<bool> arm{true};
    std::atomic<bool> stalled{false};
    std::chrono::milliseconds delay;
    static void Hook() {
        auto* self = active;
        if (!self || !self->arm.exchange(false)) return;
        self->stalled.store(true, std::memory_order_release);
        std::this_thread::sleep_for(self->delay);
    }
    explicit SessionOpenStall(std::chrono::milliseconds delay) : delay(delay) {
        active = this;
        SetGatherSessionOpenHookForTest(&SessionOpenStall::Hook);
    }
    ~SessionOpenStall() {
        SetGatherSessionOpenHookForTest(nullptr);
        active = nullptr;
    }
    SessionOpenStall(const SessionOpenStall&) = delete;
    SessionOpenStall& operator=(const SessionOpenStall&) = delete;
};

TEST(StoreGatherDirectTest, StrictReadsBypassOwnerGatherStaging) {
    const char* device = std::getenv("MC_GATHER_TEST_DEVICE");
    if (!device) GTEST_SKIP() << "Set MC_GATHER_TEST_DEVICE for RDMA";
    ScopedGatherEnv no_memcpy("MC_STORE_MEMCPY", "0");
    ScopedGatherEnv gather("MC_STORE_GATHER_READ", "1");
    mooncake::testing::InProcMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder().build()));
    auto owner = RealClient::create(), reader = RealClient::create();
    ASSERT_EQ(owner->setup_real("127.0.0.1:0", P2PHANDSHAKE, 16 << 20, 8 << 20,
                                "rdma", device, master.master_address()),
              0);
    ASSERT_EQ(reader->setup_real("127.0.0.2:0", P2PHANDSHAKE, 0, 8 << 20,
                                 "rdma", device, master.master_address()),
              0);
    std::vector<char> value(1 << 20), output(256 * 264);
    for (size_t i = 0; i < value.size(); ++i) value[i] = i % 251;
    ASSERT_EQ(owner->put("direct-gather", value), 0);
    auto replicas = owner->get_replica_desc("direct-gather");
    ASSERT_EQ(replicas.size(), 1);
    MasterClient discovery(generate_uuid());
    ASSERT_EQ(discovery.Connect(master.master_address()), ErrorCode::OK);
    auto endpoint = discovery.ResolveGatherEndpoint(
        replicas[0]
            .get_memory_descriptor()
            .buffer_descriptor.transport_endpoint_);
    ASSERT_TRUE(endpoint.has_value());
    ASSERT_FALSE(endpoint->empty());
    ASSERT_EQ(reader->register_buffer(output.data(), output.size()), 0);
    std::vector<std::vector<std::vector<size_t>>> dst{{{}}}, src{{{}}},
        sizes{{{}}};
    for (size_t i = 0; i < 256; ++i) {
        dst[0][0].push_back(i * 264);
        src[0][0].push_back(i * 997);
        sizes[0][0].push_back(264);
    }
    auto verify = [&](const auto& results) {
        ASSERT_EQ(results.size(), 1);
        ASSERT_EQ(results[0].size(), 1);
        ASSERT_EQ(results[0][0].size(), 256);
        for (size_t i = 0; i < 256; ++i) {
            EXPECT_EQ(results[0][0][i], 264);
            EXPECT_EQ(
                memcmp(output.data() + i * 264, value.data() + i * 997, 264),
                0);
        }
    };
    // Observe the real owner's session opens without delaying the RPC or
    // racing the owner's heartbeat by replacing its published endpoint.
    SessionOpenStall probe{std::chrono::milliseconds::zero()};
    verify(reader->get_into_ranges_direct({output.data()}, {{"direct-gather"}},
                                          dst, src, sizes));
    EXPECT_FALSE(probe.stalled.load(std::memory_order_acquire));
    std::fill(output.begin(), output.end(), 0);
    verify(reader->get_into_ranges({output.data()}, {{"direct-gather"}}, dst,
                                   src, sizes));
    // The identical ordinary read must actually attempt gather, proving that
    // strict success above did not merely use an ineligible scatter plan.
    EXPECT_TRUE(probe.stalled.load(std::memory_order_acquire));
    EXPECT_EQ(reader->unregister_buffer(output.data()), 0);
    reader->tearDownAll();
    owner->tearDownAll();
}

TEST(StoreGatherLeaseTest, RenewsAllOwnersDuringDelayedSessionOpen) {
    const char* device = std::getenv("MC_GATHER_TEST_DEVICE");
    if (!device) GTEST_SKIP() << "Set MC_GATHER_TEST_DEVICE for RDMA";
    setenv("MC_STORE_MEMCPY", "0", 1);
    setenv("MC_STORE_GATHER_READ", "1", 1);
    ResetGatherReadConfigForTest();
    // Long enough that one missed scheduler slice does not expire the lease,
    // and short enough that the stall is the thing the renewal has to cover.
    constexpr uint64_t lease_ttl_ms = 1000;
    mooncake::testing::InProcMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                 .set_default_kv_lease_ttl(lease_ttl_ms)
                                 .build()));
    auto a = RealClient::create(), b = RealClient::create(),
         reader = RealClient::create();
    std::vector<char> value(1 << 20);
    for (size_t i = 0; i < value.size(); ++i) value[i] = i % 251;
    ASSERT_EQ(a->setup_real("127.0.0.1:0", P2PHANDSHAKE, 16 << 20, 8 << 20,
                            "rdma", device, master.master_address()),
              0);
    ASSERT_EQ(a->put("lease-a", value), 0);
    auto first = a->get_replica_desc("lease-a");
    ASSERT_EQ(first.size(), 1);
    const auto first_owner =
        first[0].get_memory_descriptor().buffer_descriptor.transport_endpoint_;
    ASSERT_EQ(b->setup_real("127.0.0.2:0", P2PHANDSHAKE, 16 << 20, 8 << 20,
                            "rdma", device, master.master_address()),
              0);
    ReplicateConfig config;
    config.preferred_segment = b->get_hostname();
    ASSERT_EQ(b->put("lease-b", value, config), 0);
    auto second = b->get_replica_desc("lease-b");
    ASSERT_EQ(second.size(), 1);
    const auto second_owner =
        second[0].get_memory_descriptor().buffer_descriptor.transport_endpoint_;
    ASSERT_NE(first_owner, second_owner);
    ASSERT_EQ(reader->setup_real("127.0.0.3:0", P2PHANDSHAKE, 0, 8 << 20,
                                 "rdma", device, master.master_address()),
              0);
    std::vector<char> out_a(256 * 264), out_b(out_a.size());
    ASSERT_EQ(reader->register_buffer(out_a.data(), out_a.size()), 0);
    ASSERT_EQ(reader->register_buffer(out_b.data(), out_b.size()), 0);
    std::vector<std::vector<std::vector<size_t>>> dst(2, {{}}), src(2, {{}}),
        sizes(2, {{}});
    for (size_t owner = 0; owner < 2; ++owner)
        for (size_t i = 0; i < 256; ++i) {
            dst[owner][0].push_back(i * 264);
            src[owner][0].push_back(i * 997);
            sizes[owner][0].push_back(264);
        }
    std::vector<std::vector<std::vector<int64_t>>> results;
    {
        SessionOpenStall stall{std::chrono::milliseconds(lease_ttl_ms)};
        results = reader->get_into_ranges({out_a.data(), out_b.data()},
                                          {{"lease-a"}, {"lease-b"}}, dst, src,
                                          sizes);
        ASSERT_TRUE(stall.stalled.load(std::memory_order_acquire));
    }
    for (size_t owner = 0; owner < 2; ++owner)
        for (size_t i = 0; i < 256; ++i) {
            EXPECT_EQ(results[owner][0][i], 264) << owner << ":" << i;
            EXPECT_EQ(memcmp((owner ? out_b : out_a).data() + i * 264,
                             value.data() + i * 997, 264),
                      0);
        }
    EXPECT_EQ(reader->unregister_buffer(out_a.data()), 0);
    EXPECT_EQ(reader->unregister_buffer(out_b.data()), 0);
    reader->tearDownAll();
    b->tearDownAll();
    a->tearDownAll();
}

#ifdef MOONCAKE_GATHER_TEST_WRAPPED_SUBMIT
TEST(StoreGatherFailureTest, CompletedChunksKeepPerFragmentResults) {
    const char* device = std::getenv("MC_GATHER_TEST_DEVICE");
    if (!device) GTEST_SKIP() << "Set MC_GATHER_TEST_DEVICE for RDMA";
    setenv("MC_STORE_MEMCPY", "0", 1);
    setenv("MC_STORE_GATHER_READ", "1", 1);
    ResetGatherReadConfigForTest();
    mooncake::testing::InProcMaster master;
    ASSERT_TRUE(master.Start(
        InProcMasterConfigBuilder().set_default_kv_lease_ttl(5000).build()));
    auto owner = RealClient::create(), reader = RealClient::create();
    ASSERT_EQ(owner->setup_real("127.0.0.1:0", P2PHANDSHAKE, 16 << 20, 8 << 20,
                                "rdma", device, master.master_address()),
              0);
    ASSERT_EQ(reader->setup_real("127.0.0.2:0", P2PHANDSHAKE, 0, 8 << 20,
                                 "rdma", device, master.master_address()),
              0);
    std::vector<char> value(4 << 20);
    for (size_t i = 0; i < value.size(); ++i) value[i] = i % 251;
    ASSERT_EQ(owner->put("partial-a", value), 0);
    ASSERT_EQ(owner->put("partial-b", value), 0);
    // Interleave two keys and reverse API fragment order. Fragment 512
    // straddles the failed chunk boundary and must not report success.
    std::vector<char> output(1024 * 1024 + 1, 'z');
    ASSERT_EQ(reader->register_buffer(output.data(), output.size()), 0);
    std::vector<std::vector<std::vector<size_t>>> dst{{{}, {}}}, src{{{}, {}}},
        sizes{{{}, {}}};
    for (size_t n = 1024; n > 0; --n) {
        const size_t i = n - 1, key = i % 2;
        dst[0][key].push_back(1 + i * 1024 - (i > 511 ? 1 : 0));
        src[0][key].push_back(i * 2048);
        sizes[0][key].push_back(i == 511 ? 1023 : 1024);
    }
    ScopedWriteFailure fault(2);
    auto results = reader->get_into_ranges(
        {output.data()}, {{"partial-a", "partial-b"}}, dst, src, sizes);
    ASSERT_EQ(test_writes, 2);
    for (size_t key = 0; key < 2; ++key)
        for (size_t k = 0; k < sizes[0][key].size(); ++k) {
            const bool completed =
                dst[0][key][k] - 1 + sizes[0][key][k] <= 512 * 1024;
            EXPECT_EQ(results[0][key][k],
                      completed ? static_cast<int64_t>(sizes[0][key][k])
                                : toInt(ErrorCode::TRANSFER_FAIL));
            if (completed)
                EXPECT_EQ(
                    memcmp(output.data() + dst[0][key][k],
                           value.data() + src[0][key][k], sizes[0][key][k]),
                    0);
        }
    EXPECT_EQ(output.front(), 'z');
    EXPECT_EQ(output.back(), 'z');
    EXPECT_EQ(reader->unregister_buffer(output.data()), 0);
    reader->tearDownAll();
    owner->tearDownAll();
}
#endif

INSTANTIATE_TEST_SUITE_P(Transports, StoreGatherReadTest,
                         ::testing::Values("tcp", "rdma"));

// The reader budget is enforced before an owner-push request is submitted. In
// strict mode a rejected admission must surface as a failed read, never as a
// reader-initiated READ fallback.
TEST(StoreGatherBudgetTest, StrictRejectsWhenRequestExceedsBudget) {
    const char* device = std::getenv("MC_GATHER_TEST_DEVICE");
    if (!device) GTEST_SKIP() << "Set MC_GATHER_TEST_DEVICE for RDMA";
    ScopedGatherEnv memcpy("MC_STORE_MEMCPY", "0");
    ScopedGatherEnv write("MC_STORE_READ_VIA_WRITE", "1");
    ScopedGatherEnv strict("MC_STORE_READ_VIA_WRITE_STRICT", "1");
    ScopedGatherEnv gather("MC_STORE_GATHER_READ", "1");
    // The 1 MiB request reservation is above this 4 KiB reader budget, so
    // enforce mode must reject it without falling back to READ.
    ScopedGatherEnv budget("MC_STORE_OWNER_PUSH_READER_BUDGET_BYTES", "4096");
    mooncake::testing::InProcMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder().build()));
    auto owner = RealClient::create(), reader = RealClient::create();
    ASSERT_EQ(owner->setup_real("127.0.0.1:0", P2PHANDSHAKE, 16 << 20, 8 << 20,
                                "rdma", device, master.master_address()),
              0);
    ASSERT_EQ(reader->setup_real("127.0.0.2:0", P2PHANDSHAKE, 0, 8 << 20,
                                 "rdma", device, master.master_address()),
              0);
    std::vector<char> value(1 << 20), output(value.size(), 'z');
    for (size_t i = 0; i < value.size(); ++i) value[i] = i % 251;
    ASSERT_EQ(owner->put("budget-strict", value), 0);
    EXPECT_LT(reader->get_into("budget-strict", output.data(), output.size()),
              0);
    EXPECT_EQ(output.front(), 'z');
    reader->tearDownAll();
    owner->tearDownAll();
    master.Stop();
}

TEST(GatherReadDirectoryTest, MissingExpiryAndConditionalRemoval) {
    GatherReadDirectory directory;
    ASSERT_TRUE(directory.Resolve("owner").has_value());
    EXPECT_TRUE(directory.Resolve("owner")->empty());
    ASSERT_TRUE(directory.Publish("owner", "host:123", false));
    EXPECT_EQ(*directory.Resolve("owner"), "host:123");
    ASSERT_TRUE(directory.Publish("owner", "host:456", false));
    ASSERT_TRUE(directory.Publish("owner", "host:123", true));
    EXPECT_EQ(*directory.Resolve("owner"), "host:456");
    ASSERT_TRUE(directory.Publish("owner", "host:456", true));
    EXPECT_TRUE(directory.Resolve("owner")->empty());
    GatherReadDirectory expired(std::chrono::seconds(0));
    ASSERT_TRUE(expired.Publish("owner", "host:123", false));
    EXPECT_TRUE(expired.Resolve("owner")->empty());
    EXPECT_FALSE(directory.Publish("", "host:123", false));
}
TEST_F(GatherReadTest, RejectsWrongDiscoveredOwner) {
    EXPECT_THROW(
        GatherReadClient(reader, "127.0.0.1:" + std::to_string(service->port()),
                         std::chrono::seconds(1), "wrong:123"),
        std::runtime_error);
}
}  // namespace mooncake::store
