// Copyright(C) 2026 Advanced Micro Devices, Inc. All rights reserved.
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

#include "device_relay.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <thread>

#include <gtest/gtest.h>

#include "config/device_relay_config.h"
#include "replica.h"
#include "storage_backend.h"

namespace mooncake::store {
namespace {

constexpr size_t kSlot = 64 << 10;
constexpr size_t kStaging = 4 * kSlot;
constexpr size_t kRegion = 1 << 20;

// Host memory as staging, with a gate the owner's copy to host memory can be
// held at.
class GatedStaging final : public DeviceRelayStaging {
   public:
    explicit GatedStaging(int32_t device_id = 0)
        : memory_(MakeHostRelayStaging(kStaging, device_id)) {}
    int32_t deviceId() const override { return memory_->deviceId(); }
    void* base() const override { return memory_->base(); }
    size_t size() const override { return memory_->size(); }
    bool copyIn(void* staging, const void* host, size_t length) override {
        return !fail_copies && memory_->copyIn(staging, host, length);
    }
    bool copyOut(void* host, const void* staging, size_t length) override {
        {
            std::unique_lock<std::mutex> lock(mutex_);
            ++arrived_;
            cv_.notify_all();
            cv_.wait(lock, [this] { return !closed_; });
        }
        return !fail_copies && memory_->copyOut(host, staging, length);
    }
    bool isHostMemory(const void* address) const override {
        return address != device_address;
    }

    void close() {
        std::lock_guard<std::mutex> lock(mutex_);
        closed_ = true;
    }
    void open() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            closed_ = false;
        }
        cv_.notify_all();
    }
    void waitForCopy() {
        std::unique_lock<std::mutex> lock(mutex_);
        cv_.wait(lock, [this] { return arrived_ > 0; });
    }

    std::atomic<bool> fail_copies{false};
    const void* device_address = nullptr;

   private:
    std::unique_ptr<DeviceRelayStaging> memory_;
    std::mutex mutex_;
    std::condition_variable cv_;
    bool closed_ = false;
    size_t arrived_ = 0;
};

struct Node {
    std::shared_ptr<TransferEngine> engine;
    std::string name;
    // The staging of the first device.
    GatedStaging* staging = nullptr;
    std::shared_ptr<DeviceRelay> relay;
    // What a mounted host segment would be.
    char* region = nullptr;

    void start(DeviceRelayOptions options, int devices = 1) {
        engine = std::make_shared<TransferEngine>(false);
        ASSERT_EQ(engine->init(P2PHANDSHAKE, "127.0.0.1:0"), 0);
        ASSERT_NE(engine->installTransport("tcp", nullptr), nullptr);
        name = engine->getLocalIpAndPort();
        void* memory = nullptr;
        ASSERT_EQ(posix_memalign(&memory, 4096, kRegion), 0);
        region = static_cast<char*>(memory);
        std::memset(region, 0, kRegion);
        ASSERT_EQ(engine->registerLocalMemory(region, kRegion), 0);

        std::vector<std::unique_ptr<DeviceRelayStaging>> stagings;
        for (int device = 0; device < devices; ++device) {
            auto gated = std::make_unique<GatedStaging>(device);
            if (device == 0) staging = gated.get();
            stagings.push_back(std::move(gated));
        }
        relay = std::make_shared<DeviceRelay>(engine, std::move(stagings),
                                              options, name);
        ASSERT_TRUE(relay->start("127.0.0.1", "127.0.0.1"));
        relay->addRegion(region, kRegion);
    }

    void stop() {
        if (relay) relay->stop();
        relay.reset();
        if (engine && region) engine->unregisterLocalMemory(region);
        std::free(region);
        region = nullptr;
        engine.reset();
    }
};

class DeviceRelayTest : public ::testing::Test {
   protected:
    Node requester, owner;
    std::atomic<int> fallbacks{0};

    void start(DeviceRelayOptions options = {}, int devices = 1,
               size_t slot_bytes = kSlot) {
        options.slot_bytes = slot_bytes;
        options.same_host = true;
        requester.start(options, devices);
        owner.start(options, devices);
        if (HasFatalFailure()) return;
        // TCP buffer descriptors carry no relay address, so say who is who.
        connect(requester, owner);
        connect(owner, requester);
    }

    static void connect(Node& from, Node& to) {
        from.relay->setPeerResolver(
            [name = to.name, endpoint = to.relay->endpoint()](
                const std::string& peer) -> std::optional<DeviceRelay::Peer> {
                if (peer != name) return std::nullopt;
                return DeviceRelay::Peer{endpoint, {}};
            });
    }

    void TearDown() override {
        if (requester.staging) requester.staging->open();
        if (owner.staging) owner.staging->open();
        requester.stop();
        owner.stop();
    }

    static std::vector<char> pattern(size_t size, unsigned seed) {
        std::vector<char> data(size);
        for (size_t i = 0; i < size; ++i)
            data[i] = static_cast<char>((i * 31 + i / 253 + seed) % 251);
        return data;
    }

    uint64_t remote(size_t offset) const {
        return reinterpret_cast<uint64_t>(owner.region) + offset;
    }

    DeviceRelay::Fallback countingFallback(ErrorCode result = ErrorCode::OK) {
        return [this, result] {
            ++fallbacks;
            return result;
        };
    }

    ErrorCode run(std::vector<DeviceRelayTransfer> transfers,
                  TransferRequest::OpCode opcode,
                  ErrorCode fallback_result = ErrorCode::OK) {
        auto state = requester.relay->submit(std::move(transfers), opcode,
                                             countingFallback(fallback_result));
        if (!state) return ErrorCode::INTERNAL_ERROR;
        TransferFuture future(state);
        EXPECT_EQ(future.strategy(), TransferStrategy::DEVICE_RELAY);
        return future.get();
    }
};

TEST_F(DeviceRelayTest, WritesAndReadsThroughSeveralRounds) {
    start();
    // Five slots' worth, off the slot grid at both ends.
    const size_t size = 5 * kSlot - 1234;
    auto data = pattern(size, 7);
    ASSERT_EQ(run({{owner.name, data.data(), remote(4097), size}},
                  TransferRequest::WRITE),
              ErrorCode::OK);
    EXPECT_EQ(std::memcmp(owner.region + 4097, data.data(), size), 0);
    EXPECT_EQ(owner.region[4096], 0);
    EXPECT_EQ(owner.region[4097 + size], 0);

    std::vector<char> back(size + 2, 0x5a);
    ASSERT_EQ(run({{owner.name, back.data() + 1, remote(4097), size}},
                  TransferRequest::READ),
              ErrorCode::OK);
    EXPECT_EQ(std::memcmp(back.data() + 1, data.data(), size), 0);
    EXPECT_EQ(back.front(), 0x5a);
    EXPECT_EQ(back.back(), 0x5a);

    EXPECT_EQ(fallbacks, 0);
    const auto sent = requester.relay->stats();
    EXPECT_EQ(sent.relayed_ops, 2u);
    EXPECT_EQ(sent.relayed_bytes, 2 * size);
    EXPECT_EQ(sent.retired_slots, 0u);
    const auto served = owner.relay->stats();
    EXPECT_EQ(served.served_requests, 10u);
    EXPECT_EQ(served.served_bytes, 2 * size);
    EXPECT_EQ(served.rejected_requests, 0u);
}

TEST_F(DeviceRelayTest, PacksScatteredPiecesIntoOneRound) {
    start();
    auto a = pattern(1000, 1), b = pattern(3, 2), c = pattern(kSlot, 3);
    ASSERT_EQ(run({{owner.name, a.data(), remote(0), a.size()},
                   {owner.name, b.data(), remote(70000), b.size()},
                   {owner.name, c.data(), remote(200000), c.size()}},
                  TransferRequest::WRITE),
              ErrorCode::OK);
    EXPECT_EQ(std::memcmp(owner.region, a.data(), a.size()), 0);
    EXPECT_EQ(std::memcmp(owner.region + 70000, b.data(), b.size()), 0);
    EXPECT_EQ(std::memcmp(owner.region + 200000, c.data(), c.size()), 0);
    // 1000 + 3 + most of c in the first round, the rest of c in a second.
    EXPECT_EQ(owner.relay->stats().served_requests, 2u);

    std::vector<char> a2(a.size()), b2(b.size()), c2(c.size());
    ASSERT_EQ(run({{owner.name, a2.data(), remote(0), a2.size()},
                   {owner.name, b2.data(), remote(70000), b2.size()},
                   {owner.name, c2.data(), remote(200000), c2.size()}},
                  TransferRequest::READ),
              ErrorCode::OK);
    EXPECT_EQ(a2, a);
    EXPECT_EQ(b2, b);
    EXPECT_EQ(c2, c);
}

TEST_F(DeviceRelayTest, RunsBothDirectionsAtOnce) {
    start();
    constexpr int kThreads = 6;
    constexpr size_t kSize = 3 * kSlot + 17;
    std::vector<std::thread> threads;
    std::atomic<int> failures{0};
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t] {
            // Even threads go requester -> owner, odd ones the other way.
            Node& from = t % 2 ? owner : requester;
            Node& to = t % 2 ? requester : owner;
            const size_t offset = (t / 2) * (kRegion / 4);
            const uint64_t address =
                reinterpret_cast<uint64_t>(to.region) + offset;
            for (int round = 0; round < 8; ++round) {
                auto data = pattern(kSize, t * 100 + round);
                std::vector<char> back(kSize);
                auto write =
                    from.relay->submit({{to.name, data.data(), address, kSize}},
                                       TransferRequest::WRITE, nullptr);
                if (!write || TransferFuture(write).get() != ErrorCode::OK) {
                    ++failures;
                    continue;
                }
                auto read =
                    from.relay->submit({{to.name, back.data(), address, kSize}},
                                       TransferRequest::READ, nullptr);
                if (!read || TransferFuture(read).get() != ErrorCode::OK ||
                    back != data)
                    ++failures;
            }
        });
    }
    for (auto& thread : threads) thread.join();
    EXPECT_EQ(failures, 0);
    EXPECT_EQ(requester.relay->stats().relayed_ops, 48u);
    EXPECT_EQ(owner.relay->stats().relayed_ops, 48u);
}

TEST_F(DeviceRelayTest, OwnerOnlyServesItsRegions) {
    start();
    auto data = pattern(4096, 9);
    // One byte past the region.
    EXPECT_EQ(run({{owner.name, data.data(), remote(kRegion - 4095), 4096}},
                  TransferRequest::WRITE),
              ErrorCode::OK);
    EXPECT_EQ(fallbacks, 1);
    EXPECT_EQ(owner.relay->stats().rejected_requests, 1u);
    EXPECT_EQ(requester.relay->stats().fallback_ops, 1u);
    EXPECT_EQ(requester.relay->stats().relayed_ops, 0u);
    // The peer is left alone for a while after that.
    EXPECT_FALSE(requester.relay->eligible(owner.name, remote(0), 4096,
                                           {{data.data(), 4096}}));
}

TEST_F(DeviceRelayTest, RemovedRegionIsNoLongerServed) {
    start();
    auto data = pattern(4096, 4);
    ASSERT_EQ(run({{owner.name, data.data(), remote(0), 4096}},
                  TransferRequest::WRITE),
              ErrorCode::OK);
    EXPECT_EQ(fallbacks, 0);
    owner.relay->removeRegion(owner.region);
    std::vector<char> back(4096, 1);
    // What the fallback returns is what the caller gets.
    EXPECT_EQ(run({{owner.name, back.data(), remote(0), 4096}},
                  TransferRequest::READ, ErrorCode::TRANSFER_FAIL),
              ErrorCode::TRANSFER_FAIL);
    EXPECT_EQ(fallbacks, 1);
    EXPECT_EQ(back, std::vector<char>(4096, 1));
}

TEST_F(DeviceRelayTest, FailedStagingCopyFallsBack) {
    start();
    auto data = pattern(4096, 5);
    requester.staging->fail_copies = true;
    EXPECT_EQ(run({{owner.name, data.data(), remote(0), 4096}},
                  TransferRequest::WRITE),
              ErrorCode::OK);
    EXPECT_EQ(fallbacks, 1);
    EXPECT_EQ(owner.relay->stats().served_requests, 0u);
    EXPECT_EQ(requester.relay->stats().retired_slots, 0u);
}

TEST_F(DeviceRelayTest, Eligibility) {
    DeviceRelayOptions options;
    options.min_bytes = 1024;
    start(options);
    std::vector<char> data(4096);
    const std::vector<Slice> slices{{data.data(), data.size()}};
    EXPECT_TRUE(requester.relay->eligible(owner.name, remote(0), 4096, slices));
    // Below the threshold, to this process, to a peer without a relay.
    EXPECT_FALSE(
        requester.relay->eligible(owner.name, remote(0), 1023, slices));
    EXPECT_FALSE(
        requester.relay->eligible(requester.name, remote(0), 4096, slices));
    EXPECT_FALSE(
        requester.relay->eligible("127.0.0.1:1", remote(0), 4096, slices));
    EXPECT_FALSE(requester.relay->eligible("", remote(0), 4096, slices));
    // A local buffer that is device memory already.
    requester.staging->device_address = data.data();
    EXPECT_FALSE(
        requester.relay->eligible(owner.name, remote(0), 4096, slices));
    requester.staging->device_address = nullptr;

    // A target inside a device buffer of the peer goes there directly.
    requester.relay->setPeerResolver(
        [this](const std::string&) -> std::optional<DeviceRelay::Peer> {
            return DeviceRelay::Peer{owner.relay->endpoint(),
                                     {{remote(8192), 4096}}};
        });
    EXPECT_TRUE(requester.relay->eligible(owner.name, remote(0), 8192, slices));
    EXPECT_FALSE(
        requester.relay->eligible(owner.name, remote(0), 8193, slices));
    EXPECT_FALSE(
        requester.relay->eligible(owner.name, remote(12287), 2048, slices));
    EXPECT_TRUE(
        requester.relay->eligible(owner.name, remote(12288), 2048, slices));
}

TEST_F(DeviceRelayTest, SameHostPeersNeedTheOption) {
    DeviceRelayOptions options;
    options.slot_bytes = kSlot;
    requester.start(options);
    owner.start(options);
    ASSERT_FALSE(HasFatalFailure());
    connect(requester, owner);
    std::vector<char> data(4096);
    EXPECT_FALSE(requester.relay->eligible(owner.name, remote(0), 4096,
                                           {{data.data(), data.size()}}));
}

TEST_F(DeviceRelayTest, LostReplyIsFencedBeforeFallingBack) {
    DeviceRelayOptions options;
    options.rpc_timeout = std::chrono::milliseconds(200);
    start(options);
    auto data = pattern(4096, 6);
    owner.staging->close();
    auto state =
        requester.relay->submit({{owner.name, data.data(), remote(0), 4096}},
                                TransferRequest::WRITE, countingFallback());
    ASSERT_TRUE(state);
    TransferFuture future(state);
    owner.staging->waitForCopy();
    // The reply times out while the owner still holds the request; the fence
    // waits for it.
    std::this_thread::sleep_for(std::chrono::milliseconds(400));
    EXPECT_FALSE(future.isReady());
    EXPECT_EQ(fallbacks, 0);
    owner.staging->open();
    EXPECT_EQ(future.get(), ErrorCode::OK);
    EXPECT_EQ(fallbacks, 1);
    const auto stats = requester.relay->stats();
    EXPECT_EQ(stats.fallback_ops, 1u);
    EXPECT_EQ(stats.retired_slots, 0u);
    EXPECT_EQ(std::memcmp(owner.region, data.data(), 4096), 0);
}

TEST_F(DeviceRelayTest, UnfencedRequestRetiresItsSlot) {
    DeviceRelayOptions options;
    options.rpc_timeout = std::chrono::milliseconds(100);
    start(options);
    auto data = pattern(4096, 8);
    owner.staging->close();
    // The owner never lets go, so neither the request nor its fence returns.
    EXPECT_EQ(run({{owner.name, data.data(), remote(0), 4096}},
                  TransferRequest::WRITE),
              ErrorCode::TRANSFER_FAIL);
    EXPECT_EQ(fallbacks, 0);
    const auto stats = requester.relay->stats();
    EXPECT_EQ(stats.failed_ops, 1u);
    EXPECT_EQ(stats.retired_slots, 1u);
    owner.staging->open();
}

TEST_F(DeviceRelayTest, StoppedRelayTakesNothing) {
    start();
    std::vector<char> data(4096);
    requester.relay->stop();
    EXPECT_FALSE(requester.relay->eligible(owner.name, remote(0), 4096,
                                           {{data.data(), data.size()}}));
    EXPECT_EQ(
        requester.relay->submit({{owner.name, data.data(), remote(0), 4096}},
                                TransferRequest::WRITE, nullptr),
        nullptr);
}

TEST_F(DeviceRelayTest, NeedsTwoSlots) {
    auto engine = std::make_shared<TransferEngine>(false);
    ASSERT_EQ(engine->init(P2PHANDSHAKE, "127.0.0.1:0"), 0);
    ASSERT_NE(engine->installTransport("tcp", nullptr), nullptr);
    DeviceRelayOptions options;
    options.slot_bytes = kSlot;
    // The second device holds one slot, which cannot serve both roles.
    std::vector<std::unique_ptr<DeviceRelayStaging>> stagings;
    stagings.push_back(MakeHostRelayStaging(kStaging, 0));
    stagings.push_back(MakeHostRelayStaging(kSlot, 1));
    DeviceRelay relay(engine, std::move(stagings), options,
                      engine->getLocalIpAndPort());
    EXPECT_FALSE(relay.start("127.0.0.1", "127.0.0.1"));

    DeviceRelay none(engine, {}, options, engine->getLocalIpAndPort());
    EXPECT_FALSE(none.start("127.0.0.1", "127.0.0.1"));
}

// Bytes staged on each device, in device order.
std::vector<uint64_t> deviceBytes(const DeviceRelay& relay) {
    std::vector<uint64_t> bytes;
    const auto stats = relay.stats();
    for (size_t i = 0; i < stats.devices.size(); ++i) {
        EXPECT_EQ(stats.devices[i].device_id, static_cast<int32_t>(i));
        bytes.push_back(stats.devices[i].bytes);
    }
    return bytes;
}

TEST_F(DeviceRelayTest, RoundsTakeTheDevicesInTurn) {
    start({}, 3);
    // One transfer of six rounds: two on each device, at both ends.
    auto data = pattern(6 * kSlot, 12);
    ASSERT_EQ(run({{owner.name, data.data(), remote(0), data.size()}},
                  TransferRequest::WRITE),
              ErrorCode::OK);
    EXPECT_EQ(std::memcmp(owner.region, data.data(), data.size()), 0);
    const std::vector<uint64_t> even(3, 2 * kSlot);
    EXPECT_EQ(deviceBytes(*requester.relay), even);
    EXPECT_EQ(deviceBytes(*owner.relay), even);

    // Separate transfers go on from where the last one stopped.
    std::vector<char> back(3 * 100);
    for (int i = 0; i < 3; ++i) {
        ASSERT_EQ(
            run({{owner.name, back.data() + i * 100, remote(i * 100), 100}},
                TransferRequest::READ),
            ErrorCode::OK);
    }
    EXPECT_EQ(std::memcmp(back.data(), data.data(), back.size()), 0);
    const std::vector<uint64_t> after(3, 2 * kSlot + 100);
    EXPECT_EQ(deviceBytes(*requester.relay), after);
    EXPECT_EQ(deviceBytes(*owner.relay), after);
    EXPECT_EQ(fallbacks, 0);
}

TEST_F(DeviceRelayTest, BusyDeviceIsPassedOver) {
    // One slot for each role on each of two devices.
    constexpr size_t kBig = kStaging / 2;
    start({}, 2, kBig);
    // A write the owner does not finish keeps the slots of device 0 at both
    // ends.
    auto data = pattern(4096, 13);
    owner.staging->close();
    auto held =
        requester.relay->submit({{owner.name, data.data(), remote(0), 4096}},
                                TransferRequest::WRITE, countingFallback());
    ASSERT_TRUE(held);
    owner.staging->waitForCopy();

    // Meanwhile every round goes over device 1 instead of waiting.
    std::vector<char> back(4 * kBig);
    ASSERT_EQ(run({{owner.name, back.data(), remote(4096), back.size()}},
                  TransferRequest::READ),
              ErrorCode::OK);
    const std::vector<uint64_t> busy{0, 4 * kBig};
    EXPECT_EQ(deviceBytes(*requester.relay), busy);
    EXPECT_EQ(deviceBytes(*owner.relay), busy);

    owner.staging->open();
    EXPECT_EQ(TransferFuture(held).get(), ErrorCode::OK);
    const std::vector<uint64_t> freed{4096, 4 * kBig};
    EXPECT_EQ(deviceBytes(*requester.relay), freed);
    EXPECT_EQ(deviceBytes(*owner.relay), freed);
    EXPECT_EQ(std::memcmp(owner.region, data.data(), 4096), 0);
    EXPECT_EQ(fallbacks, 0);
}

// The submitter sends eligible transfers through the relay and the rest, or
// what the relay gives up on, through the transfer engine.
class DeviceRelaySubmitterTest : public DeviceRelayTest {
   protected:
    std::shared_ptr<StorageBackend> backend;
    std::unique_ptr<TransferSubmitter> submitter;

    void startSubmitter() {
        start();
        submitter = std::make_unique<TransferSubmitter>(
            *requester.engine, backend, requester.name);
        submitter->setDeviceRelay(requester.relay);
    }

    void TearDown() override {
        if (requester.relay) requester.relay->stop();
        submitter.reset();
        DeviceRelayTest::TearDown();
    }

    Replica::Descriptor replica(size_t offset, size_t size) const {
        MemoryDescriptor memory;
        memory.buffer_descriptor.size_ = size;
        memory.buffer_descriptor.buffer_address_ = remote(offset);
        memory.buffer_descriptor.protocol_ = "tcp";
        memory.buffer_descriptor.transport_endpoint_ = owner.name;
        Replica::Descriptor descriptor;
        descriptor.descriptor_variant = memory;
        descriptor.status = ReplicaStatus::COMPLETE;
        return descriptor;
    }
};

TEST_F(DeviceRelaySubmitterTest, PutAndGetAreRelayed) {
    startSubmitter();
    const size_t size = 2 * kSlot + 100;
    auto data = pattern(size, 11);
    std::vector<Slice> slices{{data.data(), 1000},
                              {data.data() + 1000, size - 1000}};
    auto put =
        submitter->submit(replica(8192, size), slices, TransferRequest::WRITE);
    ASSERT_TRUE(put);
    EXPECT_EQ(put->strategy(), TransferStrategy::DEVICE_RELAY);
    ASSERT_EQ(put->get(), ErrorCode::OK);
    EXPECT_EQ(std::memcmp(owner.region + 8192, data.data(), size), 0);

    std::vector<char> back(size);
    std::vector<Slice> out{{back.data(), size}};
    auto get =
        submitter->submit(replica(8192, size), out, TransferRequest::READ);
    ASSERT_TRUE(get);
    EXPECT_EQ(get->strategy(), TransferStrategy::DEVICE_RELAY);
    ASSERT_EQ(get->get(), ErrorCode::OK);
    EXPECT_EQ(back, data);

    // A range inside the object.
    std::vector<char> part(5000);
    std::vector<Slice> range{{part.data(), part.size()}};
    auto read = submitter->submitRangeRead(replica(8192, size), range, 70000);
    ASSERT_TRUE(read);
    ASSERT_EQ(read->get(), ErrorCode::OK);
    EXPECT_EQ(std::memcmp(part.data(), data.data() + 70000, part.size()), 0);
    EXPECT_EQ(requester.relay->stats().relayed_ops, 3u);
    EXPECT_EQ(requester.relay->stats().fallback_ops, 0u);
}

TEST_F(DeviceRelaySubmitterTest, BatchIsRelayedAsOneOperation) {
    startSubmitter();
    auto a = pattern(3000, 21), b = pattern(kSlot, 22);
    std::vector<Replica::Descriptor> replicas{replica(0, a.size()),
                                              replica(100000, b.size())};
    std::vector<std::vector<Slice>> slices{{{a.data(), a.size()}},
                                           {{b.data(), b.size()}}};
    auto put =
        submitter->submit_batch(replicas, slices, TransferRequest::WRITE);
    ASSERT_TRUE(put);
    EXPECT_EQ(put->strategy(), TransferStrategy::DEVICE_RELAY);
    ASSERT_EQ(put->get(), ErrorCode::OK);
    EXPECT_EQ(std::memcmp(owner.region, a.data(), a.size()), 0);
    EXPECT_EQ(std::memcmp(owner.region + 100000, b.data(), b.size()), 0);
    EXPECT_EQ(requester.relay->stats().relayed_ops, 1u);
}

TEST_F(DeviceRelaySubmitterTest, RejectedTransferFinishesOnTheEngine) {
    startSubmitter();
    // Registered with the engine, yet not a region the relay serves.
    owner.relay->removeRegion(owner.region);
    auto data = pattern(kSlot + 5, 31);
    std::vector<Slice> slices{{data.data(), data.size()}};
    auto put = submitter->submit(replica(4096, data.size()), slices,
                                 TransferRequest::WRITE);
    ASSERT_TRUE(put);
    ASSERT_EQ(put->get(), ErrorCode::OK);
    EXPECT_EQ(std::memcmp(owner.region + 4096, data.data(), data.size()), 0);
    EXPECT_EQ(requester.relay->stats().fallback_ops, 1u);
    EXPECT_EQ(owner.relay->stats().rejected_requests, 1u);

    // With the peer set aside, the next transfer goes straight to the engine.
    std::vector<char> back(data.size());
    std::vector<Slice> out{{back.data(), back.size()}};
    auto get = submitter->submit(replica(4096, data.size()), out,
                                 TransferRequest::READ);
    ASSERT_TRUE(get);
    EXPECT_EQ(get->strategy(), TransferStrategy::TRANSFER_ENGINE);
    ASSERT_EQ(get->get(), ErrorCode::OK);
    EXPECT_EQ(back, data);
    EXPECT_EQ(owner.relay->stats().rejected_requests, 1u);
}

TEST(DeviceRelayConfigTest, ReadsTheEnvironment) {
    for (const char* name :
         {"MC_STORE_DEVICE_RELAY_SIZE_MB", "MC_STORE_DEVICE_RELAY_SLOT_MB",
          "MC_STORE_DEVICE_RELAY_DEVICES", "MC_STORE_DEVICE_RELAY_SAME_HOST",
          "MC_STORE_DEVICE_RELAY_MIN_BYTES"})
        unsetenv(name);
    EXPECT_EQ(DeviceRelayConfig::FromEnvironment().staging_bytes, 0u);

    setenv("MC_STORE_DEVICE_RELAY_SIZE_MB", "256", 1);
    auto config = DeviceRelayConfig::FromEnvironment();
    EXPECT_EQ(config.staging_bytes, 256ull << 20);
    EXPECT_EQ(config.slot_bytes, 16ull << 20);
    // Every device the process sees.
    EXPECT_TRUE(config.devices.empty());
    EXPECT_FALSE(config.same_host);
    EXPECT_EQ(config.min_bytes, 0u);

    setenv("MC_STORE_DEVICE_RELAY_SLOT_MB", "64", 1);
    setenv("MC_STORE_DEVICE_RELAY_DEVICES", "3, 0,3", 1);
    setenv("MC_STORE_DEVICE_RELAY_SAME_HOST", "1", 1);
    setenv("MC_STORE_DEVICE_RELAY_MIN_BYTES", "65536", 1);
    config = DeviceRelayConfig::FromEnvironment();
    EXPECT_EQ(config.slot_bytes, 64ull << 20);
    EXPECT_EQ(config.devices, (std::vector<int32_t>{3, 0}));
    EXPECT_TRUE(config.same_host);
    EXPECT_EQ(config.min_bytes, 65536u);

    // A list that cannot be read turns the relay off rather than on for
    // devices nobody asked for.
    for (const char* devices : {"0,x", "-1", "1,,2", "0;1"}) {
        setenv("MC_STORE_DEVICE_RELAY_DEVICES", devices, 1);
        EXPECT_EQ(DeviceRelayConfig::FromEnvironment().staging_bytes, 0u)
            << devices;
    }
    setenv("MC_STORE_DEVICE_RELAY_DEVICES", " ", 1);
    EXPECT_EQ(DeviceRelayConfig::FromEnvironment().staging_bytes, 256ull << 20);

    // One slot cannot serve both roles.
    setenv("MC_STORE_DEVICE_RELAY_SLOT_MB", "200", 1);
    EXPECT_EQ(DeviceRelayConfig::FromEnvironment().staging_bytes, 0u);
    for (const char* name :
         {"MC_STORE_DEVICE_RELAY_SIZE_MB", "MC_STORE_DEVICE_RELAY_SLOT_MB",
          "MC_STORE_DEVICE_RELAY_DEVICES", "MC_STORE_DEVICE_RELAY_SAME_HOST",
          "MC_STORE_DEVICE_RELAY_MIN_BYTES"})
        unsetenv(name);
}

}  // namespace
}  // namespace mooncake::store
