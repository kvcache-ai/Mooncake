// Copyright 2026 KVCache.AI
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <gtest/gtest.h>
#include <infiniband/verbs.h>
#include <sys/resource.h>
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <functional>
#include <optional>
#include <future>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <unordered_set>

#include "config.h"
#include "error.h"
#include "transfer_engine.h"
#include "transport/rdma_transport/rdma_transport.h"
#include "transport/rdma_transport/rdma_endpoint.h"

using namespace mooncake;
using Notify = TransferMetadata::NotifyDesc;

namespace mooncake {
class RdmaContextTestPeer {
   public:
    static void drain(RdmaContext &context) {
        while (context.pollNotificationCq() > 0) {
        }
    }
    static ibv_cq *cq(RdmaContext &context) { return context.notify_cq_; }
};
class RdmaNotificationTestPeer {
   public:
    static constexpr size_t kSlots = RdmaEndPoint::kNotifySlots;
    static constexpr size_t kSlotBytes = RdmaEndPoint::kNotifySlotBytes;
    static constexpr size_t kHeaderBytes = RdmaEndPoint::kNotifyHeaderBytes;
    static size_t encode(char *slot, const Notify &message) {
        return RdmaEndPoint::encodeNotification(slot, message);
    }
    static bool decode(const char *slot, size_t bytes, Notify &message) {
        return RdmaEndPoint::decodeNotification(slot, bytes, message);
    }
    static RdmaTransport *transport(TransferEngine &engine) {
        auto *t = engine.getTransport("rdma");
        if (!t) t = engine.getTransport("rdma_twosided");
        return dynamic_cast<RdmaTransport *>(t);
    }
    static bool hasNativeService(TransferEngine &engine) {
        auto *rdma = transport(engine);
        return rdma && !rdma->getContextList().empty() &&
               rdma->getContextList().front()->nativeNotifyEnabled();
    }
    static void stop(TransferEngine &engine) {
        auto *rdma = transport(engine);
        ASSERT_NE(rdma, nullptr);
        for (auto &context : rdma->getContextList())
            ASSERT_EQ(context->disconnectAllEndpoints(), 0);
    }
    static void restart(TransferEngine &engine) { stop(engine); }
    static std::shared_ptr<RdmaEndPoint> endpoint(TransferEngine &engine,
                                                  const std::string &peer) {
        auto *rdma = transport(engine);
        auto context = rdma->getContextList().front();
        auto desc = rdma->meta()->getSegmentDescByName(peer);
        if (!desc || desc->devices.empty()) return nullptr;
        return context->findEndpoint(
            MakeNicPath(desc->nicPathServerName(), desc->devices.front().name));
    }
    static uint32_t qpn(RdmaEndPoint &endpoint) {
        return endpoint.notificationQpNum();
    }
    static ibv_cq *cq(RdmaEndPoint &endpoint) {
        std::lock_guard<std::mutex> guard(endpoint.notify_.mutex);
        return endpoint.notify_.qp ? endpoint.notify_.qp->send_cq : nullptr;
    }
    static void stop(RdmaEndPoint &endpoint) { endpoint.stopNotification(); }
    static void pauseNotifications(TransferEngine &engine) {
        auto *rdma = transport(engine);
        ASSERT_NE(rdma, nullptr);
        rdma->stopNotifyWorker();
    }
};
}  // namespace mooncake

// While set, every completion channel a context asks for after its data
// channels fails: that is the notification channel.
std::mutex channel_mutex;
bool fail_notify_channel = false;
std::unordered_map<ibv_context *, size_t> channels_created;
std::atomic<int> failed_notify_channels{0};

void failNotifyChannel(bool on) {
    std::lock_guard<std::mutex> lock(channel_mutex);
    fail_notify_channel = on;
    channels_created.clear();  // a later context can reuse an address
}

extern "C" ibv_comp_channel *__real_ibv_create_comp_channel(ibv_context *ctx);
extern "C" ibv_comp_channel *__wrap_ibv_create_comp_channel(ibv_context *ctx) {
    {
        std::lock_guard<std::mutex> lock(channel_mutex);
        if (fail_notify_channel &&
            channels_created[ctx]++ >=
                globalConfig().num_comp_channels_per_ctx) {
            ++failed_notify_channels;
            errno = EMFILE;
            return nullptr;
        }
    }
    return __real_ibv_create_comp_channel(ctx);
}

namespace {
constexpr size_t kSlots = RdmaNotificationTestPeer::kSlots;
constexpr size_t kSlotBytes = RdmaNotificationTestPeer::kSlotBytes;
constexpr size_t kHeaderBytes = RdmaNotificationTestPeer::kHeaderBytes;
}  // namespace

TEST(NativeNotifyProtocol, BinaryAndBoundaryPayloads) {
    char frame[kSlotBytes];
    for (const auto &input : std::vector<Notify>{
             {"", ""},
             {std::string("a\0b", 3), std::string("\0\xff", 2)},
             {"name", std::string(kSlotBytes - kHeaderBytes - 4, 'x')}}) {
        size_t bytes = RdmaNotificationTestPeer::encode(frame, input);
        ASSERT_NE(bytes, 0u);
        Notify output;
        ASSERT_TRUE(RdmaNotificationTestPeer::decode(frame, bytes, output));
        EXPECT_EQ(output.name, input.name);
        EXPECT_EQ(output.notify_msg, input.notify_msg);
    }
    EXPECT_EQ(RdmaNotificationTestPeer::encode(
                  frame, {std::string(kSlotBytes, 'n'), ""}),
              0u);
    EXPECT_EQ(RdmaNotificationTestPeer::encode(
                  frame, {"", std::string(kSlotBytes, 'm')}),
              0u);
}

TEST(NativeNotifyProtocol, RejectsTruncatedAndMalformedFrames) {
    char frame[kSlotBytes];
    size_t bytes = RdmaNotificationTestPeer::encode(frame, {"name", "message"});
    Notify output;
    for (size_t n = 0; n < bytes; ++n)
        EXPECT_FALSE(RdmaNotificationTestPeer::decode(frame, n, output));
    EXPECT_FALSE(RdmaNotificationTestPeer::decode(frame, bytes + 1, output));
    EXPECT_FALSE(
        RdmaNotificationTestPeer::decode(frame, kSlotBytes + 1, output));
    frame[0] ^= 1;
    EXPECT_FALSE(RdmaNotificationTestPeer::decode(frame, bytes, output));
    RdmaNotificationTestPeer::encode(frame, {"name", "message"});
    uint32_t impossible = UINT32_MAX;
    std::memcpy(frame, &impossible, 4);
    EXPECT_FALSE(RdmaNotificationTestPeer::decode(frame, bytes, output));
}

namespace {
// Device discovery and bounded receive helper are shared in shape with the
// existing rdma_notify_test; that test and its transport stay unchanged.
bool rdmaDeviceUsable(ibv_device *device) {
    ibv_context *ctx = ibv_open_device(device);
    if (!ctx) return false;
    ibv_device_attr attr{};
    if (ibv_query_device(ctx, &attr) != 0) {
        ibv_close_device(ctx);
        return false;
    }
    bool ok = false;
    for (uint8_t port = 1; port <= attr.phys_port_cnt; ++port) {
        ibv_port_attr port_attr{};
        if (ibv_query_port(ctx, port, &port_attr) != 0) continue;
        if (port_attr.gid_tbl_len > 0 && port_attr.state == IBV_PORT_ACTIVE) {
            ok = true;
            break;
        }
    }
    ibv_close_device(ctx);
    return ok;
}

std::string pickRdmaDevice() {
    const char *override_name = std::getenv("MC_TEST_DEVICE_NAME");
    if (override_name && *override_name) return override_name;
    int num_devices = 0;
    ibv_device **list = ibv_get_device_list(&num_devices);
    if (!list || num_devices == 0) {
        if (list) ibv_free_device_list(list);
        return "";
    }
    std::string name;
    for (int i = 0; i < num_devices; ++i) {
        if (rdmaDeviceUsable(list[i])) {
            name = ibv_get_device_name(list[i]);
            break;
        }
    }
    ibv_free_device_list(list);
    return name;
}

bool waitForNotifies(TransferEngine &engine, size_t expect,
                     std::vector<TransferMetadata::NotifyDesc> &out,
                     int timeout_ms = 5000) {
    auto deadline = std::chrono::steady_clock::now() +
                    std::chrono::milliseconds(timeout_ms);
    out.clear();
    while (std::chrono::steady_clock::now() < deadline) {
        std::vector<TransferMetadata::NotifyDesc> batch;
        engine.getNotifies(batch);
        out.insert(out.end(), batch.begin(), batch.end());
        if (out.size() >= expect) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return out.size() >= expect;
}

// Fewest voluntary context switches of this process in a 100 ms window,
// sampling windows until one has fewer than `quiet` or 3 s pass.
long fewestSwitchesPer100Ms(long quiet) {
    long fewest = 0;
    for (int i = 0; i < 30; ++i) {
        rusage before{}, after{};
        getrusage(RUSAGE_SELF, &before);
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        getrusage(RUSAGE_SELF, &after);
        const long switches = after.ru_nvcsw - before.ru_nvcsw;
        if (i == 0 || switches < fewest) fewest = switches;
        if (fewest < quiet) break;
    }
    return fewest;
}

}  // namespace

class NativeNotifyTest : public ::testing::Test {
   protected:
    void SetUp() override {
        original_ = globalConfig();
        device_ = pickRdmaDevice();
        if (device_.empty()) GTEST_SKIP() << "no usable RDMA device";
        for (const auto &entry :
             std::vector<std::pair<std::string, std::string>>{
                 {"MC_TE_FILTERS", device_},
                 {"MC_USE_RDMA_TWOSIDED", "0"},
                 {"MC_RDMA_NOTIFY_ENABLED", "1"},
                 {"MC_RDMA_NOTIFY_OOB_FALLBACK", "0"}}) {
            const char *previous = std::getenv(entry.first.c_str());
            env_.push_back(
                {entry.first, previous ? std::optional<std::string>(previous)
                                       : std::nullopt});
            setenv(entry.first.c_str(), entry.second.c_str(), 1);
        }
        loadGlobalConfig(globalConfig());
        sender_ = makeEngine("127.0.0.1:0");
        receiver_ = makeEngine("127.0.0.1:0");
        ASSERT_NE(sender_, nullptr);
        ASSERT_NE(receiver_, nullptr);
        sender_name_ = sender_->getLocalIpAndPort();
        receiver_name_ = receiver_->getLocalIpAndPort();
    }
    std::unique_ptr<TransferEngine> makeEngine(const std::string &name) {
        auto engine = std::make_unique<TransferEngine>(
            true, std::vector<std::string>{device_});
        if (engine->init("P2PHANDSHAKE", name)) return nullptr;
        return engine;
    }
    // Like makeEngine(), from the current globalConfig() with `tweak` applied
    // to the engine's own configuration. The engine keeps those settings
    // whatever later happens to globalConfig().
    std::unique_ptr<TransferEngine> makeConfiguredEngine(
        const std::string &name,
        const std::function<void(TransferEngineConfig &)> &tweak) {
        auto config = TransferEngineConfig::FromEnvironment();
        config.auto_discover.enabled = true;
        config.whitelist_filters = {device_};
        tweak(config);
        auto engine = std::make_unique<TransferEngine>(config);
        if (engine->init("P2PHANDSHAKE", name)) return nullptr;
        return engine;
    }
    void TearDown() override {
        sender_.reset();
        receiver_.reset();
        for (const auto &entry : env_) {
            if (entry.second)
                setenv(entry.first.c_str(), entry.second->c_str(), 1);
            else
                unsetenv(entry.first.c_str());
        }
        globalConfig() = original_;
    }
    GlobalConfig original_;
    std::vector<std::pair<std::string, std::optional<std::string>>> env_;
    std::string device_, sender_name_, receiver_name_;
    // Keep registered buffers alive until TearDown destroys both engines,
    // including when an assertion interrupts a transfer test.
    std::vector<char> source_, target_;
    std::unique_ptr<TransferEngine> sender_, receiver_;
    void prepareBuffers() {
        source_.assign(4096, 'a');
        target_.assign(4096, 0);
        ASSERT_EQ(sender_->registerLocalMemory(source_.data(), source_.size()),
                  0);
        ASSERT_EQ(
            receiver_->registerLocalMemory(target_.data(), target_.size()), 0);
    }
    void transfer(TransferRequest::OpCode opcode, bool notify = false) {
        auto segment = sender_->openSegment(receiver_name_);
        ASSERT_NE(segment, static_cast<SegmentID>(-1));
        TransferRequest request{};
        request.opcode = opcode;
        request.source = source_.data();
        request.target_id = segment;
        request.target_offset = reinterpret_cast<uint64_t>(target_.data());
        request.length = source_.size();
        auto batch = sender_->allocateBatchID(1);
        ASSERT_TRUE((notify ? sender_->submitTransferWithNotify(
                                  batch, {request}, {"batch", "done"})
                            : sender_->submitTransfer(batch, {request}))
                        .ok());
        TransferStatus status{};
        auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        do {
            ASSERT_TRUE(sender_->getTransferStatus(batch, 0, status).ok());
            ASSERT_NE(status.s, TransferStatusEnum::FAILED);
            if (status.s == TransferStatusEnum::COMPLETED) break;
            std::this_thread::yield();
        } while (std::chrono::steady_clock::now() < deadline);
        ASSERT_EQ(status.s, TransferStatusEnum::COMPLETED);
        // A completion callback may still be unwinding here; both results
        // invalidate the batch.
        const Status free_status = sender_->freeBatchID(batch);
        ASSERT_TRUE(free_status.ok() || free_status.IsBatchCleanupDeferred());
        EXPECT_EQ(source_, target_);
    }
};

TEST_F(NativeNotifyTest, DataAndNotificationsReuseEndpoint) {
    ASSERT_NO_FATAL_FAILURE(prepareBuffers());
    ASSERT_NO_FATAL_FAILURE(transfer(TransferRequest::WRITE));
    auto endpoint =
        RdmaNotificationTestPeer::endpoint(*sender_, receiver_name_);
    ASSERT_NE(endpoint, nullptr);
    auto qpn = RdmaNotificationTestPeer::qpn(*endpoint);
    ASSERT_NE(qpn, 0u);
    ASSERT_EQ(sender_->sendNotifyByName(receiver_name_, {"explicit", "done"}),
              0);
    std::vector<Notify> got;
    ASSERT_TRUE(waitForNotifies(*receiver_, 1, got));
    std::fill(target_.begin(), target_.end(), 'b');
    ASSERT_NO_FATAL_FAILURE(transfer(TransferRequest::READ, true));
    ASSERT_TRUE(waitForNotifies(*receiver_, 1, got));
    ASSERT_EQ(got.size(), 1u);
    EXPECT_EQ(got[0].name, "batch");
    EXPECT_EQ(RdmaNotificationTestPeer::endpoint(*sender_, receiver_name_),
              endpoint);
    EXPECT_EQ(RdmaNotificationTestPeer::qpn(*endpoint), qpn);
}

TEST_F(NativeNotifyTest, LocalNotificationFailureDoesNotResetDataQps) {
    // This sender allows the TCP fallback, so the ERR_ENDPOINT below shows
    // that a broken channel is not replayed over TCP even then.
    sender_.reset();
    sender_ = makeConfiguredEngine("127.0.0.1:0", [](TransferEngineConfig &c) {
        c.rdma_notify_oob_fallback = true;
    });
    ASSERT_NE(sender_, nullptr);
    sender_name_ = sender_->getLocalIpAndPort();
    ASSERT_NO_FATAL_FAILURE(prepareBuffers());
    ASSERT_NO_FATAL_FAILURE(transfer(TransferRequest::WRITE));
    auto endpoint =
        RdmaNotificationTestPeer::endpoint(*sender_, receiver_name_);
    ASSERT_NE(endpoint, nullptr);
    // A local channel failure is sticky. It must not replay via TCP or evict
    // a healthy data connection merely because a notification was requested.
    RdmaNotificationTestPeer::stop(*endpoint);
    EXPECT_EQ(sender_->sendNotifyByName(receiver_name_, {"failed", "x"}),
              ERR_ENDPOINT);
    EXPECT_EQ(RdmaNotificationTestPeer::endpoint(*sender_, receiver_name_),
              endpoint);
    EXPECT_TRUE(endpoint->readyToSend());
    std::fill(source_.begin(), source_.end(), 'c');
    ASSERT_NO_FATAL_FAILURE(transfer(TransferRequest::WRITE));
    std::vector<Notify> got;
    receiver_->getNotifies(got);
    EXPECT_TRUE(got.empty());
}

TEST_F(NativeNotifyTest, RetirementWakesSenderWaitingForSlot) {
    ASSERT_EQ(sender_->sendNotifyByName(receiver_name_, {"setup", "x"}), 0);
    std::vector<Notify> got;
    ASSERT_TRUE(waitForNotifies(*receiver_, 1, got));
    auto endpoint =
        RdmaNotificationTestPeer::endpoint(*sender_, receiver_name_);
    ASSERT_NE(endpoint, nullptr);
    auto context =
        RdmaNotificationTestPeer::transport(*sender_)->getContextList().front();
    RdmaNotificationTestPeer::pauseNotifications(*sender_);
    // Drain the setup send before suspending CQ progress and filling every
    // slot.
    RdmaContextTestPeer::drain(*context);
    for (size_t i = 0; i < kSlots; ++i)
        ASSERT_EQ(endpoint->sendNotification({"full", std::to_string(i)}), 0);
    auto blocked = std::async(std::launch::async, [&] {
        return sender_->sendNotifyByName(receiver_name_, {"blocked", "x"});
    });
    EXPECT_EQ(blocked.wait_for(std::chrono::milliseconds(100)),
              std::future_status::timeout);
    context->deleteEndpointByPtr(endpoint.get());
    EXPECT_EQ(blocked.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    EXPECT_EQ(blocked.get(), ERR_ENDPOINT);
}

TEST_F(NativeNotifyTest, DefaultSettingsEnableNativeNotifications) {
    sender_.reset();
    receiver_.reset();
    unsetenv("MC_RDMA_NOTIFY_ENABLED");
    unsetenv("MC_RDMA_NOTIFY_OOB_FALLBACK");
    GlobalConfig defaults;
    globalConfig().rdma_notify_enabled = defaults.rdma_notify_enabled;
    globalConfig().rdma_notify_oob_fallback = defaults.rdma_notify_oob_fallback;
    loadGlobalConfig(globalConfig());
    // The sender keeps the default notification switch but disallows the
    // fallback, so that a TCP success cannot mask bad routing.
    sender_ = makeConfiguredEngine("127.0.0.1:0", [](TransferEngineConfig &c) {
        c.rdma_notify_oob_fallback = false;
    });
    receiver_ = makeEngine("127.0.0.1:0");
    ASSERT_NE(sender_, nullptr);
    ASSERT_NE(receiver_, nullptr);
    ASSERT_TRUE(RdmaNotificationTestPeer::hasNativeService(*sender_));
    ASSERT_TRUE(RdmaNotificationTestPeer::hasNativeService(*receiver_));
    ASSERT_EQ(sender_->sendNotifyByName(receiver_->getLocalIpAndPort(),
                                        {"default", "rdma"}),
              0);
    std::vector<Notify> got;
    ASSERT_TRUE(waitForNotifies(*receiver_, 1, got));
    ASSERT_EQ(got.size(), 1u);
    EXPECT_EQ(got[0].notify_msg, "rdma");
}

TEST_F(NativeNotifyTest, SharedSwitchDisablesNativeServiceAndUsesTcp) {
    sender_.reset();
    receiver_.reset();
    setenv("MC_RDMA_NOTIFY_ENABLED", "0", 1);
    loadGlobalConfig(globalConfig());
    sender_ = makeEngine("127.0.0.1:0");
    receiver_ = makeEngine("127.0.0.1:0");
    ASSERT_NE(sender_, nullptr);
    ASSERT_NE(receiver_, nullptr);
    EXPECT_FALSE(RdmaNotificationTestPeer::hasNativeService(*sender_));
    EXPECT_FALSE(RdmaNotificationTestPeer::hasNativeService(*receiver_));
    // TCP is the selected path, even with RDMA fallback disabled. A payload
    // larger than the native slot also catches accidental RDMA dispatch.
    Notify message{"disabled", std::string(kSlotBytes, 't')};
    ASSERT_EQ(
        sender_->sendNotifyByName(receiver_->getLocalIpAndPort(), message), 0);
    std::vector<Notify> got;
    ASSERT_TRUE(waitForNotifies(*receiver_, 1, got));
    ASSERT_EQ(got.size(), 1u);
    EXPECT_EQ(got[0].notify_msg, message.notify_msg);
}

TEST_F(NativeNotifyTest, EngineSwitchLeavesOtherEnginesAlone) {
    sender_.reset();
    auto quiet_config = TransferEngineConfig::FromEnvironment();
    quiet_config.rdma_notify_enabled = false;
    quiet_config.auto_discover.enabled = true;
    quiet_config.whitelist_filters = {device_};
    auto quiet = std::make_unique<TransferEngine>(quiet_config);
    // An engine set up between construction and init() keeps its own setting.
    sender_ = makeEngine("127.0.0.1:0");
    ASSERT_NE(sender_, nullptr);
    ASSERT_EQ(quiet->init("P2PHANDSHAKE", "127.0.0.1:0"), 0);
    EXPECT_TRUE(globalConfig().rdma_notify_enabled);
    EXPECT_FALSE(RdmaNotificationTestPeer::hasNativeService(*quiet));
    ASSERT_TRUE(RdmaNotificationTestPeer::hasNativeService(*sender_));
    // Fallback is off, so only the native channel can deliver this one.
    ASSERT_EQ(sender_->sendNotifyByName(receiver_name_, {"native", "rdma"}), 0);
    std::vector<Notify> got;
    ASSERT_TRUE(waitForNotifies(*receiver_, 1, got));
    ASSERT_EQ(got.size(), 1u);
    EXPECT_EQ(got[0].name, "native");
    // TCP is the selected path of the quiet engine, as with the shared
    // switch, so the disabled fallback does not apply to it.
    ASSERT_EQ(quiet->sendNotifyByName(receiver_name_, {"quiet", "tcp"}), 0);
    ASSERT_TRUE(waitForNotifies(*receiver_, 1, got));
    ASSERT_EQ(got.size(), 1u);
    EXPECT_EQ(got[0].name, "quiet");
    // Turning the process-wide switch off after init() changes nothing: the
    // native channel stays selected and refuses a payload larger than its
    // slot.
    globalConfig().rdma_notify_enabled = false;
    EXPECT_EQ(sender_->sendNotifyByName(receiver_name_,
                                        {"late", std::string(kSlotBytes, 'x')}),
              ERR_NOT_IMPLEMENTED);
}

TEST_F(NativeNotifyTest, EngineSwitchAppliesToTwosided) {
    sender_.reset();
    receiver_.reset();
    setenv("MC_USE_RDMA_TWOSIDED", "1", 1);
    loadGlobalConfig(globalConfig());
    sender_ = makeEngine("127.0.0.1:0");
    ASSERT_NE(sender_, nullptr);
    auto quiet = makeConfiguredEngine(
        "127.0.0.1:0",
        [](TransferEngineConfig &c) { c.rdma_notify_enabled = false; });
    ASSERT_NE(quiet, nullptr);
    ASSERT_NE(quiet->getTransport("rdma_twosided"), nullptr);
    // The quiet engine refuses the control channel, and fallback is off.
    EXPECT_EQ(
        sender_->sendNotifyByName(quiet->getLocalIpAndPort(), {"refused", "x"}),
        ERR_ENDPOINT);
    // Its own notifications use TCP.
    ASSERT_EQ(
        quiet->sendNotifyByName(sender_->getLocalIpAndPort(), {"quiet", "tcp"}),
        0);
    std::vector<Notify> got;
    ASSERT_TRUE(waitForNotifies(*sender_, 1, got));
    ASSERT_EQ(got.size(), 1u);
    EXPECT_EQ(got[0].name, "quiet");
}

// Two engines in one process, one configured with notifications on and one
// with them off. Both disallow the TCP fallback.
TEST_F(NativeNotifyTest, ConfigNotifyOnOffPerEngine) {
    auto on = makeConfiguredEngine("127.0.0.1:0", [](TransferEngineConfig &c) {
        c.rdma_notify_enabled = true;
        c.rdma_notify_oob_fallback = false;
    });
    auto off = makeConfiguredEngine("127.0.0.1:0", [](TransferEngineConfig &c) {
        c.rdma_notify_enabled = false;
        c.rdma_notify_oob_fallback = false;
    });
    ASSERT_NE(on, nullptr);
    ASSERT_NE(off, nullptr);
    EXPECT_TRUE(RdmaNotificationTestPeer::hasNativeService(*on));
    EXPECT_FALSE(RdmaNotificationTestPeer::hasNativeService(*off));
    // With the fallback off, only the native channel can deliver this one.
    ASSERT_EQ(on->sendNotifyByName(receiver_name_, {"on", "rdma"}), 0);
    std::vector<Notify> got;
    ASSERT_TRUE(waitForNotifies(*receiver_, 1, got));
    ASSERT_EQ(got.size(), 1u);
    EXPECT_EQ(got[0].name, "on");
    // TCP is the selected path of the engine with notifications off, so its
    // disabled fallback does not apply.
    ASSERT_EQ(off->sendNotifyByName(receiver_name_, {"off", "tcp"}), 0);
    ASSERT_TRUE(waitForNotifies(*receiver_, 1, got));
    ASSERT_EQ(got.size(), 1u);
    EXPECT_EQ(got[0].name, "off");
    // The engine with notifications off has no channel to deliver to, and
    // the sender may not fall back.
    EXPECT_EQ(on->sendNotifyByName(off->getLocalIpAndPort(), {"x", "y"}),
              ERR_NOT_IMPLEMENTED);
}

TEST_F(NativeNotifyTest, ConfigNotifyOnOffPerEngineTwosided) {
    sender_.reset();
    receiver_.reset();
    setenv("MC_USE_RDMA_TWOSIDED", "1", 1);
    loadGlobalConfig(globalConfig());
    auto on = makeConfiguredEngine("127.0.0.1:0", [](TransferEngineConfig &c) {
        c.rdma_notify_enabled = true;
        c.rdma_notify_oob_fallback = false;
    });
    auto on2 = makeConfiguredEngine("127.0.0.1:0", [](TransferEngineConfig &c) {
        c.rdma_notify_enabled = true;
        c.rdma_notify_oob_fallback = false;
    });
    auto off = makeConfiguredEngine("127.0.0.1:0", [](TransferEngineConfig &c) {
        c.rdma_notify_enabled = false;
        c.rdma_notify_oob_fallback = false;
    });
    ASSERT_NE(on, nullptr);
    ASSERT_NE(on2, nullptr);
    ASSERT_NE(off, nullptr);
    ASSERT_NE(on->getTransport("rdma_twosided"), nullptr);
    ASSERT_NE(off->getTransport("rdma_twosided"), nullptr);
    // Two engines with notifications on use the control channel.
    ASSERT_EQ(on2->sendNotifyByName(on->getLocalIpAndPort(), {"ctrl", "x"}), 0);
    std::vector<Notify> got;
    ASSERT_TRUE(waitForNotifies(*on, 1, got));
    ASSERT_EQ(got.size(), 1u);
    EXPECT_EQ(got[0].name, "ctrl");
    // The engine with notifications off refuses the control channel, and the
    // sender may not fall back.
    EXPECT_EQ(on->sendNotifyByName(off->getLocalIpAndPort(), {"refused", "x"}),
              ERR_ENDPOINT);
    // Its own notifications use TCP.
    ASSERT_EQ(off->sendNotifyByName(on->getLocalIpAndPort(), {"off", "tcp"}),
              0);
    ASSERT_TRUE(waitForNotifies(*on, 1, got));
    ASSERT_EQ(got.size(), 1u);
    EXPECT_EQ(got[0].name, "off");
}

TEST_F(NativeNotifyTest, TwosidedKeepsItsOwnNotificationService) {
    sender_.reset();
    receiver_.reset();
    setenv("MC_USE_RDMA_TWOSIDED", "1", 1);
    loadGlobalConfig(globalConfig());
    sender_ = makeEngine("127.0.0.1:0");
    receiver_ = makeEngine("127.0.0.1:0");
    ASSERT_NE(sender_, nullptr);
    ASSERT_NE(receiver_, nullptr);
    ASSERT_NE(sender_->getTransport("rdma_twosided"), nullptr);
    ASSERT_NE(receiver_->getTransport("rdma_twosided"), nullptr);
    EXPECT_FALSE(RdmaNotificationTestPeer::hasNativeService(*sender_));
    EXPECT_FALSE(RdmaNotificationTestPeer::hasNativeService(*receiver_));
    ASSERT_EQ(sender_->sendNotifyByName(receiver_->getLocalIpAndPort(),
                                        {"twosided", "ctrl"}),
              0);
    std::vector<Notify> got;
    ASSERT_TRUE(waitForNotifies(*receiver_, 1, got));
    ASSERT_EQ(got.size(), 1u);
    EXPECT_EQ(got[0].notify_msg, "ctrl");
}

TEST_F(NativeNotifyTest, WorkersPollWithoutNotificationChannel) {
    for (const char *twosided : {"0", "1"}) {
        sender_.reset();
        receiver_.reset();
        setenv("MC_USE_RDMA_TWOSIDED", twosided, 1);
        loadGlobalConfig(globalConfig());
        failNotifyChannel(true);
        sender_ = makeEngine("127.0.0.1:0");
        receiver_ = makeEngine("127.0.0.1:0");
        failNotifyChannel(false);
        // Counted per transport: channels that failed for rdma must not
        // stand in for rdma_twosided.
        const int failed = failed_notify_channels.exchange(0);
        if (!failed && twosided == std::string("0"))
            GTEST_SKIP() << "ibv_create_comp_channel is not wrapped here";
        ASSERT_GT(failed, 0);
        ASSERT_NE(sender_, nullptr);
        ASSERT_NE(receiver_, nullptr);
        ASSERT_EQ(sender_->sendNotifyByName(receiver_->getLocalIpAndPort(),
                                            {"poll", twosided}),
                  0);
        std::vector<Notify> got;
        ASSERT_TRUE(waitForNotifies(*receiver_, 1, got));
        EXPECT_EQ(got[0].notify_msg, twosided);
    }
}

TEST_F(NativeNotifyTest, FullSlotRoundTrip) {
    Notify message{"binary",
                   std::string(kSlotBytes - kHeaderBytes - 6, '\xff')};
    ASSERT_EQ(sender_->sendNotifyByName(receiver_name_, message), 0);
    std::vector<Notify> got;
    ASSERT_TRUE(waitForNotifies(*receiver_, 1, got));
    ASSERT_EQ(got.size(), 1u);
    EXPECT_EQ(got[0].name, message.name);
    EXPECT_EQ(got[0].notify_msg, message.notify_msg);
}

TEST_F(NativeNotifyTest, IdleWorkerSleeps) {
    ASSERT_EQ(sender_->sendNotifyByName(receiver_name_, {"setup", "x"}), 0);
    std::vector<Notify> got;
    ASSERT_TRUE(waitForNotifies(*receiver_, 1, got));
    // Two workers polling every 10 us switch over 2,000 times in a window.
    EXPECT_LT(fewestSwitchesPer100Ms(50), 50);
}

TEST_F(NativeNotifyTest, CompletionWakesSleepingWorker) {
    // The worker sleeps 100 ms after a completion, and its wait times out
    // every 100 ms. A worker woken only by that timeout delivers after 50 ms
    // on average.
    std::vector<std::chrono::steady_clock::duration> delays;
    std::vector<Notify> got;
    for (int i = 0; i < 9; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(150));
        const auto start = std::chrono::steady_clock::now();
        ASSERT_EQ(sender_->sendNotifyByName(receiver_name_, {"wake", "x"}), 0);
        ASSERT_TRUE(waitForNotifies(*receiver_, 1, got));
        delays.push_back(std::chrono::steady_clock::now() - start);
    }
    std::sort(delays.begin(), delays.end());
    EXPECT_LT(delays[delays.size() / 2], std::chrono::milliseconds(20));
}

TEST_F(NativeNotifyTest, SleepingWorkerStopsBeforeItsWaitTimesOut) {
    std::vector<Notify> got;
    ASSERT_EQ(sender_->sendNotifyByName(receiver_name_, {"setup", "x"}), 0);
    ASSERT_TRUE(waitForNotifies(*receiver_, 1, got));
    // Both workers handle a completion of the next notification, poll for
    // 100 ms and then wait up to 100 ms, so a wait that times out ends over
    // 200 ms after `sent`.
    const auto sent = std::chrono::steady_clock::now();
    ASSERT_EQ(sender_->sendNotifyByName(receiver_name_, {"stop", "x"}), 0);
    ASSERT_TRUE(waitForNotifies(*receiver_, 1, got));
    // Both go to sleep 100 ms after that completion.
    std::this_thread::sleep_for(std::chrono::milliseconds(120));
    if (std::chrono::steady_clock::now() - sent >
        std::chrono::milliseconds(170))
        GTEST_SKIP() << "test thread ran too late to tell a wakeup from the "
                        "wait timing out";
    RdmaNotificationTestPeer::pauseNotifications(*sender_);
    RdmaNotificationTestPeer::pauseNotifications(*receiver_);
    EXPECT_LT(std::chrono::steady_clock::now() - sent,
              std::chrono::milliseconds(200));
}

TEST_F(NativeNotifyTest, ConcurrentBurstReusesSlotsWithoutDuplicates) {
    constexpr int kThreads = 6, kPerThread = 256;
    std::atomic<int> errors{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t)
        threads.emplace_back([&, t] {
            for (int n = 0; n < kPerThread; ++n) {
                auto id = std::to_string(t * kPerThread + n);
                if (sender_->sendNotifyByName(receiver_name_,
                                              {id, id + std::string(200, 'x')}))
                    ++errors;
            }
        });
    for (auto &thread : threads) thread.join();
    ASSERT_EQ(errors.load(), 0);
    std::vector<Notify> got;
    ASSERT_TRUE(waitForNotifies(*receiver_, kThreads * kPerThread, got));
    ASSERT_EQ(got.size(), kThreads * kPerThread);
    std::unordered_set<std::string> unique;
    for (const auto &msg : got) {
        EXPECT_EQ(msg.notify_msg, msg.name + std::string(200, 'x'));
        EXPECT_TRUE(unique.insert(msg.name).second);
    }
}

TEST_F(NativeNotifyTest, SimultaneousFirstSendInBothDirections) {
    std::atomic<int> started{0}, errors{0};
    auto send = [&](TransferEngine &engine, const std::string &peer) {
        ++started;
        while (started.load() != 2) std::this_thread::yield();
        for (int i = 0; i < 256; ++i)
            if (engine.sendNotifyByName(peer,
                                        {"bidirectional", std::to_string(i)}))
                ++errors;
    };
    std::thread a(send, std::ref(*sender_), std::cref(receiver_name_));
    std::thread b(send, std::ref(*receiver_), std::cref(sender_name_));
    a.join();
    b.join();
    ASSERT_EQ(errors.load(), 0);
    for (auto *engine : {sender_.get(), receiver_.get()}) {
        std::vector<Notify> got;
        ASSERT_TRUE(waitForNotifies(*engine, 256, got));
        ASSERT_EQ(got.size(), 256u);
        for (int i = 0; i < 256; ++i)
            EXPECT_EQ(got[i].notify_msg, std::to_string(i));
    }
}

TEST_F(NativeNotifyTest, LoopbackDoesNotDeadlock) {
    for (int i = 0; i < 128; ++i)
        ASSERT_EQ(sender_->sendNotifyByName(sender_name_,
                                            {"self", std::to_string(i)}),
                  0);
    std::vector<Notify> got;
    ASSERT_TRUE(waitForNotifies(*sender_, 128, got));
    ASSERT_EQ(got.size(), 128u);
}

TEST_F(NativeNotifyTest, DisabledPeerFallsBackOnlyWhenAllowed) {
    receiver_.reset();
    receiver_ = makeConfiguredEngine(
        "127.0.0.1:0",
        [](TransferEngineConfig &c) { c.rdma_notify_enabled = false; });
    ASSERT_NE(receiver_, nullptr);
    receiver_name_ = receiver_->getLocalIpAndPort();
    // sender_ disallows the fallback (MC_RDMA_NOTIFY_OOB_FALLBACK=0).
    EXPECT_EQ(sender_->sendNotifyByName(receiver_name_, {"strict", "x"}),
              ERR_NOT_IMPLEMENTED);
    std::vector<Notify> got;
    receiver_->getNotifies(got);
    EXPECT_TRUE(got.empty());
    auto lenient = makeConfiguredEngine(
        "127.0.0.1:0",
        [](TransferEngineConfig &c) { c.rdma_notify_oob_fallback = true; });
    ASSERT_NE(lenient, nullptr);
    ASSERT_EQ(lenient->sendNotifyByName(receiver_name_, {"fallback", "tcp"}),
              0);
    ASSERT_TRUE(waitForNotifies(*receiver_, 1, got));
    ASSERT_EQ(got.size(), 1u);
    EXPECT_EQ(got[0].name, "fallback");
}

TEST_F(NativeNotifyTest, OversizedPayloadFallsBackOnlyWhenAllowed) {
    Notify large{"large", std::string(kSlotBytes, 'x')};
    // sender_ disallows the fallback (MC_RDMA_NOTIFY_OOB_FALLBACK=0).
    EXPECT_EQ(sender_->sendNotifyByName(receiver_name_, large),
              ERR_NOT_IMPLEMENTED);
    auto lenient = makeConfiguredEngine(
        "127.0.0.1:0",
        [](TransferEngineConfig &c) { c.rdma_notify_oob_fallback = true; });
    ASSERT_NE(lenient, nullptr);
    ASSERT_EQ(lenient->sendNotifyByName(receiver_name_, large), 0);
    std::vector<Notify> got;
    ASSERT_TRUE(waitForNotifies(*receiver_, 1, got));
    ASSERT_EQ(got.size(), 1u);
    EXPECT_EQ(got[0].notify_msg, large.notify_msg);
}

// P2PHANDSHAKE init always allocates a new TCP port, even if the caller passes
// the old port. Retire the endpoint while preserving the RPC listener/context
// so these tests exercise fresh data and notification QPs for the same peer
// identity.
TEST_F(NativeNotifyTest, SenderEndpointRestartReusesIdentity) {
    ASSERT_EQ(sender_->sendNotifyByName(receiver_name_, {"before", "x"}), 0);
    std::vector<Notify> got;
    ASSERT_TRUE(waitForNotifies(*receiver_, 1, got));
    RdmaNotificationTestPeer::restart(*sender_);
    ASSERT_EQ(sender_->getLocalIpAndPort(), sender_name_);
    ASSERT_EQ(sender_->sendNotifyByName(receiver_name_, {"after", "y"}), 0);
    ASSERT_TRUE(waitForNotifies(*receiver_, 1, got));
    ASSERT_EQ(got.size(), 1u);
    EXPECT_EQ(got[0].name, "after");
}

TEST_F(NativeNotifyTest, ReceiverEndpointRestartReportsFailureThenReconnects) {
    ASSERT_EQ(sender_->sendNotifyByName(receiver_name_, {"before", "x"}), 0);
    std::vector<Notify> got;
    ASSERT_TRUE(waitForNotifies(*receiver_, 1, got));
    RdmaNotificationTestPeer::stop(*receiver_);
    bool failed = false;
    for (int i = 0; i < 100 && !failed; ++i) {
        failed =
            sender_->sendNotifyByName(receiver_name_, {"lost-peer", "x"}) != 0;
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_TRUE(failed);
    RdmaNotificationTestPeer::restart(*receiver_);
    ASSERT_EQ(receiver_->getLocalIpAndPort(), receiver_name_);
    int ret = ERR_ENDPOINT;
    auto deadline =
        std::chrono::steady_clock::now() +
        std::chrono::milliseconds(globalConfig().conn_pause_ttl_ms + 3000);
    do {
        ret = sender_->sendNotifyByName(receiver_name_, {"after", "y"});
        if (!ret) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    } while (std::chrono::steady_clock::now() < deadline);
    ASSERT_EQ(ret, 0);
    ASSERT_TRUE(waitForNotifies(*receiver_, 1, got));
    ASSERT_EQ(got.size(), 1u);
    EXPECT_EQ(got[0].name, "after");
}

TEST_F(NativeNotifyTest, ConcurrentUnreachablePeerIsBounded) {
    auto start = std::chrono::steady_clock::now();
    std::atomic<int> failures{0};
    std::vector<std::thread> threads;
    for (int i = 0; i < 8; ++i)
        threads.emplace_back([&] {
            if (sender_->sendNotifyByName("127.0.0.1:19998", {"missing", "x"}))
                ++failures;
        });
    for (auto &thread : threads) thread.join();
    EXPECT_EQ(failures.load(), 8);
    EXPECT_LT(std::chrono::steady_clock::now() - start,
              std::chrono::seconds(15));
}

TEST_F(NativeNotifyTest, SharedCqRoutesConcurrentPeers) {
    auto context = RdmaNotificationTestPeer::transport(*receiver_)
                       ->getContextList()
                       .front();
    // The CQ exists before the first peer and stays fixed as peers connect.
    auto *cq = RdmaContextTestPeer::cq(*context);
    ASSERT_NE(cq, nullptr);
    ASSERT_GE(cq->cqe, globalConfig().max_cqe);
    const int capacity = cq->cqe;
    auto second = makeEngine("127.0.0.1:0");
    auto third = makeEngine("127.0.0.1:0");
    ASSERT_NE(second, nullptr);
    ASSERT_NE(third, nullptr);
    std::vector<TransferEngine *> peers{sender_.get(), second.get(),
                                        third.get()};
    std::vector<std::shared_ptr<RdmaEndPoint>> endpoints;
    for (auto *peer : peers) {
        ASSERT_EQ(peer->sendNotifyByName(receiver_name_, {"setup", "x"}), 0);
        endpoints.push_back(RdmaNotificationTestPeer::endpoint(
            *receiver_, peer->getLocalIpAndPort()));
        ASSERT_NE(endpoints.back(), nullptr);
    }
    std::vector<Notify> got;
    ASSERT_TRUE(waitForNotifies(*receiver_, peers.size(), got));
    EXPECT_EQ(cq->cqe, capacity);
    for (const auto &endpoint : endpoints)
        EXPECT_EQ(RdmaNotificationTestPeer::cq(*endpoint), cq);
    auto outgoing =
        RdmaNotificationTestPeer::endpoint(*sender_, receiver_name_);
    ASSERT_NE(outgoing, nullptr);
    EXPECT_NE(RdmaNotificationTestPeer::cq(*outgoing), cq);
    constexpr size_t kMessages = 512;
    std::atomic<int> errors{0};
    std::vector<std::thread> threads;
    for (size_t p = 0; p < peers.size(); ++p)
        threads.emplace_back([&, p] {
            for (size_t i = 0; i < kMessages; ++i) {
                auto id = std::to_string(p) + ":" + std::to_string(i);
                if (peers[p]->sendNotifyByName(receiver_name_, {id, id}))
                    ++errors;
            }
        });
    for (auto &thread : threads) thread.join();
    ASSERT_EQ(errors.load(), 0);
    ASSERT_TRUE(waitForNotifies(*receiver_, peers.size() * kMessages, got));
    ASSERT_EQ(got.size(), peers.size() * kMessages);
    std::unordered_set<std::string> ids;
    for (const auto &message : got) {
        EXPECT_EQ(message.name, message.notify_msg);
        EXPECT_TRUE(ids.insert(message.name).second);
    }
    // Retiring one QP must not destroy its siblings' CQ or poison their sends.
    context->deleteEndpointByPtr(endpoints.front().get());
    context->reclaimEndpoints();
    for (size_t p = 1; p < peers.size(); ++p) {
        EXPECT_EQ(RdmaNotificationTestPeer::cq(*endpoints[p]), cq);
        ASSERT_EQ(
            peers[p]->sendNotifyByName(receiver_name_, {"survivor", "ok"}), 0);
    }
    ASSERT_TRUE(waitForNotifies(*receiver_, peers.size() - 1, got));
    EXPECT_EQ(got.size(), peers.size() - 1);
}
