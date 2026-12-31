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

// The notification workers of rdma and rdma_twosided sleep in poll() on a
// completion channel while their CQs are idle. These tests run both worker
// loops on fake CQs and script the channel's events and poll() via linker
// wrapping, so no RDMA device is needed. They wait on what the fakes observe,
// never on elapsed time; the deadlines only bound a failing run.

#include <gtest/gtest.h>

#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

#include <infiniband/verbs.h>
#include <poll.h>
#include <sys/eventfd.h>
#include <unistd.h>

#include "transport/rdma_transport/rdma_context.h"
#include "transport/rdma_transport/rdma_transport.h"
#include "transport/rdma_twosided/ctrl_channel.h"
#include "transport/rdma_twosided/rdma_twosided_transport.h"

#if defined(__has_feature)
#define MC_HAS_FEATURE(x) __has_feature(x)
#else
#define MC_HAS_FEATURE(x) 0
#endif
#if defined(__SANITIZE_ADDRESS__) || MC_HAS_FEATURE(address_sanitizer) || \
    MC_HAS_FEATURE(leak_sanitizer)
#include <sanitizer/lsan_interface.h>
#define MC_LSAN_IGNORE_OBJECT(p) __lsan_ignore_object(p)
#else
#define MC_LSAN_IGNORE_OBJECT(p) ((void)(p))
#endif

using namespace mooncake;

namespace {

// A CQ of the fake device. As in the kernel, an armed CQ raises one event on
// the completion channel for its next completion and is then unarmed.
struct FakeCq : ibv_cq {
    bool armed = false;
    int queued = 0;  // SEND completions not polled yet
    int polls = 0;   // ibv_poll_cq() calls
};

struct Script {
    std::mutex mutex;
    std::condition_variable changed;

    // The completion channel: its fd is readable while `events` is not empty.
    int channel_fd = -1;
    std::deque<FakeCq *> events;
    // Runs in the first ibv_get_cq_event(), before it reads an event.
    std::function<void()> before_first_ack;
    int get_event_calls = 0;

    // The next `poll_failures` calls of poll() fail with `poll_errno`.
    int poll_errno = 0;
    int poll_failures = 0;
    int poll_calls = 0;
    // Whether `watched` was armed when the worker first called poll().
    const FakeCq *watched = nullptr;
    bool armed_at_first_poll = false;

    void raiseEvent(FakeCq &cq) {
        cq.armed = false;
        events.push_back(&cq);
        const uint64_t one = 1;
        EXPECT_EQ(write(channel_fd, &one, sizeof(one)), sizeof(one));
    }

    template <typename Predicate>
    bool waitFor(Predicate reached) {
        std::unique_lock<std::mutex> lock(mutex);
        return changed.wait_for(lock, std::chrono::seconds(10), reached);
    }
};

Script *g_script = nullptr;

int pollFakeCq(ibv_cq *cq, int, ibv_wc *wc) {
    auto &fake = *static_cast<FakeCq *>(cq);
    std::lock_guard<std::mutex> lock(g_script->mutex);
    ++fake.polls;
    g_script->changed.notify_all();
    if (!fake.queued) return 0;
    --fake.queued;
    *wc = {};
    wc->status = IBV_WC_SUCCESS;
    wc->opcode = IBV_WC_SEND;
    return 1;
}

int armFakeCq(ibv_cq *cq, int) {
    std::lock_guard<std::mutex> lock(g_script->mutex);
    static_cast<FakeCq *>(cq)->armed = true;
    return 0;
}

}  // namespace

extern "C" int __wrap_ibv_get_cq_event(ibv_comp_channel *, ibv_cq **cq,
                                       void **cq_context) {
    std::function<void()> before_first_ack;
    {
        std::lock_guard<std::mutex> lock(g_script->mutex);
        if (g_script->get_event_calls++ == 0)
            before_first_ack.swap(g_script->before_first_ack);
    }
    // Outside the lock: it publishes a channel, which takes the transport's.
    if (before_first_ack) before_first_ack();
    std::lock_guard<std::mutex> lock(g_script->mutex);
    uint64_t one = 0;
    if (g_script->events.empty() ||
        read(g_script->channel_fd, &one, sizeof(one)) != sizeof(one)) {
        errno = EAGAIN;
        return -1;
    }
    *cq = g_script->events.front();
    *cq_context = nullptr;
    g_script->events.pop_front();
    return 0;
}

extern "C" void __wrap_ibv_ack_cq_events(ibv_cq *, unsigned int) {}

extern "C" int __real_poll(pollfd *fds, nfds_t count, int timeout_ms);
extern "C" int __wrap_poll(pollfd *fds, nfds_t count, int timeout_ms) {
    if (g_script) {
        std::lock_guard<std::mutex> lock(g_script->mutex);
        if (g_script->poll_calls++ == 0 && g_script->watched)
            g_script->armed_at_first_poll = g_script->watched->armed;
        g_script->changed.notify_all();
        if (g_script->poll_failures > 0) {
            --g_script->poll_failures;
            errno = g_script->poll_errno;
            return -1;
        }
    }
    return __real_poll(fds, count, timeout_ms);
}

// With _FORTIFY_SOURCE, which Ubuntu's GCC turns on when optimizing, the
// worker's poll() can compile to this call instead.
extern "C" int __wrap___poll_chk(pollfd *fds, nfds_t count, int timeout_ms,
                                 size_t) {
    return __wrap_poll(fds, count, timeout_ms);
}

namespace mooncake {

class RdmaTransportTestPeer {
   public:
    static void addContext(RdmaTransport &transport,
                           std::shared_ptr<RdmaContext> context) {
        transport.context_list_.push_back(std::move(context));
    }
    // What install() does for the worker.
    static void startNotifyWorker(RdmaTransport &transport) {
        transport.notify_wakeup_fd_ = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
        transport.notify_running_.store(true, std::memory_order_release);
        transport.notify_worker_ =
            std::thread(&RdmaTransport::notifyWorkerThread, &transport);
    }
    static void stopNotifyWorker(RdmaTransport &transport) {
        transport.stopNotifyWorker();
    }
};

class RdmaContextTestPeer {
   public:
    static void bindNotifyChannel(RdmaContext &context,
                                  ibv_comp_channel *channel) {
        context.notify_channel_ = channel;
    }
    static void bindNotifyCq(RdmaContext &context, ibv_cq *cq) {
        context.native_notify_enabled_ = true;
        context.notify_cq_ = cq;
    }
};

class CtrlChannelTestPeer {
   public:
    static void bindCq(CtrlChannel &channel, ibv_cq *cq) { channel.cq_ = cq; }
};

class RdmaTwoSidedTransportTestPeer {
   public:
    static void publish(RdmaTwoSidedTransport &transport,
                        std::shared_ptr<CtrlChannel> channel) {
        std::lock_guard<std::mutex> lock(transport.ctrl_mutex_);
        transport.ctrl_channels_[channel->peerServerName()] =
            std::move(channel);
    }
    // What install() does for the worker.
    static void startCtrlWorker(RdmaTwoSidedTransport &transport) {
        transport.ctrl_wakeup_fd_ = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
        transport.startCtrlWorker();
    }
    static void stopCtrlWorker(RdmaTwoSidedTransport &transport) {
        transport.stopCtrlWorker();
    }
};

}  // namespace mooncake

namespace {

class NotifyWaitTest : public ::testing::Test {
   protected:
    void SetUp() override {
        script_.channel_fd = eventfd(0, EFD_NONBLOCK | EFD_SEMAPHORE);
        ASSERT_GE(script_.channel_fd, 0);
        verbs_.ops.poll_cq = pollFakeCq;
        verbs_.ops.req_notify_cq = armFakeCq;
        channel_.context = &verbs_;
        channel_.fd = script_.channel_fd;
        cq_.context = &verbs_;
        new_cq_.context = &verbs_;
        g_script = &script_;
    }

    void TearDown() override {
        if (twosided_)
            RdmaTwoSidedTransportTestPeer::stopCtrlWorker(*twosided_);
        else if (transport_)
            RdmaTransportTestPeer::stopNotifyWorker(*transport_);
        g_script = nullptr;
        close(script_.channel_fd);
    }

    // The transport is leaked on purpose: ~RdmaTransport dereferences
    // metadata_, which is null until install(), and the context and channels
    // it owns point at this fixture's fakes. Same as rdma_endpoint_state_test.
    void createTransport(bool twosided) {
        if (twosided) twosided_ = new RdmaTwoSidedTransport();
        transport_ = twosided ? twosided_ : new RdmaTransport();
        MC_LSAN_IGNORE_OBJECT(transport_);
        context_ = std::make_shared<RdmaContext>(*transport_, "unused");
        RdmaContextTestPeer::bindNotifyChannel(*context_, &channel_);
        RdmaTransportTestPeer::addContext(*transport_, context_);
    }

    void publishCtrlChannel(const std::string &peer, FakeCq &cq) {
        auto channel =
            std::make_shared<CtrlChannel>(*twosided_, *context_, peer,
                                          /*active=*/true);
        CtrlChannelTestPeer::bindCq(*channel, &cq);
        RdmaTwoSidedTransportTestPeer::publish(*twosided_, std::move(channel));
    }

    // Makes cq_ the worker's only CQ.
    void bindCq() {
        if (twosided_)
            publishCtrlChannel("peer", cq_);
        else
            RdmaContextTestPeer::bindNotifyCq(*context_, &cq_);
    }

    void startWorker() {
        if (twosided_)
            RdmaTwoSidedTransportTestPeer::startCtrlWorker(*twosided_);
        else
            RdmaTransportTestPeer::startNotifyWorker(*transport_);
    }

    Script script_;
    ibv_context verbs_{};
    ibv_comp_channel channel_{};
    FakeCq cq_{};
    FakeCq new_cq_{};
    RdmaTransport *transport_ = nullptr;
    RdmaTwoSidedTransport *twosided_ = nullptr;
    std::shared_ptr<RdmaContext> context_;
};

// A CtrlChannel can be published, send, and have a full send queue's sender
// poll that completion itself, all between the worker listing the channels
// and acknowledging the channel's events. The acknowledgement then takes the
// only event the new CQ was armed for, and the next scan finds the CQ empty.
// The worker has to arm it again before it sleeps, or the next completion
// waits for the poll() timeout.
TEST_F(NotifyWaitTest, CtrlChannelPublishedBeforeAckIsArmedBeforeWait) {
    script_.watched = &new_cq_;
    script_.before_first_ack = [this] {
        publishCtrlChannel("new-peer", new_cq_);
        std::lock_guard<std::mutex> lock(script_.mutex);
        script_.raiseEvent(new_cq_);
    };
    createTransport(/*twosided=*/true);
    startWorker();

    ASSERT_TRUE(script_.waitFor([&] { return script_.poll_calls > 0; }));
    {
        std::lock_guard<std::mutex> lock(script_.mutex);
        ASSERT_TRUE(script_.armed_at_first_poll)
            << "the worker went to sleep with the new CQ unarmed";
        // The next completion therefore raises an event, which ends the wait.
        ASSERT_TRUE(new_cq_.armed);
        new_cq_.queued = 1;
        script_.raiseEvent(new_cq_);
    }
    EXPECT_TRUE(script_.waitFor([&] { return new_cq_.queued == 0; }));
}

// Both workers: false is rdma, true is rdma_twosided.
class NotifyWaitErrorTest : public NotifyWaitTest,
                            public ::testing::WithParamInterface<bool> {
   protected:
    void SetUp() override {
        NotifyWaitTest::SetUp();
        createTransport(GetParam());
        bindCq();
    }
};

// When poll() keeps failing, the worker returns to its polling loop for good;
// calling poll() again would spin without a sleep.
TEST_P(NotifyWaitErrorTest, PollFailureFallsBackToPolling) {
    script_.poll_errno = ENOMEM;
    script_.poll_failures = 1 << 30;
    startWorker();

    ASSERT_TRUE(script_.waitFor([&] { return script_.poll_calls > 0; }));
    // A worker that still waits for events calls poll() on every second scan.
    int scans = 0;
    {
        std::lock_guard<std::mutex> lock(script_.mutex);
        scans = cq_.polls;
    }
    ASSERT_TRUE(script_.waitFor([&] { return cq_.polls >= scans + 3; }));
    std::lock_guard<std::mutex> lock(script_.mutex);
    EXPECT_EQ(script_.poll_calls, 1);
}

// A signal ends one wait, not event waiting.
TEST_P(NotifyWaitErrorTest, InterruptedWaitKeepsEventMode) {
    script_.poll_errno = EINTR;
    script_.poll_failures = 1;
    startWorker();

    EXPECT_TRUE(script_.waitFor([&] { return script_.poll_calls >= 2; }));
}

INSTANTIATE_TEST_SUITE_P(Workers, NotifyWaitErrorTest, ::testing::Bool(),
                         [](const auto &info) {
                             return info.param ? "Twosided" : "Rdma";
                         });

}  // namespace
