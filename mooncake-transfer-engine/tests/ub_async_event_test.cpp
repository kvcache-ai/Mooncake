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

// Async-event recovery of the classic UB transport (#6272), run against the
// mock URMA:
//  * a context disabled by an async event is re-enabled by the monitor only
//    when the reason no longer holds (PORT_DOWN: the port is active again;
//    DEV_FATAL / JFC_ERR / EID_CHANGE: an explicit PORT_ACTIVE event);
//  * every event queued behind one wake-up of the edge-triggered async fd
//    is read and acknowledged.

#include <gtest/gtest.h>

#include <chrono>
#include <functional>
#include <initializer_list>
#include <memory>
#include <thread>
#include <vector>

#include "config.h"
#include "transfer_metadata.h"
#include "transport/kunpeng_transport/ub_transport.h"
#include "transport/kunpeng_transport/urma/urma_endpoint.h"

extern "C" {
void mock_urma_inject_async_events(const int* types, int count, int wakeups);
int mock_urma_acked_async_events();
void mock_urma_set_port_state(int state);
int mock_urma_query_device_count();
}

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

constexpr auto kWaitTimeout = std::chrono::seconds(10);

bool waitFor(const std::function<bool()>& pred) {
    auto deadline = std::chrono::steady_clock::now() + kWaitTimeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return pred();
}

void inject(std::initializer_list<int> types, int wakeups) {
    std::vector<int> list(types);
    mock_urma_inject_async_events(list.data(), static_cast<int>(list.size()),
                                  wakeups);
}

class TestableUrmaContext : public UrmaContext {
   public:
    using UrmaContext::UrmaContext;
    // Stops the monitor and transfer workers so a test can drive event
    // handling and the monitor tick from its own thread.
    void stopWorkers() { worker_pool_.reset(); }
};

class UbAsyncEventTest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() { ASSERT_TRUE(UrmaContext::init()); }
    static void TearDownTestSuite() { UrmaContext::uninit(); }

    void SetUp() override {
        mock_urma_set_port_state(URMA_PORT_ACTIVE);
        transport_ = std::make_unique<UbTransport>();
        // ~UbTransport removes the local segment from the metadata.
        UbTransportTestPeer::bindMetadata(
            *transport_, std::make_shared<TransferMetadata>(P2PHANDSHAKE),
            "ub-async-event-test:1234");
        context_ = std::make_unique<TestableUrmaContext>(
            *transport_, "mock_urma_device", 16);
        ASSERT_EQ(context_->doConstruct(globalConfig()), 0);
        ASSERT_TRUE(context_->active());
    }

    void TearDown() override {
        context_.reset();
        transport_.reset();
        mock_urma_set_port_state(URMA_PORT_ACTIVE);
    }

    std::unique_ptr<UbTransport> transport_;
    std::unique_ptr<TestableUrmaContext> context_;
};

TEST_F(UbAsyncEventTest, PortDownStaysDisabledUntilPortIsActive) {
    context_->stopWorkers();
    mock_urma_set_port_state(URMA_PORT_DOWN);
    inject({URMA_EVENT_PORT_DOWN}, 1);
    context_->doProcessContextEvents();
    ASSERT_FALSE(context_->active());

    context_->reactivateIfRecovered();
    EXPECT_FALSE(context_->active()) << "re-enabled with the port still down";

    // No PORT_ACTIVE event: the port query is the fallback.
    mock_urma_set_port_state(URMA_PORT_ACTIVE);
    context_->reactivateIfRecovered();
    EXPECT_TRUE(context_->active());
}

TEST_F(UbAsyncEventTest, FatalEventsWaitForPortActiveEvent) {
    context_->stopWorkers();
    for (int type :
         {URMA_EVENT_DEV_FATAL, URMA_EVENT_JFC_ERR, URMA_EVENT_EID_CHANGE}) {
        SCOPED_TRACE(type);
        inject({type}, 1);
        context_->doProcessContextEvents();
        ASSERT_FALSE(context_->active());

        // The port stays active after these events.
        context_->reactivateIfRecovered();
        EXPECT_FALSE(context_->active());

        inject({URMA_EVENT_PORT_ACTIVE}, 1);
        context_->doProcessContextEvents();
        EXPECT_TRUE(context_->active());
    }
}

TEST_F(UbAsyncEventTest, PortDownDoesNotDowngradeFatalCause) {
    context_->stopWorkers();
    inject({URMA_EVENT_DEV_FATAL, URMA_EVENT_PORT_DOWN}, 2);
    context_->doProcessContextEvents();
    ASSERT_FALSE(context_->active());

    context_->reactivateIfRecovered();
    EXPECT_FALSE(context_->active());
}

TEST_F(UbAsyncEventTest, HeuristicDisableIsStillLifted) {
    context_->stopWorkers();
    // UbWorkerPool's poll-failure heuristic disables the context without an
    // async event; the monitor tick keeps lifting that.
    context_->set_active(false);
    context_->reactivateIfRecovered();
    EXPECT_TRUE(context_->active());
}

TEST_F(UbAsyncEventTest, DrainsEventsQueuedBehindOneWakeup) {
    context_->stopWorkers();
    int acked = mock_urma_acked_async_events();
    inject({URMA_EVENT_JETTY_LIMIT, URMA_EVENT_PORT_DOWN}, 1);
    context_->doProcessContextEvents();
    EXPECT_EQ(mock_urma_acked_async_events() - acked, 2);
    EXPECT_FALSE(context_->active()) << "PORT_DOWN behind JETTY_LIMIT was "
                                        "not handled";
}

// The two tests below go through the running monitor worker.

TEST_F(UbAsyncEventTest, MonitorDrainsEventsQueuedBehindOneWakeup) {
    int acked = mock_urma_acked_async_events();
    inject({URMA_EVENT_JETTY_LIMIT, URMA_EVENT_JETTY_LIMIT}, 1);
    EXPECT_TRUE(waitFor([&] {
        return mock_urma_acked_async_events() - acked == 2;
    })) << "acked "
        << mock_urma_acked_async_events() - acked << " of 2";
}

TEST_F(UbAsyncEventTest, MonitorKeepsPortDownRailDisabled) {
    mock_urma_set_port_state(URMA_PORT_DOWN);
    inject({URMA_EVENT_PORT_DOWN}, 1);
    ASSERT_TRUE(waitFor([&] { return !context_->active(); }));

    // Each monitor tick queries the port while the context is down on
    // PORT_DOWN. Two more queries mean at least one full tick ran after the
    // event with the port still down.
    int queries = mock_urma_query_device_count();
    ASSERT_TRUE(waitFor([&] {
        return mock_urma_query_device_count() >= queries + 2;
    })) << "the monitor tick did not check the port state";
    EXPECT_FALSE(context_->active()) << "re-enabled with the port still down";

    mock_urma_set_port_state(URMA_PORT_ACTIVE);
    EXPECT_TRUE(waitFor([&] { return context_->active(); }));
}

}  // namespace
}  // namespace mooncake
