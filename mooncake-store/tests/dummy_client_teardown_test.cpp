#include <gtest/gtest.h>

#include <chrono>
#include <future>
#include <thread>

#include "dummy_client.h"

namespace mooncake {

// Own a blocked background reader without depending on RPC reconnect timing.
class DummyClientTeardownTestPeer {
   public:
    static void StartReader(DummyClient& client, void* primary,
                            std::promise<void>& entered,
                            std::promise<void>& stopped,
                            std::shared_future<void> release) {
        client.shm_helper_ = ShmHelper::getInstance();
        client.local_buffer_base_ = primary;
        client.ping_timer_ = client.ping_scheduler_.CreateTimer(
            [&client, &entered, &stopped, release]() {
                entered.set_value();
                while (client.ping_scheduler_.IsRunning()) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                }
                stopped.set_value();
                release.wait();
            });
        client.ping_timer_->Enable();
        client.ping_scheduler_.Start();
    }

    static void StartIdleTimer(DummyClient& client, std::promise<void>& done) {
        client.ping_timer_ =
            client.ping_scheduler_.CreateTimer([&done]() { done.set_value(); });
        client.ping_timer_->Enable();
        client.ping_scheduler_.Start();
    }

    static bool IsRunning(const DummyClient& client) {
        return client.ping_scheduler_.IsRunning();
    }
};

TEST(DummyClientTeardownTest, RetainsPrimaryShmUntilBackgroundReaderExits) {
    using namespace std::chrono_literals;
    DummyClient client;
    auto* helper = ShmHelper::getInstance();
    void* primary = helper->allocate(4096);
    ASSERT_NE(primary, nullptr);
    std::promise<void> entered;
    auto entered_future = entered.get_future();
    std::promise<void> stopped;
    auto stop_seen = stopped.get_future();
    std::promise<void> release;
    DummyClientTeardownTestPeer::StartReader(client, primary, entered, stopped,
                                             release.get_future().share());
    ASSERT_EQ(entered_future.wait_for(5s), std::future_status::ready);

    auto close =
        std::async(std::launch::async, [&] { return client.tearDownAll(); });
    const auto status = stop_seen.wait_for(5s);
    const bool still_mapped = helper->get_shm(primary) != nullptr;
    // Always release the reader, including when the ordering assertion fails.
    release.set_value();
    EXPECT_EQ(close.get(), 0);
    EXPECT_EQ(status, std::future_status::ready);
    EXPECT_TRUE(still_mapped);
    EXPECT_EQ(helper->get_shm(primary), nullptr);
}

TEST(DummyClientTeardownTest, JoinsAnAlreadyStoppedBackgroundThread) {
    using namespace std::chrono_literals;
    DummyClient client;
    std::promise<void> done;
    auto done_future = done.get_future();
    DummyClientTeardownTestPeer::StartIdleTimer(client, done);
    ASSERT_EQ(done_future.wait_for(5s), std::future_status::ready);
    EXPECT_EQ(client.tearDownAll(), 0);
    EXPECT_FALSE(DummyClientTeardownTestPeer::IsRunning(client));
    EXPECT_EQ(client.tearDownAll(), 0);
}

}  // namespace mooncake
