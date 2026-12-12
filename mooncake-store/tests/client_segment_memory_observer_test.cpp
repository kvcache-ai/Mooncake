// Client::AddSegmentMemoryObserver: replays the mounted segments, then
// follows mounts and unmounts until removed.

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <cstdlib>
#include <memory>
#include <string>
#include <tuple>
#include <vector>

#include "client_service.h"
#include "common/network.h"
#include "test_server_helpers.h"

namespace mooncake {
namespace testing {
namespace {

constexpr size_t kSegmentSize = 16 * 1024 * 1024;

using Event = std::tuple<void*, size_t, bool>;

struct Segment {
    std::unique_ptr<void, decltype(&std::free)> memory{
        std::aligned_alloc(4096, kSegmentSize), &std::free};
    void* get() const { return memory.get(); }
};

class ClientSegmentMemoryObserverTest : public ::testing::Test {
   protected:
    void SetUp() override {
        ASSERT_TRUE(master_.Start(InProcMasterConfig{}));
        const std::string endpoint =
            "127.0.0.1:" + std::to_string(getFreeTcpPort());
        auto client = Client::Create(endpoint, "P2PHANDSHAKE", "tcp",
                                     std::nullopt, master_.master_address());
        ASSERT_TRUE(client);
        client_ = *client;
    }

    void TearDown() override {
        client_.reset();
        master_.Stop();
    }

    InProcMaster master_;
    std::shared_ptr<Client> client_;
};

TEST_F(ClientSegmentMemoryObserverTest, ReplaysAndFollowsMountedSegments) {
    Segment first, second, third;
    ASSERT_TRUE(client_->MountSegment(first.get(), kSegmentSize, "tcp"));

    std::vector<Event> events;
    const uint64_t id = client_->AddSegmentMemoryObserver(
        [&events](void* base, size_t size, bool registered) {
            events.emplace_back(base, size, registered);
        });
    // The segment mounted before the observer was added is replayed.
    ASSERT_EQ(events.size(), 1u);
    EXPECT_EQ(events[0], Event(first.get(), kSegmentSize, true));

    ASSERT_TRUE(client_->MountSegment(second.get(), kSegmentSize, "tcp"));
    ASSERT_TRUE(client_->UnmountSegment(first.get(), kSegmentSize));
    ASSERT_EQ(events.size(), 3u);
    EXPECT_EQ(events[1], Event(second.get(), kSegmentSize, true));
    EXPECT_EQ(events[2], Event(first.get(), kSegmentSize, false));

    // A removed observer hears nothing more.
    client_->RemoveSegmentMemoryObserver(id);
    ASSERT_TRUE(client_->MountSegment(third.get(), kSegmentSize, "tcp"));
    ASSERT_TRUE(client_->UnmountSegment(second.get(), kSegmentSize));
    ASSERT_TRUE(client_->UnmountSegment(third.get(), kSegmentSize));
    EXPECT_EQ(events.size(), 3u);
}

// A mount that fails registers nothing, so observers hear nothing.
TEST_F(ClientSegmentMemoryObserverTest, FailedMountIsNotReported) {
    Segment first;
    ASSERT_TRUE(client_->MountSegment(first.get(), kSegmentSize, "tcp"));
    std::vector<Event> events;
    const uint64_t id = client_->AddSegmentMemoryObserver(
        [&events](void* base, size_t size, bool registered) {
            events.emplace_back(base, size, registered);
        });
    ASSERT_EQ(events.size(), 1u);
    // Overlaps the mounted segment.
    EXPECT_FALSE(client_->MountSegment(static_cast<char*>(first.get()) + 4096,
                                       kSegmentSize / 2, "tcp"));
    EXPECT_EQ(events.size(), 1u);
    client_->RemoveSegmentMemoryObserver(id);
    ASSERT_TRUE(client_->UnmountSegment(first.get(), kSegmentSize));
}

}  // namespace
}  // namespace testing
}  // namespace mooncake
