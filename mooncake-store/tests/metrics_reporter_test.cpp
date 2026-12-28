#include "metrics_reporter.h"

#include <chrono>
#include <condition_variable>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>

#include <gtest/gtest.h>

#include "admin_runtime.h"
#include "master_admin_adapter.h"
#include "master_metric_manager.h"
#include "master_service.h"

namespace mooncake::test {
namespace {

using namespace std::chrono_literals;

// Keep the normal adapter for all admin operations except the storage read.
class ControlledUsage : public MasterAdminAdapter {
   public:
    explicit ControlledUsage(MasterService& service, std::string segment)
        : MasterAdminAdapter(service), segment_(std::move(segment)) {}

    TieredStorageUsageSnapshot GetStorageUsageSnapshot() const override {
        std::unique_lock lock(mutex_);
        ++reads_;
        changed_.notify_all();
        if (!changed_.wait_for(lock, 10s, [this] { return released_; })) {
            ADD_FAILURE()
                << "Timed out waiting for the test to release the snapshot";
        }
        TieredStorageUsageSnapshot usage;
        usage.memory.used_bytes = 4096;
        usage.memory.capacity_bytes = 8192;
        usage.memory.segments[segment_] = {4096, 8192};
        return usage;
    }

    bool WaitForReads(int count) {
        std::unique_lock lock(mutex_);
        return changed_.wait_for(lock, 5s,
                                 [this, count] { return reads_ >= count; });
    }

    void Release() {
        std::lock_guard lock(mutex_);
        released_ = true;
        changed_.notify_all();
    }

   private:
    std::string segment_;
    mutable std::mutex mutex_;
    mutable std::condition_variable changed_;
    mutable int reads_ = 0;
    bool released_ = false;
};

TEST(MetricsReporterTest, DeactivationCannotBeOverwrittenByOldSnapshot) {
    MasterService service;
    AdminRuntime runtime;
    MetricsReporter reporter(runtime);
    auto old = std::make_shared<ControlledUsage>(service, "old-term");
    runtime.SetServiceDelegate(old);
    runtime.SetServiceAvailable(true);

    auto refresh =
        std::async(std::launch::async, [&] { reporter.RefreshOnce(); });
    ASSERT_TRUE(old->WaitForReads(1));
    auto demotion = std::async(std::launch::async,
                               [&] { runtime.SetServiceAvailable(false); });
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (runtime.GetActiveService() &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    EXPECT_EQ(runtime.GetActiveService(), nullptr);
    EXPECT_EQ(demotion.wait_for(0s), std::future_status::timeout);
    old->Release();
    refresh.get();
    demotion.get();

    auto& metrics = MasterMetricManager::instance();
    EXPECT_EQ(metrics.get_allocated_mem_size(), 0);
    EXPECT_EQ(metrics.serialize_metrics().find("old-term"), std::string::npos);

    auto next = std::make_shared<ControlledUsage>(service, "new-term");
    next->Release();
    runtime.SetServiceDelegate(next);
    runtime.SetServiceAvailable(true);
    reporter.RefreshOnce();
    EXPECT_EQ(metrics.get_segment_allocated_mem_size("new-term"), 4096);
    EXPECT_EQ(metrics.serialize_metrics().find("old-term"), std::string::npos);
    runtime.SetServiceDelegate(nullptr);
    EXPECT_EQ(metrics.get_allocated_mem_size(), 0);
}

TEST(MetricsReporterTest, DetachDrainsOnlyAfterTheLastRequestReleasesItsTerm) {
    MasterService service;
    AdminRuntime runtime;
    auto adapter = std::make_shared<ControlledUsage>(service, "term");
    auto drained = runtime.SetServiceDelegate(adapter);
    runtime.SetServiceAvailable(true);
    auto request = runtime.GetActiveService();
    ASSERT_NE(request, nullptr);
    runtime.SetServiceDelegate(nullptr);
    EXPECT_EQ(runtime.GetActiveService(), nullptr);
    EXPECT_EQ(drained.wait_for(0s), std::future_status::timeout);
    request.reset();
    EXPECT_EQ(drained.wait_for(5s), std::future_status::ready);
}

TEST(MetricsReporterTest, RequestStopReturnsDuringActiveReadAndJoinDrainsIt) {
    MasterService service;
    AdminRuntime runtime;
    auto usage = std::make_shared<ControlledUsage>(service, "stopping");
    runtime.SetServiceDelegate(usage);
    runtime.SetServiceAvailable(true);
    MetricsReporter reporter(runtime);
    reporter.Start(1h);
    ASSERT_TRUE(usage->WaitForReads(1));
    auto stop = std::async(std::launch::async, [&] { reporter.RequestStop(); });
    EXPECT_EQ(stop.wait_for(5s), std::future_status::ready);
    usage->Release();
    stop.get();
    reporter.Join();
    reporter.Stop();
    runtime.SetServiceDelegate(nullptr);
    EXPECT_EQ(MasterMetricManager::instance().get_allocated_mem_size(), 0);
}

TEST(MetricsReporterTest, PeriodicReportingFollowsStandbyStateAndRearms) {
    std::mutex mutex;
    std::condition_variable changed;
    int snapshots = 0;
    AdminRuntime runtime;
    runtime.SetRuntimeStateProvider([&] {
        std::lock_guard lock(mutex);
        ++snapshots;
        changed.notify_all();
        return ha::MasterRuntimeState::kStandby;
    });
    MetricsReporter reporter(runtime);
    reporter.Stop();
    EXPECT_EQ(reporter.BuildSummaryText().find(
                  "role=standby, state=standby, service_ready=false"),
              0u);
    EXPECT_EQ(snapshots, 1);
    reporter.Start(10ms);
    {
        std::unique_lock lock(mutex);
        EXPECT_TRUE(changed.wait_for(lock, 5s, [&] { return snapshots >= 3; }));
    }
    reporter.Stop();
    runtime.SetRuntimeState(ha::MasterRuntimeState::kCandidate);
    EXPECT_NE(reporter.BuildSummaryText().find("state=candidate"),
              std::string::npos);
}

}  // namespace
}  // namespace mooncake::test
