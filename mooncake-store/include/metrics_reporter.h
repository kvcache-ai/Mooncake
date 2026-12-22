#pragma once

#include <chrono>
#include <cstdint>
#include <mutex>
#include <string>

#include "timer_scheduler.h"

namespace mooncake {

class AdminRuntime;
inline constexpr uint64_t kMetricReportIntervalSeconds = 10;

class MetricsReporter {
   public:
    explicit MetricsReporter(const AdminRuntime& runtime) : runtime_(runtime) {}
    ~MetricsReporter();

    void RefreshOnce() const;
    [[nodiscard]] std::string BuildSummaryText() const;
    // The runtime serializes Start and Join. RequestStop may race a tick.
    // Start is idempotent while running. After RequestStop, call Join before
    // starting again. Start has no effect until Join completes.
    void Start(std::chrono::milliseconds interval =
                   std::chrono::seconds(kMetricReportIntervalSeconds));
    void RequestStop();
    void Join();
    void Stop();

   private:
    std::string FormatSummary(bool update_snapshot) const;

    const AdminRuntime& runtime_;
    TimerScheduler scheduler_{1};
    // Protects running_ and the decision to rearm the timer after a tick.
    std::mutex timer_mutex_;
    bool running_ = false;
    TimerScheduler::TimerPtr timer_;
};

}  // namespace mooncake
