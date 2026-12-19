#include "metrics_reporter.h"

#include <sstream>

#include <glog/logging.h>

#include "admin_runtime.h"
#include "storage_usage_provider.h"
#include "ha_metric_manager.h"
#include "master_metric_manager.h"

namespace mooncake {

MetricsReporter::~MetricsReporter() { Stop(); }

void MetricsReporter::RefreshOnce() const {
    const auto read = runtime_.AcquireUsage();
    MasterMetricManager::instance().project_storage_usage(
        read.provider ? read.provider->GetStorageUsageSnapshot()
                      : TieredStorageUsageSnapshot{});
}

std::string MetricsReporter::BuildSummaryText() const {
    return FormatSummary(false);
}

std::string MetricsReporter::FormatSummary(bool update_snapshot) const {
    RefreshOnce();
    auto& metrics = MasterMetricManager::instance();
    const auto master_summary =
        update_snapshot ? metrics.get_summary_string_and_update_snapshot()
                        : metrics.get_summary_string();
    const auto snapshot = runtime_.SnapshotState();
    std::ostringstream oss;
    oss << "role=" << ha::MasterRuntimeRoleToString(snapshot.state)
        << ", state=" << ha::MasterRuntimeStateToString(snapshot.state)
        << ", service_ready=" << (snapshot.service_available ? "true" : "false")
        << ", master={" << master_summary << "}, ha={"
        << HAMetricManager::instance().get_summary_string() << "}";
    if (snapshot.leader_view.has_value()) {
        oss << ", leader=" << snapshot.leader_view->leader_address
            << ", view_version=" << snapshot.leader_view->view_version;
    }
    return oss.str();
}

void MetricsReporter::Start(std::chrono::milliseconds interval) {
    std::lock_guard lock(timer_mutex_);
    if (timer_) return;
    running_ = true;
    timer_ =
        scheduler_.CreateTimer([this, interval](TimerScheduler::Timer& self) {
            LOG(INFO) << "Master Admin Metrics: " << FormatSummary(true);
            std::lock_guard lock(timer_mutex_);
            if (running_) self.Enable(interval);
        });
    timer_->Enable();
    scheduler_.Start();
}

void MetricsReporter::RequestStop() {
    std::lock_guard lock(timer_mutex_);
    running_ = false;
    if (timer_) timer_->Disable();
}

void MetricsReporter::Join() {
    scheduler_.Stop();
    std::lock_guard lock(timer_mutex_);
    timer_.reset();
}

void MetricsReporter::Stop() {
    RequestStop();
    Join();
}

}  // namespace mooncake
