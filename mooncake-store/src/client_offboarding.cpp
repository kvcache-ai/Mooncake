#include "client_offboarding.h"

#include <algorithm>
#include <deque>
#include <iterator>
#include <utility>

#include <glog/logging.h>

#include "client_session_registry.h"
#include "metrics/client_session_metrics.h"

namespace mooncake {

MC_DEFINE_GAUGE(master_client_offboarding_queue_depth,
                "master_client_offboarding_queue_depth",
                "Queued or running Store Client offboarding jobs");
MC_DEFINE_HISTOGRAM(
    master_client_offboarding_duration_ms,
    "master_client_offboarding_duration_ms",
    "Asynchronous Store Client offboarding duration in milliseconds",
    store::metrics::Histogram::BucketLayout::Explicit(
        {1, 5, 10, 25, 50, 100, 250, 500, 1000, 5000, 30000}));
MC_DEFINE_COUNTER(master_client_offboarding_retries_total,
                  "master_client_offboarding_retries_total",
                  "Retried Store Client offboarding attempts");
MC_DEFINE_COUNTER(
    master_client_offboarding_alerts_total,
    "master_client_offboarding_alerts_total",
    "Offboarding retries at or above the operator alert threshold");

ClientOffboardingWorker::~ClientOffboardingWorker() { Stop(); }

void ClientOffboardingWorker::Start() {
    if (!thread_.joinable()) {
        thread_ =
            std::jthread([this](std::stop_token stop) { ThreadFunc(stop); });
    }
}

void ClientOffboardingWorker::Stop() {
    if (thread_.joinable()) {
        thread_.request_stop();
        thread_.join();
    }
    while (auto retired = sessions_.PopExpired()) {
        LOG(ERROR) << "client_id=" << retired->client_id
                   << ", action=client_offboarding_dropped"
                   << ", reason=master_stopping, retry_count=0";
    }
}

std::chrono::seconds ClientOffboardingWorker::RetryDelay(uint64_t retry_count) {
    constexpr uint64_t kBackoffs[] = {1, 2, 4, 8, 16, 30};
    const size_t index = static_cast<size_t>(
        std::min<uint64_t>(retry_count - 1, std::size(kBackoffs) - 1));
    return std::chrono::seconds(kBackoffs[index]);
}

void ClientOffboardingWorker::CompleteJob(const ClientOffboardingJob& job) {
    master_client_offboarding_queue_depth.Decrement(1);
    const auto duration_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - job.enqueued_at)
            .count();
    master_client_offboarding_duration_ms.Observe(duration_ms);
    LOG(INFO) << "client_id=" << job.client_id
              << ", action=client_offboarding_complete"
              << ", retries=" << job.retry_count
              << ", duration_ms=" << duration_ms;
}

void ClientOffboardingWorker::DropJob(const ClientOffboardingJob& job,
                                      const char* reason) {
    master_client_offboarding_queue_depth.Decrement(1);
    LOG(ERROR) << "client_id=" << job.client_id
               << ", action=client_offboarding_dropped"
               << ", reason=" << reason << ", retry_count=" << job.retry_count;
}

void ClientOffboardingWorker::ThreadFunc(std::stop_token stop) {
    using Registry = ClientSessionRegistry;
    LOG(INFO) << "Client offboarding worker started";
    std::deque<ClientOffboardingJob> jobs;
    bool retirement_closed = false;
    while (!stop.stop_requested()) {
        while (auto retired = sessions_.PopExpired()) {
            auto& job = jobs.emplace_back();
            job.client_id = retired->client_id;
            job.retired_session = std::move(retired->incarnation);
            job.enqueued_at = retired->published_at;
            master_client_offboarding_queue_depth.Increment(1);
            if (stop.stop_requested()) {
                break;
            }
        }
        if (stop.stop_requested()) {
            break;
        }

        const auto next = std::min_element(
            jobs.begin(), jobs.end(), [](const auto& lhs, const auto& rhs) {
                return lhs.next_attempt_at < rhs.next_attempt_at;
            });
        if (next == jobs.end()) {
            if (retirement_closed) {
                break;
            }
            retirement_closed =
                sessions_.WaitForExpired(stop) == Registry::WaitResult::Closed;
            continue;
        }
        if (next->next_attempt_at > Registry::Clock::now()) {
            if (retirement_closed) {
                // A closed registry wakes immediately. Pending retries still
                // need to wait for their backoff or a worker stop.
                std::unique_lock lock(stop_mutex_);
                stop_cv_.wait_until(lock, stop, next->next_attempt_at,
                                    [] { return false; });
            } else {
                retirement_closed = sessions_.WaitForExpiredUntil(
                                        next->next_attempt_at, stop) ==
                                    Registry::WaitResult::Closed;
            }
            continue;
        }
        auto job = std::move(*next);
        jobs.erase(next);

        if (process_(job)) {
            CompleteJob(job);
            continue;
        }

        ++job.retry_count;
        master_client_offboarding_retries_total.Increment(1);
        const bool alert = ShouldAlert(job.retry_count);
        if (alert) {
            master_client_offboarding_alerts_total.Increment(1);
        }
        LOG(ERROR) << "client_id=" << job.client_id
                   << ", action=client_offboarding_retry"
                   << ", retry_count=" << job.retry_count
                   << ", alert=" << (alert ? "true" : "false")
                   << ", prepared_segments=" << job.prepared_segments.size()
                   << ", metadata_cleanup_accepted="
                   << (job.metadata_cleanup_accepted ? "true" : "false");

        if (stop.stop_requested()) {
            DropJob(job, "master_stopping_after_attempt");
        } else {
            job.next_attempt_at =
                Registry::Clock::now() + RetryDelay(job.retry_count);
            jobs.push_back(std::move(job));
        }
    }
    for (const auto& job : jobs) {
        DropJob(job, "master_stopping");
    }
    LOG(INFO) << "Client offboarding worker stopped";
}

}  // namespace mooncake
