#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <list>
#include <shared_mutex>
#include <string>
#include <unordered_map>

#include "conductor/routing/types.h"

namespace mooncake::conductor::routing {

// Immutable point-in-time snapshot captured once per /route request under a
// single shared lock, with exponential time decay already applied.
class CalibratorView {
   public:
    CostModelConfig EffectiveConfig(const CostModelConfig& base,
                                    const std::string& instance_id) const;

   private:
    friend class OnlineCalibrator;

    CalibratedRates global_rates_;
    CalibratedRates model_rates_;
    std::unordered_map<std::string, CalibratedRates> instance_rates_;
};

// Thread-safe, LRU-bounded EWMA online calibrator for component-level cost
// parameters. Keyed by (model, instance_id) to isolate heterogeneous models,
// with exponential time decay back toward prior when feedback stops.
class OnlineCalibrator {
   public:
    using ClockFn = std::function<double()>;

    static constexpr double kDefaultEwmaAlpha = 0.3;
    static constexpr double kDefaultDecayHalfLifeSec = 300.0;
    static constexpr size_t kDefaultMaxTrackedInstances = 1024;
    static constexpr size_t kMaxIdentifierLength = 256;
    static constexpr double kMinObservedLatencyMs = 0.01;
    static constexpr double kMaxObservedLatencyMs = 1e9;
    static constexpr double kMaxKvBytesPerToken = 1e12;

    static double SteadyClockSeconds();

    explicit OnlineCalibrator(CostModelConfig base_config = {},
                              ClockFn clock_fn = SteadyClockSeconds);

    // Validates feedback without mutating calibrator state. Returns empty
    // string when valid, otherwise a human-readable validation error.
    static std::string ValidateFeedback(const CostFeedback& feedback);

    // Validates and incorporates one feedback observation into the EWMA state.
    // Returns empty error string on success and sets *ack (if non-null).
    std::string RecordFeedback(const CostFeedback& feedback,
                               CostFeedbackAck* ack = nullptr);

    // Captures a single consistent, time-decayed view for a routing request
    // targeting `model`.
    CalibratorView CaptureView(const std::string& model) const;

    // Convenience helper resolving effective config for one (model, instance).
    CostModelConfig EffectiveConfig(const CostModelConfig& base,
                                    const std::string& model,
                                    const std::string& instance_id) const;

    // Removes calibration state for an unregistered instance so restarted
    // instances do not inherit stale degraded rates.
    // - When `model` is empty, removes all entries for `instance_id`.
    // - When `model` is non-empty, removes `(model, instance_id)`, and removes
    //   model-agnostic `("", instance_id)` only when `clear_instance_wide` is
    //   true (i.e. no other model remains registered on `instance_id`).
    // Leaf lock: acquires only this calibrator's internal mutex (safe to call
    // under EventManager::mu_ with lock order EventManager::mu_ ->
    // OnlineCalibrator::mu_).
    void ClearInstance(const std::string& instance_id,
                       const std::string& model = "",
                       bool clear_instance_wide = true);

    // Captures a consistent, time-decayed snapshot of base configuration and
    // calibrated rates for observability (GET /cost/profile).
    CostProfileSnapshot Snapshot() const;

    // Resets all calibrated state back to base_config.
    void Reset();

   private:
    struct ScopeKey {
        std::string model;
        std::string instance_id;
        bool operator==(const ScopeKey&) const = default;
    };
    struct ScopeKeyHash {
        size_t operator()(const ScopeKey& key) const noexcept {
            const size_t h1 = std::hash<std::string>{}(key.model);
            const size_t h2 = std::hash<std::string>{}(key.instance_id);
            return h1 ^ (h2 + 0x9e3779b97f4a7c15ULL + (h1 << 6) + (h1 >> 2));
        }
    };
    struct TimedRates {
        CalibratedRates rates;
        double prefill_updated_sec = 0.0;
        double cpu_local_updated_sec = 0.0;
        double cpu_share_updated_sec = 0.0;
        double disk_updated_sec = 0.0;
        double queue_updated_sec = 0.0;
    };
    struct ScopedEntry {
        TimedRates timed;
        std::list<ScopeKey>::iterator lru_it;
    };

    double DecayRate(double value, double prior, double last_updated_sec,
                     double now_sec) const;
    CalibratedRates DecayedRates(const TimedRates& timed,
                                 const CalibratedRates& prior_rates,
                                 double now_sec) const;
    void ApplyToTimedRates(TimedRates& entry,
                           const CalibratedRates& prior_rates, double now_sec,
                           double observed_prefill_alpha, bool has_prefill,
                           double observed_cpu_local_bw, bool has_cpu_local,
                           double observed_cpu_share_bw, bool has_cpu_share,
                           double observed_disk_bw, bool has_disk,
                           double observed_queue_rate, bool has_queue) const;

    CostModelConfig base_config_;
    double ewma_alpha_;
    double decay_half_life_sec_;
    size_t max_tracked_instances_;
    ClockFn clock_fn_;

    mutable std::shared_mutex mu_;
    uint64_t total_samples_ = 0;
    TimedRates global_rates_;
    std::list<ScopeKey> lru_order_;
    std::unordered_map<ScopeKey, ScopedEntry, ScopeKeyHash> scoped_entries_;
};

}  // namespace mooncake::conductor::routing
