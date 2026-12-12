#include "conductor/routing/online_calibrator.h"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <mutex>
#include <utility>

namespace mooncake::conductor::routing {

namespace {

// Physical outlier clamps protecting EWMA stability against anomalous samples.
constexpr double kMinPrefillAlphaMsPerToken = 1e-5;
constexpr double kMaxPrefillAlphaMsPerToken = 100.0;
constexpr double kMinBandwidthGbps = 0.01;
constexpr double kMaxBandwidthGbps = 200.0;
constexpr double kMinQueueMsPerToken = 0.0;
constexpr double kMaxQueueMsPerToken = 100.0;

bool IsValidLatency(double v) {
    return std::isfinite(v) && v >= OnlineCalibrator::kMinObservedLatencyMs &&
           v <= OnlineCalibrator::kMaxObservedLatencyMs;
}

double EffectiveIoMs(double observed_ms, double base_ms) {
    return std::max(observed_ms - base_ms, observed_ms * 0.1);
}

void MergeCalibratedRates(CalibratedRates& dst, const CalibratedRates& src) {
    if (src.prefill_samples > 0) {
        dst.prefill_alpha_ms_per_token = src.prefill_alpha_ms_per_token;
        dst.prefill_samples = src.prefill_samples;
    }
    if (src.cpu_local_samples > 0) {
        dst.cpu_local_bw_gbps = src.cpu_local_bw_gbps;
        dst.cpu_local_samples = src.cpu_local_samples;
    }
    if (src.cpu_share_samples > 0) {
        dst.cpu_share_bw_gbps = src.cpu_share_bw_gbps;
        dst.cpu_share_samples = src.cpu_share_samples;
    }
    if (src.disk_samples > 0) {
        dst.disk_bw_gbps = src.disk_bw_gbps;
        dst.disk_samples = src.disk_samples;
    }
    if (src.queue_samples > 0) {
        dst.queue_ms_per_token = src.queue_ms_per_token;
        dst.queue_samples = src.queue_samples;
    }
}

void ApplyOverlay(CostModelConfig& out, const CalibratedRates& rates) {
    if (rates.prefill_samples > 0) {
        out.prefill_alpha_ms_per_token = rates.prefill_alpha_ms_per_token;
    }
    if (rates.cpu_local_samples > 0) {
        out.cpu_local_bw_gbps = rates.cpu_local_bw_gbps;
    }
    if (rates.cpu_share_samples > 0) {
        out.cpu_share_bw_gbps = rates.cpu_share_bw_gbps;
    }
    if (rates.disk_samples > 0) {
        out.disk_bw_gbps = rates.disk_bw_gbps;
    }
    if (rates.queue_samples > 0) {
        out.queue_ms_per_token = rates.queue_ms_per_token;
    }
}

CalibratedRates PriorFromConfig(const CostModelConfig& cfg) {
    return {
        .prefill_alpha_ms_per_token = cfg.prefill_alpha_ms_per_token,
        .prefill_samples = 1,
        .cpu_local_bw_gbps = cfg.cpu_local_bw_gbps,
        .cpu_local_samples = 1,
        .cpu_share_bw_gbps = cfg.cpu_share_bw_gbps,
        .cpu_share_samples = 1,
        .disk_bw_gbps = cfg.disk_bw_gbps,
        .disk_samples = 1,
        .queue_ms_per_token = cfg.queue_ms_per_token,
        .queue_samples = 1,
    };
}

CalibratedRates MergePrior(const CalibratedRates& fallback,
                           const CalibratedRates& override_rates) {
    CalibratedRates out = fallback;
    if (override_rates.prefill_samples > 0) {
        out.prefill_alpha_ms_per_token =
            override_rates.prefill_alpha_ms_per_token;
    }
    if (override_rates.cpu_local_samples > 0) {
        out.cpu_local_bw_gbps = override_rates.cpu_local_bw_gbps;
    }
    if (override_rates.cpu_share_samples > 0) {
        out.cpu_share_bw_gbps = override_rates.cpu_share_bw_gbps;
    }
    if (override_rates.disk_samples > 0) {
        out.disk_bw_gbps = override_rates.disk_bw_gbps;
    }
    if (override_rates.queue_samples > 0) {
        out.queue_ms_per_token = override_rates.queue_ms_per_token;
    }
    return out;
}

}  // namespace

CostModelConfig CalibratorView::EffectiveConfig(
    const CostModelConfig& base, const std::string& instance_id) const {
    CostModelConfig effective = base;
    ApplyOverlay(effective, global_rates_);
    ApplyOverlay(effective, model_rates_);
    if (!instance_id.empty()) {
        if (auto it = instance_rates_.find(instance_id);
            it != instance_rates_.end()) {
            ApplyOverlay(effective, it->second);
        }
    }
    return effective;
}

double OnlineCalibrator::SteadyClockSeconds() {
    using namespace std::chrono;
    return duration<double>(steady_clock::now().time_since_epoch()).count();
}

OnlineCalibrator::OnlineCalibrator(CostModelConfig base_config,
                                   ClockFn clock_fn)
    : base_config_(std::move(base_config)),
      ewma_alpha_(std::isfinite(base_config_.ewma_alpha) &&
                          base_config_.ewma_alpha > 0.0 &&
                          base_config_.ewma_alpha <= 1.0
                      ? base_config_.ewma_alpha
                      : kDefaultEwmaAlpha),
      decay_half_life_sec_(std::isfinite(base_config_.decay_half_life_sec) &&
                                   base_config_.decay_half_life_sec >= 0.0
                               ? base_config_.decay_half_life_sec
                               : kDefaultDecayHalfLifeSec),
      max_tracked_instances_(
          base_config_.max_tracked_instances > 0
              ? static_cast<size_t>(base_config_.max_tracked_instances)
              : kDefaultMaxTrackedInstances),
      clock_fn_(clock_fn ? std::move(clock_fn) : SteadyClockSeconds) {}

std::string OnlineCalibrator::ValidateFeedback(const CostFeedback& feedback) {
    bool has_any = false;

    if (feedback.model.size() > kMaxIdentifierLength) {
        return "model exceeds maximum length";
    }
    if (feedback.instance_id.size() > kMaxIdentifierLength) {
        return "instance_id exceeds maximum length";
    }
    if (!feedback.tier.empty() && feedback.tier != "device" &&
        feedback.tier != "cpu_local" && feedback.tier != "cpu_share" &&
        feedback.tier != "disk") {
        return "tier must be one of device, cpu_local, cpu_share, disk";
    }
    if (feedback.kv_bytes_per_token.has_value() &&
        (!std::isfinite(*feedback.kv_bytes_per_token) ||
         *feedback.kv_bytes_per_token <= 0.0 ||
         *feedback.kv_bytes_per_token > kMaxKvBytesPerToken)) {
        return "kv_bytes_per_token must be finite and in (0, 1e12]";
    }

    if (feedback.prefill_ms.has_value() ||
        feedback.prefill_tokens.has_value() ||
        feedback.cached_tokens.has_value()) {
        if (!feedback.prefill_ms.has_value() ||
            !feedback.prefill_tokens.has_value()) {
            return "prefill_ms and prefill_tokens must be provided together";
        }
        if (!IsValidLatency(*feedback.prefill_ms)) {
            return "prefill_ms must be finite and in [0.01, 1e9] ms";
        }
        if (*feedback.prefill_tokens <= 0) {
            return "prefill_tokens must be positive";
        }
        if (feedback.cached_tokens.has_value() && *feedback.cached_tokens < 0) {
            return "cached_tokens must be non-negative";
        }
        has_any = true;
    }

    if (feedback.load_ms.has_value() || feedback.load_bytes.has_value() ||
        feedback.load_tokens.has_value()) {
        if (!feedback.load_ms.has_value()) {
            return "load_ms is required when load_bytes or load_tokens is set";
        }
        if (!IsValidLatency(*feedback.load_ms)) {
            return "load_ms must be finite and in [0.01, 1e9] ms";
        }
        if (!feedback.load_bytes.has_value() &&
            !feedback.load_tokens.has_value()) {
            return "load_bytes or load_tokens must be provided with load_ms";
        }
        if (feedback.load_bytes.has_value() && *feedback.load_bytes <= 0) {
            return "load_bytes must be positive";
        }
        if (feedback.load_tokens.has_value() && *feedback.load_tokens <= 0) {
            return "load_tokens must be positive";
        }
        if (feedback.tier != "cpu_local" && feedback.tier != "disk") {
            return "tier must be cpu_local or disk when load_ms is provided";
        }
        has_any = true;
    }

    if (feedback.transfer_ms.has_value() ||
        feedback.transfer_bytes.has_value() ||
        feedback.transfer_tokens.has_value()) {
        if (!feedback.transfer_ms.has_value()) {
            return "transfer_ms is required when transfer_bytes or "
                   "transfer_tokens is set";
        }
        if (!IsValidLatency(*feedback.transfer_ms)) {
            return "transfer_ms must be finite and in [0.01, 1e9] ms";
        }
        if (!feedback.transfer_bytes.has_value() &&
            !feedback.transfer_tokens.has_value()) {
            return "transfer_bytes or transfer_tokens must be provided with "
                   "transfer_ms";
        }
        if (feedback.transfer_bytes.has_value() &&
            *feedback.transfer_bytes <= 0) {
            return "transfer_bytes must be positive";
        }
        if (feedback.transfer_tokens.has_value() &&
            *feedback.transfer_tokens <= 0) {
            return "transfer_tokens must be positive";
        }
        has_any = true;
    }

    if (feedback.queue_ms.has_value() || feedback.queued_tokens.has_value()) {
        if (!feedback.queue_ms.has_value() ||
            !feedback.queued_tokens.has_value()) {
            return "queue_ms and queued_tokens must be provided together";
        }
        if (!IsValidLatency(*feedback.queue_ms)) {
            return "queue_ms must be finite and in [0.01, 1e9] ms";
        }
        if (*feedback.queued_tokens <= 0) {
            return "queued_tokens must be positive";
        }
        has_any = true;
    }

    if (!has_any) {
        return "feedback must include at least one component observation";
    }
    return "";
}

double OnlineCalibrator::DecayRate(double value, double prior,
                                   double last_updated_sec,
                                   double now_sec) const {
    if (decay_half_life_sec_ <= 0.0) {
        return value;
    }
    const double dt = std::max(0.0, now_sec - last_updated_sec);
    if (dt == 0.0) {
        return value;
    }
    const double factor = std::pow(0.5, dt / decay_half_life_sec_);
    return prior + factor * (value - prior);
}

CalibratedRates OnlineCalibrator::DecayedRates(
    const TimedRates& timed, const CalibratedRates& prior_rates,
    double now_sec) const {
    CalibratedRates out = timed.rates;
    if (out.prefill_samples > 0) {
        out.prefill_alpha_ms_per_token =
            DecayRate(out.prefill_alpha_ms_per_token,
                      prior_rates.prefill_alpha_ms_per_token,
                      timed.prefill_updated_sec, now_sec);
    }
    if (out.cpu_local_samples > 0) {
        out.cpu_local_bw_gbps =
            DecayRate(out.cpu_local_bw_gbps, prior_rates.cpu_local_bw_gbps,
                      timed.cpu_local_updated_sec, now_sec);
    }
    if (out.cpu_share_samples > 0) {
        out.cpu_share_bw_gbps =
            DecayRate(out.cpu_share_bw_gbps, prior_rates.cpu_share_bw_gbps,
                      timed.cpu_share_updated_sec, now_sec);
    }
    if (out.disk_samples > 0) {
        out.disk_bw_gbps = DecayRate(out.disk_bw_gbps, prior_rates.disk_bw_gbps,
                                     timed.disk_updated_sec, now_sec);
    }
    if (out.queue_samples > 0) {
        out.queue_ms_per_token =
            DecayRate(out.queue_ms_per_token, prior_rates.queue_ms_per_token,
                      timed.queue_updated_sec, now_sec);
    }
    return out;
}

void OnlineCalibrator::ApplyToTimedRates(
    TimedRates& entry, const CalibratedRates& prior_rates, double now_sec,
    double observed_prefill_alpha, bool has_prefill,
    double observed_cpu_local_bw, bool has_cpu_local,
    double observed_cpu_share_bw, bool has_cpu_share, double observed_disk_bw,
    bool has_disk, double observed_queue_rate, bool has_queue) const {
    auto blend = [&](double& current, uint64_t& samples, double& updated_sec,
                     double prior, double observation) {
        const double baseline =
            samples == 0 ? prior
                         : DecayRate(current, prior, updated_sec, now_sec);
        current = (1.0 - ewma_alpha_) * baseline + ewma_alpha_ * observation;
        ++samples;
        updated_sec = now_sec;
    };

    if (has_prefill) {
        blend(entry.rates.prefill_alpha_ms_per_token,
              entry.rates.prefill_samples, entry.prefill_updated_sec,
              prior_rates.prefill_alpha_ms_per_token, observed_prefill_alpha);
    }
    if (has_cpu_local) {
        blend(entry.rates.cpu_local_bw_gbps, entry.rates.cpu_local_samples,
              entry.cpu_local_updated_sec, prior_rates.cpu_local_bw_gbps,
              observed_cpu_local_bw);
    }
    if (has_cpu_share) {
        blend(entry.rates.cpu_share_bw_gbps, entry.rates.cpu_share_samples,
              entry.cpu_share_updated_sec, prior_rates.cpu_share_bw_gbps,
              observed_cpu_share_bw);
    }
    if (has_disk) {
        blend(entry.rates.disk_bw_gbps, entry.rates.disk_samples,
              entry.disk_updated_sec, prior_rates.disk_bw_gbps,
              observed_disk_bw);
    }
    if (has_queue) {
        blend(entry.rates.queue_ms_per_token, entry.rates.queue_samples,
              entry.queue_updated_sec, prior_rates.queue_ms_per_token,
              observed_queue_rate);
    }
}

std::string OnlineCalibrator::RecordFeedback(const CostFeedback& feedback,
                                             CostFeedbackAck* ack) {
    if (std::string err = ValidateFeedback(feedback); !err.empty()) {
        return err;
    }

    const double bytes_per_token =
        feedback.kv_bytes_per_token.value_or(base_config_.kv_bytes_per_token);

    bool has_prefill = false;
    double obs_prefill_alpha = 0.0;
    if (feedback.prefill_ms.has_value()) {
        const double u = static_cast<double>(*feedback.prefill_tokens);
        const double m =
            static_cast<double>(feedback.cached_tokens.value_or(0));
        double quad_ms =
            base_config_.prefill_beta_ms_per_token_sq * u * (m + u);
        if (!std::isfinite(quad_ms) || quad_ms < 0.0) {
            quad_ms = 0.0;
        }
        const double linear_ms = std::max(
            *feedback.prefill_ms - base_config_.prefill_base_ms - quad_ms,
            *feedback.prefill_ms * 0.1);
        const double raw_alpha = linear_ms / u;
        if (!std::isfinite(raw_alpha) || raw_alpha <= 0.0) {
            return "prefill rate computation overflowed finite range";
        }
        obs_prefill_alpha = std::clamp(raw_alpha, kMinPrefillAlphaMsPerToken,
                                       kMaxPrefillAlphaMsPerToken);
        has_prefill = true;
    }

    bool has_cpu_local = false;
    double obs_cpu_local_bw = 0.0;
    bool has_disk = false;
    double obs_disk_bw = 0.0;
    if (feedback.load_ms.has_value()) {
        const double io_ms = EffectiveIoMs(*feedback.load_ms,
                                           feedback.tier == "cpu_local"
                                               ? base_config_.cpu_local_base_ms
                                               : base_config_.disk_base_ms);
        const double raw_bw =
            feedback.load_bytes.has_value()
                ? (static_cast<double>(*feedback.load_bytes) / 1e6) / io_ms
                : (static_cast<double>(*feedback.load_tokens) / io_ms) *
                      (bytes_per_token / 1e6);
        if (!std::isfinite(raw_bw) || raw_bw <= 0.0) {
            return "load bandwidth computation overflowed finite range";
        }
        const double clamped_bw =
            std::clamp(raw_bw, kMinBandwidthGbps, kMaxBandwidthGbps);
        if (feedback.tier == "cpu_local") {
            obs_cpu_local_bw = clamped_bw;
            has_cpu_local = true;
        } else if (feedback.tier == "disk") {
            obs_disk_bw = clamped_bw;
            has_disk = true;
        }
    }

    bool has_cpu_share = false;
    double obs_cpu_share_bw = 0.0;
    if (feedback.transfer_ms.has_value()) {
        const double io_ms = EffectiveIoMs(*feedback.transfer_ms,
                                           base_config_.cpu_share_base_ms);
        const double raw_bw =
            feedback.transfer_bytes.has_value()
                ? (static_cast<double>(*feedback.transfer_bytes) / 1e6) / io_ms
                : (static_cast<double>(*feedback.transfer_tokens) / io_ms) *
                      (bytes_per_token / 1e6);
        if (!std::isfinite(raw_bw) || raw_bw <= 0.0) {
            return "transfer bandwidth computation overflowed finite range";
        }
        obs_cpu_share_bw =
            std::clamp(raw_bw, kMinBandwidthGbps, kMaxBandwidthGbps);
        has_cpu_share = true;
    }

    bool has_queue = false;
    double obs_queue_rate = 0.0;
    if (feedback.queue_ms.has_value()) {
        const double raw_q =
            *feedback.queue_ms / static_cast<double>(*feedback.queued_tokens);
        if (!std::isfinite(raw_q) || raw_q < 0.0) {
            return "queue rate computation overflowed finite range";
        }
        obs_queue_rate =
            std::clamp(raw_q, kMinQueueMsPerToken, kMaxQueueMsPerToken);
        has_queue = true;
    }

    const double now_sec = clock_fn_();
    const CalibratedRates base_prior = PriorFromConfig(base_config_);
    uint64_t total = 0;

    {
        std::unique_lock lock(mu_);
        if (feedback.model.empty() && feedback.instance_id.empty()) {
            ApplyToTimedRates(global_rates_, base_prior, now_sec,
                              obs_prefill_alpha, has_prefill, obs_cpu_local_bw,
                              has_cpu_local, obs_cpu_share_bw, has_cpu_share,
                              obs_disk_bw, has_disk, obs_queue_rate, has_queue);
        } else {
            const CalibratedRates decayed_global =
                DecayedRates(global_rates_, base_prior, now_sec);
            CalibratedRates effective_prior =
                MergePrior(base_prior, decayed_global);

            // If targeting (model, instance_id), also inherit model-global
            // prior when present.
            if (!feedback.model.empty() && !feedback.instance_id.empty()) {
                const ScopeKey model_key{.model = feedback.model,
                                         .instance_id = ""};
                if (auto mit = scoped_entries_.find(model_key);
                    mit != scoped_entries_.end()) {
                    effective_prior =
                        MergePrior(effective_prior,
                                   DecayedRates(mit->second.timed,
                                                effective_prior, now_sec));
                }
            }

            const ScopeKey key{.model = feedback.model,
                               .instance_id = feedback.instance_id};
            auto it = scoped_entries_.find(key);
            if (it == scoped_entries_.end()) {
                if (scoped_entries_.size() >= max_tracked_instances_ &&
                    !lru_order_.empty()) {
                    const ScopeKey oldest = lru_order_.back();
                    lru_order_.pop_back();
                    scoped_entries_.erase(oldest);
                }
                lru_order_.push_front(key);
                auto [inserted, _] = scoped_entries_.emplace(
                    key,
                    ScopedEntry{.timed = {}, .lru_it = lru_order_.begin()});
                it = inserted;
            } else {
                lru_order_.splice(lru_order_.begin(), lru_order_,
                                  it->second.lru_it);
            }
            ApplyToTimedRates(it->second.timed, effective_prior, now_sec,
                              obs_prefill_alpha, has_prefill, obs_cpu_local_bw,
                              has_cpu_local, obs_cpu_share_bw, has_cpu_share,
                              obs_disk_bw, has_disk, obs_queue_rate, has_queue);
        }

        ++total_samples_;
        total = total_samples_;
    }

    if (ack != nullptr) {
        ack->applied = true;
        ack->total_samples = total;
    }
    return "";
}

CalibratorView OnlineCalibrator::CaptureView(const std::string& model) const {
    const double now_sec = clock_fn_();
    const CalibratedRates base_prior = PriorFromConfig(base_config_);
    CalibratorView view;

    std::shared_lock lock(mu_);
    view.global_rates_ = DecayedRates(global_rates_, base_prior, now_sec);
    const CalibratedRates global_prior =
        MergePrior(base_prior, view.global_rates_);
    CalibratedRates model_prior = global_prior;

    if (!model.empty()) {
        const ScopeKey model_key{.model = model, .instance_id = ""};
        if (auto it = scoped_entries_.find(model_key);
            it != scoped_entries_.end()) {
            view.model_rates_ =
                DecayedRates(it->second.timed, global_prior, now_sec);
            model_prior = MergePrior(global_prior, view.model_rates_);
        }
    }

    // Collect model-agnostic ("", instance_id) rates decayed toward
    // global_prior, then merge model-specific (model, instance_id) rates
    // per-component so model-specific prefill feedback never wipes out
    // model-agnostic hardware degradation (e.g., slow SSD on that worker).
    for (const auto& [key, entry] : scoped_entries_) {
        if (key.instance_id.empty()) {
            continue;
        }
        if (key.model.empty()) {
            view.instance_rates_.try_emplace(
                key.instance_id,
                DecayedRates(entry.timed, global_prior, now_sec));
        }
    }
    if (!model.empty()) {
        for (const auto& [key, entry] : scoped_entries_) {
            if (!key.instance_id.empty() && key.model == model) {
                const CalibratedRates model_inst =
                    DecayedRates(entry.timed, model_prior, now_sec);
                MergeCalibratedRates(view.instance_rates_[key.instance_id],
                                     model_inst);
            }
        }
    }
    return view;
}

CostModelConfig OnlineCalibrator::EffectiveConfig(
    const CostModelConfig& base, const std::string& model,
    const std::string& instance_id) const {
    return CaptureView(model).EffectiveConfig(base, instance_id);
}

void OnlineCalibrator::ClearInstance(const std::string& instance_id,
                                     const std::string& model,
                                     bool clear_instance_wide) {
    if (instance_id.empty()) {
        return;
    }
    std::unique_lock lock(mu_);
    for (auto it = scoped_entries_.begin(); it != scoped_entries_.end();) {
        const bool match_instance = (it->first.instance_id == instance_id);
        const bool match_model =
            model.empty() || it->first.model == model ||
            (clear_instance_wide && it->first.model.empty());
        if (match_instance && match_model) {
            lru_order_.erase(it->second.lru_it);
            it = scoped_entries_.erase(it);
        } else {
            ++it;
        }
    }
}

CostProfileSnapshot OnlineCalibrator::Snapshot() const {
    const double now_sec = clock_fn_();
    const CalibratedRates base_prior = PriorFromConfig(base_config_);

    CostProfileSnapshot snap;
    snap.base_config = base_config_;
    snap.ewma_alpha = ewma_alpha_;
    snap.decay_half_life_sec = decay_half_life_sec_;

    std::shared_lock lock(mu_);
    snap.total_samples = total_samples_;
    snap.global_rates = DecayedRates(global_rates_, base_prior, now_sec);
    const CalibratedRates global_prior =
        MergePrior(base_prior, snap.global_rates);

    snap.scoped_rates.reserve(scoped_entries_.size());
    for (const auto& [key, entry] : scoped_entries_) {
        CalibratedRates prior = global_prior;
        if (!key.model.empty() && !key.instance_id.empty()) {
            const ScopeKey model_key{.model = key.model, .instance_id = ""};
            if (auto mit = scoped_entries_.find(model_key);
                mit != scoped_entries_.end()) {
                prior = MergePrior(
                    prior, DecayedRates(mit->second.timed, prior, now_sec));
            }
        }
        snap.scoped_rates.push_back({
            .model = key.model,
            .instance_id = key.instance_id,
            .rates = DecayedRates(entry.timed, prior, now_sec),
        });
    }

    std::sort(
        snap.scoped_rates.begin(), snap.scoped_rates.end(),
        [](const ScopedCalibratedRates& a, const ScopedCalibratedRates& b) {
            if (a.model != b.model) return a.model < b.model;
            return a.instance_id < b.instance_id;
        });
    return snap;
}

void OnlineCalibrator::Reset() {
    std::unique_lock lock(mu_);
    total_samples_ = 0;
    global_rates_ = {};
    lru_order_.clear();
    scoped_entries_.clear();
}

}  // namespace mooncake::conductor::routing
