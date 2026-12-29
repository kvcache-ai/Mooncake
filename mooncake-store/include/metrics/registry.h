#pragma once

#include <cstdint>
#include <functional>
#include <initializer_list>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace mooncake::store::metrics {

struct LabelPair {
    std::string key;
    std::string value;
};

struct LabelView {
    std::string_view key;
    std::string_view value;
};

using ConstantLabels = std::vector<LabelPair>;

class MetricCollector {
   public:
    virtual ~MetricCollector() = default;

    virtual void EmitCounter(std::string_view name, std::string_view help,
                             std::span<const LabelView> labels,
                             int64_t value) = 0;

    virtual void EmitGauge(std::string_view name, std::string_view help,
                           std::span<const LabelView> labels,
                           int64_t value) = 0;

    virtual void EmitUint64Gauge(std::string_view name, std::string_view help,
                                 std::span<const LabelView> labels,
                                 uint64_t value) = 0;

    virtual void EmitDoubleGauge(std::string_view name, std::string_view help,
                                 std::span<const LabelView> labels,
                                 double value) = 0;

    virtual void EmitHistogram(std::string_view name, std::string_view help,
                               std::span<const LabelView> labels,
                               std::span<const int64_t> bounds,
                               std::span<const int64_t> cumulative_counts,
                               int64_t sum, int64_t count) = 0;

    // Escape hatch for temporary legacy adapters (e.g., AllocatorMetric).
    virtual void EmitRawPrometheus(std::string_view text) = 0;
};

class Collectable {
   public:
    virtual ~Collectable() = default;
    virtual void Collect(MetricCollector& collector) const = 0;
};

class Registry {
   public:
    struct Impl;

    Registry();
    ~Registry();

    Registry(const Registry&) = delete;
    Registry& operator=(const Registry&) = delete;
    Registry(Registry&&) = delete;
    Registry& operator=(Registry&&) = delete;

    static Registry& Default();

    void Register(Collectable* collectable);
    // Out-of-line idempotent batch registration. Passing metric addresses here
    // emits real external relocations so static-archive linkers retain metric
    // translation units even under -O2/-O3 and LTO.
    void RegisterAll(std::initializer_list<Collectable*> collectables);
    void Unregister(Collectable* collectable);

    void Collect(MetricCollector& collector) const;
    std::string SerializePrometheusText() const;
    // Serializes registered collectables and then invokes extra_collect on the
    // same collector after releasing the registry lock, allowing per-instance
    // or lock-acquiring projections without nesting under the registry mutex.
    std::string SerializePrometheusText(
        const std::function<void(MetricCollector&)>& extra_collect) const;

   private:
    friend class ScopedCollectable;

    std::shared_ptr<Impl> impl_;
};

// RAII handle that registers a Collectable on construction and unregisters it
// on destruction. Safe even if the Registry has already been destroyed (e.g.,
// during static destruction across translation units).
class ScopedCollectable {
   public:
    ScopedCollectable() = default;
    ScopedCollectable(Registry& registry, Collectable* collectable);
    ~ScopedCollectable();

    ScopedCollectable(const ScopedCollectable&) = delete;
    ScopedCollectable& operator=(const ScopedCollectable&) = delete;

    ScopedCollectable(ScopedCollectable&& other) noexcept;
    ScopedCollectable& operator=(ScopedCollectable&& other) noexcept;

    void Reset() noexcept;

   private:
    std::weak_ptr<Registry::Impl> registry_;
    Collectable* collectable_{nullptr};
};

// Convenience Collectable backed by a callback for on-scrape projections.
class CallbackCollectable final : public Collectable {
   public:
    CallbackCollectable() = default;
    CallbackCollectable(Registry& registry,
                        std::function<void(MetricCollector&)> callback)
        : callback_(std::move(callback)), registration_(registry, this) {}

    ~CallbackCollectable() override { registration_.Reset(); }

    CallbackCollectable(const CallbackCollectable&) = delete;
    CallbackCollectable& operator=(const CallbackCollectable&) = delete;

    void Unregister() noexcept { registration_.Reset(); }

    void Collect(MetricCollector& collector) const override {
        if (callback_) {
            callback_(collector);
        }
    }

   private:
    std::function<void(MetricCollector&)> callback_;
    ScopedCollectable registration_;
};

}  // namespace mooncake::store::metrics
