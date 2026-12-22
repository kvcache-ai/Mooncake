#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "metrics/declare.h"
#include "metrics/registry.h"

namespace mooncake::store::metrics {

namespace detail {

inline constexpr size_t kStripeCount = 64;
inline constexpr size_t kCacheLineSize = 64;

// Zero-initialized POD thread_local avoids dynamic TLS initialization guards
// while assigning each thread a fixed stripe index for its lifetime.
inline size_t CurrentStripeIndex() noexcept {
    static std::atomic<size_t> next_stripe{0};
    thread_local size_t cached_slot = 0;
    size_t slot = cached_slot;
    if (slot == 0) [[unlikely]] {
        slot = (next_stripe.fetch_add(1, std::memory_order_relaxed) &
                (kStripeCount - 1)) +
               1;
        cached_slot = slot;
    }
    return slot - 1;
}

inline std::vector<LabelView> BuildLabelViews(
    const ConstantLabels& constant_labels) {
    std::vector<LabelView> views;
    views.reserve(constant_labels.size());
    for (const auto& pair : constant_labels) {
        views.push_back(LabelView{pair.key, pair.value});
    }
    return views;
}

struct LabelValuesLess {
    using is_transparent = void;

    bool operator()(const std::vector<std::string>& a,
                    const std::vector<std::string>& b) const noexcept {
        return a < b;
    }

    bool operator()(const std::vector<std::string>& a,
                    std::span<const std::string_view> b) const noexcept {
        return std::lexicographical_compare(
            a.begin(), a.end(), b.begin(), b.end(),
            [](std::string_view lhs, std::string_view rhs) {
                return lhs < rhs;
            });
    }

    bool operator()(std::span<const std::string_view> a,
                    const std::vector<std::string>& b) const noexcept {
        return std::lexicographical_compare(
            a.begin(), a.end(), b.begin(), b.end(),
            [](std::string_view lhs, std::string_view rhs) {
                return lhs < rhs;
            });
    }
};

}  // namespace detail

class StripedAtomicInt64 {
   public:
    StripedAtomicInt64() noexcept = default;

    void Add(int64_t delta) noexcept {
        const size_t idx = detail::CurrentStripeIndex();
        stripes_[idx].value.fetch_add(delta, std::memory_order_relaxed);
    }

    int64_t Sum() const noexcept {
        int64_t total = 0;
        for (size_t i = 0; i < detail::kStripeCount; ++i) {
            total += stripes_[i].value.load(std::memory_order_relaxed);
        }
        return total;
    }

   private:
    struct alignas(detail::kCacheLineSize) Stripe {
        std::atomic<int64_t> value{0};
    };

    alignas(detail::kCacheLineSize)
        std::array<Stripe, detail::kStripeCount> stripes_{};
};

// Strictly monotonic counter backed by 64-byte padded striped atomics.
class Counter final : public Collectable {
   public:
    Counter() noexcept = default;

    Counter(std::string name, std::string help,
            Registry& registry = Registry::Default(),
            ConstantLabels constant_labels = {})
        : name_(std::move(name)),
          help_(std::move(help)),
          constant_labels_(std::move(constant_labels)),
          registration_(registry, this) {}

    ~Counter() override { registration_.Reset(); }

    Counter(const Counter&) = delete;
    Counter& operator=(const Counter&) = delete;

    void Increment(int64_t delta = 1) noexcept {
        if (delta <= 0) [[unlikely]] {
            return;
        }
        value_.Add(delta);
    }

    int64_t Value() const noexcept { return value_.Sum(); }

    std::string_view Name() const noexcept { return name_; }
    std::string_view Help() const noexcept { return help_; }

    void Collect(MetricCollector& collector) const override {
        const auto labels = detail::BuildLabelViews(constant_labels_);
        collector.EmitCounter(name_, help_, labels, Value());
    }

   private:
    StripedAtomicInt64 value_;
    std::string name_;
    std::string help_;
    ConstantLabels constant_labels_;
    ScopedCollectable registration_;
};

// Integer gauge with O(1) single-cache-line fast path for Set()-only gauges
// and 64-way striped lock-free Increment()/Decrement() for high-contention
// gauges.
class Gauge final : public Collectable {
   public:
    Gauge() noexcept = default;

    Gauge(std::string name, std::string help,
          Registry& registry = Registry::Default(),
          ConstantLabels constant_labels = {}, int64_t initial_value = 0)
        : name_(std::move(name)),
          help_(std::move(help)),
          constant_labels_(std::move(constant_labels)) {
        if (initial_value != 0) {
            stripes_[0].value.store(initial_value, std::memory_order_relaxed);
        }
        // Register only after initial_value is published to stripes_[0].
        registration_ = ScopedCollectable(registry, this);
    }

    ~Gauge() override { registration_.Reset(); }

    Gauge(const Gauge&) = delete;
    Gauge& operator=(const Gauge&) = delete;

    void Set(int64_t value) noexcept {
        if (!used_stripes_.load(std::memory_order_acquire)) [[likely]] {
            stripes_[0].value.store(value, std::memory_order_relaxed);
            return;
        }
        for (size_t i = 1; i < detail::kStripeCount; ++i) {
            stripes_[i].value.store(0, std::memory_order_relaxed);
        }
        stripes_[0].value.store(value, std::memory_order_relaxed);
    }

    void Increment(int64_t delta = 1) noexcept { Add(delta); }
    void Decrement(int64_t delta = 1) noexcept { Add(-delta); }

    int64_t Value() const noexcept {
        if (!used_stripes_.load(std::memory_order_acquire)) {
            return stripes_[0].value.load(std::memory_order_relaxed);
        }
        int64_t total = 0;
        for (size_t i = 0; i < detail::kStripeCount; ++i) {
            total += stripes_[i].value.load(std::memory_order_relaxed);
        }
        return total;
    }

    std::string_view Name() const noexcept { return name_; }
    std::string_view Help() const noexcept { return help_; }

    void Collect(MetricCollector& collector) const override {
        const auto labels = detail::BuildLabelViews(constant_labels_);
        collector.EmitGauge(name_, help_, labels, Value());
    }

   private:
    struct alignas(detail::kCacheLineSize) Stripe {
        std::atomic<int64_t> value{0};
    };

    void Add(int64_t delta) noexcept {
        const size_t idx = detail::CurrentStripeIndex();
        if (idx != 0 && !used_stripes_.load(std::memory_order_relaxed))
            [[unlikely]] {
            used_stripes_.store(true, std::memory_order_release);
            // One-time cold transition fence ensures used_stripes_ is visible
            // before the first non-zero stripe write on weakly ordered CPUs.
            std::atomic_thread_fence(std::memory_order_seq_cst);
        }
        stripes_[idx].value.fetch_add(delta, std::memory_order_relaxed);
    }

    // Placed on a separate cache line from stripes_[0] so Set()-only writes
    // never dirty the used_stripes_ cache line.
    std::atomic<bool> used_stripes_{false};
    alignas(detail::kCacheLineSize)
        std::array<Stripe, detail::kStripeCount> stripes_{};
    std::string name_;
    std::string help_;
    ConstantLabels constant_labels_;
    ScopedCollectable registration_;
};

// Floating-point gauge (ready for ratio/bandwidth metrics such as Client
// metrics).
class DoubleGauge final : public Collectable {
   public:
    DoubleGauge() noexcept = default;

    DoubleGauge(std::string name, std::string help,
                Registry& registry = Registry::Default(),
                ConstantLabels constant_labels = {}, double initial_value = 0.0)
        : value_(initial_value),
          name_(std::move(name)),
          help_(std::move(help)),
          constant_labels_(std::move(constant_labels)),
          registration_(registry, this) {}

    ~DoubleGauge() override { registration_.Reset(); }

    DoubleGauge(const DoubleGauge&) = delete;
    DoubleGauge& operator=(const DoubleGauge&) = delete;

    void Set(double value) noexcept {
        value_.store(value, std::memory_order_relaxed);
    }

    void Increment(double delta = 1.0) noexcept { Add(delta); }
    void Decrement(double delta = 1.0) noexcept { Add(-delta); }

    double Value() const noexcept {
        return value_.load(std::memory_order_relaxed);
    }

    std::string_view Name() const noexcept { return name_; }
    std::string_view Help() const noexcept { return help_; }

    void Collect(MetricCollector& collector) const override {
        const auto labels = detail::BuildLabelViews(constant_labels_);
        collector.EmitDoubleGauge(name_, help_, labels, Value());
    }

   private:
    void Add(double delta) noexcept {
        double current = value_.load(std::memory_order_relaxed);
        while (!value_.compare_exchange_weak(current, current + delta,
                                             std::memory_order_relaxed)) {
        }
    }

    alignas(detail::kCacheLineSize) std::atomic<double> value_{0.0};
    std::string name_;
    std::string help_;
    ConstantLabels constant_labels_;
    ScopedCollectable registration_;
};

// Per-stripe histogram with 64-byte aligned bucket stripes.
// Supports both arbitrary explicit bucket boundaries and O(1) std::bit_width
// power-of-2 bucket layouts.
class Histogram final : public Collectable {
   public:
    struct BucketLayout {
        std::vector<int64_t> bounds;
        bool is_pow2{false};
        uint32_t min_shift{0};
        uint32_t step_shift{1};

        static BucketLayout Explicit(std::vector<int64_t> bounds) {
            std::sort(bounds.begin(), bounds.end());
            bounds.erase(std::unique(bounds.begin(), bounds.end()),
                         bounds.end());
            BucketLayout layout;
            layout.bounds = std::move(bounds);
            return layout;
        }

        static BucketLayout Pow2(uint32_t min_shift, uint32_t bucket_count,
                                 uint32_t step_shift = 1) {
            if (step_shift == 0) {
                step_shift = 1;
            }
            BucketLayout layout;
            layout.min_shift = min_shift;
            layout.step_shift = step_shift;
            layout.bounds.reserve(bucket_count);
            for (uint32_t i = 0; i < bucket_count; ++i) {
                const uint64_t shift = static_cast<uint64_t>(min_shift) +
                                       static_cast<uint64_t>(i) *
                                           static_cast<uint64_t>(step_shift);
                if (shift >= 63) {
                    break;
                }
                layout.bounds.push_back(int64_t{1} << shift);
            }
            layout.is_pow2 = !layout.bounds.empty();
            return layout;
        }
    };

    struct Snapshot {
        std::vector<int64_t> bounds;
        std::vector<int64_t> cumulative_counts;
        int64_t sum{0};
        int64_t count{0};
    };

    explicit Histogram(BucketLayout layout)
        : bounds_(std::move(layout.bounds)),
          is_pow2_(layout.is_pow2),
          min_shift_(layout.min_shift),
          step_shift_(layout.step_shift),
          sum_index_(bounds_.size() + 1),
          slots_per_stripe_((bounds_.size() + 2 + 7) / 8),
          slots_(std::make_unique<AlignedSlot[]>(detail::kStripeCount *
                                                 slots_per_stripe_)) {}

    Histogram(std::string name, std::string help, BucketLayout layout,
              Registry& registry = Registry::Default(),
              ConstantLabels constant_labels = {})
        : bounds_(std::move(layout.bounds)),
          is_pow2_(layout.is_pow2),
          min_shift_(layout.min_shift),
          step_shift_(layout.step_shift),
          sum_index_(bounds_.size() + 1),
          slots_per_stripe_((bounds_.size() + 2 + 7) / 8),
          slots_(std::make_unique<AlignedSlot[]>(detail::kStripeCount *
                                                 slots_per_stripe_)),
          name_(std::move(name)),
          help_(std::move(help)),
          constant_labels_(std::move(constant_labels)),
          registration_(registry, this) {}

    ~Histogram() override { registration_.Reset(); }

    Histogram(const Histogram&) = delete;
    Histogram& operator=(const Histogram&) = delete;

    void Observe(int64_t value) noexcept {
        const size_t bucket = BucketIndex(value);
        const size_t stripe = detail::CurrentStripeIndex();
        SlotAt(stripe, bucket).fetch_add(1, std::memory_order_relaxed);
        SlotAt(stripe, sum_index_).fetch_add(value, std::memory_order_relaxed);
    }

    int64_t Count() const noexcept {
        const size_t count_slots = bounds_.size() + 1;
        int64_t total = 0;
        for (size_t stripe = 0; stripe < detail::kStripeCount; ++stripe) {
            for (size_t b = 0; b < count_slots; ++b) {
                total += SlotAt(stripe, b).load(std::memory_order_relaxed);
            }
        }
        return total;
    }

    int64_t Sum() const noexcept {
        int64_t total = 0;
        for (size_t stripe = 0; stripe < detail::kStripeCount; ++stripe) {
            total += SlotAt(stripe, sum_index_).load(std::memory_order_relaxed);
        }
        return total;
    }

    Snapshot GetSnapshot() const {
        const size_t num_buckets = bounds_.size();
        std::vector<int64_t> raw_counts(num_buckets + 1, 0);
        int64_t total_sum = 0;
        for (size_t stripe = 0; stripe < detail::kStripeCount; ++stripe) {
            for (size_t b = 0; b <= num_buckets; ++b) {
                raw_counts[b] +=
                    SlotAt(stripe, b).load(std::memory_order_relaxed);
            }
            total_sum +=
                SlotAt(stripe, sum_index_).load(std::memory_order_relaxed);
        }

        Snapshot snapshot;
        snapshot.bounds = bounds_;
        snapshot.cumulative_counts.resize(num_buckets);
        int64_t running = 0;
        for (size_t b = 0; b < num_buckets; ++b) {
            running += raw_counts[b];
            snapshot.cumulative_counts[b] = running;
        }
        snapshot.count = running + raw_counts[num_buckets];
        snapshot.sum = total_sum;
        return snapshot;
    }

    const std::vector<int64_t>& Bounds() const noexcept { return bounds_; }
    std::string_view Name() const noexcept { return name_; }
    std::string_view Help() const noexcept { return help_; }

    void Collect(MetricCollector& collector) const override {
        const auto labels = detail::BuildLabelViews(constant_labels_);
        const auto snapshot = GetSnapshot();
        collector.EmitHistogram(name_, help_, labels, snapshot.bounds,
                                snapshot.cumulative_counts, snapshot.sum,
                                snapshot.count);
    }

   private:
    struct alignas(detail::kCacheLineSize) AlignedSlot {
        std::atomic<int64_t> values[8]{};
    };
    static_assert(sizeof(AlignedSlot) == detail::kCacheLineSize);

    size_t BucketIndex(int64_t value) const noexcept {
        const size_t num_buckets = bounds_.size();
        if (num_buckets == 0) [[unlikely]] {
            return 0;
        }
        if (is_pow2_) {
            if (value <= bounds_[0]) {
                return 0;
            }
            const uint32_t bw =
                std::bit_width(static_cast<uint64_t>(value - 1));
            const size_t idx =
                static_cast<size_t>(bw - min_shift_ + step_shift_ - 1) /
                step_shift_;
            return idx < num_buckets ? idx : num_buckets;
        }
        for (size_t i = 0; i < num_buckets; ++i) {
            if (value <= bounds_[i]) {
                return i;
            }
        }
        return num_buckets;
    }

    std::atomic<int64_t>& SlotAt(size_t stripe, size_t idx) noexcept {
        return slots_[stripe * slots_per_stripe_ + (idx >> 3)].values[idx & 7];
    }

    const std::atomic<int64_t>& SlotAt(size_t stripe,
                                       size_t idx) const noexcept {
        return slots_[stripe * slots_per_stripe_ + (idx >> 3)].values[idx & 7];
    }

    std::vector<int64_t> bounds_;
    bool is_pow2_{false};
    uint32_t min_shift_{0};
    uint32_t step_shift_{1};
    size_t sum_index_{1};
    size_t slots_per_stripe_{1};
    std::unique_ptr<AlignedSlot[]> slots_;
    std::string name_;
    std::string help_;
    ConstantLabels constant_labels_;
    ScopedCollectable registration_;
};

// Dynamic-label metric family with pointer-stable child handles and
// zero-allocation lookup for existing label tuples.
template <typename MetricT>
class Family final : public Collectable {
   public:
    Family(std::string name, std::string help,
           std::vector<std::string> label_names,
           Registry& registry = Registry::Default(),
           ConstantLabels constant_labels = {})
        requires(!std::is_same_v<MetricT, Histogram>)
        : name_(std::move(name)),
          help_(std::move(help)),
          label_names_(std::move(label_names)),
          constant_labels_(std::move(constant_labels)),
          registration_(registry, this) {}

    Family(std::string name, std::string help,
           std::vector<std::string> label_names, Histogram::BucketLayout layout,
           Registry& registry = Registry::Default(),
           ConstantLabels constant_labels = {})
        requires std::is_same_v<MetricT, Histogram>
        : name_(std::move(name)),
          help_(std::move(help)),
          label_names_(std::move(label_names)),
          constant_labels_(std::move(constant_labels)),
          histogram_layout_(std::move(layout)),
          registration_(registry, this) {}

    ~Family() override { registration_.Reset(); }

    Family(const Family&) = delete;
    Family& operator=(const Family&) = delete;

    // Returns a pointer-stable reference to the child for label_values.
    // Callers using the returned reference must not race with Remove() or
    // Clear() on the same label tuple; use With() / Increment() / Decrement() /
    // Set() when labels may be removed concurrently.
    MetricT& Add(std::span<const std::string_view> label_values) {
        {
            std::shared_lock<std::shared_mutex> lock(mutex_);
            if (auto it = FindLocked(label_values); it != children_.end()) {
                return *it->second;
            }
        }
        std::unique_lock<std::shared_mutex> lock(mutex_);
        if (auto it = FindLocked(label_values); it != children_.end()) {
            return *it->second;
        }
        auto [it, inserted] =
            children_.emplace(NormalizeKey(label_values), MakeChild());
        return *it->second;
    }

    MetricT& Add(std::initializer_list<std::string_view> label_values) {
        return Add(std::span<const std::string_view>(label_values.begin(),
                                                     label_values.size()));
    }

    // Looks up or creates the child for label_values and invokes fn(MetricT&)
    // while holding the family lock. Safe to call concurrently with Remove()
    // and Clear() because erasing acquires an exclusive lock. fn must be fast
    // and must not call back into this Family.
    template <typename Fn>
    void With(std::span<const std::string_view> label_values, Fn&& fn) {
        {
            std::shared_lock<std::shared_mutex> lock(mutex_);
            if (auto it = FindLocked(label_values); it != children_.end()) {
                fn(*it->second);
                return;
            }
        }
        std::unique_lock<std::shared_mutex> lock(mutex_);
        if (auto it = FindLocked(label_values); it != children_.end()) {
            fn(*it->second);
            return;
        }
        auto [it, inserted] =
            children_.emplace(NormalizeKey(label_values), MakeChild());
        fn(*it->second);
    }

    template <typename Fn>
    void With(std::initializer_list<std::string_view> label_values, Fn&& fn) {
        With(std::span<const std::string_view>(label_values.begin(),
                                               label_values.size()),
             std::forward<Fn>(fn));
    }

    void Increment(std::span<const std::string_view> label_values,
                   int64_t delta = 1)
        requires(std::is_same_v<MetricT, Counter> ||
                 std::is_same_v<MetricT, Gauge>)
    {
        With(label_values, [delta](MetricT& child) { child.Increment(delta); });
    }

    void Increment(std::initializer_list<std::string_view> label_values,
                   int64_t delta = 1)
        requires(std::is_same_v<MetricT, Counter> ||
                 std::is_same_v<MetricT, Gauge>)
    {
        Increment(std::span<const std::string_view>(label_values.begin(),
                                                    label_values.size()),
                  delta);
    }

    void Decrement(std::span<const std::string_view> label_values,
                   int64_t delta = 1)
        requires std::is_same_v<MetricT, Gauge>
    {
        With(label_values, [delta](MetricT& child) { child.Decrement(delta); });
    }

    void Decrement(std::initializer_list<std::string_view> label_values,
                   int64_t delta = 1)
        requires std::is_same_v<MetricT, Gauge>
    {
        Decrement(std::span<const std::string_view>(label_values.begin(),
                                                    label_values.size()),
                  delta);
    }

    void Set(std::span<const std::string_view> label_values, int64_t value)
        requires std::is_same_v<MetricT, Gauge>
    {
        With(label_values, [value](MetricT& child) { child.Set(value); });
    }

    void Set(std::initializer_list<std::string_view> label_values,
             int64_t value)
        requires std::is_same_v<MetricT, Gauge>
    {
        Set(std::span<const std::string_view>(label_values.begin(),
                                              label_values.size()),
            value);
    }

    auto TryRead(std::span<const std::string_view> label_values) const {
        if constexpr (std::is_same_v<MetricT, Histogram>) {
            std::shared_lock<std::shared_mutex> lock(mutex_);
            auto it = FindLocked(label_values);
            if (it == children_.end()) {
                return std::optional<Histogram::Snapshot>{std::nullopt};
            }
            return std::optional<Histogram::Snapshot>{
                it->second->GetSnapshot()};
        } else {
            using ValueT = decltype(std::declval<const MetricT&>().Value());
            std::shared_lock<std::shared_mutex> lock(mutex_);
            auto it = FindLocked(label_values);
            if (it == children_.end()) {
                return std::optional<ValueT>{std::nullopt};
            }
            return std::optional<ValueT>{it->second->Value()};
        }
    }

    auto TryRead(std::initializer_list<std::string_view> label_values) const {
        return TryRead(std::span<const std::string_view>(label_values.begin(),
                                                         label_values.size()));
    }

    bool Remove(std::span<const std::string_view> label_values) {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        auto it = FindLocked(label_values);
        if (it == children_.end()) {
            return false;
        }
        children_.erase(it);
        return true;
    }

    bool Remove(std::initializer_list<std::string_view> label_values) {
        return Remove(std::span<const std::string_view>(label_values.begin(),
                                                        label_values.size()));
    }

    void Clear() {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        children_.clear();
    }

    size_t Size() const {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        return children_.size();
    }

    std::string_view Name() const noexcept { return name_; }
    std::string_view Help() const noexcept { return help_; }

    void Collect(MetricCollector& collector) const override {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        if (children_.empty()) {
            return;
        }
        std::vector<LabelView> labels;
        labels.reserve(constant_labels_.size() + label_names_.size());
        for (const auto& pair : constant_labels_) {
            labels.push_back(LabelView{pair.key, pair.value});
        }
        const size_t dynamic_offset = labels.size();
        labels.resize(dynamic_offset + label_names_.size());
        for (size_t i = 0; i < label_names_.size(); ++i) {
            labels[dynamic_offset + i].key = label_names_[i];
        }

        for (const auto& [values, child] : children_) {
            for (size_t i = 0; i < label_names_.size(); ++i) {
                labels[dynamic_offset + i].value = values[i];
            }
            EmitChild(collector, labels, *child);
        }
    }

   private:
    std::vector<std::string> NormalizeKey(
        std::span<const std::string_view> label_values) const {
        std::vector<std::string> owned_key;
        owned_key.reserve(label_names_.size());
        const size_t copy_count =
            std::min(label_values.size(), label_names_.size());
        for (size_t i = 0; i < copy_count; ++i) {
            owned_key.emplace_back(label_values[i]);
        }
        owned_key.resize(label_names_.size());
        return owned_key;
    }

    auto FindLocked(std::span<const std::string_view> label_values) {
        if (label_values.size() == label_names_.size()) [[likely]] {
            return children_.find(label_values);
        }
        return children_.find(NormalizeKey(label_values));
    }

    auto FindLocked(std::span<const std::string_view> label_values) const {
        if (label_values.size() == label_names_.size()) [[likely]] {
            return children_.find(label_values);
        }
        return children_.find(NormalizeKey(label_values));
    }

    std::unique_ptr<MetricT> MakeChild() const {
        if constexpr (std::is_same_v<MetricT, Histogram>) {
            return std::make_unique<Histogram>(*histogram_layout_);
        } else {
            return std::make_unique<MetricT>();
        }
    }

    void EmitChild(MetricCollector& collector,
                   std::span<const LabelView> labels,
                   const MetricT& child) const {
        if constexpr (std::is_same_v<MetricT, Counter>) {
            collector.EmitCounter(name_, help_, labels, child.Value());
        } else if constexpr (std::is_same_v<MetricT, Gauge>) {
            collector.EmitGauge(name_, help_, labels, child.Value());
        } else if constexpr (std::is_same_v<MetricT, DoubleGauge>) {
            collector.EmitDoubleGauge(name_, help_, labels, child.Value());
        } else if constexpr (std::is_same_v<MetricT, Histogram>) {
            const auto snapshot = child.GetSnapshot();
            collector.EmitHistogram(name_, help_, labels, snapshot.bounds,
                                    snapshot.cumulative_counts, snapshot.sum,
                                    snapshot.count);
        }
    }

    std::string name_;
    std::string help_;
    std::vector<std::string> label_names_;
    ConstantLabels constant_labels_;
    std::optional<Histogram::BucketLayout> histogram_layout_;

    // Protects children_ map structure; individual child metrics are lock-free.
    mutable std::shared_mutex mutex_;
    std::map<std::vector<std::string>, std::unique_ptr<MetricT>,
             detail::LabelValuesLess>
        children_;
    ScopedCollectable registration_;
};

}  // namespace mooncake::store::metrics

#define MC_DEFINE_COUNTER(var, name, help) \
    ::mooncake::store::metrics::Counter var(name, help)
#define MC_DEFINE_GAUGE(var, name, help) \
    ::mooncake::store::metrics::Gauge var(name, help)
#define MC_DEFINE_DOUBLE_GAUGE(var, name, help) \
    ::mooncake::store::metrics::DoubleGauge var(name, help)
#define MC_DEFINE_HISTOGRAM(var, name, help, layout) \
    ::mooncake::store::metrics::Histogram var(name, help, layout)
#define MC_DEFINE_FAMILY(var, MetricT, name, help, ...) \
    ::mooncake::store::metrics::Family<MetricT> var(name, help, {__VA_ARGS__})
