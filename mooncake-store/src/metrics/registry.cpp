#include "metrics/registry.h"

#include <algorithm>
#include <cmath>
#include <iomanip>
#include <locale>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace mooncake::store::metrics {

struct Registry::Impl {
    // Protects collectables_; scrapes hold shared_lock while
    // Register/Unregister hold unique_lock so unregister blocks until any
    // concurrent scrape completes.
    mutable std::shared_mutex mutex;
    std::vector<Collectable*> collectables;

    void Register(Collectable* collectable) {
        if (collectable == nullptr) {
            return;
        }
        std::unique_lock<std::shared_mutex> lock(mutex);
        if (std::find(collectables.begin(), collectables.end(), collectable) ==
            collectables.end()) {
            collectables.push_back(collectable);
        }
    }

    void RegisterAll(std::initializer_list<Collectable*> items) {
        std::unique_lock<std::shared_mutex> lock(mutex);
        for (Collectable* collectable : items) {
            if (collectable == nullptr) {
                continue;
            }
            if (std::find(collectables.begin(), collectables.end(),
                          collectable) == collectables.end()) {
                collectables.push_back(collectable);
            }
        }
    }

    void Unregister(Collectable* collectable) noexcept {
        if (collectable == nullptr) {
            return;
        }
        std::unique_lock<std::shared_mutex> lock(mutex);
        auto it =
            std::find(collectables.begin(), collectables.end(), collectable);
        if (it != collectables.end()) {
            collectables.erase(it);
        }
    }

    void Collect(MetricCollector& collector) const {
        std::shared_lock<std::shared_mutex> lock(mutex);
        for (const Collectable* collectable : collectables) {
            collectable->Collect(collector);
        }
    }
};

namespace {

void AppendEscapedHelp(std::string& out, std::string_view text) {
    for (const char ch : text) {
        switch (ch) {
            case '\\':
                out.append("\\\\");
                break;
            case '\n':
                out.append("\\n");
                break;
            default:
                out.push_back(ch);
                break;
        }
    }
}

void AppendEscapedLabelValue(std::string& out, std::string_view text) {
    for (const char ch : text) {
        switch (ch) {
            case '\\':
                out.append("\\\\");
                break;
            case '"':
                out.append("\\\"");
                break;
            case '\n':
                out.append("\\n");
                break;
            default:
                out.push_back(ch);
                break;
        }
    }
}

void AppendLabels(std::string& out, std::span<const LabelView> labels,
                  std::optional<LabelView> extra_label = std::nullopt) {
    if (labels.empty() && !extra_label.has_value()) {
        return;
    }
    out.push_back('{');
    bool first = true;
    for (const auto& label : labels) {
        if (!first) {
            out.push_back(',');
        }
        first = false;
        out.append(label.key);
        out.append("=\"");
        AppendEscapedLabelValue(out, label.value);
        out.push_back('"');
    }
    if (extra_label.has_value()) {
        if (!first) {
            out.push_back(',');
        }
        out.append(extra_label->key);
        out.append("=\"");
        AppendEscapedLabelValue(out, extra_label->value);
        out.push_back('"');
    }
    out.push_back('}');
}

void AppendDouble(std::string& out, double value) {
    if (std::isnan(value)) {
        out.append("NaN");
        return;
    }
    if (std::isinf(value)) {
        out.append(value > 0 ? "+Inf" : "-Inf");
        return;
    }
    std::ostringstream oss;
    oss.imbue(std::locale::classic());
    oss << std::setprecision(15) << value;
    out.append(oss.str());
}

class PrometheusTextCollector final : public MetricCollector {
   public:
    PrometheusTextCollector() { out_.reserve(32 * 1024); }

    void EmitCounter(std::string_view name, std::string_view help,
                     std::span<const LabelView> labels,
                     int64_t value) override {
        EmitHeaderIfNew(name, help, "counter");
        out_.append(name);
        AppendLabels(out_, labels);
        out_.push_back(' ');
        out_.append(std::to_string(value));
        out_.push_back('\n');
    }

    void EmitGauge(std::string_view name, std::string_view help,
                   std::span<const LabelView> labels, int64_t value) override {
        EmitHeaderIfNew(name, help, "gauge");
        out_.append(name);
        AppendLabels(out_, labels);
        out_.push_back(' ');
        out_.append(std::to_string(value));
        out_.push_back('\n');
    }

    void EmitUint64Gauge(std::string_view name, std::string_view help,
                         std::span<const LabelView> labels,
                         uint64_t value) override {
        EmitHeaderIfNew(name, help, "gauge");
        out_.append(name);
        AppendLabels(out_, labels);
        out_.push_back(' ');
        out_.append(std::to_string(value));
        out_.push_back('\n');
    }

    void EmitDoubleGauge(std::string_view name, std::string_view help,
                         std::span<const LabelView> labels,
                         double value) override {
        EmitHeaderIfNew(name, help, "gauge");
        out_.append(name);
        AppendLabels(out_, labels);
        out_.push_back(' ');
        AppendDouble(out_, value);
        out_.push_back('\n');
    }

    void EmitHistogram(std::string_view name, std::string_view help,
                       std::span<const LabelView> labels,
                       std::span<const int64_t> bounds,
                       std::span<const int64_t> cumulative_counts, int64_t sum,
                       int64_t count) override {
        EmitHeaderIfNew(name, help, "histogram");
        const size_t num_buckets =
            std::min(bounds.size(), cumulative_counts.size());
        for (size_t i = 0; i < num_buckets; ++i) {
            const std::string bound_str = std::to_string(bounds[i]);
            out_.append(name);
            out_.append("_bucket");
            AppendLabels(out_, labels, LabelView{"le", bound_str});
            out_.push_back(' ');
            out_.append(std::to_string(cumulative_counts[i]));
            out_.push_back('\n');
        }
        out_.append(name);
        out_.append("_bucket");
        AppendLabels(out_, labels, LabelView{"le", "+Inf"});
        out_.push_back(' ');
        out_.append(std::to_string(count));
        out_.push_back('\n');

        out_.append(name);
        out_.append("_sum");
        AppendLabels(out_, labels);
        out_.push_back(' ');
        out_.append(std::to_string(sum));
        out_.push_back('\n');

        out_.append(name);
        out_.append("_count");
        AppendLabels(out_, labels);
        out_.push_back(' ');
        out_.append(std::to_string(count));
        out_.push_back('\n');
    }

    void EmitRawPrometheus(std::string_view text) override {
        if (text.empty()) {
            return;
        }
        last_family_name_.clear();
        out_.append(text);
        if (text.back() != '\n') {
            out_.push_back('\n');
        }
    }

    std::string Finish() { return std::move(out_); }

   private:
    void EmitHeaderIfNew(std::string_view name, std::string_view help,
                         std::string_view type) {
        if (name == last_family_name_) {
            return;
        }
        last_family_name_.assign(name);
        if (!help.empty()) {
            out_.append("# HELP ");
            out_.append(name);
            out_.push_back(' ');
            AppendEscapedHelp(out_, help);
            out_.push_back('\n');
        }
        out_.append("# TYPE ");
        out_.append(name);
        out_.push_back(' ');
        out_.append(type);
        out_.push_back('\n');
    }

    std::string last_family_name_;
    std::string out_;
};

}  // namespace

Registry::Registry() : impl_(std::make_shared<Impl>()) {}

Registry::~Registry() = default;

Registry& Registry::Default() {
    static Registry instance;
    return instance;
}

void Registry::Register(Collectable* collectable) {
    impl_->Register(collectable);
}

void Registry::RegisterAll(std::initializer_list<Collectable*> collectables) {
    impl_->RegisterAll(collectables);
}

void Registry::Unregister(Collectable* collectable) {
    impl_->Unregister(collectable);
}

void Registry::Collect(MetricCollector& collector) const {
    impl_->Collect(collector);
}

std::string Registry::SerializePrometheusText() const {
    return SerializePrometheusText(nullptr);
}

std::string Registry::SerializePrometheusText(
    const std::function<void(MetricCollector&)>& extra_collect) const {
    PrometheusTextCollector collector;
    Collect(collector);
    if (extra_collect) {
        extra_collect(collector);
    }
    return collector.Finish();
}

ScopedCollectable::ScopedCollectable(Registry& registry,
                                     Collectable* collectable)
    : registry_(registry.impl_), collectable_(collectable) {
    if (collectable_ != nullptr) {
        registry.Register(collectable_);
    }
}

ScopedCollectable::~ScopedCollectable() { Reset(); }

ScopedCollectable::ScopedCollectable(ScopedCollectable&& other) noexcept
    : registry_(std::move(other.registry_)),
      collectable_(std::exchange(other.collectable_, nullptr)) {}

ScopedCollectable& ScopedCollectable::operator=(
    ScopedCollectable&& other) noexcept {
    if (this != &other) {
        Reset();
        registry_ = std::move(other.registry_);
        collectable_ = std::exchange(other.collectable_, nullptr);
    }
    return *this;
}

void ScopedCollectable::Reset() noexcept {
    if (collectable_ == nullptr) {
        return;
    }
    if (auto impl = registry_.lock()) {
        impl->Unregister(collectable_);
    }
    collectable_ = nullptr;
    registry_.reset();
}

}  // namespace mooncake::store::metrics
