// Copyright 2026 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "metrics.h"

#include <cmath>
#include <exception>
#include <mutex>
#include <string_view>
#include <unordered_map>

#include <glog/logging.h>
#include <prometheus/counter.h>
#include <prometheus/family.h>
#include <prometheus/gauge.h>
#include <prometheus/histogram.h>
#include <prometheus/registry.h>
#include <prometheus/text_serializer.h>

namespace mooncake::metrics {
namespace {

enum class FamilyKind {
    kCounter,
    kGauge,
    kHistogram,
};

struct FamilyEntry {
    FamilyKind kind;
    void* family{nullptr};
    std::map<Registry::Labels, std::vector<double>> histogram_buckets;
};

constexpr std::string_view kHistogramSuffixes[] = {"_bucket", "_sum", "_count"};

bool IsAsciiAlpha(unsigned char c) {
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
}

bool IsAsciiDigit(unsigned char c) { return c >= '0' && c <= '9'; }

bool IsValidMetricName(const std::string& name) {
    if (name.empty()) {
        return false;
    }
    unsigned char first = static_cast<unsigned char>(name[0]);
    if (!IsAsciiAlpha(first) && first != '_' && first != ':') {
        return false;
    }
    for (size_t i = 1; i < name.size(); ++i) {
        unsigned char c = static_cast<unsigned char>(name[i]);
        if (!IsAsciiAlpha(c) && !IsAsciiDigit(c) && c != '_' && c != ':') {
            return false;
        }
    }
    return true;
}

bool AreValidLabels(const Registry::Labels& labels, bool is_histogram) {
    for (const auto& [key, value] : labels) {
        (void)value;
        if (key.empty() ||
            (key.size() >= 2 && key[0] == '_' && key[1] == '_')) {
            return false;
        }
        if (is_histogram && key == "le") {
            return false;
        }
        unsigned char first = static_cast<unsigned char>(key[0]);
        if (!IsAsciiAlpha(first) && first != '_') {
            return false;
        }
        for (size_t i = 1; i < key.size(); ++i) {
            unsigned char c = static_cast<unsigned char>(key[i]);
            if (!IsAsciiAlpha(c) && !IsAsciiDigit(c) && c != '_') {
                return false;
            }
        }
    }
    return true;
}

// Escape backslash and newline per the Prometheus text exposition format for
// `# HELP` lines (prometheus-cpp writes `family.help` verbatim).
std::string EscapeHelp(const std::string& help) {
    std::string out;
    out.reserve(help.size());
    for (char c : help) {
        if (c == '\\') {
            out += "\\\\";
        } else if (c == '\n') {
            out += "\\n";
        } else {
            out.push_back(c);
        }
    }
    return out;
}

bool AreValidBucketBoundaries(const std::vector<double>& bounds) {
    for (size_t i = 0; i < bounds.size(); ++i) {
        if (!std::isfinite(bounds[i])) {
            return false;
        }
        if (i > 0 && bounds[i] <= bounds[i - 1]) {
            return false;
        }
    }
    return true;
}

}  // namespace

struct Registry::Impl {
    std::shared_ptr<prometheus::Registry> registry =
        std::make_shared<prometheus::Registry>();
    // Protects `families` during registration; hot-path handle updates bypass
    // this mutex completely.
    std::mutex mutex;
    std::unordered_map<std::string, FamilyEntry> families;

    bool HasHistogramSeriesCollisionLocked(FamilyKind kind,
                                           const std::string& name) const {
        if (kind == FamilyKind::kHistogram) {
            for (std::string_view suffix : kHistogramSuffixes) {
                std::string derived = name + std::string(suffix);
                if (families.find(derived) != families.end()) {
                    LOG(ERROR) << "Histogram '" << name
                               << "' collides with existing metric '" << derived
                               << "'";
                    return true;
                }
            }
        }
        for (std::string_view suffix : kHistogramSuffixes) {
            if (name.size() > suffix.size() &&
                name.compare(name.size() - suffix.size(), suffix.size(),
                             suffix) == 0) {
                std::string base = name.substr(0, name.size() - suffix.size());
                auto it = families.find(base);
                if (it != families.end() &&
                    it->second.kind == FamilyKind::kHistogram) {
                    LOG(ERROR) << "Metric '" << name
                               << "' collides with existing histogram '" << base
                               << "'";
                    return true;
                }
            }
        }
        return false;
    }

    template <typename MetricT, typename BuilderT>
    FamilyEntry* GetOrCreateFamilyLocked(FamilyKind kind,
                                         const std::string& name,
                                         const std::string& help,
                                         BuilderT&& builder) {
        auto it = families.find(name);
        if (it != families.end()) {
            if (it->second.kind != kind) {
                LOG(ERROR) << "Metric family '" << name
                           << "' already registered with a different type";
                return nullptr;
            }
            return &it->second;
        }
        if (HasHistogramSeriesCollisionLocked(kind, name)) {
            return nullptr;
        }
        auto& created =
            builder.Name(name).Help(EscapeHelp(help)).Register(*registry);
        auto [inserted, ok] =
            families.emplace(name, FamilyEntry{kind, &created, {}});
        (void)ok;
        return &inserted->second;
    }
};

void CounterHandle::Inc(double delta) noexcept {
    if (!impl_) {
        return;
    }
    if (std::isnan(delta) || delta < 0.0) {
        LOG_FIRST_N(WARNING, 10)
            << "Ignoring invalid negative/NaN CounterHandle::Inc(" << delta
            << ")";
        return;
    }
    static_cast<prometheus::Counter*>(impl_)->Increment(delta);
}

void GaugeHandle::Set(double value) noexcept {
    if (!impl_) {
        return;
    }
    static_cast<prometheus::Gauge*>(impl_)->Set(value);
}

void GaugeHandle::Inc(double delta) noexcept {
    if (!impl_) {
        return;
    }
    static_cast<prometheus::Gauge*>(impl_)->Increment(delta);
}

void GaugeHandle::Dec(double delta) noexcept {
    if (!impl_) {
        return;
    }
    static_cast<prometheus::Gauge*>(impl_)->Decrement(delta);
}

void HistogramHandle::Observe(double value) noexcept {
    if (!impl_) {
        return;
    }
    static_cast<prometheus::Histogram*>(impl_)->Observe(value);
}

Registry::Registry() : impl_(std::make_unique<Impl>()) {}

Registry::~Registry() = default;

Registry& Registry::Process() {
    // Intentionally immortal singleton: prevents static destruction order
    // fiasco if earlier-constructed static objects update borrowed handles in
    // their destructors during process exit.
    static Registry* instance = new Registry();
    return *instance;
}

std::optional<CounterHandle> Registry::AddCounter(const std::string& name,
                                                  const std::string& help,
                                                  const Labels& labels) {
    try {
        if (!IsValidMetricName(name) ||
            !AreValidLabels(labels, /*is_histogram=*/false)) {
            LOG(ERROR) << "Invalid metric name or labels for counter '" << name
                       << "'";
            return std::nullopt;
        }
        std::lock_guard<std::mutex> lock(impl_->mutex);
        auto* entry = impl_->GetOrCreateFamilyLocked<prometheus::Counter>(
            FamilyKind::kCounter, name, help, prometheus::BuildCounter());
        if (!entry) {
            return std::nullopt;
        }
        auto* family = static_cast<prometheus::Family<prometheus::Counter>*>(
            entry->family);
        return CounterHandle(&family->Add(labels));
    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to register counter '" << name
                   << "': " << e.what();
        return std::nullopt;
    } catch (...) {
        LOG(ERROR) << "Failed to register counter '" << name
                   << "': unknown exception";
        return std::nullopt;
    }
}

std::optional<GaugeHandle> Registry::AddGauge(const std::string& name,
                                              const std::string& help,
                                              const Labels& labels) {
    try {
        if (!IsValidMetricName(name) ||
            !AreValidLabels(labels, /*is_histogram=*/false)) {
            LOG(ERROR) << "Invalid metric name or labels for gauge '" << name
                       << "'";
            return std::nullopt;
        }
        std::lock_guard<std::mutex> lock(impl_->mutex);
        auto* entry = impl_->GetOrCreateFamilyLocked<prometheus::Gauge>(
            FamilyKind::kGauge, name, help, prometheus::BuildGauge());
        if (!entry) {
            return std::nullopt;
        }
        auto* family =
            static_cast<prometheus::Family<prometheus::Gauge>*>(entry->family);
        return GaugeHandle(&family->Add(labels));
    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to register gauge '" << name << "': " << e.what();
        return std::nullopt;
    } catch (...) {
        LOG(ERROR) << "Failed to register gauge '" << name
                   << "': unknown exception";
        return std::nullopt;
    }
}

std::optional<HistogramHandle> Registry::AddHistogram(
    const std::string& name, const std::string& help,
    const std::vector<double>& bucket_boundaries, const Labels& labels) {
    try {
        if (!IsValidMetricName(name) ||
            !AreValidLabels(labels, /*is_histogram=*/true)) {
            LOG(ERROR) << "Invalid metric name or labels for histogram '"
                       << name << "'";
            return std::nullopt;
        }
        if (!AreValidBucketBoundaries(bucket_boundaries)) {
            LOG(ERROR) << "Invalid bucket boundaries for histogram '" << name
                       << "'";
            return std::nullopt;
        }
        std::lock_guard<std::mutex> lock(impl_->mutex);
        auto* entry = impl_->GetOrCreateFamilyLocked<prometheus::Histogram>(
            FamilyKind::kHistogram, name, help, prometheus::BuildHistogram());
        if (!entry) {
            return std::nullopt;
        }
        auto bit = entry->histogram_buckets.find(labels);
        if (bit != entry->histogram_buckets.end() &&
            bit->second != bucket_boundaries) {
            LOG(ERROR) << "Histogram '" << name
                       << "' already registered with different bucket "
                          "boundaries";
            return std::nullopt;
        }
        auto* family = static_cast<prometheus::Family<prometheus::Histogram>*>(
            entry->family);
        auto& metric = family->Add(labels, bucket_boundaries);
        if (bit == entry->histogram_buckets.end()) {
            entry->histogram_buckets.emplace(labels, bucket_boundaries);
        }
        return HistogramHandle(&metric);
    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to register histogram '" << name
                   << "': " << e.what();
        return std::nullopt;
    } catch (...) {
        LOG(ERROR) << "Failed to register histogram '" << name
                   << "': unknown exception";
        return std::nullopt;
    }
}

std::string Registry::SerializePrometheusText() const {
    try {
        prometheus::TextSerializer serializer;
        return serializer.Serialize(impl_->registry->Collect());
    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to serialize Prometheus metrics: " << e.what();
        return {};
    } catch (...) {
        LOG(ERROR) << "Failed to serialize Prometheus metrics: unknown "
                      "exception";
        return {};
    }
}

}  // namespace mooncake::metrics
