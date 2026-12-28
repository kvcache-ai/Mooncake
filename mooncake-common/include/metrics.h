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

#pragma once

#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace mooncake::metrics {

class Registry;

// Lightweight borrowed handles backed by a Registry. Handles remain valid for
// the lifetime of the owning Registry and are safe to update concurrently
// without acquiring the Registry lock.
class CounterHandle {
   public:
    CounterHandle() = default;
    void Inc(double delta = 1.0) noexcept;
    bool valid() const noexcept { return impl_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }

   private:
    friend class Registry;
    explicit CounterHandle(void* impl) noexcept : impl_(impl) {}
    void* impl_{nullptr};
};

class GaugeHandle {
   public:
    GaugeHandle() = default;
    void Set(double value) noexcept;
    void Inc(double delta = 1.0) noexcept;
    void Dec(double delta = 1.0) noexcept;
    bool valid() const noexcept { return impl_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }

   private:
    friend class Registry;
    explicit GaugeHandle(void* impl) noexcept : impl_(impl) {}
    void* impl_{nullptr};
};

class HistogramHandle {
   public:
    HistogramHandle() = default;
    void Observe(double value) noexcept;
    bool valid() const noexcept { return impl_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }

   private:
    friend class Registry;
    explicit HistogramHandle(void* impl) noexcept : impl_(impl) {}
    void* impl_{nullptr};
};

class Registry {
   public:
    using Labels = std::map<std::string, std::string>;

    Registry();
    ~Registry();

    Registry(const Registry&) = delete;
    Registry& operator=(const Registry&) = delete;

    // Single process-wide registry hosted inside libmooncake_metrics.
    static Registry& Process();

    // Register or look up a metric series. Reusing an existing family with the
    // same type and identical labels returns the existing handle; type
    // conflicts, invalid names/labels, or invalid histogram bounds return
    // std::nullopt.
    std::optional<CounterHandle> AddCounter(const std::string& name,
                                            const std::string& help,
                                            const Labels& labels = {});

    std::optional<GaugeHandle> AddGauge(const std::string& name,
                                        const std::string& help,
                                        const Labels& labels = {});

    std::optional<HistogramHandle> AddHistogram(
        const std::string& name, const std::string& help,
        const std::vector<double>& bucket_boundaries,
        const Labels& labels = {});

    std::string SerializePrometheusText() const;

   private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace mooncake::metrics
