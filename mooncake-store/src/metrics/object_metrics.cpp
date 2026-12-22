#include "metrics/object_metrics.h"

#include <algorithm>
#include <sstream>
#include <stdexcept>
#include <vector>

namespace mooncake {

MC_DEFINE_GAUGE(master_key_count, "master_key_count",
                "Total number of keys managed by the master");
MC_DEFINE_GAUGE(master_soft_pin_key_count, "master_soft_pin_key_count",
                "Total number of soft-pinned keys managed by the master");
MC_DEFINE_HISTOGRAM(master_value_size_distribution, "master_value_size_bytes",
                    "Distribution of object value sizes",
                    store::metrics::Histogram::BucketLayout::Explicit(
                        {4096, 65536, 262144, 1048576, 4194304, 16777216,
                         67108864}));
MC_DEFINE_FAMILY(
    master_key_count_by_group, ::mooncake::store::metrics::Gauge,
    "master_key_count_by_group",
    "Total number of keys managed by the master, by configured key group",
    "group");
MC_DEFINE_FAMILY(
    master_value_bytes_by_group, ::mooncake::store::metrics::Gauge,
    "master_value_bytes_by_group",
    "Total logical value bytes of the keys managed by the master, by "
    "configured key group; counted once per key regardless of replicas",
    "group");

KeyGroupFastState g_key_group_fast_state;

namespace {

struct KeyGroupRule {
    enum class Match : uint8_t { kPrefix, kSuffix, kContains };
    Match match;
    std::string pattern;
    uint8_t group;
};

std::vector<KeyGroupRule> g_key_group_rules;
std::vector<std::string> g_key_group_names;

}  // namespace

void ConfigureKeyGroups(const std::string& spec) {
    std::vector<KeyGroupRule> rules;
    std::vector<std::string> names;
    std::stringstream ss(spec);
    std::string rule;
    while (std::getline(ss, rule, ',')) {
        const size_t first = rule.find(':');
        const size_t second = first == std::string::npos
                                  ? std::string::npos
                                  : rule.find(':', first + 1);
        const std::string group = rule.substr(0, first);
        const std::string match =
            second == std::string::npos
                ? ""
                : rule.substr(first + 1, second - first - 1);
        KeyGroupRule parsed;
        if (match == "prefix") {
            parsed.match = KeyGroupRule::Match::kPrefix;
        } else if (match == "suffix") {
            parsed.match = KeyGroupRule::Match::kSuffix;
        } else if (match == "contains") {
            parsed.match = KeyGroupRule::Match::kContains;
        } else {
            throw std::invalid_argument("invalid metrics_key_groups rule: " +
                                        rule);
        }
        parsed.pattern = rule.substr(second + 1);
        if (group.empty() || group == "other" || parsed.pattern.empty()) {
            throw std::invalid_argument("invalid metrics_key_groups rule: " +
                                        rule);
        }
        auto it = std::find(names.begin(), names.end(), group);
        if (it == names.end()) {
            if (names.size() == kMaxKeyGroups) {
                throw std::invalid_argument("too many metrics_key_groups");
            }
            it = names.insert(names.end(), group);
        }
        parsed.group = static_cast<uint8_t>(it - names.begin());
        rules.push_back(std::move(parsed));
    }
    if (!rules.empty()) {
        names.push_back("other");
    }

    g_key_group_fast_state.enabled.store(false, std::memory_order_release);
    g_key_group_fast_state.count_handles.fill(nullptr);
    g_key_group_fast_state.bytes_handles.fill(nullptr);
    master_key_count_by_group.Clear();
    master_value_bytes_by_group.Clear();

    g_key_group_rules = std::move(rules);
    g_key_group_names = std::move(names);
    for (size_t i = 0; i < g_key_group_names.size(); ++i) {
        auto& count_gauge =
            master_key_count_by_group.Add({g_key_group_names[i]});
        count_gauge.Set(0);
        auto& bytes_gauge =
            master_value_bytes_by_group.Add({g_key_group_names[i]});
        bytes_gauge.Set(0);
        g_key_group_fast_state.count_handles[i] = &count_gauge;
        g_key_group_fast_state.bytes_handles[i] = &bytes_gauge;
    }
    if (!g_key_group_names.empty()) {
        g_key_group_fast_state.enabled.store(true, std::memory_order_release);
    }
}

uint8_t ClassifyKeyGroupSlow(std::string_view key) noexcept {
    if (g_key_group_names.empty()) {
        return kUnassignedKeyGroup;
    }
    for (const auto& rule : g_key_group_rules) {
        bool matched = false;
        switch (rule.match) {
            case KeyGroupRule::Match::kPrefix:
                matched = key.starts_with(rule.pattern);
                break;
            case KeyGroupRule::Match::kSuffix:
                matched = key.ends_with(rule.pattern);
                break;
            case KeyGroupRule::Match::kContains:
                matched = key.find(rule.pattern) != std::string_view::npos;
                break;
        }
        if (matched) {
            return rule.group;
        }
    }
    return static_cast<uint8_t>(g_key_group_names.size() - 1);
}

}  // namespace mooncake
