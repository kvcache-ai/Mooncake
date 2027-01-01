#include "metadata_store.h"

#include <algorithm>

namespace mooncake {

void StandbySegmentRegistry::OnSegmentMount(const StandbySegmentInfo& info) {
    std::lock_guard<std::shared_mutex> lock(mutex_);
    const uint64_t incoming_gen = info.segment_generation.value_or(0);
    if (incoming_gen > 0) {
        const auto unmounted =
            unmounted_generation_by_endpoint_.find(info.transport_endpoint);
        if (unmounted != unmounted_generation_by_endpoint_.end() &&
            unmounted->second >= incoming_gen) {
            return;
        }
        const auto existing =
            segments_by_endpoint_.find(info.transport_endpoint);
        if (existing != segments_by_endpoint_.end() &&
            existing->second.segment_generation.value_or(0) > incoming_gen) {
            return;
        }
    }
    segments_by_endpoint_[info.transport_endpoint] = info;
    if (!info.segment_name.empty()) {
        endpoint_by_segment_name_[info.segment_name] = info.transport_endpoint;
    }
}

void StandbySegmentRegistry::OnSegmentUnmount(
    const std::string& transport_endpoint, uint64_t segment_generation) {
    std::lock_guard<std::shared_mutex> lock(mutex_);
    if (segment_generation > 0) {
        auto& unmounted_generation =
            unmounted_generation_by_endpoint_[transport_endpoint];
        unmounted_generation =
            std::max(unmounted_generation, segment_generation);
        const auto existing = segments_by_endpoint_.find(transport_endpoint);
        if (existing != segments_by_endpoint_.end()) {
            const uint64_t active_gen =
                existing->second.segment_generation.value_or(0);
            if (active_gen == 0 || active_gen <= segment_generation) {
                segments_by_endpoint_.erase(existing);
            }
        }
        return;
    }

    const auto existing = segments_by_endpoint_.find(transport_endpoint);
    if (existing != segments_by_endpoint_.end()) {
        const uint64_t active_gen =
            existing->second.segment_generation.value_or(0);
        if (active_gen > 0) {
            auto& unmounted_generation =
                unmounted_generation_by_endpoint_[transport_endpoint];
            unmounted_generation = std::max(unmounted_generation, active_gen);
        }
        segments_by_endpoint_.erase(existing);
    }
}

void StandbySegmentRegistry::OnSegmentUpdate(const StandbySegmentInfo& info) {
    std::lock_guard<std::shared_mutex> lock(mutex_);
    const uint64_t incoming_gen = info.segment_generation.value_or(0);
    if (incoming_gen > 0) {
        const auto unmounted =
            unmounted_generation_by_endpoint_.find(info.transport_endpoint);
        if (unmounted != unmounted_generation_by_endpoint_.end() &&
            unmounted->second >= incoming_gen) {
            return;
        }
        const auto existing =
            segments_by_endpoint_.find(info.transport_endpoint);
        if (existing != segments_by_endpoint_.end() &&
            existing->second.segment_generation.value_or(0) > incoming_gen) {
            return;
        }
    }
    segments_by_endpoint_[info.transport_endpoint] = info;
    if (!info.segment_name.empty()) {
        endpoint_by_segment_name_[info.segment_name] = info.transport_endpoint;
    }
}

bool StandbySegmentRegistry::IsReplicaGenerationStale(
    const std::string& endpoint_or_name, uint64_t replica_generation) const {
    if (replica_generation == 0) {
        return false;
    }
    std::shared_lock<std::shared_mutex> lock(mutex_);
    std::string endpoint = endpoint_or_name;
    if (!segments_by_endpoint_.contains(endpoint) &&
        !unmounted_generation_by_endpoint_.contains(endpoint)) {
        const auto alias = endpoint_by_segment_name_.find(endpoint_or_name);
        if (alias != endpoint_by_segment_name_.end()) {
            endpoint = alias->second;
        }
    }
    const auto unmounted = unmounted_generation_by_endpoint_.find(endpoint);
    if (unmounted != unmounted_generation_by_endpoint_.end() &&
        replica_generation <= unmounted->second) {
        return true;
    }
    const auto active = segments_by_endpoint_.find(endpoint);
    return active != segments_by_endpoint_.end() &&
           active->second.segment_generation.value_or(0) > 0 &&
           replica_generation < active->second.segment_generation.value_or(0);
}

bool StandbySegmentRegistry::HasSegment(
    const std::string& transport_endpoint) const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return segments_by_endpoint_.find(transport_endpoint) !=
           segments_by_endpoint_.end();
}

std::optional<StandbySegmentInfo> StandbySegmentRegistry::GetSegment(
    const std::string& transport_endpoint) const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    auto it = segments_by_endpoint_.find(transport_endpoint);
    if (it == segments_by_endpoint_.end()) {
        return std::nullopt;
    }
    return it->second;
}

std::vector<StandbySegmentInfo> StandbySegmentRegistry::GetAllSegments() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    std::vector<StandbySegmentInfo> result;
    result.reserve(segments_by_endpoint_.size());
    for (const auto& [endpoint, info] : segments_by_endpoint_) {
        result.push_back(info);
    }
    return result;
}

void StandbySegmentRegistry::Clear() {
    std::lock_guard<std::shared_mutex> lock(mutex_);
    segments_by_endpoint_.clear();
    unmounted_generation_by_endpoint_.clear();
    endpoint_by_segment_name_.clear();
}

}  // namespace mooncake
