#include "metadata_store.h"

#include <algorithm>
#include <iterator>

namespace mooncake {

bool SegmentGenerationHistory::IsRetired(uint64_t generation) const {
    auto next = retired.upper_bound(generation);
    return next != retired.begin() && std::prev(next)->second >= generation;
}

void SegmentGenerationHistory::Retire(uint64_t generation) {
    if (generation == 0 || IsRetired(generation)) return;
    max_generation = std::max(max_generation, generation);
    auto it = retired.emplace(generation, generation).first;
    auto next = std::next(it);
    if (next != retired.end() && next->first - generation == 1) {
        it->second = next->second;
        retired.erase(next);
    }
    if (it != retired.begin() && generation - std::prev(it)->second == 1) {
        std::prev(it)->second = it->second;
        retired.erase(it);
    }
}

void StandbySegmentRegistry::OnSegmentMount(const StandbySegmentInfo& info) {
    std::lock_guard<std::shared_mutex> lock(mutex_);
    const auto generation = info.segment_generation.value_or(0);
    if (history_.IsRetired(generation)) return;
    history_.max_generation = std::max(history_.max_generation, generation);
    auto& mounts = segments_by_endpoint_[info.transport_endpoint];
    // A versioned remount supersedes the legacy endpoint description.
    if (generation == 0 && !mounts.empty() && !mounts.contains(0)) return;
    if (generation != 0) mounts.erase(0);
    mounts[generation] = info;
}

void StandbySegmentRegistry::OnSegmentUnmount(const std::string& endpoint,
                                              uint64_t generation) {
    std::lock_guard<std::shared_mutex> lock(mutex_);
    history_.Retire(generation);
    auto it = segments_by_endpoint_.find(endpoint);
    if (it == segments_by_endpoint_.end()) return;
    it->second.erase(generation);
    if (it->second.empty()) segments_by_endpoint_.erase(it);
}

void StandbySegmentRegistry::OnSegmentUpdate(const StandbySegmentInfo& info) {
    if (!info.segment_generation.value_or(0)) {
        OnSegmentMount(info);
        return;
    }
    std::lock_guard<std::shared_mutex> lock(mutex_);
    history_.max_generation =
        std::max(history_.max_generation, *info.segment_generation);
    const auto it = segments_by_endpoint_.find(info.transport_endpoint);
    if (it == segments_by_endpoint_.end()) return;
    const auto chunk = it->second.find(*info.segment_generation);
    if (chunk == it->second.end()) return;
    chunk->second.capacity = info.capacity;
    chunk->second.file_path = info.file_path;
}

bool StandbySegmentRegistry::FilterRetiredReplicas(
    std::vector<Replica::Descriptor>& replicas) {
    std::lock_guard<std::shared_mutex> lock(mutex_);
    return std::erase_if(replicas, [this](const auto& desc) {
               if (!desc.is_memory_replica()) return false;
               const auto& memory = desc.get_memory_descriptor();
               const auto generation = memory.segment_generation.value_or(0);
               history_.max_generation =
                   std::max(history_.max_generation, generation);
               return memory.buffer_descriptor.transport_endpoint_.empty() ||
                      history_.IsRetired(generation);
           }) != 0;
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
    return it->second.rbegin()->second;
}

std::vector<StandbySegmentInfo> StandbySegmentRegistry::GetAllSegments(
    SegmentGenerationHistory* history) const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    std::vector<StandbySegmentInfo> result;
    result.reserve(segments_by_endpoint_.size());
    if (history) *history = history_;
    for (const auto& [endpoint, mounts] : segments_by_endpoint_) {
        for (const auto& [generation, info] : mounts) {
            result.push_back(info);
        }
    }
    return result;
}

void StandbySegmentRegistry::Clear(const SegmentGenerationHistory& history) {
    std::lock_guard<std::shared_mutex> lock(mutex_);
    segments_by_endpoint_.clear();
    history_ = history;
}

}  // namespace mooncake
