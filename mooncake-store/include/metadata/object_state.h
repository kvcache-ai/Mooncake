#pragma once

#include <cstdint>
#include <cassert>
#include <tuple>
#include <type_traits>
#include <utility>

#include <boost/unordered/concurrent_node_map.hpp>

#include "common/shrink_buckets.h"
#include "object_runtime_state.h"

namespace mooncake::route {

// Kept under the key lock. The three presence bits let admission and the
// in-flight list inspect an idle object without consulting any task table.
struct ObjectState {
    ObjectState() = default;
    ObjectState(const ObjectState&) = delete;

    bool is_processing : 1 = false;

    template <typename T>
    bool HasTask() const noexcept {
        return (active_tasks_ & Mask(static_cast<T*>(nullptr))) != 0;
    }
    bool HasBackgroundTask() const noexcept { return active_tasks_ != 0; }
    bool HasWorkInFlight() const noexcept {
        return is_processing || HasBackgroundTask();
    }

   private:
    friend class ObjectRoute;
    friend class ObjectTasks;
    ObjectState& operator=(const ObjectState&) = default;
    static constexpr uint8_t Mask(ReplicationTask*) { return 1; }
    static constexpr uint8_t Mask(OffloadingTask*) { return 2; }
    static constexpr uint8_t Mask(PromotionTask*) { return 4; }
    uint8_t active_tasks_ : 3 = 0;

   public:
    uint8_t announced_kv_media{0};
    uint8_t live_kv_media{0};
    // Consumed on write release, even if a REMOVED replica retains its tier.
    bool kv_content_invalidated{false};
};

// The key guard keeps its task alive after a visit. Concurrent insertion or
// rehash for other keys must therefore preserve the addresses of task nodes.
class ObjectTasks {
    template <typename T>
    using Table = boost::concurrent_node_map<uint64_t, T>;
    mutable std::tuple<Table<ReplicationTask>, Table<OffloadingTask>,
                       Table<PromotionTask>>
        tables_;

   public:
    template <typename T, typename State>
    auto* Find(uint64_t generation, State& state) const {
        std::conditional_t<std::is_const_v<State>, const T*, T*> task = nullptr;
        if (state.template HasTask<T>()) {
            auto& table = std::get<Table<T>>(tables_);
            auto found = [&](auto& entry) { task = &entry.second; };
            if constexpr (std::is_const_v<State>) {
                table.cvisit(generation, found);
            } else {
                table.visit(generation, found);
            }
            assert(task != nullptr);
        }
        return task;
    }
    template <typename T>
    T& Set(uint64_t generation, ObjectState& state, T task) {
        T* stored = nullptr;
        std::get<Table<T>>(tables_).try_emplace_and_visit(
            generation, std::move(task),
            [&](auto& entry) { stored = &entry.second; },
            [&](auto& entry) {
                entry.second = std::move(task);
                stored = &entry.second;
            });
        state.active_tasks_ |= ObjectState::Mask(stored);
        return *stored;
    }
    template <typename T>
    void Clear(uint64_t generation, ObjectState& state) {
        if (!state.HasTask<T>()) return;
        auto& table = std::get<Table<T>>(tables_);
        table.erase(generation);
        state.active_tasks_ &= ~ObjectState::Mask(static_cast<T*>(nullptr));
        if (table.empty() && table.bucket_count() > kShrinkMinBucketCount) {
            table.rehash(0);
        }
    }
};

}  // namespace mooncake::route
