#pragma once

#include <boost/functional/hash.hpp>
#include <cstddef>
#include <functional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>
#include <ylt/util/tl/expected.hpp>

#include "common/mutex.h"
#include "common/types.h"

namespace mooncake {

/**
 * @brief Manages the segments mounted by a single P2P client.
 */
class P2PSegmentManager {
   public:
    auto mount_segment(const P2PSegment& segment)
        -> tl::expected<void, ErrorCode>;
    auto unmount_segment(const UUID& segment_id)
        -> tl::expected<void, ErrorCode>;
    // Segment names are not guaranteed to be unique within the cluster.
    // Returns the first matching segment.
    auto query_segments(const std::string& segment)
        -> tl::expected<std::pair<size_t, size_t>, ErrorCode>;
    auto query_segment(const UUID& segment_id)
        -> tl::expected<P2PSegment, ErrorCode>;
    auto check_segment_exists(const UUID& segment_id) const
        -> tl::expected<void, ErrorCode>;
    auto get_segments() -> tl::expected<std::vector<P2PSegment>, ErrorCode>;

    /**
     * @brief update segment usage and return old usage
     */
    auto update_segment_usage(const UUID& segment_id, size_t usage)
        -> tl::expected<size_t, ErrorCode>;

    /**
     * @brief get segment usage
     */
    size_t get_segment_usage(const UUID& segment_id) const;

    /**
     * @brief Iterate over all mounted P2P segments under a single read lock.
     *        Visitor returns true to stop early.
     */
    using SegmentVisitor = std::function<bool(const P2PSegment& segment)>;
    void for_each_segment(const SegmentVisitor& visitor) const;

    std::pair<size_t, size_t> get_capacity_usage() const;

   private:
    mutable SharedMutex segment_mutex_;
    std::unordered_map<UUID, P2PSegment, boost::hash<UUID>> mounted_segments_
        GUARDED_BY(segment_mutex_);  // segment_id -> mounted segment
    size_t total_capacity_ GUARDED_BY(segment_mutex_){0};
    size_t total_usage_ GUARDED_BY(segment_mutex_){0};
};

}  // namespace mooncake
