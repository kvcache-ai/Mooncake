#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <string>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "ha/oplog/oplog_batch_types.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/standby_metadata_store.h"
#include "types.h"

namespace mooncake {

class SnapshotObjectStore;

struct BatchOpLogSnapshotSource {
    DurablePrefix cursor;
    ViewVersionId producer_view_version{0};
    const StandbyMetadataStore& metadata_store;
    std::vector<StandbySegmentInfo> segments{};
    SegmentGenerationHistory segment_history{};
};

struct BatchOpLogStageOptions {
    std::function<bool()> is_cancelled;
    bool cleanup_on_failure{true};
};

struct BatchOpLogStageError {
    std::string message;
    bool cancelled{false};
    bool candidate_touched{false};
};

struct StagedBatchOpLogSnapshot {
    std::string snapshot_root;
    std::string snapshot_id;
    std::string artifact_prefix;
    int64_t created_at_ms{0};
    std::chrono::steady_clock::time_point started_at{
        std::chrono::steady_clock::now()};
    ha::BatchOpLogSnapshotManifest manifest;
};

class BatchOpLogSnapshotWriter {
   public:
    explicit BatchOpLogSnapshotWriter(SnapshotObjectStore& object_store)
        : object_store_(object_store) {}

    // Phase 2: stream segments, weight/object metadata, and object chunks while
    // local standby memory is quiescent on the replay thread. Checks
    // `options.is_cancelled` before each upload. Set
    // `options.cleanup_on_failure = false` when the caller offloads partial
    // prefix deletion to a background thread.
    tl::expected<StagedBatchOpLogSnapshot, BatchOpLogStageError> Stage(
        const BatchOpLogSnapshotSource& source,
        const std::string& snapshot_root, const std::string& snapshot_id,
        size_t chunk_object_count, int64_t created_at_ms,
        const BatchOpLogStageOptions& options = {});

    // Phase 3: verify uploaded objects and upload/verify manifest & descriptor.
    // Touches no local standby memory; cleans up artifact_prefix on failure.
    tl::expected<std::string, std::string> Commit(
        const StagedBatchOpLogSnapshot& staged);

    // Convenience wrapper (= Stage + Commit) for single-step callers/tests.
    tl::expected<std::string, std::string> Write(
        const BatchOpLogSnapshotSource& source,
        const std::string& snapshot_root, const std::string& snapshot_id,
        size_t chunk_object_count, int64_t created_at_ms);

   private:
    SnapshotObjectStore& object_store_;
};

}  // namespace mooncake
