#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "ha/persistence/metadata_codec.h"
#include "ha/persistence/persistence_kv_driver.h"
#include "ha/persistence/persistence_types.h"
#include "ha/persistence/record_envelope.h"
#include "types.h"

namespace mooncake {
namespace ha {
namespace persistence {

inline constexpr uint32_t kCurrentPersistenceSchemaVersion = 1;

struct MetadataPersistenceStoreOptions {
    EnvelopeEncodeOptions envelope_options{};
    uint32_t supported_schema_version = kCurrentPersistenceSchemaVersion;
    // Required to open a driver whose Capabilities().server_side_epoch_fence is
    // false (e.g., Lua-disabled Redis proxy); prevents silent safety downgrade.
    bool allow_client_side_fencing_only = false;
};

// High-level disaggregated metadata store coordinating PersistenceKvDriver and
// MetadataCodec. Owns driver fencing policy enforcement and SchemaMetaRecord
// compatibility gating.
class MetadataPersistenceStore {
   public:
    // `driver` must be non-null; if `codec` is null, defaults to the built-in
    // Protobuf codec configured with `options.envelope_options`.
    explicit MetadataPersistenceStore(
        std::shared_ptr<PersistenceKvDriver> driver,
        MetadataPersistenceStoreOptions options = {},
        std::shared_ptr<MetadataCodec> codec = nullptr);

    uint64_t ActiveEpoch() const noexcept {
        return active_epoch_.load(std::memory_order_acquire);
    }

    std::optional<SchemaMeta> ActiveSchemaMeta() const;

    // Validates driver fencing safety, fences leadership at `epoch`, and
    // validates (or initializes) SchemaMetaRecord. Fails fast with
    // SCHEMA_INCOMPATIBLE if the persisted min_reader_version or
    // write_format_version exceeds this binary's supported_schema_version.
    ErrorCode OpenAndFence(uint64_t epoch);

    // Object table (`obj`) + derived allocation index (`seg_alloc`).
    tl::expected<std::vector<std::optional<PersistedObject>>, ErrorCode>
    BatchGetObjects(std::span<const ObjectKeyRef> keys);

    ErrorCode BatchPutObjects(std::span<const ObjectPutMutation> puts);

    ErrorCode BatchDeleteObjects(std::span<const ObjectDeleteMutation> dels);

    ErrorCode ScanSegmentAllocations(
        std::string_view seg_id,
        std::function<bool(PersistedSegmentAlloc&&)> cb);

    ErrorCode DeleteSegmentAllocations(std::string_view seg_id);

    // Control-plane segment table (`ctrl/seg`).
    tl::expected<std::vector<std::pair<std::string, PersistedSegment>>,
                 ErrorCode>
    LoadAllSegments();

    ErrorCode UpsertSegments(
        std::span<const std::pair<std::string, PersistedSegment>> segments);

    ErrorCode DeleteSegments(std::span<const std::string_view> segment_keys);

   private:
    std::shared_ptr<PersistenceKvDriver> driver_;
    std::shared_ptr<MetadataCodec> codec_;
    const MetadataPersistenceStoreOptions options_;

    std::atomic<uint64_t> active_epoch_{0};

    mutable std::mutex state_mutex_;
    std::optional<SchemaMeta> active_schema_;
};

}  // namespace persistence
}  // namespace ha
}  // namespace mooncake
