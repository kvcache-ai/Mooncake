#pragma once

#include <atomic>
#include <cstdint>
#include <string>
#include <vector>

#include "ha/oplog/oplog_types.h"
#include "ha/standby_metadata_store.h"

namespace mooncake {

/**
 * @brief Apply OpLog entries to StandbyMetadataStore with global ordering.
 *
 * Handles OpLog frame validation (size, checksum, sequence ordering),
 * payload deserialization, and metrics, delegating domain state transitions
 * to StandbyMetadataStore.
 */
class OpLogApplier {
   public:
    explicit OpLogApplier(StandbyMetadataStore* metadata_store,
                          const std::string& cluster_id = std::string());

    ~OpLogApplier() = default;

    bool ApplyOpLogEntry(const OpLogEntry& entry);
    size_t ApplyOpLogEntries(const std::vector<OpLogEntry>& entries);
    uint64_t GetExpectedSequenceId() const;
    void Recover(uint64_t last_applied_sequence_id);

   private:
    void ApplyPutEnd(const OpLogEntry& entry);
    void ApplyPutRevoke(const OpLogEntry& entry);
    void ApplyRemove(const OpLogEntry& entry);
    void ApplySegmentMount(const OpLogEntry& entry);
    void ApplySegmentUnmount(const OpLogEntry& entry);
    void ApplySegmentUpdate(const OpLogEntry& entry);
    bool ApplyWeightMetadataUpsert(const OpLogEntry& entry);
    bool ApplyWeightMetadataDelete(const OpLogEntry& entry);
    bool ApplyWeightLeaseUpsert(const OpLogEntry& entry);
    bool ApplyWeightLeaseDelete(const OpLogEntry& entry);

    StandbyMetadataStore* metadata_store_;
    std::string cluster_id_;
    // Next expected global sequence_id. Read frequently from monitoring thread,
    // updated by watch/apply thread. Use atomic to avoid data races.
    std::atomic<uint64_t> expected_sequence_id_{1};
};

}  // namespace mooncake
