#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "ha/oplog/oplog_types.h"

namespace mooncake {

static constexpr uint32_t kOpLogBatchRecordSchemaVersion = 1;
static constexpr uint32_t kDurablePrefixSchemaVersion = 1;
static constexpr uint32_t kNamespaceMarkerSchemaVersion = 1;
static constexpr int kOpLogBatchIdWidth = 20;

struct DurablePrefix {
    uint64_t batch_id{0};
    uint64_t last_seq{0};

    friend bool operator==(const DurablePrefix&,
                           const DurablePrefix&) = default;
};

struct NamespaceMarker {
    uint32_t schema_version{kNamespaceMarkerSchemaVersion};
    std::string cluster_id;
    bool initialized{true};
    std::string incarnation;
};

std::string EncodeNamespaceMarker(const NamespaceMarker& marker);
bool DecodeNamespaceMarker(std::string_view value, NamespaceMarker* marker,
                           std::string* reason = nullptr);
std::string BuildNamespaceMarkerKey(const std::string& cluster_id);
std::string BuildNamespaceResetKey(const std::string& cluster_id);

struct BatchRecordRange {
    std::string begin_key;
    std::string end_key;
};

struct OpLogBatchRecord {
    uint32_t schema_version{kOpLogBatchRecordSchemaVersion};
    uint64_t batch_id{0};
    uint64_t first_seq{0};
    uint64_t last_seq{0};
    std::vector<OpLogEntry> entries;
    uint32_t checksum{0};
};

bool ValidateOpLogBatchRecordShape(const OpLogBatchRecord& batch,
                                   std::string* reason = nullptr);

bool ValidateOpLogBatchEntry(const OpLogEntry& entry,
                             std::string* reason = nullptr);

bool ValidateOpLogBatchClusterId(const std::string& cluster_id,
                                 std::string* reason = nullptr);

std::string FormatOpLogBatchId(uint64_t batch_id);
std::string BuildBatchRecordKey(const std::string& cluster_id,
                                uint64_t batch_id);
std::string BuildDurablePrefixKey(const std::string& cluster_id);
std::string BuildProducerViewKey(const std::string& cluster_id);
BatchRecordRange BuildBatchRecordRange(const std::string& cluster_id,
                                       uint64_t after_batch_id);

}  // namespace mooncake
