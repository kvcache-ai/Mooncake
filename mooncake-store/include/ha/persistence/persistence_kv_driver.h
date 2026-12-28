#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "common/transparent_string_hash.h"
#include "ha/persistence/persistence_types.h"
#include "types.h"

namespace mooncake {
namespace ha {
namespace persistence {

// Storage-agnostic safety capabilities consumed inside
// MetadataPersistenceStore. Backend-specific knobs (e.g. Redis WAIT / Lua) stay
// encapsulated inside the concrete driver.
struct DriverCapabilities {
    // True when the backend atomically rejects writes whose epoch is strictly
    // smaller than the fenced leader epoch on the storage server side.
    bool server_side_epoch_fence = false;
};

struct DriverConfig {
    std::string cluster_id;
    std::string uri;
    std::map<std::string, std::string> options;
};

// Tier 1 Storage SPI: backend-neutral table primitives operating on opaque
// pre-encoded RecordEnvelope blobs.
class PersistenceKvDriver {
   public:
    virtual ~PersistenceKvDriver() = default;

    virtual DriverCapabilities Capabilities() const = 0;

    // Atomically advances the persisted epoch to `epoch`. Must reject any
    // epoch <= current persisted epoch with ErrorCode::STALE_EPOCH.
    virtual ErrorCode FenceEpoch(uint64_t epoch) = 0;

    virtual tl::expected<std::optional<std::string>, ErrorCode>
    GetSchemaMeta() = 0;
    virtual ErrorCode PutSchemaMeta(uint64_t epoch, std::string_view blob) = 0;

    virtual tl::expected<std::vector<std::optional<std::string>>, ErrorCode>
    BatchGetObjects(std::span<const ObjectKeyRef> keys) = 0;

    virtual ErrorCode BatchPutObjects(
        uint64_t epoch, std::span<const EncodedObjectPut> puts) = 0;

    virtual ErrorCode BatchDeleteObjects(
        uint64_t epoch, std::span<const EncodedObjectDelete> dels) = 0;

    // Invokes `cb(offset, blob)` for each allocation in `seg_id`. Returning
    // false from `cb` stops iteration early and returns ErrorCode::OK.
    virtual ErrorCode ScanSegmentAllocations(
        std::string_view seg_id,
        std::function<bool(uint64_t offset, std::string_view blob)> cb) = 0;

    virtual ErrorCode DeleteSegmentAllocations(uint64_t epoch,
                                               std::string_view seg_id) = 0;

    virtual tl::expected<std::vector<std::pair<std::string, std::string>>,
                         ErrorCode>
    CtrlLoadAll(CtrlTable table) = 0;

    virtual ErrorCode CtrlMutate(uint64_t epoch,
                                 std::span<const EncodedCtrlOp> ops) = 0;
};

class PersistenceDriverRegistry {
   public:
    using Factory =
        std::function<tl::expected<std::unique_ptr<PersistenceKvDriver>,
                                   ErrorCode>(const DriverConfig&)>;

    static PersistenceDriverRegistry& Instance();

    // Registers a driver factory under `name`. Duplicate names, empty names,
    // and null factories are rejected.
    bool Register(std::string name, Factory factory);

    bool Has(std::string_view name) const;

    tl::expected<std::unique_ptr<PersistenceKvDriver>, ErrorCode> Create(
        std::string_view name, const DriverConfig& config) const;

   private:
    PersistenceDriverRegistry() = default;

    mutable std::mutex mutex_;
    std::unordered_map<std::string, Factory, TransparentStringHash,
                       std::equal_to<>>
        factories_;
};

}  // namespace persistence
}  // namespace ha
}  // namespace mooncake
