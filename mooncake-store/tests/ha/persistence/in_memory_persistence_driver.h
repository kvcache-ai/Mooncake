#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <shared_mutex>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "ha/persistence/persistence_kv_driver.h"

namespace mooncake {
namespace ha {
namespace persistence {

// Minimal in-memory PersistenceKvDriver test double (test-only).
class InMemoryPersistenceDriver final : public PersistenceKvDriver {
   public:
    explicit InMemoryPersistenceDriver(bool server_side_epoch_fence = true)
        : server_side_epoch_fence_(server_side_epoch_fence) {}

    DriverCapabilities Capabilities() const override {
        return DriverCapabilities{
            .server_side_epoch_fence = server_side_epoch_fence_,
        };
    }

    ErrorCode FenceEpoch(uint64_t epoch) override {
        if (epoch == 0) {
            return ErrorCode::INVALID_PARAMS;
        }
        std::unique_lock<std::shared_mutex> lock(mutex_);
        if (epoch <= fenced_epoch_) {
            return ErrorCode::STALE_EPOCH;
        }
        fenced_epoch_ = epoch;
        return ErrorCode::OK;
    }

    tl::expected<std::optional<std::string>, ErrorCode> GetSchemaMeta()
        override {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        return schema_meta_;
    }

    ErrorCode PutSchemaMeta(uint64_t epoch, std::string_view blob) override {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        if (ErrorCode err = CheckWriteEpochLocked(epoch);
            err != ErrorCode::OK) {
            return err;
        }
        schema_meta_.emplace(blob.data(), blob.size());
        return ErrorCode::OK;
    }

    tl::expected<std::vector<std::optional<std::string>>, ErrorCode>
    BatchGetObjects(std::span<const ObjectKeyRef> keys) override {
        std::vector<std::optional<std::string>> results;
        results.reserve(keys.size());
        std::shared_lock<std::shared_mutex> lock(mutex_);
        for (const auto& ref : keys) {
            auto it = objects_.find(
                ObjectMapKey{std::string(ref.tenant_id), std::string(ref.key)});
            results.emplace_back(it == objects_.end()
                                     ? std::nullopt
                                     : std::optional<std::string>(it->second));
        }
        return results;
    }

    ErrorCode BatchPutObjects(uint64_t epoch,
                              std::span<const EncodedObjectPut> puts) override {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        if (ErrorCode err = CheckWriteEpochLocked(epoch);
            err != ErrorCode::OK) {
            return err;
        }
        for (const auto& put : puts) {
            for (const auto& alloc : put.allocs) {
                seg_allocs_[std::string(alloc.seg_id)][alloc.offset] =
                    alloc.blob;
            }
            objects_[ObjectMapKey{std::string(put.tenant_id),
                                  std::string(put.key)}] = put.object_blob;
        }
        return ErrorCode::OK;
    }

    ErrorCode BatchDeleteObjects(
        uint64_t epoch, std::span<const EncodedObjectDelete> dels) override {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        if (ErrorCode err = CheckWriteEpochLocked(epoch);
            err != ErrorCode::OK) {
            return err;
        }
        for (const auto& del : dels) {
            ObjectMapKey map_key{std::string(del.tenant_id),
                                 std::string(del.key)};
            if (del.updated_object_blob.has_value()) {
                objects_[std::move(map_key)] = *del.updated_object_blob;
            } else {
                objects_.erase(map_key);
            }
            for (const auto& alloc_key : del.removed_allocs) {
                auto seg_it = seg_allocs_.find(alloc_key.seg_id);
                if (seg_it != seg_allocs_.end()) {
                    seg_it->second.erase(alloc_key.offset);
                    if (seg_it->second.empty()) {
                        seg_allocs_.erase(seg_it);
                    }
                }
            }
        }
        return ErrorCode::OK;
    }

    ErrorCode ScanSegmentAllocations(
        std::string_view seg_id,
        std::function<bool(uint64_t offset, std::string_view blob)> cb)
        override {
        if (!cb) {
            return ErrorCode::INVALID_PARAMS;
        }
        std::vector<std::pair<uint64_t, std::string>> snapshot;
        {
            std::shared_lock<std::shared_mutex> lock(mutex_);
            auto seg_it = seg_allocs_.find(seg_id);
            if (seg_it != seg_allocs_.end()) {
                snapshot.assign(seg_it->second.begin(), seg_it->second.end());
            }
        }
        for (const auto& [offset, blob] : snapshot) {
            if (!cb(offset, blob)) {
                break;
            }
        }
        return ErrorCode::OK;
    }

    ErrorCode DeleteSegmentAllocations(uint64_t epoch,
                                       std::string_view seg_id) override {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        if (ErrorCode err = CheckWriteEpochLocked(epoch);
            err != ErrorCode::OK) {
            return err;
        }
        if (auto it = seg_allocs_.find(seg_id); it != seg_allocs_.end()) {
            seg_allocs_.erase(it);
        }
        return ErrorCode::OK;
    }

    tl::expected<std::vector<std::pair<std::string, std::string>>, ErrorCode>
    CtrlLoadAll(CtrlTable table) override {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        auto it = ctrl_tables_.find(table);
        if (it == ctrl_tables_.end()) {
            return std::vector<std::pair<std::string, std::string>>{};
        }
        return std::vector<std::pair<std::string, std::string>>(
            it->second.begin(), it->second.end());
    }

    ErrorCode CtrlMutate(uint64_t epoch,
                         std::span<const EncodedCtrlOp> ops) override {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        if (ErrorCode err = CheckWriteEpochLocked(epoch);
            err != ErrorCode::OK) {
            return err;
        }
        for (const auto& op : ops) {
            if (op.blob.has_value()) {
                ctrl_tables_[op.table][std::string(op.key)] = *op.blob;
            } else if (auto it = ctrl_tables_.find(op.table);
                       it != ctrl_tables_.end()) {
                if (auto k = it->second.find(op.key); k != it->second.end()) {
                    it->second.erase(k);
                }
            }
        }
        return ErrorCode::OK;
    }

    // Test-only accessors for fencing / corruption / rollback checks.
    uint64_t FencedEpochForTest() const {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        return fenced_epoch_;
    }

    std::optional<std::string> GetRawObjectBlob(std::string_view tenant_id,
                                                std::string_view key) const {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        auto it = objects_.find(
            ObjectMapKey{std::string(tenant_id), std::string(key)});
        return it == objects_.end() ? std::nullopt
                                    : std::optional<std::string>(it->second);
    }

    void PutRawObjectBlobForTest(std::string tenant_id, std::string key,
                                 std::string blob) {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        objects_[ObjectMapKey{std::move(tenant_id), std::move(key)}] =
            std::move(blob);
    }

    void PutRawSegmentAllocBlobForTest(std::string seg_id, uint64_t offset,
                                       std::string blob) {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        seg_allocs_[std::move(seg_id)][offset] = std::move(blob);
    }

   private:
    using ObjectMapKey = std::pair<std::string, std::string>;

    ErrorCode CheckWriteEpochLocked(uint64_t epoch) const {
        if (epoch == 0) {
            return ErrorCode::INVALID_PARAMS;
        }
        if (server_side_epoch_fence_ && epoch < fenced_epoch_) {
            return ErrorCode::STALE_EPOCH;
        }
        return ErrorCode::OK;
    }

    const bool server_side_epoch_fence_;
    mutable std::shared_mutex mutex_;
    uint64_t fenced_epoch_ = 0;
    std::optional<std::string> schema_meta_;
    std::map<ObjectMapKey, std::string> objects_;
    std::map<std::string, std::map<uint64_t, std::string>, std::less<>>
        seg_allocs_;
    std::map<CtrlTable, std::map<std::string, std::string, std::less<>>>
        ctrl_tables_;
};

}  // namespace persistence
}  // namespace ha
}  // namespace mooncake
