#include "ha/oplog/oplog_manager.h"

#include <algorithm>
#include <chrono>
#include <limits>
#include <xxhash.h>
#include <glog/logging.h>

#include "ha/oplog/oplog_store.h"

namespace mooncake {

OpLogManager::OpLogManager() = default;

void OpLogManager::set_op_log_store(std::shared_ptr<OpLogStore> oplog_store) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    oplog_store_ = oplog_store;
}

void OpLogManager::request_stop_writing() {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    auto store = oplog_store_;
    lock.unlock();
    if (store) {
        store->request_stop_writing();
    }
}

void OpLogManager::stop_writing() {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    auto store = oplog_store_;
    lock.unlock();
    if (store) {
        store->stop_writing();
    }
}

OpLogDrainResult OpLogManager::drain_writing(uint32_t timeout_ms) {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    auto store = oplog_store_;
    lock.unlock();
    if (!store) {
        return {};
    }
    return store->drain_writing(timeout_ms);
}

uint64_t OpLogManager::append(OpType type, const std::string& key,
                              const std::string& payload) {
    OpLogEntry entry;
    entry.op_type = type;
    entry.object_key = key;
    entry.payload = payload;
    entry.timestamp_ms = now_ms_();
    entry.checksum = compute_checksum_(entry.payload);
    entry.prefix_hash = compute_prefix_hash_(entry.object_key);

    std::unique_lock<std::shared_mutex> lock(mutex_);
    entry.sequence_id = ++last_seq_id_;
    const uint64_t seq = entry.sequence_id;  // save before potential unlock

    if (buffer_.size() >= MAX_BUFFER_ENTRIES) {
        buffer_.pop_front();
        ++first_seq_id_;
    }

    buffer_.emplace_back(entry);  // Copy entry to buffer

    // Write to etcd if EtcdOpLogStore is set.
    // Strategy: PUT_END is async (sync=false) — only pushes to batch queue
    // (microsecond-level), safe to hold mutex_.
    // REMOVE / PUT_REVOKE are sync (sync=true) — blocks until etcd confirms
    // persistence; must release mutex_ to avoid blocking other Append calls
    // during the wait.  The caller relies on sync semantics to know the
    // entry is durable before freeing/reusing associated memory.
    if (oplog_store_) {
        bool sync = (type != OpType::PUT_END);
        if (sync) {
            // Release lock before the blocking wait to avoid holding
            // mutex_ for the entire etcd round-trip.
            lock.unlock();
        }
        ErrorCode err = oplog_store_->write_op_log(entry, sync);
        if (err != ErrorCode::OK) {
            LOG(WARNING) << "Failed to write OpLog to store, sequence_id="
                         << seq
                         << ", but entry is in memory buffer, error=" << err;
        }
    }

    return seq;
}

OpLogEntry OpLogManager::allocate_entry(OpType type, const std::string& key,
                                        const std::string& payload) {
    OpLogEntry entry;
    entry.op_type = type;
    entry.object_key = key;
    entry.payload = payload;
    entry.timestamp_ms = now_ms_();
    entry.checksum = compute_checksum_(entry.payload);
    entry.prefix_hash = compute_prefix_hash_(entry.object_key);

    std::unique_lock<std::shared_mutex> lock(mutex_);
    entry.sequence_id = ++last_seq_id_;

    if (buffer_.size() >= MAX_BUFFER_ENTRIES) {
        buffer_.pop_front();
        ++first_seq_id_;
    }
    buffer_.emplace_back(entry);
    return entry;
}

ErrorCode OpLogManager::persist_entry(const OpLogEntry& entry,
                                      bool sync) const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    auto store = oplog_store_;
    lock.unlock();
    if (!store) {
        LOG_EVERY_N(ERROR, 100)
            << "OpLogManager::persist_entry missing store, sequence_id="
            << entry.sequence_id << ", error=" << ErrorCode::INTERNAL_ERROR;
        return ErrorCode::INTERNAL_ERROR;
    }
    return store->write_op_log(entry, sync);
}

tl::expected<uint64_t, ErrorCode> OpLogManager::append_and_persist(
    OpType type, const std::string& key, const std::string& payload,
    bool sync) {
    // Seq pre-allocation semantics: allocate first, then persist.
    OpLogEntry entry = allocate_entry(type, key, payload);
    ErrorCode err = persist_entry(entry, sync);
    if (err != ErrorCode::OK) {
        LOG_EVERY_N(ERROR, 100)
            << "OpLogManager::append_and_persist failed, sequence_id="
            << entry.sequence_id << ", op_type=" << static_cast<int>(type)
            << ", sync=" << sync << ", error=" << err;
        return tl::make_unexpected(err);
    }
    return entry.sequence_id;
}

uint64_t OpLogManager::get_last_sequence_id() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return last_seq_id_;
}

tl::expected<uint64_t, ErrorCode> OpLogManager::read_latest_op_log_sequence_id()
    const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    auto store = oplog_store_;
    lock.unlock();
    if (!store) {
        LOG_EVERY_N(ERROR, 100)
            << __func__
            << ": missing OpLog store, error=" << ErrorCode::INTERNAL_ERROR;
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    uint64_t sequence_id = 0;
    ErrorCode err = store->get_latest_sequence_id(sequence_id);
    if (err != ErrorCode::OK) {
        LOG_EVERY_N(ERROR, 100)
            << __func__ << ": failed to read OpLog sequence, error=" << err;
        return tl::make_unexpected(err);
    }
    return sequence_id;
}

tl::expected<uint64_t, ErrorCode>
OpLogManager::get_local_committed_sequence_id() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    auto store = oplog_store_;
    lock.unlock();
    if (!store) {
        LOG_EVERY_N(ERROR, 100)
            << __func__
            << ": missing OpLog store, error=" << ErrorCode::INTERNAL_ERROR;
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    uint64_t sequence_id = 0;
    ErrorCode err = store->get_local_committed_sequence_id(sequence_id);
    if (err != ErrorCode::OK) {
        LOG_EVERY_N(ERROR, 100)
            << __func__ << ": failed to read OpLog sequence, error=" << err;
        return tl::make_unexpected(err);
    }
    return sequence_id;
}

tl::expected<std::vector<OpLogEntry>, ErrorCode>
OpLogManager::get_buffered_entries_after(uint64_t sequence_id) const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    if (sequence_id >= last_seq_id_) {
        return std::vector<OpLogEntry>();
    }
    if (buffer_.empty() || sequence_id + 1 < first_seq_id_) {
        LOG(WARNING) << "OpLogManager: requested buffered OpLog range is no "
                        "longer available"
                     << ", sequence_id=" << sequence_id
                     << ", first_seq_id=" << first_seq_id_
                     << ", last_seq_id=" << last_seq_id_;
        return tl::make_unexpected(ErrorCode::OPLOG_ENTRY_NOT_FOUND);
    }

    std::vector<OpLogEntry> entries;
    entries.reserve(last_seq_id_ - sequence_id);
    for (const auto& entry : buffer_) {
        if (entry.sequence_id > sequence_id) {
            entries.push_back(entry);
        }
    }
    return entries;
}

ErrorCode OpLogManager::set_initial_sequence_id(uint64_t sequence_id) {
    std::shared_ptr<OpLogStore> store;
    {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        store = oplog_store_;
    }
    uint64_t persisted_latest = 0;
    if (store) {
        // Do not hold the manager lock over I/O: RequestStopWriting must
        // remain responsive if leadership is lost during initialization.
        uint64_t local_committed = 0;
        auto err = store->get_local_committed_sequence_id(local_committed);
        if (err != ErrorCode::OK) {
            LOG(ERROR) << "Cannot initialize OpLog sequence, failed to read "
                          "local committed sequence, requested="
                       << sequence_id << ", error=" << err;
            return err;
        }
        err = store->get_latest_sequence_id(persisted_latest);
        if (err != ErrorCode::OK) {
            LOG(ERROR) << "Cannot initialize OpLog sequence, failed to read "
                          "latest sequence, requested="
                       << sequence_id << ", error=" << err;
            return err;
        }
        if (local_committed != persisted_latest) {
            LOG(ERROR) << "Cannot initialize OpLog sequence: latest changed "
                          "since writer initialization"
                       << ", local_committed=" << local_committed
                       << ", persisted_latest=" << persisted_latest;
            return ErrorCode::INTERNAL_ERROR;
        }
    }

    std::unique_lock<std::shared_mutex> lock(mutex_);
    if (last_seq_id_ != 0 || !buffer_.empty() || store != oplog_store_) {
        LOG(ERROR)
            << "Cannot initialize OpLog sequence: manager was used or store "
               "changed during initialization "
            << "(last_seq_id_=" << last_seq_id_
            << ", buffer_size=" << buffer_.size() << ")";
        return ErrorCode::INVALID_PARAMS;
    }
    const auto initial_sequence_id = std::max(sequence_id, persisted_latest);
    if (initial_sequence_id == std::numeric_limits<uint64_t>::max()) {
        LOG(ERROR) << "Cannot initialize OpLog sequence: sequence exhausted"
                   << ", initial_sequence_id=" << initial_sequence_id;
        return ErrorCode::INVALID_PARAMS;
    }
    if (store) {
        auto err = store->set_local_committed_sequence_id(initial_sequence_id);
        if (err != ErrorCode::OK) {
            LOG(ERROR) << "Cannot initialize OpLog local checkpoint"
                       << ", sequence_id=" << initial_sequence_id
                       << ", error=" << ToString(err);
            return err;
        }
    }
    last_seq_id_ = initial_sequence_id;
    first_seq_id_ = initial_sequence_id + 1;
    LOG(INFO) << "OpLogManager initial sequence_id set to "
              << initial_sequence_id << ", restored_sequence_id=" << sequence_id
              << ", persisted_latest=" << persisted_latest;
    return ErrorCode::OK;
}

size_t OpLogManager::get_entry_count() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return buffer_.size();
}

ErrorCode OpLogManager::cleanup_op_log_before(uint64_t before_sequence_id) {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    if (!oplog_store_) {
        return ErrorCode::OK;
    }
    return oplog_store_->cleanup_op_log_before(before_sequence_id);
}

uint64_t OpLogManager::now_ms_() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(steady_clock::now().time_since_epoch())
        .count();
}

uint32_t OpLogManager::compute_checksum_(const std::string& data) {
    // Use xxHash XXH32 for a fast, deterministic 32-bit checksum.
    // Requires linking against xxHash (e.g., libxxhash) and including
    // <xxhash.h>.
    return static_cast<uint32_t>(XXH32(data.data(), data.size(), 0));
}

uint32_t OpLogManager::compute_prefix_hash_(const std::string& key) {
    if (key.empty()) {
        return 0;
    }
    // Use XXH32 for consistency with compute_checksum_ and better performance.
    // XXH32 provides faster hashing and lower collision rate than std::hash.
    // Computing hash for the entire key ensures better distribution and fewer
    // collisions.
    return static_cast<uint32_t>(XXH32(key.data(), key.size(), 0));
}

bool OpLogManager::verify_checksum(const OpLogEntry& entry) {
    uint32_t computed = compute_checksum_(entry.payload);
    return computed == entry.checksum;
}

bool OpLogManager::validate_entry_size(const OpLogEntry& entry,
                                       std::string* reason) {
    if (entry.object_key.size() > MAX_OBJECT_KEY_SIZE) {
        if (reason) {
            *reason = "object_key too large: size=" +
                      std::to_string(entry.object_key.size());
        }
        return false;
    }
    if (entry.payload.size() > MAX_PAYLOAD_SIZE) {
        if (reason) {
            *reason = "payload too large: size=" +
                      std::to_string(entry.payload.size());
        }
        return false;
    }
    return true;
}

}  // namespace mooncake
