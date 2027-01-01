#include "ha/oplog/localfs_oplog_store.h"

#include <glog/logging.h>

#include <algorithm>
#include <cstring>
#include <filesystem>
#include <fstream>

#include <fcntl.h>
#include <unistd.h>

#include "ha/oplog/oplog_serializer.h"
#include "ha/oplog/polling_oplog_change_notifier.h"

namespace fs = std::filesystem;

namespace mooncake {

// ============================================================
// Constructor / Destructor
// ============================================================

LocalFsOpLogStore::LocalFsOpLogStore(const std::string& cluster_id,
                                     const std::string& root_dir,
                                     bool enable_batch_write,
                                     int poll_interval_ms)
    : cluster_id_(cluster_id),
      root_dir_(root_dir),
      cluster_dir_(root_dir + "/" + cluster_id),
      enable_batch_write_(enable_batch_write),
      poll_interval_ms_(poll_interval_ms) {
    if (!NormalizeAndValidateClusterId(cluster_id_)) {
        LOG(FATAL) << "Invalid cluster_id for LocalFsOpLogStore: '"
                   << cluster_id
                   << "'. Allowed chars: [A-Za-z0-9_.-/], max_len=128.";
    }
    // Rebuild cluster_dir_ after normalization.
    cluster_dir_ = root_dir_ + "/" + cluster_id_;
}

LocalFsOpLogStore::~LocalFsOpLogStore() {
    if (batch_write_running_.load()) {
        batch_write_running_.store(false);
        cv_batch_updated_.notify_all();
        if (batch_write_thread_.joinable()) {
            batch_write_thread_.join();
        }
    }
    // Final flush of any remaining entries
    if (!pending_batch_.empty()) {
        flush_batch_();
    }
    // Notify any sync waiters so they don't block forever
    cv_sync_completed_.notify_all();
}

// ============================================================
// Init
// ============================================================

ErrorCode LocalFsOpLogStore::init() {
    try {
        fs::create_directories(segments_dir_());
    } catch (const fs::filesystem_error& e) {
        LOG(ERROR) << "LocalFsOpLogStore::Init: failed to create directories: "
                   << e.what() << ", error=" << ErrorCode::INTERNAL_ERROR;
        return ErrorCode::INTERNAL_ERROR;
    }

    cleanup_temp_files_();

    if (enable_batch_write_) {
        // Writer: initialize latest file if not exists
        std::string latest_path = latest_file_path_();
        if (!fs::exists(latest_path)) {
            auto err = atomic_write_file_(latest_path, "0");
            if (err != ErrorCode::OK) {
                LOG(ERROR) << "LocalFsOpLogStore::Init: failed to create "
                              "latest file, error="
                           << err;
                return err;
            }
        }

        auto recover_err = recover_persisted_state_();
        if (recover_err != ErrorCode::OK) {
            LOG(ERROR) << "LocalFsOpLogStore::Init: failed to recover "
                          "persisted state, error="
                       << recover_err;
            return recover_err;
        }

        // Start batch write thread
        batch_write_running_.store(true);
        batch_write_thread_ =
            std::thread(&LocalFsOpLogStore::batch_write_loop_, this);
    }

    return ErrorCode::OK;
}

// ============================================================
// Path helpers
// ============================================================

std::string LocalFsOpLogStore::segments_dir_() const {
    return cluster_dir_ + "/segments";
}

std::string LocalFsOpLogStore::snapshots_dir_() const {
    return cluster_dir_ + "/snapshots";
}

std::string LocalFsOpLogStore::latest_file_path_() const {
    return cluster_dir_ + "/latest";
}

std::string LocalFsOpLogStore::build_segment_filename_(uint64_t min_seq,
                                                       uint64_t max_seq) const {
    char buf[128];
    snprintf(buf, sizeof(buf), "seg_%020lu_%020lu", min_seq, max_seq);
    return segments_dir_() + "/" + buf;
}

std::string LocalFsOpLogStore::build_snapshot_path_(
    const std::string& snapshot_id) const {
    return snapshots_dir_() + "/" + snapshot_id;
}

// ============================================================
// Atomic file write
// ============================================================

ErrorCode LocalFsOpLogStore::atomic_write_file_(const std::string& target_path,
                                                const std::string& content) {
    return atomic_write_file_(target_path, content.data(), content.size());
}

ErrorCode LocalFsOpLogStore::atomic_write_file_(const std::string& target_path,
                                                const void* data, size_t size) {
    std::string tmp_path = target_path + ".tmp";
    int fd = ::open(tmp_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) {
        LOG(ERROR) << "AtomicWriteFile: open failed: " << tmp_path
                   << ", errno=" << errno;
        return ErrorCode::INTERNAL_ERROR;
    }

    const char* ptr = static_cast<const char*>(data);
    size_t remaining = size;
    while (remaining > 0) {
        ssize_t written = ::write(fd, ptr, remaining);
        if (written < 0) {
            if (errno == EINTR) continue;
            LOG(ERROR) << "AtomicWriteFile: write failed: " << tmp_path
                       << ", errno=" << errno;
            ::close(fd);
            ::unlink(tmp_path.c_str());
            return ErrorCode::INTERNAL_ERROR;
        }
        ptr += written;
        remaining -= static_cast<size_t>(written);
    }

    if (::fsync(fd) != 0) {
        LOG(ERROR) << "AtomicWriteFile: fsync failed: " << tmp_path
                   << ", errno=" << errno;
        ::close(fd);
        ::unlink(tmp_path.c_str());
        return ErrorCode::INTERNAL_ERROR;
    }
    ::close(fd);

    if (::rename(tmp_path.c_str(), target_path.c_str()) != 0) {
        LOG(ERROR) << "AtomicWriteFile: rename failed: " << tmp_path << " -> "
                   << target_path << ", errno=" << errno;
        ::unlink(tmp_path.c_str());
        return ErrorCode::INTERNAL_ERROR;
    }

    // fsync parent directory to ensure the new directory entry is durable.
    // Critical for DFS mounts where rename visibility is not guaranteed
    // without an explicit directory sync.
    std::string parent_dir = fs::path(target_path).parent_path().string();
    int dir_fd = ::open(parent_dir.c_str(), O_RDONLY | O_DIRECTORY);
    if (dir_fd >= 0) {
        ::fsync(dir_fd);
        ::close(dir_fd);
    }

    return ErrorCode::OK;
}

// ============================================================
// Cleanup temp files
// ============================================================

void LocalFsOpLogStore::cleanup_temp_files_() {
    try {
        for (auto& dir : {segments_dir_(), cluster_dir_}) {
            if (!fs::exists(dir)) continue;
            for (auto& entry : fs::directory_iterator(dir)) {
                if (entry.path().extension() == ".tmp") {
                    fs::remove(entry.path());
                    LOG(INFO) << "Cleaned up temp file: " << entry.path();
                }
            }
        }
    } catch (const fs::filesystem_error& e) {
        LOG(WARNING) << "CleanupTempFiles: " << e.what();
    }
}

// ============================================================
// File read helper
// ============================================================

ErrorCode LocalFsOpLogStore::read_uint64_from_file_(const std::string& filepath,
                                                    uint64_t& value) const {
    std::ifstream f(filepath);
    if (!f) {
        return ErrorCode::INTERNAL_ERROR;
    }
    std::string content;
    f >> content;
    try {
        value = std::stoull(content);
    } catch (...) {
        LOG_EVERY_N(ERROR, 100) << "Invalid OpLog sequence in " << filepath
                                << ", error=" << ErrorCode::INTERNAL_ERROR;
        return ErrorCode::INTERNAL_ERROR;
    }
    return ErrorCode::OK;
}

// ============================================================
// Snapshot ID validation
// ============================================================

bool LocalFsOpLogStore::validate_snapshot_id_(const std::string& snapshot_id) {
    if (snapshot_id.empty()) return false;
    if (snapshot_id.find('/') != std::string::npos) return false;
    if (snapshot_id.find("..") != std::string::npos) return false;
    if (snapshot_id.find('\0') != std::string::npos) return false;
    return true;
}

// ============================================================
// Segment filename parsing
// ============================================================

bool LocalFsOpLogStore::parse_segment_filename_(const std::string& filename,
                                                uint64_t& min_seq,
                                                uint64_t& max_seq) {
    // Expected format: seg_XXXXXXXXXXXXXXXXXXXX_XXXXXXXXXXXXXXXXXXXX
    if (filename.size() < 45) return false;
    if (filename.substr(0, 4) != "seg_") return false;
    try {
        min_seq = std::stoull(filename.substr(4, 20));
        max_seq = std::stoull(filename.substr(25, 20));
        return true;
    } catch (...) {
        return false;
    }
}

std::vector<LocalFsOpLogStore::SegmentInfo> LocalFsOpLogStore::list_segments_()
    const {
    std::vector<SegmentInfo> segments;
    std::string seg_dir = segments_dir_();
    if (!fs::exists(seg_dir)) return segments;

    try {
        for (auto& entry : fs::directory_iterator(seg_dir)) {
            if (entry.path().extension() == ".tmp") continue;
            std::string filename = entry.path().filename().string();
            uint64_t min_seq = 0, max_seq = 0;
            if (parse_segment_filename_(filename, min_seq, max_seq)) {
                segments.push_back({filename, min_seq, max_seq});
            }
        }
    } catch (const fs::filesystem_error& e) {
        LOG(WARNING) << "ListSegments: " << e.what();
    }

    // Sort by min_seq
    std::sort(segments.begin(), segments.end(),
              [](const SegmentInfo& a, const SegmentInfo& b) {
                  return a.min_seq < b.min_seq;
              });
    return segments;
}

ErrorCode LocalFsOpLogStore::normalize_batch_entries_(
    std::vector<BatchEntry>& entries) const {
    if (entries.empty()) {
        return ErrorCode::OK;
    }

    std::sort(entries.begin(), entries.end(),
              [](const BatchEntry& a, const BatchEntry& b) {
                  return a.sequence_id < b.sequence_id;
              });

    std::vector<BatchEntry> normalized;
    normalized.reserve(entries.size());
    for (auto& entry : entries) {
        if (normalized.empty() ||
            normalized.back().sequence_id != entry.sequence_id) {
            normalized.push_back(std::move(entry));
            continue;
        }

        if (normalized.back().serialized_value != entry.serialized_value) {
            LOG(ERROR) << "NormalizeBatchEntries: fencing violation for seq="
                       << entry.sequence_id << " inside pending batch";
            return ErrorCode::INTERNAL_ERROR;
        }

        normalized.back().is_sync = normalized.back().is_sync || entry.is_sync;
    }

    entries = std::move(normalized);
    return ErrorCode::OK;
}

ErrorCode LocalFsOpLogStore::verify_persisted_entry_matches_(
    uint64_t sequence_id, const std::string& serialized_value) {
    OpLogEntry existing_entry;
    ErrorCode err = read_op_log(sequence_id, existing_entry);
    if (err != ErrorCode::OK) {
        if (err != ErrorCode::OPLOG_ENTRY_NOT_FOUND) {
            LOG(ERROR) << "VerifyPersistedEntryMatches: seq=" << sequence_id
                       << " marked persisted but read failed, err="
                       << static_cast<int>(err);
        }
        return err;
    }

    if (SerializeOpLogEntry(existing_entry) != serialized_value) {
        LOG(ERROR) << "VerifyPersistedEntryMatches: fencing violation for "
                   << "persisted seq=" << sequence_id;
        return ErrorCode::INTERNAL_ERROR;
    }

    return ErrorCode::OK;
}

ErrorCode LocalFsOpLogStore::recover_persisted_state_() {
    uint64_t max_seq = 0;
    ErrorCode err = get_max_sequence_id(max_seq);
    if (err == ErrorCode::OPLOG_ENTRY_NOT_FOUND) {
        last_persisted_seq_id_.store(0);
        return update_latest_sequence_id(0);
    }
    if (err != ErrorCode::OK) {
        LOG(ERROR) << "RecoverPersistedState: failed to inspect segments, err="
                   << static_cast<int>(err);
        return err;
    }

    last_persisted_seq_id_.store(max_seq);

    uint64_t latest_seq = 0;
    ErrorCode latest_err = get_latest_sequence_id(latest_seq);
    if (latest_err != ErrorCode::OK || latest_seq != max_seq) {
        ErrorCode update_err = update_latest_sequence_id(max_seq);
        if (update_err != ErrorCode::OK) {
            LOG(ERROR) << "RecoverPersistedState: failed to refresh latest "
                          "file to seq="
                       << max_seq;
            return update_err;
        }
    }

    return ErrorCode::OK;
}

// ============================================================
// Segment file I/O
// ============================================================

ErrorCode LocalFsOpLogStore::write_segment_file_(
    const std::vector<BatchEntry>& entries) {
    if (entries.empty()) return ErrorCode::OK;

    uint64_t min_seq = entries.front().sequence_id;
    uint64_t max_seq = entries.back().sequence_id;

    // Build file content: header + length-prefixed entries
    std::string content;

    // Reserve approximate size
    size_t estimated_size = SEGMENT_HEADER_SIZE;
    for (const auto& e : entries) {
        estimated_size += sizeof(uint32_t) + e.serialized_value.size();
    }
    content.reserve(estimated_size);

    // Header
    SegmentHeader header;
    std::memcpy(header.magic, SEGMENT_MAGIC, 4);
    header.version = SEGMENT_VERSION;
    header.min_seq = min_seq;
    header.max_seq = max_seq;
    header.entry_count = static_cast<uint32_t>(entries.size());
    header.reserved = 0;

    content.append(reinterpret_cast<const char*>(&header), sizeof(header));

    // Entries: [uint32_t length][serialized_value]
    for (const auto& e : entries) {
        uint32_t len = static_cast<uint32_t>(e.serialized_value.size());
        content.append(reinterpret_cast<const char*>(&len), sizeof(len));
        content.append(e.serialized_value);
    }

    std::string filepath = build_segment_filename_(min_seq, max_seq);
    return atomic_write_file_(filepath, content.data(), content.size());
}

ErrorCode LocalFsOpLogStore::read_segment_header_(const std::string& filepath,
                                                  SegmentHeader& header) {
    std::ifstream f(filepath, std::ios::binary);
    if (!f) {
        LOG(ERROR) << "ReadSegmentHeader: cannot open " << filepath;
        return ErrorCode::INTERNAL_ERROR;
    }

    f.read(reinterpret_cast<char*>(&header), sizeof(header));
    if (!f || static_cast<size_t>(f.gcount()) < sizeof(header)) {
        LOG(ERROR) << "ReadSegmentHeader: truncated header in " << filepath;
        return ErrorCode::INTERNAL_ERROR;
    }

    if (std::memcmp(header.magic, SEGMENT_MAGIC, 4) != 0) {
        LOG(ERROR) << "ReadSegmentHeader: bad magic in " << filepath;
        return ErrorCode::INTERNAL_ERROR;
    }

    if (header.version != SEGMENT_VERSION) {
        LOG(ERROR) << "ReadSegmentHeader: unsupported version "
                   << header.version << " in " << filepath;
        return ErrorCode::INTERNAL_ERROR;
    }

    return ErrorCode::OK;
}

ErrorCode LocalFsOpLogStore::read_segment_entries_(
    const std::string& filepath, std::vector<OpLogEntry>& entries) {
    SegmentHeader header;
    auto err = read_segment_header_(filepath, header);
    if (err != ErrorCode::OK) return err;

    // Re-open and skip past header to read entries
    std::ifstream f(filepath, std::ios::binary);
    if (!f) {
        LOG(ERROR) << "ReadSegmentEntries: cannot open " << filepath;
        return ErrorCode::INTERNAL_ERROR;
    }
    f.seekg(sizeof(SegmentHeader));

    for (uint32_t i = 0; i < header.entry_count; ++i) {
        uint32_t len = 0;
        f.read(reinterpret_cast<char*>(&len), sizeof(len));
        if (!f) {
            LOG(ERROR) << "ReadSegmentEntries: truncated entry length at "
                       << "entry " << i << " in " << filepath;
            return ErrorCode::INTERNAL_ERROR;
        }

        std::string buf(len, '\0');
        f.read(buf.data(), len);
        if (!f) {
            LOG(ERROR) << "ReadSegmentEntries: truncated entry data at "
                       << "entry " << i << " in " << filepath;
            return ErrorCode::INTERNAL_ERROR;
        }

        OpLogEntry entry;
        if (!DeserializeOpLogEntry(buf, entry)) {
            LOG(ERROR) << "ReadSegmentEntries: failed to deserialize entry "
                       << i << " in " << filepath;
            return ErrorCode::INTERNAL_ERROR;
        }
        entries.push_back(std::move(entry));
    }

    return ErrorCode::OK;
}

// ============================================================
// Write path (Group Commit)
// ============================================================

ErrorCode LocalFsOpLogStore::write_op_log(const OpLogEntry& entry, bool sync) {
    if (!enable_batch_write_) {
        LOG(ERROR) << "WriteOpLog called on READER instance";
        return ErrorCode::INVALID_PARAMS;
    }

    if (!batch_write_running_.load()) {
        LOG(ERROR) << "WriteOpLog called after shutdown";
        return ErrorCode::INTERNAL_ERROR;
    }

    // Serialize entry
    std::string serialized = SerializeOpLogEntry(entry);

    // Idempotent retry / fencing check for already-persisted sequence IDs.
    // Note: last_persisted_seq_id_ is only a high watermark. With pre-
    // allocated sequence IDs, larger seq may flush before a smaller retry.
    // So a cache hit here must still verify the concrete persisted record.
    if (last_persisted_seq_id_.load() >= entry.sequence_id) {
        ErrorCode verify_err =
            verify_persisted_entry_matches_(entry.sequence_id, serialized);
        if (verify_err == ErrorCode::OK) {
            return ErrorCode::OK;
        }
        if (verify_err != ErrorCode::OPLOG_ENTRY_NOT_FOUND) {
            return verify_err;
        }
    }

    {
        std::lock_guard<std::mutex> lock(batch_mutex_);
        pending_batch_.push_back({serialized, entry.sequence_id, sync});
    }

    // Always notify — spurious wakeup is cheap, data race is not
    cv_batch_updated_.notify_one();

    if (sync) {
        // Wait for the specific sequence to become durably readable.
        std::unique_lock<std::mutex> lock(batch_mutex_);
        bool flushed = cv_sync_completed_.wait_for(
            lock, std::chrono::milliseconds(SYNC_WAIT_TIMEOUT_MS), [&] {
                if (last_persisted_seq_id_.load() < entry.sequence_id) {
                    return false;
                }
                return verify_persisted_entry_matches_(
                           entry.sequence_id, serialized) == ErrorCode::OK;
            });
        if (!flushed) {
            LOG(ERROR) << "WriteOpLog sync wait timed out for seq="
                       << entry.sequence_id;
            return ErrorCode::INTERNAL_ERROR;
        }
    }

    return ErrorCode::OK;
}

void LocalFsOpLogStore::batch_write_loop_() {
    while (batch_write_running_.load()) {
        {
            std::unique_lock<std::mutex> lock(batch_mutex_);
            if (pending_batch_.empty()) {
                cv_batch_updated_.wait_for(
                    lock, std::chrono::milliseconds(BATCH_TIMEOUT_MS));
            }
            if (!batch_write_running_.load() && pending_batch_.empty()) {
                break;
            }
        }
        flush_batch_();
    }
}

void LocalFsOpLogStore::flush_batch_() {
    std::deque<BatchEntry> batch_to_write;
    {
        std::lock_guard<std::mutex> lock(batch_mutex_);
        if (pending_batch_.empty()) return;
        batch_to_write.swap(pending_batch_);
    }

    std::vector<BatchEntry> entries(
        std::make_move_iterator(batch_to_write.begin()),
        std::make_move_iterator(batch_to_write.end()));
    ErrorCode normalize_err = normalize_batch_entries_(entries);
    if (normalize_err != ErrorCode::OK) {
        LOG(ERROR) << "FlushBatch: invalid duplicate sequence detected in "
                      "pending batch";
        cv_sync_completed_.notify_all();
        return;
    }

    // Retry on failure
    ErrorCode err = ErrorCode::INTERNAL_ERROR;
    for (int retry = 0; retry < FLUSH_RETRY_COUNT; ++retry) {
        err = write_segment_file_(entries);
        if (err == ErrorCode::OK) break;
        LOG(WARNING) << "FlushBatch: WriteSegmentFile failed, retry "
                     << (retry + 1) << "/" << FLUSH_RETRY_COUNT
                     << ", error=" << err;
        if (retry + 1 < FLUSH_RETRY_COUNT) {
            std::this_thread::sleep_for(
                std::chrono::milliseconds(FLUSH_RETRY_INTERVAL_MS));
        }
    }

    if (err != ErrorCode::OK) {
        LOG(ERROR) << "FlushBatch: all retries failed, " << entries.size()
                   << " entries lost (seq " << entries.front().sequence_id
                   << " - " << entries.back().sequence_id << "), error=" << err;
        // Notify sync waiters so they don't block forever
        cv_sync_completed_.notify_all();
        return;
    }

    // Update last_persisted_seq_id_
    uint64_t max_seq = entries.back().sequence_id;
    last_persisted_seq_id_.store(max_seq);

    // Update latest file
    const auto latest_error =
        atomic_write_file_(latest_file_path_(), std::to_string(max_seq));
    if (latest_error != ErrorCode::OK) {
        LOG_EVERY_N(ERROR, 100)
            << "Failed to update latest OpLog sequence, cluster=" << cluster_id_
            << ", sequence_id=" << max_seq << ", error=" << latest_error;
    }

    // Notify sync waiters
    cv_sync_completed_.notify_all();
}

// ============================================================
// Read path
// ============================================================

ErrorCode LocalFsOpLogStore::read_op_log(uint64_t sequence_id,
                                         OpLogEntry& entry) {
    auto segments = list_segments_();

    // Binary search for the segment containing sequence_id
    auto it = std::lower_bound(
        segments.begin(), segments.end(), sequence_id,
        [](const SegmentInfo& seg, uint64_t seq) { return seg.max_seq < seq; });

    if (it == segments.end()) {
        return ErrorCode::OPLOG_ENTRY_NOT_FOUND;
    }

    // Check if sequence_id is within this segment's range
    if (sequence_id < it->min_seq || sequence_id > it->max_seq) {
        return ErrorCode::OPLOG_ENTRY_NOT_FOUND;
    }

    std::string filepath = segments_dir_() + "/" + it->filename;
    std::vector<OpLogEntry> entries;
    auto err = read_segment_entries_(filepath, entries);
    if (err != ErrorCode::OK) return err;

    for (auto& e : entries) {
        if (e.sequence_id == sequence_id) {
            entry = std::move(e);
            return ErrorCode::OK;
        }
    }

    return ErrorCode::OPLOG_ENTRY_NOT_FOUND;
}

ErrorCode LocalFsOpLogStore::read_op_log_since(
    uint64_t start_sequence_id, size_t limit,
    std::vector<OpLogEntry>& entries) {
    entries.clear();
    auto segments = list_segments_();

    // Find first segment that could contain entries after start_sequence_id
    auto it =
        std::lower_bound(segments.begin(), segments.end(), start_sequence_id,
                         [](const SegmentInfo& seg, uint64_t seq) {
                             return seg.max_seq <= seq;
                         });

    for (; it != segments.end() && entries.size() < limit; ++it) {
        std::string filepath = segments_dir_() + "/" + it->filename;
        std::vector<OpLogEntry> seg_entries;
        auto err = read_segment_entries_(filepath, seg_entries);
        if (err != ErrorCode::OK) {
            LOG(ERROR) << "ReadOpLogSince: corrupted segment " << it->filename
                       << ", aborting read to prevent oplog gaps";
            return err;
        }

        for (auto& e : seg_entries) {
            if (e.sequence_id > start_sequence_id) {
                entries.push_back(std::move(e));
                if (entries.size() >= limit) break;
            }
        }
    }

    return ErrorCode::OK;
}

// ============================================================
// Sequence ID management
// ============================================================

ErrorCode LocalFsOpLogStore::get_latest_sequence_id(uint64_t& sequence_id) {
    std::string latest_path = latest_file_path_();
    auto err = read_uint64_from_file_(latest_path, sequence_id);
    if (err != ErrorCode::OK) {
        // File doesn't exist yet — default to 0
        sequence_id = 0;
        return ErrorCode::OK;
    }
    return ErrorCode::OK;
}

ErrorCode LocalFsOpLogStore::get_max_sequence_id(uint64_t& sequence_id) {
    auto segments = list_segments_();
    if (segments.empty()) {
        return ErrorCode::OPLOG_ENTRY_NOT_FOUND;
    }

    sequence_id = segments.back().max_seq;
    return ErrorCode::OK;
}

ErrorCode LocalFsOpLogStore::update_latest_sequence_id(uint64_t sequence_id) {
    return atomic_write_file_(latest_file_path_(), std::to_string(sequence_id));
}

// ============================================================
// Snapshot operations
// ============================================================

ErrorCode LocalFsOpLogStore::record_snapshot_sequence_id(
    const std::string& snapshot_id, uint64_t sequence_id) {
    if (!validate_snapshot_id_(snapshot_id)) {
        LOG_EVERY_N(ERROR, 100)
            << __func__ << ": invalid snapshot ID, cluster=" << cluster_id_
            << ", id_length=" << snapshot_id.size()
            << ", error=" << ErrorCode::INVALID_PARAMS;
        return ErrorCode::INVALID_PARAMS;
    }
    // Create snapshots directory lazily on first write
    try {
        fs::create_directories(snapshots_dir_());
    } catch (const fs::filesystem_error& e) {
        LOG(ERROR) << "RecordSnapshotSequenceId: failed to create dir: "
                   << e.what() << ", error=" << ErrorCode::INTERNAL_ERROR;
        return ErrorCode::INTERNAL_ERROR;
    }
    return atomic_write_file_(build_snapshot_path_(snapshot_id),
                              std::to_string(sequence_id));
}

ErrorCode LocalFsOpLogStore::get_snapshot_sequence_id(
    const std::string& snapshot_id, uint64_t& sequence_id) {
    if (!validate_snapshot_id_(snapshot_id)) {
        LOG_EVERY_N(ERROR, 100)
            << __func__ << ": invalid snapshot ID, cluster=" << cluster_id_
            << ", id_length=" << snapshot_id.size()
            << ", error=" << ErrorCode::INVALID_PARAMS;
        return ErrorCode::INVALID_PARAMS;
    }

    std::string path = build_snapshot_path_(snapshot_id);
    auto err = read_uint64_from_file_(path, sequence_id);
    if (err != ErrorCode::OK) {
        return ErrorCode::OPLOG_ENTRY_NOT_FOUND;
    }

    return ErrorCode::OK;
}

// ============================================================
// Cleanup
// ============================================================

ErrorCode LocalFsOpLogStore::cleanup_op_log_before(
    uint64_t before_sequence_id) {
    auto segments = list_segments_();
    for (const auto& seg : segments) {
        if (seg.max_seq < before_sequence_id) {
            std::string filepath = segments_dir_() + "/" + seg.filename;
            try {
                fs::remove(filepath);
            } catch (const fs::filesystem_error& e) {
                LOG(WARNING) << "CleanupOpLogBefore: failed to remove "
                             << filepath << ": " << e.what();
            }
        }
    }
    return ErrorCode::OK;
}

// ============================================================
// Change notifier
// ============================================================

std::unique_ptr<OpLogChangeNotifier> LocalFsOpLogStore::create_change_notifier(
    const std::string& /*cluster_id*/, size_t poll_batch_size) {
    return std::make_unique<PollingOpLogChangeNotifier>(this, poll_interval_ms_,
                                                        poll_batch_size);
}

}  // namespace mooncake
