// mooncake-store/include/localfs_oplog_store.h
#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "ha/oplog/oplog_manager.h"
#include "ha/oplog/oplog_store.h"
#include "common/types.h"

namespace mooncake {

class LocalFsOpLogStore : public OpLogStore {
   public:
    explicit LocalFsOpLogStore(const std::string& cluster_id,
                               const std::string& root_dir,
                               bool enable_batch_write,
                               int poll_interval_ms = 1000);
    ~LocalFsOpLogStore();

    ErrorCode init() override;
    ErrorCode write_op_log(const OpLogEntry& entry, bool sync = true) override;
    ErrorCode read_op_log(uint64_t sequence_id, OpLogEntry& entry) override;
    ErrorCode read_op_log_since(uint64_t start_sequence_id, size_t limit,
                                std::vector<OpLogEntry>& entries) override;
    ErrorCode get_latest_sequence_id(uint64_t& sequence_id) override;
    ErrorCode get_max_sequence_id(uint64_t& sequence_id) override;
    ErrorCode update_latest_sequence_id(uint64_t sequence_id) override;
    ErrorCode record_snapshot_sequence_id(const std::string& snapshot_id,
                                          uint64_t sequence_id) override;
    ErrorCode get_snapshot_sequence_id(const std::string& snapshot_id,
                                       uint64_t& sequence_id) override;
    ErrorCode cleanup_op_log_before(uint64_t before_sequence_id) override;
    std::unique_ptr<OpLogChangeNotifier> create_change_notifier(
        const std::string& cluster_id, size_t poll_batch_size = 1000) override;

   private:
    // Segment file format: 32-byte header + length-prefixed entries
    static constexpr char SEGMENT_MAGIC[4] = {'M', 'C', 'S', 'G'};
    static constexpr uint32_t SEGMENT_VERSION = 1;
    static constexpr size_t SEGMENT_HEADER_SIZE = 32;

    // Segment header layout (all little-endian):
    //   [0..3]   magic    "MCSG"
    //   [4..7]   version  uint32_t
    //   [8..15]  min_seq  uint64_t
    //   [16..23] max_seq  uint64_t
    //   [24..27] count    uint32_t
    //   [28..31] reserved uint32_t (0)
    struct SegmentHeader {
        char magic[4];
        uint32_t version;
        uint64_t min_seq;
        uint64_t max_seq;
        uint32_t entry_count;
        uint32_t reserved;
    };
    static_assert(sizeof(SegmentHeader) == SEGMENT_HEADER_SIZE,
                  "SegmentHeader must be 32 bytes");

    // Segment file name info parsed from filename
    struct SegmentInfo {
        std::string filename;
        uint64_t min_seq;
        uint64_t max_seq;
    };

    // Group Commit batch entry
    struct BatchEntry {
        std::string serialized_value;
        uint64_t sequence_id;
        bool is_sync;
    };

    // Directory and path helpers
    std::string segments_dir_() const;
    std::string snapshots_dir_() const;
    std::string latest_file_path_() const;
    std::string build_segment_filename_(uint64_t min_seq,
                                        uint64_t max_seq) const;
    std::string build_snapshot_path_(const std::string& snapshot_id) const;

    // Segment I/O
    ErrorCode write_segment_file_(const std::vector<BatchEntry>& entries);
    ErrorCode read_segment_entries_(const std::string& filepath,
                                    std::vector<OpLogEntry>& entries);
    ErrorCode read_segment_header_(const std::string& filepath,
                                   SegmentHeader& header);
    std::vector<SegmentInfo> list_segments_() const;
    static bool parse_segment_filename_(const std::string& filename,
                                        uint64_t& min_seq, uint64_t& max_seq);
    ErrorCode normalize_batch_entries_(std::vector<BatchEntry>& entries) const;
    ErrorCode verify_persisted_entry_matches_(
        uint64_t sequence_id, const std::string& serialized_value);
    ErrorCode recover_persisted_state_();

    // Atomic file write: write to .tmp, fsync, rename
    ErrorCode atomic_write_file_(const std::string& target_path,
                                 const std::string& content);
    ErrorCode atomic_write_file_(const std::string& target_path,
                                 const void* data, size_t size);

    // Cleanup temp files from previous crash
    void cleanup_temp_files_();

    // Snapshot ID validation
    static bool validate_snapshot_id_(const std::string& snapshot_id);

    // Read a uint64 value from a single-value text file
    ErrorCode read_uint64_from_file_(const std::string& filepath,
                                     uint64_t& value) const;

    // Batch write thread
    void batch_write_loop_();
    void flush_batch_();

    // Members
    std::string cluster_id_;
    std::string root_dir_;
    std::string cluster_dir_;  // root_dir_/cluster_id_
    bool enable_batch_write_;
    int poll_interval_ms_;

    // Group Commit state
    mutable std::mutex batch_mutex_;
    std::deque<BatchEntry> pending_batch_;
    std::condition_variable cv_batch_updated_;
    std::condition_variable cv_sync_completed_;
    std::atomic<bool> batch_write_running_{false};
    std::thread batch_write_thread_;
    std::atomic<uint64_t> last_persisted_seq_id_{0};

    // Batch write configs
    static constexpr size_t BATCH_COUNT_LIMIT = 100;
    static constexpr int BATCH_TIMEOUT_MS = 100;
    static constexpr int SYNC_WAIT_TIMEOUT_MS = 3000;
    static constexpr int FLUSH_RETRY_COUNT = 3;
    static constexpr int FLUSH_RETRY_INTERVAL_MS = 50;
};

}  // namespace mooncake
