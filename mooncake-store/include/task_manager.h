#pragma once

#include <boost/functional/hash.hpp>
#include <deque>
#include <vector>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <ostream>
#include "client_liveness.h"
#include "types.h"
#include "mutex.h"
#include "master_config.h"
#include "tenant_id.h"

namespace mooncake {
enum class TaskType {
    REPLICA_COPY,
    REPLICA_MOVE,
};

inline std::ostream& operator<<(std::ostream& os, const TaskType& type) {
    switch (type) {
        case TaskType::REPLICA_COPY:
            os << "REPLICA_COPY";
            break;
        case TaskType::REPLICA_MOVE:
            os << "REPLICA_MOVE";
            break;
        default:
            os << "UNKNOWN_TASK_TYPE";
            break;
    }
    return os;
}

enum class TaskStatus {
    PENDING,
    PROCESSING,
    FAILED,
    SUCCESS,
    CANCELED,
};

inline bool is_finished_status(TaskStatus status) {
    return status == TaskStatus::FAILED || status == TaskStatus::SUCCESS ||
           status == TaskStatus::CANCELED;
}

inline std::ostream& operator<<(std::ostream& os, const TaskStatus& status) {
    switch (status) {
        case TaskStatus::PENDING:
            os << "PENDING";
            break;
        case TaskStatus::PROCESSING:
            os << "PROCESSING";
            break;
        case TaskStatus::FAILED:
            os << "FAILED";
            break;
        case TaskStatus::SUCCESS:
            os << "SUCCESS";
            break;
        case TaskStatus::CANCELED:
            os << "CANCELED";
            break;
        default:
            os << "UNKNOWN_TASK_STATUS";
            break;
    }
    return os;
}

struct Task {
    UUID id;
    TaskType type;
    TaskStatus status;
    std::string payload;  // JSON or other serialized data
    std::chrono::system_clock::time_point created_at;
    std::chrono::system_clock::time_point last_updated_at;

    std::string message;
    UUID assigned_client;
    uint32_t max_retry_attempts;

    bool cancellation_requested = false;
    // A drain must observe the final result before this task can be pruned.
    // In particular, a processing timeout is not proof that its worker stopped.
    bool retained_by_drain = false;
    bool target_allocation_failed = false;

    bool is_finished() const { return is_finished_status(status); }

    void mark_processing() {
        status = TaskStatus::PROCESSING;
        last_updated_at = std::chrono::system_clock::now();
    }

    void mark_complete(TaskStatus final_status, const std::string& msg) {
        status = final_status;
        message = msg;
        last_updated_at = std::chrono::system_clock::now();
    }
};

struct TaskListRequest {
    std::string tenant_id = "default";
    std::optional<TaskStatus> status;
    std::optional<TaskType> type;
    std::optional<UUID> assigned_client;
    std::optional<std::string> key;
    std::string page_token;
    uint32_t limit = 100;
};
YLT_REFL(TaskListRequest, tenant_id, status, type, assigned_client, key,
         page_token, limit);

struct TaskListPage {
    std::vector<Task> tasks;
    std::string next_page_token;
};

struct ReplicaCopyPayload {
    std::string tenant_id = "default";
    std::string key;
    std::string source;
    std::vector<std::string> targets;
    uint64_t dynamic_replication_lease_id_high{0};
    uint64_t dynamic_replication_lease_id_low{0};
    uint64_t dynamic_replication_version_epoch{0};
};
YLT_REFL(ReplicaCopyPayload, tenant_id, key, source, targets,
         dynamic_replication_lease_id_high, dynamic_replication_lease_id_low,
         dynamic_replication_version_epoch);

struct ReplicaMovePayload {
    std::string tenant_id = "default";
    std::string key;
    std::string source;
    std::string target;
};
YLT_REFL(ReplicaMovePayload, tenant_id, key, source, target);

template <TaskType T>
struct TaskPayloadTraits;

template <>
struct TaskPayloadTraits<TaskType::REPLICA_COPY> {
    using type = ReplicaCopyPayload;
    static constexpr const char* name = "ReplicaCopyPayload";
};

template <>
struct TaskPayloadTraits<TaskType::REPLICA_MOVE> {
    using type = ReplicaMovePayload;
    static constexpr const char* name = "ReplicaMovePayload";
};

template <typename T>
std::string serialize_payload(const T& payload) {
    std::string json;
    struct_json::to_json(payload, json);
    return json;
};

class ClientTaskManager;

// RAII Accessor: Holds a shared lock and provides read-only access
class ScopedTaskReadAccess {
   public:
    ScopedTaskReadAccess(const ClientTaskManager* manager, SharedMutex& mutex)
        : manager_(manager), lock_(&mutex, shared_lock) {}

    ~ScopedTaskReadAccess() = default;

    std::optional<Task> find_task_by_id(const UUID& task_id) const;
    std::optional<TaskStatus> find_task_status_by_id(
        const UUID& task_id, bool* target_allocation_failed = nullptr) const;

    tl::expected<bool, ErrorCode> is_cancellation_requested(
        const UUID& client_id, const UUID& task_id) const;

    // Lists currently retained tasks in UUID order. Continuations are live
    // reads, so pruning and state changes can affect subsequent pages.
    tl::expected<TaskListPage, ErrorCode> list_tasks(
        const TaskListRequest& request) const;

    using task_iterator =
        std::unordered_map<UUID, Task, boost::hash<UUID>>::const_iterator;

    task_iterator begin() const;

    task_iterator end() const;

    size_t size() const;

   private:
    const ClientTaskManager* manager_;
    SharedMutexLocker lock_;
};

// RAII Accessor: Holds an exclusive lock and provides read-write access
class ScopedTaskWriteAccess {
   public:
    ScopedTaskWriteAccess(ClientTaskManager* manager, SharedMutex& mutex)
        : manager_(manager), lock_(&mutex) {}

    ~ScopedTaskWriteAccess() = default;

    template <TaskType Type>
    tl::expected<UUID, ErrorCode> submit_task_typed(
        const UUID& client_id,
        const typename TaskPayloadTraits<Type>::type& payload,
        bool retained_by_drain = false) {
        std::string json = serialize_payload(payload);
        return submit_task(client_id, Type, json, retained_by_drain);
    }

    std::vector<Task> pop_tasks(const UUID& client_id, size_t batch_size);

    ErrorCode complete_task(const UUID& client_id, const UUID& task_id,
                            TaskStatus status, const std::string& message,
                            bool target_allocation_failed = false);

    ErrorCode cancel_task(const UUID& task_id, const TenantId& tenant_id);

    void release_drain_task(const UUID& task_id);

    ErrorCode fail_task_if_pending(const UUID& task_id,
                                   const std::string& message);

    void prune_finished_tasks();

    void prune_expired_tasks();

    // A zero sequence opens the replay lane without assigning work. Each
    // following sequence acknowledges its predecessor and may claim one batch.
    struct ReplayBatch {
        UUID token;
        uint64_t sequence;
        std::vector<Task> tasks;
    };

    tl::expected<ReplayBatch, ErrorCode> fetch_tasks_replay(
        const ClientSessionSharedPtr& session, const UUID& token,
        uint64_t sequence, size_t batch_size, bool closing = false);

    bool task_fetch_replay_active(const ClientSessionSharedPtr& session) const;
    void retire_task_fetch_replay(const ClientSessionSharedPtr& session);

   private:
    tl::expected<UUID, ErrorCode> submit_task(const UUID& client_id,
                                              TaskType type,
                                              const std::string& payload,
                                              bool retained_by_drain);

    ClientTaskManager* manager_;
    SharedMutexLocker lock_;
};

class ClientTaskManager {
   public:
    friend class ScopedTaskReadAccess;
    friend class ScopedTaskWriteAccess;

    explicit ClientTaskManager(const TaskManagerConfig& config)
        : max_total_finished_tasks_(config.max_total_finished_tasks),
          max_total_pending_tasks_(config.max_total_pending_tasks),
          max_total_processing_tasks_(config.max_total_processing_tasks),
          pending_task_timeout_sec_(config.pending_task_timeout_sec),
          processing_task_timeout_sec_(config.processing_task_timeout_sec),
          max_retry_attempts_(config.max_retry_attempts) {}

    ~ClientTaskManager() = default;

    // Accessors
    ScopedTaskReadAccess get_read_access() const {
        return ScopedTaskReadAccess(this, mutex_);
    }

    ScopedTaskWriteAccess get_write_access() {
        return ScopedTaskWriteAccess(this, mutex_);
    }

   private:
    mutable SharedMutex mutex_;
    size_t max_total_finished_tasks_;
    size_t max_total_pending_tasks_;
    size_t max_total_processing_tasks_;

    // 0 = no timeout
    uint64_t pending_task_timeout_sec_;
    uint64_t processing_task_timeout_sec_;
    uint32_t max_retry_attempts_;

    size_t total_pending_tasks_ GUARDED_BY(mutex_) = 0;
    size_t total_processing_tasks_ GUARDED_BY(mutex_) = 0;

    // Map: task_id -> Task
    std::unordered_map<UUID, Task, boost::hash<UUID>> all_tasks_
        GUARDED_BY(mutex_);

    // Dispatch Queue (Pending)
    // Map: client_id -> queue of pending task_ids
    std::unordered_map<UUID, std::deque<UUID>, boost::hash<UUID>> pending_tasks_
        GUARDED_BY(mutex_);

    // Active Set (Processing)
    // Map: client_id -> set of task_ids currently being processed
    std::unordered_map<UUID, std::unordered_set<UUID, boost::hash<UUID>>,
                       boost::hash<UUID>>
        processing_tasks_ GUARDED_BY(mutex_);

    struct TaskFetchReplayState {
        ClientSessionSharedPtr session;
        UUID token;
        uint64_t sequence = 0;
        size_t batch_size = 0;
        std::vector<UUID> task_ids;
        bool closed = false;
    };
    std::unordered_map<UUID, TaskFetchReplayState, boost::hash<UUID>>
        task_fetch_replay_ GUARDED_BY(mutex_);

    // Tracks the order of finished tasks (Oldest -> Newest)
    // Used to implement LRU eviction for completed tasks
    std::deque<UUID> finished_task_history_ GUARDED_BY(mutex_);
};

}  // namespace mooncake
