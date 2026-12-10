#include "dynamic_replication_controller.h"

#include <glog/logging.h>

#include <algorithm>
#include <cassert>
#include <cmath>
#include <iterator>
#include <limits>
#include <tuple>
#include <utility>

namespace mooncake {

DynamicReplicationController::DynamicReplicationController(
    const std::string& mode, uint32_t heat_window_seconds,
    double admission_qps_threshold, size_t max_memory_replicas)
    : mode_(mode == "observe"   ? Mode::kObserve
            : mode == "enforce" ? Mode::kEnforce
                                : Mode::kOff),
      heat_window_seconds_(std::max<uint32_t>(1, heat_window_seconds)),
      admission_qps_threshold_(
          admission_qps_threshold > 0.0 ? admission_qps_threshold : 0.8),
      max_memory_replicas_(std::max<size_t>(1, max_memory_replicas)) {
    if (Enabled()) {
        LOG(INFO) << "Dynamic MEMORY replication mode enabled: mode=" << mode
                  << ", heat_window_seconds=" << heat_window_seconds_
                  << ", admission_qps_threshold=" << admission_qps_threshold_
                  << ", max_memory_replicas=" << max_memory_replicas_;
    }
}

DynamicReplicationController::~DynamicReplicationController() { Stop(); }

void DynamicReplicationController::Start(SubmitFn submit) {
    submit_ = std::move(submit);
    admission_running_ = true;
    admission_thread_ =
        std::thread(&DynamicReplicationController::AdmissionThreadFunc, this);
    VLOG(1) << "action=start_dynamic_replication_admission_thread";
}

void DynamicReplicationController::Stop() {
    admission_running_ = false;
    admission_cv_.notify_all();
    if (admission_thread_.joinable()) {
        admission_thread_.join();
    }
}

bool DynamicReplicationController::WantsAnotherMemoryReplica(
    size_t memory_replicas) const {
    return memory_replicas > 0 && memory_replicas < max_memory_replicas_;
}

// --- Heat admission ---------------------------------------------------------

uint64_t DynamicReplicationController::StableScore(const std::string& key,
                                                   const std::string& segment) {
    uint64_t hash = 1469598103934665603ULL;
    auto mix = [&hash](std::string_view value) {
        for (const unsigned char c : value) {
            hash ^= c;
            hash *= 1099511628211ULL;
        }
        hash ^= 0xff;
        hash *= 1099511628211ULL;
    };
    mix(key);
    mix(segment);
    return hash;
}

uint32_t DynamicReplicationController::AdmissionMinHits() const {
    const double hits =
        std::ceil(admission_qps_threshold_ * heat_window_seconds_);
    return std::max<uint32_t>(1, static_cast<uint32_t>(hits));
}

void DynamicReplicationController::CleanupWindowsLocked(
    std::chrono::steady_clock::time_point now, std::chrono::seconds window) {
    size_t scanned = 0;
    while (scanned < kWindowCleanupBudget && !window_order_.empty()) {
        auto key = std::move(window_order_.front());
        window_order_.pop_front();
        auto it = windows_.find(key);
        if (it != windows_.end()) {
            if (now - it->second.window_start > window * 2) {
                windows_.erase(it);
            } else {
                window_order_.push_back(std::move(key));
            }
        }
        scanned++;
    }
}

bool DynamicReplicationController::ObserveAccess(const TenantId& tenant_id,
                                                 const std::string& key) {
    if (!Enabled()) {
        return false;
    }
    const auto now = std::chrono::steady_clock::now();
    const auto window = std::chrono::seconds(heat_window_seconds_);
    const auto admission_key = tenant_id.MakeScopedKey(key);

    std::lock_guard<std::mutex> lock(heat_mutex_);
    if (windows_.size() >= kWindowEntryLimit && now >= next_window_cleanup_) {
        next_window_cleanup_ = now + kWindowCleanupInterval;
        CleanupWindowsLocked(now, window);
    }

    auto counter_it = windows_.find(admission_key);
    if (counter_it == windows_.end()) {
        if (windows_.size() >= kWindowEntryLimit) {
            return false;
        }
        counter_it = windows_.emplace(admission_key, Window{}).first;
        window_order_.push_back(admission_key);
    }

    auto& counter = counter_it->second;
    if (counter.window_start.time_since_epoch().count() == 0 ||
        now - counter.window_start >= window) {
        counter.window_start = now;
        counter.hits = 0;
    }
    counter.hits++;
    return counter.hits == AdmissionMinHits();
}

bool DynamicReplicationController::HeatAdmitted(const TenantId& tenant_id,
                                                const std::string& key) {
    if (!Enabled()) {
        return false;
    }
    const auto now = std::chrono::steady_clock::now();
    const auto window = std::chrono::seconds(heat_window_seconds_);
    const auto admission_key = tenant_id.MakeScopedKey(key);

    std::lock_guard<std::mutex> lock(heat_mutex_);
    auto counter_it = windows_.find(admission_key);
    if (counter_it == windows_.end()) {
        return false;
    }
    const auto& counter = counter_it->second;
    if (counter.window_start.time_since_epoch().count() == 0 ||
        now - counter.window_start >= window) {
        return false;
    }
    return counter.hits >= AdmissionMinHits();
}

void DynamicReplicationController::RecordAccess(const TenantId& tenant_id,
                                                const std::string& key) {
    if (!ObserveAccess(tenant_id, key)) {
        return;
    }
    if (mode_ == Mode::kObserve) {
        VLOG(1) << "dynamic_replication_observe_would_propose key=" << key;
        return;
    }
    if (!Enforcing()) {
        return;
    }
    Enqueue(tenant_id, key);
}

void DynamicReplicationController::Enqueue(const TenantId& tenant_id,
                                           const std::string& key) {
    auto scoped_key = tenant_id.MakeScopedKey(key);
    std::lock_guard<std::mutex> lock(admission_mutex_);
    if (admission_queued_.contains(scoped_key) ||
        admission_queue_.size() >= kAdmissionQueueLimit) {
        return;
    }
    admission_queue_.push(QueuedObject{tenant_id, key});
    admission_queued_.insert(std::move(scoped_key));
    admission_cv_.notify_one();
}

void DynamicReplicationController::AdmissionThreadFunc() {
    VLOG(1) << "action=dynamic_replication_admission_thread_started";
    while (admission_running_) {
        std::vector<QueuedObject> batch;
        {
            std::unique_lock<std::mutex> lock(admission_mutex_);
            admission_cv_.wait_for(
                lock, std::chrono::milliseconds(kAdmissionThreadSleepMs), [&] {
                    return !admission_running_.load() ||
                           !admission_queue_.empty();
                });
            if (!admission_running_) {
                break;
            }
            while (!admission_queue_.empty() &&
                   batch.size() < kAdmissionBatchSize) {
                auto object = std::move(admission_queue_.front());
                admission_queue_.pop();
                admission_queued_.erase(
                    object.tenant_id.MakeScopedKey(object.key));
                batch.push_back(std::move(object));
            }
        }
        for (const auto& object : batch) {
            submit_(object.tenant_id, object.key);
        }
    }
    VLOG(1) << "action=dynamic_replication_admission_thread_stopped";
}

// --- Proposals and leases ---------------------------------------------------

ReplicaActionProposal DynamicReplicationController::MakeAutoProposal(
    const TenantId& tenant_id, const std::string& key) const {
    ReplicaActionProposal proposal;
    proposal.action = ReplicaActionType::ADD;
    proposal.proposal_id = generate_uuid();
    proposal.tenant_id = tenant_id.value();
    proposal.key = key;
    proposal.expire_at_ms_epoch = NowMs() + kLeaseTtl.count();
    return proposal;
}

tl::expected<void, ErrorCode> DynamicReplicationController::ValidateProposal(
    const ReplicaActionProposal& proposal, int64_t now_ms) const {
    if (!Enforcing()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    if (proposal.action != ReplicaActionType::ADD || proposal.key.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (proposal.proposal_id == UUID{0, 0}) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!proposal.requester_domain.empty() || !proposal.target_domain.empty()) {
        // Domain-aware admission and placement are reserved for the next stage.
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (proposal.expire_at_ms_epoch > 0 &&
        proposal.expire_at_ms_epoch < now_ms) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return {};
}

tl::expected<std::optional<ReplicaActionLease>, ErrorCode>
DynamicReplicationController::FindReusableLease(
    const TenantId& tenant_id, const std::string& key,
    const ReplicaActionProposal& proposal, int64_t now_ms) {
    std::lock_guard<std::mutex> lock(lease_mutex_);
    const auto table = leases_.find(tenant_id);
    if (table == leases_.end()) {
        return std::nullopt;
    }
    auto existing_lease = table->second.Find(proposal.proposal_id);
    if (!existing_lease.has_value()) {
        return std::nullopt;
    }
    if (existing_lease->expire_at_ms_epoch < now_ms) {
        // The expired lease is dropped before the new proposal is recorded;
        // whether this call removed it is not interesting here.
        (void)table->second.Remove(proposal.proposal_id);
        if (table->second.Empty()) {
            leases_.erase(table);
        }
        return std::nullopt;
    }
    const bool same_request =
        existing_lease->action == proposal.action &&
        existing_lease->tenant_id == tenant_id.value() &&
        existing_lease->key == key &&
        (proposal.observed_version_epoch == 0 ||
         existing_lease->version_epoch == proposal.observed_version_epoch) &&
        (!proposal.preferred_target_segment.has_value() ||
         existing_lease->target_segment ==
             *proposal.preferred_target_segment) &&
        (proposal.target_domain.empty() ||
         existing_lease->target_domain == proposal.target_domain);
    if (!same_request) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return existing_lease;
}

std::optional<DynamicReplicationController::Plan>
DynamicReplicationController::SelectPlan(
    ScopedSegmentAccess& segment_access, const metadata::ObjectView& object,
    const std::function<bool(const Replica&)>& is_readable,
    const std::optional<std::string>& preferred_target_segment,
    std::string target_domain) const {
    const std::string& object_key = object.key();
    const ObjectMetadata& metadata = object.metadata();
    std::unordered_set<std::string> existing_segments;
    std::unordered_set<std::string> existing_hosts;
    std::vector<std::string> source_segments;
    std::unordered_map<std::string, ClientSessionSharedPtr>
        source_session_by_segment;
    size_t memory_replicas = 0;

    std::vector<std::pair<Segment, UUID>> segments;
    if (segment_access.GetAllSegments(segments) != ErrorCode::OK) {
        return std::nullopt;
    }
    std::unordered_map<std::string, Segment> segments_by_name;
    for (const auto& [segment, client_id] : segments) {
        (void)client_id;
        segments_by_name.emplace(segment.name, segment);
    }

    metadata.VisitReplicas(
        [&is_readable](const Replica& replica) {
            return is_readable(replica) && replica.is_memory_replica();
        },
        [&](const Replica& replica) {
            memory_replicas++;
            const auto session = replica.getClientSession();
            for (const auto& segment_name : replica.get_segment_names()) {
                if (!segment_name.has_value()) {
                    continue;
                }
                existing_segments.insert(*segment_name);
                source_segments.push_back(*segment_name);
                source_session_by_segment[*segment_name] = session;
                auto segment_it = segments_by_name.find(*segment_name);
                if (segment_it != segments_by_name.end() &&
                    !segment_it->second.host_id.empty()) {
                    existing_hosts.insert(segment_it->second.host_id);
                }
            }
        });

    if (source_segments.empty() || memory_replicas == 0 ||
        memory_replicas >= max_memory_replicas_) {
        return std::nullopt;
    }

    std::sort(source_segments.begin(), source_segments.end());
    source_segments.erase(
        std::unique(source_segments.begin(), source_segments.end()),
        source_segments.end());
    const std::string source_segment = *std::min_element(
        source_segments.begin(), source_segments.end(),
        [&](const auto& lhs, const auto& rhs) {
            return StableScore(object_key, lhs) < StableScore(object_key, rhs);
        });

    auto is_valid_target = [&](const Segment& segment) {
        if (existing_segments.contains(segment.name) ||
            !segment_access.IsSegmentAllocatable(segment.name)) {
            return false;
        }
        size_t used = 0;
        size_t capacity = 0;
        if (segment_access.QuerySegments(segment.name, used, capacity) !=
                ErrorCode::OK ||
            capacity == 0 || used >= capacity ||
            capacity - used < metadata.TotalLength()) {
            return false;
        }
        const double util_after =
            static_cast<double>(used + metadata.TotalLength()) /
            static_cast<double>(capacity);
        return util_after < kTargetHighWatermark;
    };

    auto target_score = [&](const Segment& segment) {
        size_t used = 0;
        size_t capacity = 0;
        if (segment_access.QuerySegments(segment.name, used, capacity) !=
                ErrorCode::OK ||
            capacity == 0) {
            return std::tuple<bool, double, uint64_t>(
                false, std::numeric_limits<double>::max(),
                std::numeric_limits<uint64_t>::max());
        }
        const bool different_host = segment.host_id.empty() ||
                                    existing_hosts.empty() ||
                                    !existing_hosts.contains(segment.host_id);
        const double util =
            static_cast<double>(used) / static_cast<double>(capacity);
        return std::tuple<bool, double, uint64_t>(
            different_host, util, StableScore(object_key, segment.name));
    };

    std::optional<std::string> target_segment;
    if (preferred_target_segment.has_value()) {
        const auto preferred = std::find_if(
            segments.begin(), segments.end(), [&](const auto& entry) {
                return entry.first.name == *preferred_target_segment;
            });
        if (preferred != segments.end() && is_valid_target(preferred->first)) {
            target_segment = preferred->first.name;
        }
    }
    if (!target_segment.has_value()) {
        std::optional<std::tuple<bool, double, uint64_t>> best_score;
        for (const auto& [segment, client_id] : segments) {
            (void)client_id;
            if (!is_valid_target(segment)) {
                continue;
            }
            const auto score = target_score(segment);
            if (!best_score.has_value() ||
                std::get<0>(score) > std::get<0>(*best_score) ||
                (std::get<0>(score) == std::get<0>(*best_score) &&
                 std::get<1>(score) < std::get<1>(*best_score)) ||
                (std::get<0>(score) == std::get<0>(*best_score) &&
                 std::get<1>(score) == std::get<1>(*best_score) &&
                 std::get<2>(score) < std::get<2>(*best_score))) {
                best_score = score;
                target_segment = segment.name;
            }
        }
    }

    if (!target_segment.has_value()) {
        return std::nullopt;
    }
    const auto source_session = source_session_by_segment.find(source_segment);
    if (source_session == source_session_by_segment.end() ||
        !source_session->second) {
        return std::nullopt;
    }
    return Plan{
        .source_segment = source_segment,
        .target_segment = *target_segment,
        .target_domain = std::move(target_domain),
        .source_session = source_session->second,
    };
}

std::optional<ReplicaActionLease> DynamicReplicationController::FindLease(
    const TenantId& tenant_id, const UUID& proposal_id) const {
    std::lock_guard<std::mutex> lock(lease_mutex_);
    const auto it = leases_.find(tenant_id);
    if (it == leases_.end()) {
        return std::nullopt;
    }
    return it->second.Find(proposal_id);
}

void DynamicReplicationController::EraseLeasesForObject(
    const TenantId& tenant_id, std::string_view key) {
    std::lock_guard<std::mutex> lock(lease_mutex_);
    const auto it = leases_.find(tenant_id);
    if (it == leases_.end()) {
        return;
    }
    it->second.EraseForObject(key);
    if (it->second.Empty()) {
        leases_.erase(it);
    }
}

void DynamicReplicationController::EraseExpiredLeases(
    std::chrono::system_clock::time_point now) {
    {
        std::lock_guard lock(pending_mutex_);
        const auto steady_now = std::chrono::steady_clock::now();
        for (auto it = admissions_.begin(); it != admissions_.end();) {
            std::erase_if(it->second, [steady_now](const auto& entry) {
                return !entry.second.pending &&
                       entry.second.cooldown <= steady_now;
            });
            it = it->second.empty() ? admissions_.erase(it) : std::next(it);
        }
    }
    std::lock_guard lock(lease_mutex_);
    for (auto it = leases_.begin(); it != leases_.end();) {
        it->second.EraseExpired(now);
        it = it->second.Empty() ? leases_.erase(it) : std::next(it);
    }
}

std::vector<std::pair<TenantId, std::string>>
DynamicReplicationController::PendingKeys() const {
    std::vector<std::pair<TenantId, std::string>> keys;
    std::lock_guard<std::mutex> lock(pending_mutex_);
    for (const auto& [tenant_id, tenant_keys] : admissions_) {
        for (const auto& [key, admission] : tenant_keys) {
            if (admission.pending) keys.emplace_back(tenant_id, key);
        }
    }
    return keys;
}

const DynamicReplicationController::Admission*
DynamicReplicationController::FindAdmission(const TenantId& tenant_id,
                                            const std::string& key) const {
    const auto tenant = admissions_.find(tenant_id);
    if (tenant == admissions_.end()) return nullptr;
    const auto it = tenant->second.find(key);
    return it == tenant->second.end() ? nullptr : &it->second;
}

DynamicReplicationController::Admission*
DynamicReplicationController::FindAdmission(const TenantId& tenant_id,
                                            const std::string& key) {
    return const_cast<Admission*>(
        std::as_const(*this).FindAdmission(tenant_id, key));
}

std::optional<DynamicReplicaPending>
DynamicReplicationController::PendingLocked(const TenantId& tenant_id,
                                            const std::string& key) const {
    std::lock_guard lock(pending_mutex_);
    const auto* admission = FindAdmission(tenant_id, key);
    if (!admission || !admission->pending) return std::nullopt;
    return *admission->pending;
}

tl::expected<void, ErrorCode> DynamicReplicationController::CheckCooldownLocked(
    const TenantId& tenant_id, const std::string& key) {
    std::lock_guard lock(pending_mutex_);
    const auto tenant = admissions_.find(tenant_id);
    if (tenant == admissions_.end()) return {};
    const auto it = tenant->second.find(key);
    if (it == tenant->second.end()) return {};
    if (it->second.cooldown > std::chrono::steady_clock::now()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    if (!it->second.pending) {
        tenant->second.erase(it);
        if (tenant->second.empty()) admissions_.erase(tenant);
    }
    return {};
}

ReplicaActionLease DynamicReplicationController::IssueLeaseLocked(
    const TenantId& tenant_id, const std::string& key,
    const ReplicaActionProposal& proposal, const Plan& plan,
    uint64_t version_epoch, int64_t now_ms) {
    const int64_t server_deadline_ms = now_ms + kLeaseTtl.count();

    ReplicaActionLease lease;
    lease.proposal_id = proposal.proposal_id;
    lease.lease_id = generate_uuid();
    lease.action = ReplicaActionType::ADD;
    lease.tenant_id = tenant_id.value();
    lease.key = key;
    lease.source_segment = plan.source_segment;
    lease.target_segment = plan.target_segment;
    lease.target_domain = plan.target_domain;
    lease.version_epoch = version_epoch;
    lease.expire_at_ms_epoch =
        proposal.expire_at_ms_epoch > 0
            ? std::min(proposal.expire_at_ms_epoch, server_deadline_ms)
            : server_deadline_ms;

    DynamicReplicaPending pending{
        .proposal_id = lease.proposal_id,
        .lease_id = lease.lease_id,
        .source_segment = lease.source_segment,
        .target_segment = lease.target_segment,
        .target_domain = lease.target_domain,
        .version_epoch = lease.version_epoch,
        .expire_at_ms_epoch = lease.expire_at_ms_epoch,
        .task_id = UUID{}};
    std::lock_guard<std::mutex> lock(pending_mutex_);
    admissions_[tenant_id][key].pending =
        std::make_unique<DynamicReplicaPending>(std::move(pending));
    return lease;
}

void DynamicReplicationController::CommitLeaseLocked(
    const TenantId& tenant_id, const std::string& key,
    const ReplicaActionLease& lease) {
    assert(lease.key == key);
    {
        std::lock_guard lock(pending_mutex_);
        auto& entry = admissions_.at(tenant_id).at(key);
        assert(entry.pending);
        entry.pending->task_id = lease.task_id;
        entry.cooldown = std::chrono::steady_clock::now() + kActionCooldown;
    }
    std::lock_guard<std::mutex> lock(lease_mutex_);
    leases_[tenant_id].Put(lease.proposal_id, lease);
}

std::optional<UUID> DynamicReplicationController::ExpiredPendingTaskLocked(
    const TenantId& tenant_id, const std::string& key, int64_t now_ms) const {
    std::lock_guard lock(pending_mutex_);
    const auto* entry = FindAdmission(tenant_id, key);
    if (!entry || !entry->pending ||
        entry->pending->expire_at_ms_epoch >= now_ms)
        return std::nullopt;
    return entry->pending->task_id;
}

bool DynamicReplicationController::HasPendingLocked(const TenantId& tenant_id,
                                                    const std::string& key) {
    {
        std::lock_guard lock(pending_mutex_);
        const auto* entry = FindAdmission(tenant_id, key);
        if (!entry || !entry->pending) return false;
        if (entry->pending->expire_at_ms_epoch >= NowMs()) return true;
    }
    ClearPendingLocked(tenant_id, key);
    return false;
}

void DynamicReplicationController::ClearPendingLocked(const TenantId& tenant_id,
                                                      const std::string& key) {
    if (!Enabled()) return;
    {
        std::lock_guard lock(pending_mutex_);
        const auto tenant = admissions_.find(tenant_id);
        if (tenant != admissions_.end()) {
            tenant->second.erase(key);
            if (tenant->second.empty()) admissions_.erase(tenant);
        }
    }
    EraseLeasesForObject(tenant_id, key);
}

tl::expected<void, ErrorCode>
DynamicReplicationController::ValidateCopyStartLocked(
    const TenantId& tenant_id, const std::string& key, const UUID& lease_id,
    const std::string& source_segment, uint64_t current_version_epoch,
    uint64_t lease_version_epoch,
    const std::vector<std::string>& target_segments) {
    const bool dynamic_copy = lease_id != UUID{};
    // Dropping a pending task clears its cooldown and its leases with it, so
    // the next proposal is not held back by the abandoned one.
    auto drop_pending = [&] { ClearPendingLocked(tenant_id, key); };
    const auto pending =
        Enabled() ? PendingLocked(tenant_id, key) : std::nullopt;
    if (!pending) {
        if (dynamic_copy) {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        return {};
    }
    if (pending->expire_at_ms_epoch < NowMs()) {
        drop_pending();
        if (dynamic_copy) {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        return {};
    }
    if (!dynamic_copy) {
        return tl::make_unexpected(ErrorCode::OBJECT_HAS_REPLICATION_TASK);
    }
    if (pending->version_epoch != current_version_epoch) {
        drop_pending();
        return tl::make_unexpected(ErrorCode::INVALID_VERSION);
    }
    if (pending->lease_id != lease_id ||
        pending->version_epoch != lease_version_epoch) {
        return tl::make_unexpected(ErrorCode::INVALID_VERSION);
    }
    if (pending->source_segment != source_segment ||
        target_segments.size() != 1 ||
        target_segments.front() != pending->target_segment) {
        return tl::make_unexpected(ErrorCode::OBJECT_HAS_REPLICATION_TASK);
    }
    return {};
}

void DynamicReplicationController::RegisterCopyStartLocked(
    ObjectMetadata& metadata, const TenantId& tenant_id, const std::string& key,
    const std::string& source_segment, uint64_t version_epoch,
    const std::vector<std::string>& target_segments,
    const std::vector<ReplicaID>& replica_ids) {
    std::unique_ptr<DynamicReplicaPending> pending;
    {
        std::lock_guard lock(pending_mutex_);
        auto* entry = FindAdmission(tenant_id, key);
        if (!entry || !entry->pending) return;
        pending = std::move(entry->pending);
    }
    if (pending->source_segment != source_segment ||
        pending->expire_at_ms_epoch < NowMs() ||
        pending->version_epoch != version_epoch) {
        return;
    }
    for (size_t i = 0; i < target_segments.size() && i < replica_ids.size();
         ++i) {
        if (target_segments[i] != pending->target_segment) {
            continue;
        }
        metadata.MarkDynamicReplica(
            replica_ids[i], ObjectMetadata::DynamicReplicaRecord{
                                .created_at = std::chrono::system_clock::now(),
                                .source_segment = pending->source_segment,
                                .target_segment = pending->target_segment,
                                .target_domain = pending->target_domain,
                                .complete = false});
        return;
    }
}

size_t DynamicReplicationController::RecordReplicaRemoval(
    ObjectMetadata& metadata, const std::vector<ReplicaID>& replica_ids) const {
    if (replica_ids.empty()) {
        return 0;
    }
    const size_t removed = metadata.ForgetDynamicReplicas(replica_ids);
    if (removed > 0) {
        metadata.SetDynamicReplicationRecreateAfter(
            std::chrono::steady_clock::now() + kRecreateCooldown);
    }
    return removed;
}

uint64_t DynamicReplicationController::VersionEpoch(
    const ObjectMetadata& metadata) {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            metadata.put_start_time.time_since_epoch())
            .count());
}

int64_t DynamicReplicationController::NowMs() {
    return static_cast<int64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
}

}  // namespace mooncake
