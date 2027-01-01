#include "ha/oplog/p2p_hot_standby_service.h"

#include <glog/logging.h>

#include <algorithm>
#include <random>
#include <thread>
#include <utility>
#include <vector>

#include "ha/ha_metric_manager.h"
#include "ha/ha_status.h"

namespace mooncake {

#ifdef STORE_USE_REDIS
P2PSnapshotSourceSelection SelectP2PSnapshotSources(
    std::vector<RedisMasterRegistryEntry> masters,
    const std::string& self_instance_id,
    const std::string& self_master_endpoint,
    const std::string& self_snapshot_endpoint, uint64_t trimmed_sequence_id) {
    std::sort(masters.begin(), masters.end(),
              [](const auto& lhs, const auto& rhs) {
                  return lhs.applied_sequence_id > rhs.applied_sequence_id;
              });
    auto is_self =
        [&self_instance_id, &self_master_endpoint,
         &self_snapshot_endpoint](const RedisMasterRegistryEntry& master) {
            return master.instance_id == self_instance_id ||
                   (!self_master_endpoint.empty() &&
                    master.master_endpoint == self_master_endpoint) ||
                   (!self_snapshot_endpoint.empty() &&
                    master.snapshot_endpoint == self_snapshot_endpoint);
        };
    P2PSnapshotSourceSelection selection;
    selection.alive_count = masters.size();
    std::vector<std::string> primary_endpoints;
    for (const auto& master : masters) {
        if (is_self(master)) {
            ++selection.excluded_self_count;
        } else if (master.snapshot_endpoint.empty()) {
            ++selection.excluded_unavailable_count;
        } else if (master.applied_sequence_id < trimmed_sequence_id) {
            ++selection.excluded_stale_count;
        } else if (master.role == "standby") {
            if (master.snapshot_ready) {
                selection.endpoints.push_back(master.snapshot_endpoint);
                ++selection.qualified_standby_count;
            } else {
                ++selection.excluded_unavailable_count;
            }
        } else if (master.role == "primary") {
            primary_endpoints.push_back(master.snapshot_endpoint);
        } else {
            ++selection.excluded_role_count;
        }
    }
    if (selection.endpoints.empty()) {
        selection.primary_fallback_count = primary_endpoints.size();
        selection.endpoints = std::move(primary_endpoints);
        selection.used_primary_fallback = !selection.endpoints.empty();
    } else {
        selection.excluded_primary_not_used_count = primary_endpoints.size();
    }
    selection.excluded_count =
        selection.alive_count - selection.endpoints.size();
    return selection;
}
#endif

P2PHotStandbyService::P2PHotStandbyService(
    P2PHotStandbyConfig config, ReaderStoreFactory reader_store_factory)
    : config_(std::move(config)),
      reader_store_factory_(std::move(reader_store_factory)) {
    metadata_store_ = std::make_unique<P2PStandbyMetadataStore>();
    oplog_applier_ = std::make_unique<P2POpLogApplier>(
        metadata_store_.get(), config_.cluster_id, nullptr,
        config_.oplog_pending_max_entries);
}

P2PHotStandbyService::~P2PHotStandbyService() { stop(); }

ErrorCode P2PHotStandbyService::start(
    uint64_t baseline_sequence_id,
    std::optional<P2PStandbyMetadataStore::ExportedMetadata> initial_metadata) {
    std::lock_guard<std::mutex> lifecycle_lock(lifecycle_mutex_);
    std::lock_guard<std::mutex> lock(mutex_);
    if (state_machine_.is_running()) {
        LOG(WARNING) << "P2PHotStandbyService is already running";
        return ErrorCode::OK;
    }

    auto start_result = state_machine_.process_event(StandbyEvent::START);
    if (!start_result.allowed) {
        LOG(ERROR) << "P2PHotStandbyService: cannot start: "
                   << start_result.reason;
        return ErrorCode::INTERNAL_ERROR;
    }

    state_machine_.process_event(StandbyEvent::CONNECTED);
    snapshot_resync_required_.store(false);
    const bool has_initial_metadata = initial_metadata.has_value();
    if (has_initial_metadata) {
        metadata_store_->restore_metadata(std::move(*initial_metadata));
        LOG(INFO) << "P2PHotStandbyService: restored initial standby metadata"
                  << ", baseline_sequence_id=" << baseline_sequence_id;
    } else {
        metadata_store_->remove_all_metadata();
    }
    oplog_applier_ = std::make_unique<P2POpLogApplier>(
        metadata_store_.get(), config_.cluster_id, nullptr,
        config_.oplog_pending_max_entries);

    uint64_t initial_sync_target = baseline_sequence_id;
    uint64_t trimmed_sequence_id = 0;
    auto probe_store = create_reader_store_();
    if (!probe_store || probe_store->get_trimmed_sequence_id(
                            trimmed_sequence_id) != ErrorCode::OK) {
        LOG(ERROR)
            << "P2PHotStandbyService: failed to read trim horizon, cluster="
            << config_.cluster_id << ", error=" << ErrorCode::INTERNAL_ERROR;
        state_machine_.process_event(StandbyEvent::FATAL_ERROR);
        return ErrorCode::INTERNAL_ERROR;
    }
    std::vector<std::string> discovered_snapshot_sources;
    if (!has_initial_metadata && config_.snapshot_source_endpoints.empty()) {
        discovered_snapshot_sources = discover_snapshot_sources_();
    }
    const bool bootstrap_requested =
        !config_.snapshot_source_endpoints.empty() ||
        !discovered_snapshot_sources.empty() ||
        baseline_sequence_id < trimmed_sequence_id;
    if (has_initial_metadata && !bootstrap_requested) {
        LOG(INFO) << "P2PHotStandbyService: continuing from initial metadata "
                     "via OpLog without snapshot"
                  << ", baseline_sequence_id=" << baseline_sequence_id
                  << ", trimmed_sequence_id=" << trimmed_sequence_id;
    }
    bool snapshot_bootstrap_succeeded = false;
    if (bootstrap_requested) {
        ErrorCode bootstrap_err = ErrorCode::INTERNAL_ERROR;
        const bool bootstrap_required =
            !config_.snapshot_source_endpoints.empty() ||
            baseline_sequence_id < trimmed_sequence_id;
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(30);
        const std::vector<std::string> empty_discovered_sources;
        bool use_cached_discovered_sources =
            !discovered_snapshot_sources.empty();
        do {
            bootstrap_err = bootstrap_from_snapshot_sources_(
                baseline_sequence_id, use_cached_discovered_sources
                                          ? discovered_snapshot_sources
                                          : empty_discovered_sources);
            use_cached_discovered_sources = false;
            uint64_t current_trimmed_sequence_id = 0;
            if (bootstrap_err == ErrorCode::OK &&
                (probe_store->get_trimmed_sequence_id(
                     current_trimmed_sequence_id) != ErrorCode::OK ||
                 baseline_sequence_id < current_trimmed_sequence_id)) {
                LOG_EVERY_N(WARNING, 50)
                    << "P2PHotStandbyService: snapshot baseline is "
                       "behind current trim horizon"
                    << ", baseline_sequence_id=" << baseline_sequence_id
                    << ", trimmed_sequence_id=" << current_trimmed_sequence_id;
                bootstrap_err = ErrorCode::OPLOG_TRIMMED;
            }
            if (bootstrap_err == ErrorCode::OK || !bootstrap_required) {
                HAStatusManager::instance().set_doctor_issue(
                    "SNAPSHOT_RECOVERY_FAILED");
                break;
            }
            HAStatusManager::instance().set_doctor_issue(
                "SNAPSHOT_RECOVERY_FAILED",
                "Required snapshot bootstrap failed: " +
                    std::string(ToString(bootstrap_err)));
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
        } while (std::chrono::steady_clock::now() < deadline);
        if (bootstrap_err != ErrorCode::OK) {
            if (bootstrap_required) {
                LOG(ERROR) << "P2PHotStandbyService: required snapshot "
                              "bootstrap failed"
                           << ", error=" << ToString(bootstrap_err)
                           << ", baseline_sequence_id=" << baseline_sequence_id
                           << ", trimmed_sequence_id=" << trimmed_sequence_id;
                state_machine_.process_event(StandbyEvent::FATAL_ERROR);
                return bootstrap_err;
            }
            // bootstrap_from_snapshot_sources_ records the aggregate failure.
            VLOG(1) << "P2PHotStandbyService: optional peer bootstrap "
                       "failed; falling back to OpLog replay";
        } else {
            snapshot_bootstrap_succeeded = true;
        }
    }
    auto latest_err = probe_store->get_latest_sequence_id(initial_sync_target);
    if (latest_err != ErrorCode::OK) {
        LOG(ERROR) << "P2PHotStandbyService: failed to get initial sync "
                      "target, cluster="
                   << config_.cluster_id << ", error=" << latest_err;
        state_machine_.process_event(StandbyEvent::FATAL_ERROR);
        return latest_err;
    }
    if (snapshot_bootstrap_succeeded) {
        HAMetricManager::instance()
            .set_p2p_bootstrap_catchup_target_sequence_id(
                static_cast<int64_t>(initial_sync_target));
    }
    LOG(INFO) << "P2PHotStandbyService: initial OpLog catch-up started"
              << ", baseline_sequence_id=" << baseline_sequence_id
              << ", target_sequence_id=" << initial_sync_target;
    oplog_applier_->recover(baseline_sequence_id);

    auto err = start_oplog_following_locked_(baseline_sequence_id,
                                             std::move(probe_store));
    if (err != ErrorCode::OK) {
        LOG(ERROR) << "P2PHotStandbyService: failed to start oplog following"
                   << ", baseline_sequence_id=" << baseline_sequence_id
                   << ", err=" << err;
        state_machine_.process_event(StandbyEvent::FATAL_ERROR);
        reset_oplog_following_locked_();
        return err;
    }

    if (!wait_for_applied_sequence_locked_(initial_sync_target,
                                           std::chrono::seconds(30),
                                           /*stop_on_snapshot_resync=*/true)) {
        if (snapshot_resync_required_.load()) {
            LOG(WARNING) << "P2PHotStandbyService: initial OpLog catch-up "
                            "was trimmed; switching to snapshot bootstrap"
                         << ", target_sequence_id=" << initial_sync_target
                         << ", applied_sequence_id="
                         << get_local_last_applied_sequence_id_locked_();
            auto resync_err = resync_from_snapshot_locked_();
            if (resync_err != ErrorCode::OK) {
                LOG(ERROR) << "P2PHotStandbyService: initial snapshot resync "
                              "failed"
                           << ", error=" << ToString(resync_err);
                state_machine_.process_event(StandbyEvent::FATAL_ERROR);
                reset_oplog_following_locked_();
                return resync_err;
            }
            snapshot_resync_required_.store(false);
        } else {
            if (oplog_applier_ && !oplog_applier_->is_healthy() &&
                state_machine_.get_state() == StandbyState::FAILED) {
                // TODO(P2P HA): Decide whether initial apply failure should
                // abort startup or leave a FAILED standby available for
                // diagnostics while election is blocked.
                LOG(ERROR) << "P2PHotStandbyService: initial apply failed; "
                              "retaining FAILED state for operator action"
                           << ", failed_sequence_id="
                           << oplog_applier_->get_failed_sequence_id();
                return ErrorCode::OK;
            }
            LOG(ERROR) << "P2PHotStandbyService: initial sync timed out"
                       << ", target_sequence_id=" << initial_sync_target
                       << ", applied_sequence_id="
                       << get_local_last_applied_sequence_id_locked_()
                       << ", error=" << ErrorCode::INTERNAL_ERROR;
            state_machine_.process_event(StandbyEvent::FATAL_ERROR);
            reset_oplog_following_locked_();
            return ErrorCode::INTERNAL_ERROR;
        }
    }
    if (bootstrap_requested) {
        LOG(INFO) << "P2PHotStandbyService: initial OpLog catch-up completed"
                  << ", applied_sequence_id="
                  << get_local_last_applied_sequence_id_locked_();
    }

    state_machine_.process_event(StandbyEvent::SYNC_COMPLETE);
    auto snapshot_server_err = start_snapshot_server_();
    if (snapshot_server_err != ErrorCode::OK) {
        reset_oplog_following_locked_();
        state_machine_.process_event(StandbyEvent::FATAL_ERROR);
        return snapshot_server_err;
    }
    // Finish fallible setup before the worker can wait for mutex_: startup
    // failure must not join that worker while still holding the same mutex.
    start_recovery_worker_();
    LOG(INFO) << "P2PHotStandbyService started"
              << ", cluster_id=" << config_.cluster_id
              << ", baseline_sequence_id=" << baseline_sequence_id;
    return ErrorCode::OK;
}

ErrorCode P2PHotStandbyService::start_oplog_following_locked_(
    uint64_t baseline_sequence_id,
    std::unique_ptr<OpLogStore> prepared_reader_store) {
    reset_oplog_following_locked_();

    watcher_oplog_store_ =
        prepared_reader_store
            ? std::shared_ptr<OpLogStore>(std::move(prepared_reader_store))
            : create_reader_store_();
    if (!watcher_oplog_store_) {
        LOG_EVERY_N(WARNING, 50)
            << "P2PHotStandbyService: failed to create reader store"
            << ", cluster_id=" << config_.cluster_id
            << ", error=" << ErrorCode::INTERNAL_ERROR;
        return ErrorCode::INTERNAL_ERROR;
    }

    oplog_applier_->set_op_log_store(watcher_oplog_store_.get());
    oplog_change_notifier_ = watcher_oplog_store_->create_change_notifier(
        config_.cluster_id, config_.oplog_poll_batch_size);
    if (!oplog_change_notifier_) {
        LOG_EVERY_N(WARNING, 50)
            << "P2PHotStandbyService: failed to create OpLogChangeNotifier"
            << ", cluster_id=" << config_.cluster_id
            << ", error=" << ErrorCode::INTERNAL_ERROR;
        return ErrorCode::INTERNAL_ERROR;
    }

    oplog_replicator_ = std::make_unique<OpLogReplicator>(
        oplog_change_notifier_.get(), oplog_applier_.get());
    oplog_replicator_->set_state_callback(
        [this](StandbyEvent event) { on_watcher_event_(event); });

    static constexpr int MAX_START_RETRIES = 3;
    for (int attempt = 0; attempt < MAX_START_RETRIES; ++attempt) {
        if (oplog_replicator_->start_from_sequence_id(baseline_sequence_id)) {
            return ErrorCode::OK;
        }
        if (attempt + 1 < MAX_START_RETRIES) {
            std::this_thread::sleep_for(
                std::chrono::milliseconds(100 * (1 << attempt)));
        }
    }

    LOG_EVERY_N(WARNING, 50)
        << "P2PHotStandbyService: failed to start OpLogReplicator, error="
        << ErrorCode::INTERNAL_ERROR;
    return ErrorCode::INTERNAL_ERROR;
}

std::unique_ptr<OpLogStore> P2PHotStandbyService::create_reader_store_() const {
    if (reader_store_factory_) {
        return reader_store_factory_();
    }
    return OpLogStoreFactory::create(
        config_.oplog_store_type, config_.cluster_id, OpLogStoreRole::READER,
        config_.oplog_store_type == OpLogStoreType::REDIS
            ? config_.redis_endpoint
            : config_.oplog_store_root_dir,
        config_.oplog_poll_interval_ms, config_.redis_password,
        config_.redis_username, config_.redis_db_index);
}

void P2PHotStandbyService::reset_oplog_following_locked_() {
    if (oplog_replicator_) {
        oplog_replicator_->stop();
        oplog_replicator_.reset();
    }
    if (oplog_applier_) {
        oplog_applier_->set_op_log_store(nullptr);
    }
    oplog_change_notifier_.reset();
    watcher_oplog_store_.reset();
}

void P2PHotStandbyService::stop() {
    std::lock_guard<std::mutex> lifecycle_lock(lifecycle_mutex_);
    stop_recovery_worker_();
    stop_snapshot_server_();
    std::lock_guard<std::mutex> lock(mutex_);

    reset_oplog_following_locked_();
    HAStatusManager::instance().set_doctor_issue("OPLOG_READ_FAILED");

    StandbyState state = state_machine_.get_state();
    if (state != StandbyState::STOPPED) {
        auto result = state_machine_.process_event(StandbyEvent::STOP);
        if (!result.allowed) {
            LOG(WARNING) << "P2PHotStandbyService: stop transition rejected: "
                         << result.reason;
        }
    }
}

ErrorCode P2PHotStandbyService::promote(bool force) {
    std::lock_guard<std::mutex> lifecycle_lock(lifecycle_mutex_);
    {
        std::lock_guard<std::mutex> lock(mutex_);
        const bool apply_failed =
            oplog_applier_ != nullptr && !oplog_applier_->is_healthy();
        const bool force_apply_failure =
            force && apply_failed && get_state() == StandbyState::FAILED;
        if (!is_ready_for_promotion() && !force_apply_failure) {
            LOG(ERROR) << "P2PHotStandbyService: not ready for promotion"
                       << ", state=" << StandbyStateToString(get_state())
                       << ", apply_healthy=" << !apply_failed;
            return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        }
    }

    stop_recovery_worker_();
    std::lock_guard<std::mutex> lock(mutex_);
    const bool apply_failed =
        oplog_applier_ != nullptr && !oplog_applier_->is_healthy();
    const bool force_apply_failure =
        force && apply_failed && get_state() == StandbyState::FAILED;
    if (!is_ready_for_promotion() && !force_apply_failure) {
        LOG(ERROR) << "P2PHotStandbyService: not ready for promotion"
                   << ", state=" << StandbyStateToString(get_state())
                   << ", apply_healthy=" << !apply_failed;
        start_recovery_worker_();
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }

    auto promote_result = state_machine_.process_event(
        force_apply_failure ? StandbyEvent::FORCE_PROMOTE
                            : StandbyEvent::PROMOTE);
    if (!promote_result.allowed) {
        LOG(ERROR) << "P2PHotStandbyService: cannot promote: "
                   << promote_result.reason;
        start_recovery_worker_();
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }

    const uint64_t applied_before_catch_up =
        get_local_last_applied_sequence_id_locked_();
    if (oplog_replicator_) {
        oplog_replicator_->stop();
    }

    if (force_apply_failure) {
        HAMetricManager::instance().inc_force_promotions();
        LOG(ERROR) << "P2PHotStandbyService: forcing promotion with unapplied "
                      "OpLog entry"
                   << ", failed_sequence_id="
                   << oplog_applier_->get_failed_sequence_id()
                   << ", latest_applied_sequence_id="
                   << applied_before_catch_up;
    }

    auto gaps = force_apply_failure
                    ? P2POpLogApplier::GapResolveResult{}
                    : oplog_applier_->try_resolve_gaps_once_for_promotion();
    if (gaps.attempted > 0) {
        LOG(INFO) << "P2PHotStandbyService: promotion gap resolve"
                  << ", attempted=" << gaps.attempted
                  << ", fetched=" << gaps.fetched
                  << ", applied_deletes=" << gaps.applied_deletes;
    }

    auto err =
        force_apply_failure
            ? ErrorCode::OK
            : final_catch_up_for_promotion_locked_(applied_before_catch_up);
    if (err != ErrorCode::OK) {
        LOG(ERROR) << "P2PHotStandbyService: final catch-up for promotion "
                      "failed"
                   << ", applied_before_catch_up=" << applied_before_catch_up
                   << ", err=" << err;
        state_machine_.process_event(StandbyEvent::PROMOTION_FAILED);
        reset_oplog_following_locked_();
        return err;
    }

    auto success =
        state_machine_.process_event(StandbyEvent::PROMOTION_SUCCESS);
    if (!success.allowed) {
        LOG(ERROR) << "P2PHotStandbyService: cannot finish promotion: "
                   << success.reason;
        return ErrorCode::INTERNAL_ERROR;
    }

    reset_oplog_following_locked_();
    HAStatusManager::instance().set_doctor_issue("OPLOG_READ_FAILED");
    HAStatusManager::instance().set_doctor_issue("OPLOG_RECONNECT_FAILED");
    HAStatusManager::instance().set_doctor_issue("SNAPSHOT_RECOVERY_FAILED");
    LOG(INFO) << "P2PHotStandbyService promoted"
              << ", latest_applied_sequence_id="
              << get_local_last_applied_sequence_id_locked_();
    return ErrorCode::OK;
}

ErrorCode P2PHotStandbyService::final_catch_up_for_promotion_locked_(
    uint64_t current_applied_seq_id) {
    auto catch_up_store = create_reader_store_();
    if (!catch_up_store) {
        LOG(ERROR)
            << "P2PHotStandbyService: failed to create catch-up store, error="
            << ErrorCode::INTERNAL_ERROR;
        return ErrorCode::INTERNAL_ERROR;
    }

    static constexpr size_t BATCH_SIZE = 1000;
    static constexpr size_t MAX_CATCH_UP_BATCHES = 100;
    // TODO(P2P HA): Classify non-trimmed catch-up read failures and measure
    // apply throughput. Promotion currently continues on these read failures
    // or at the batch limit.
    uint64_t read_from_seq = current_applied_seq_id;
    size_t total_applied = 0;
    size_t batch_count = 0;

    for (; batch_count < MAX_CATCH_UP_BATCHES; ++batch_count) {
        std::vector<OpLogEntry> batch;
        OpLogReadProgress progress;
        ErrorCode read_err = catch_up_store->read_op_log_since_with_progress(
            read_from_seq, BATCH_SIZE, batch, progress);
        if (read_err != ErrorCode::OK) {
            HAMetricManager::instance().inc_promotion_catchup_incomplete();
            if (read_err == ErrorCode::OPLOG_TRIMMED) {
                LOG(ERROR)
                    << "P2PHotStandbyService: final catch-up history was "
                       "trimmed; aborting promotion"
                    << ", from_seq=" << read_from_seq;
                return read_err;
            }
            LOG(WARNING) << "P2PHotStandbyService: final catch-up read failed"
                         << ", from_seq=" << read_from_seq
                         << ", error=" << ToString(read_err)
                         << ". Proceeding with promotion.";
            break;
        }

        // Keep promotion catch-up best-effort, matching the centralized
        // HotStandbyService availability-first behavior. Confirmed sparse
        // ranges are skipped while existing entries are applied in order.
        total_applied += oplog_applier_->apply_op_log_entries(batch);
        if (!oplog_applier_->is_healthy()) {
            LOG(ERROR) << "P2PHotStandbyService: final catch-up apply failed"
                       << ", failed_sequence_id="
                       << oplog_applier_->get_failed_sequence_id()
                       << ", failed_op_type="
                       << oplog_applier_->get_failed_op_type()
                       << ", error=" << ErrorCode::INTERNAL_ERROR;
            return ErrorCode::INTERNAL_ERROR;
        }
        oplog_applier_->confirm_missing_sequence_ids(FindMissingSequenceIds(
            read_from_seq, batch, progress.last_scanned_sequence_id));
        oplog_applier_->process_pending_entries();

        if (progress.last_scanned_sequence_id == read_from_seq) {
            break;
        }
        read_from_seq = progress.last_scanned_sequence_id;
    }

    if (batch_count >= MAX_CATCH_UP_BATCHES) {
        HAMetricManager::instance().inc_promotion_catchup_incomplete();
        // Do not block promotion solely on the bounded catch-up loop. The
        // promoted primary continues from the best applied state in this phase.
        LOG(WARNING) << "P2PHotStandbyService: final catch-up reached batch "
                        "limit"
                     << ", max_batches=" << MAX_CATCH_UP_BATCHES;
    }
    LOG(INFO) << "P2PHotStandbyService: final catch-up done"
              << ", total_applied=" << total_applied
              << ", batches=" << batch_count;
    return ErrorCode::OK;
}

P2PStandbySyncStatus P2PHotStandbyService::get_sync_status() const {
    std::lock_guard<std::mutex> lock(mutex_);
    P2PStandbySyncStatus status;
    status.state = state_machine_.get_state();
    status.time_in_state = state_machine_.get_time_in_current_state();
    status.is_connected = state_machine_.is_connected();
    if (oplog_applier_) {
        status.apply_healthy = oplog_applier_->is_healthy();
        status.failed_sequence_id = oplog_applier_->get_failed_sequence_id();
        status.failed_op_type = oplog_applier_->get_failed_op_type();
        status.failure_reason = oplog_applier_->get_failure_reason();
    }

    if (watcher_oplog_store_) {
        uint64_t latest_seq = 0;
        if (watcher_oplog_store_->get_latest_sequence_id(latest_seq) ==
            ErrorCode::OK) {
            status.primary_seq_id = latest_seq;
            status.primary_seq_id_known = true;
        }
    }
    // Replay can advance during store I/O; sample applied after that read.
    status.applied_seq_id = get_local_last_applied_sequence_id_locked_();
    if (status.primary_seq_id_known &&
        status.primary_seq_id > status.applied_seq_id) {
        status.lag_entries = status.primary_seq_id - status.applied_seq_id;
    }
    HAMetricManager::instance().set_oplog_standby_lag(
        static_cast<int64_t>(status.lag_entries));
    return status;
}

bool P2PHotStandbyService::is_ready_for_promotion() const {
    return state_machine_.is_ready_for_promotion();
}

bool P2PHotStandbyService::is_ready_for_snapshot() const {
    std::shared_ptr<OpLogStore> store;
    uint64_t applied_sequence_id = 0;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!state_machine_.is_ready_for_promotion() || !oplog_applier_ ||
            !oplog_applier_->is_healthy() || !watcher_oplog_store_) {
            return false;
        }
        store = watcher_oplog_store_;
        applied_sequence_id = get_local_last_applied_sequence_id_locked_();
    }

    uint64_t trimmed_sequence_id = 0;
    return store->get_trimmed_sequence_id(trimmed_sequence_id) ==
               ErrorCode::OK &&
           applied_sequence_id >= trimmed_sequence_id;
}

bool P2PHotStandbyService::can_serve_snapshot() const {
    return snapshot_server_running_.load(std::memory_order_acquire) &&
           is_ready_for_snapshot() &&
           snapshot_server_running_.load(std::memory_order_acquire);
}

uint64_t P2PHotStandbyService::get_latest_applied_sequence_id() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return get_local_last_applied_sequence_id_locked_();
}

uint64_t P2PHotStandbyService::get_local_last_applied_sequence_id_locked_()
    const {
    if (!oplog_applier_) {
        return 0;
    }
    uint64_t expected = oplog_applier_->get_expected_sequence_id();
    return expected > 0 ? expected - 1 : 0;
}

P2PStandbyMetadataStore::ExportedMetadata
P2PHotStandbyService::export_metadata() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return metadata_store_->export_metadata();
}

bool P2PHotStandbyService::wait_for_applied_sequence(
    uint64_t sequence_id, std::chrono::milliseconds timeout) const {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (get_latest_applied_sequence_id() >= sequence_id) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return get_latest_applied_sequence_id() >= sequence_id;
}

ErrorCode P2PHotStandbyService::bootstrap_from_snapshot_sources_(
    uint64_t& baseline_sequence_id,
    const std::vector<std::string>& discovered_endpoints) {
    P2PStandbySnapshotClient client;
    auto endpoints = config_.snapshot_source_endpoints;
    if (endpoints.empty()) {
        endpoints = discovered_endpoints.empty() ? discover_snapshot_sources_()
                                                 : discovered_endpoints;
    }
    if (endpoints.size() > 1) {
        static thread_local std::mt19937 generator(std::random_device{}());
        std::shuffle(endpoints.begin(), endpoints.end(), generator);
    }
    // Bound normal log volume even for a large configured source list. Full
    // per-source diagnostics remain available at verbosity 2.
    constexpr size_t MAX_REPORTED_SOURCE_ERRORS = 8;
    std::string source_errors;
    size_t reported_errors = 0;
    for (const auto& endpoint : endpoints) {
        uint64_t source_sequence_id = 0;
        auto err = client.bootstrap(endpoint, config_.cluster_id,
                                    metadata_store_.get(), source_sequence_id,
                                    config_.snapshot_chunk_size);
        if (err == ErrorCode::OK) {
            baseline_sequence_id = source_sequence_id;
            // Counts only the snapshot restore RPC. The surrounding
            // bootstrap/resync flow can still fail during trim validation or
            // OpLog catch-up and is tracked by the resync failure counters.
            HAMetricManager::instance().inc_p2p_snapshot_bootstrap_success();
            HAMetricManager::instance()
                .set_p2p_snapshot_bootstrap_baseline_sequence_id(
                    static_cast<int64_t>(baseline_sequence_id));
            LOG(INFO) << "P2PHotStandbyService: snapshot bootstrap succeeded"
                      << ", source=" << endpoint
                      << ", baseline_sequence_id=" << baseline_sequence_id;
            return ErrorCode::OK;
        }
        if (reported_errors < MAX_REPORTED_SOURCE_ERRORS) {
            if (!source_errors.empty()) {
                source_errors += "; ";
            }
            source_errors += endpoint + ": " + ToString(err);
            ++reported_errors;
        }
        VLOG(2) << "P2PHotStandbyService: snapshot source failed"
                << ", source=" << endpoint << ", error=" << ToString(err);
    }
    if (endpoints.empty()) {
        LOG_EVERY_N(WARNING, 50)
            << "P2PHotStandbyService: no snapshot source available"
            << ", cluster_id=" << config_.cluster_id;
    } else {
        LOG_EVERY_N(WARNING, 50)
            << "P2PHotStandbyService: all snapshot sources failed"
            << ", cluster_id=" << config_.cluster_id
            << ", source_count=" << endpoints.size() << ", errors=["
            << source_errors << "]"
            << ", omitted_errors=" << endpoints.size() - reported_errors;
    }
    HAMetricManager::instance().inc_p2p_snapshot_bootstrap_failures();
    return ErrorCode::INTERNAL_ERROR;
}

ErrorCode P2PHotStandbyService::resync_from_snapshot_locked_() {
    reset_oplog_following_locked_();

    uint64_t baseline_sequence_id = 0;
    auto err = bootstrap_from_snapshot_sources_(baseline_sequence_id);
    if (err != ErrorCode::OK) {
        // The lower layer logs all failed sources together. Resync is retried
        // by recovery_loop_; only terminal startup failure is an ERROR.
        HAMetricManager::instance().inc_p2p_snapshot_resync_failures();
        return err;
    }

    auto trim_store = create_reader_store_();
    if (!trim_store) {
        LOG_EVERY_N(WARNING, 50)
            << "P2PHotStandbyService: failed to create reader store "
               "while validating snapshot resync trim horizon"
            << ", cluster_id=" << config_.cluster_id
            << ", baseline_sequence_id=" << baseline_sequence_id;
        HAMetricManager::instance().inc_p2p_snapshot_resync_failures();
        return ErrorCode::OPLOG_TRIMMED;
    }
    uint64_t trimmed_sequence_id = 0;
    err = trim_store->get_trimmed_sequence_id(trimmed_sequence_id);
    if (err != ErrorCode::OK) {
        LOG_EVERY_N(WARNING, 50)
            << "P2PHotStandbyService: failed to read trim horizon "
               "after snapshot resync"
            << ", cluster_id=" << config_.cluster_id
            << ", baseline_sequence_id=" << baseline_sequence_id
            << ", error=" << ToString(err);
        HAMetricManager::instance().inc_p2p_snapshot_resync_failures();
        return ErrorCode::OPLOG_TRIMMED;
    }
    if (baseline_sequence_id < trimmed_sequence_id) {
        LOG_EVERY_N(WARNING, 50)
            << "P2PHotStandbyService: snapshot resync baseline is "
               "behind trim horizon"
            << ", cluster_id=" << config_.cluster_id
            << ", baseline_sequence_id=" << baseline_sequence_id
            << ", trimmed_sequence_id=" << trimmed_sequence_id;
        HAMetricManager::instance().inc_p2p_snapshot_resync_failures();
        return ErrorCode::OPLOG_TRIMMED;
    }

    // The trusted snapshot replaces metadata affected by earlier local
    // rejections. A rejection during the new replay will set this again.
    HAStatusManager::instance().set_doctor_issue("OPLOG_PENDING_REJECTED", "");
    HAStatusManager::instance().reset_op_log_lag_growth();
    oplog_applier_ = std::make_unique<P2POpLogApplier>(
        metadata_store_.get(), config_.cluster_id, nullptr,
        config_.oplog_pending_max_entries);
    oplog_applier_->recover(baseline_sequence_id);

    uint64_t catch_up_target = baseline_sequence_id;
    err = get_latest_op_log_sequence_id_(catch_up_target);
    if (err != ErrorCode::OK) {
        LOG_EVERY_N(WARNING, 50)
            << "P2PHotStandbyService: failed to get snapshot resync "
               "catch-up target"
            << ", cluster_id=" << config_.cluster_id
            << ", baseline_sequence_id=" << baseline_sequence_id
            << ", error=" << ToString(err);
        HAMetricManager::instance().inc_p2p_snapshot_resync_failures();
        return err;
    }
    HAMetricManager::instance().set_p2p_bootstrap_catchup_target_sequence_id(
        static_cast<int64_t>(catch_up_target));
    err = start_oplog_following_locked_(baseline_sequence_id);
    if (err != ErrorCode::OK) {
        LOG_EVERY_N(WARNING, 50)
            << "P2PHotStandbyService: failed to restart OpLog "
               "following after snapshot resync"
            << ", cluster_id=" << config_.cluster_id
            << ", baseline_sequence_id=" << baseline_sequence_id
            << ", catch_up_target=" << catch_up_target
            << ", error=" << ToString(err);
        HAMetricManager::instance().inc_p2p_snapshot_resync_failures();
        return err;
    }
    if (!wait_for_applied_sequence_locked_(catch_up_target)) {
        LOG_EVERY_N(WARNING, 50)
            << "P2PHotStandbyService: snapshot resync catch-up timed out"
            << ", cluster_id=" << config_.cluster_id
            << ", catch_up_target=" << catch_up_target
            << ", applied_sequence_id="
            << get_local_last_applied_sequence_id_locked_()
            << ", error=" << ErrorCode::INTERNAL_ERROR;
        reset_oplog_following_locked_();
        HAMetricManager::instance().inc_p2p_snapshot_resync_failures();
        return ErrorCode::INTERNAL_ERROR;
    }
    HAMetricManager::instance().inc_p2p_snapshot_resync_success();
    LOG(INFO) << "P2PHotStandbyService: snapshot resync completed"
              << ", baseline_sequence_id=" << baseline_sequence_id
              << ", applied_sequence_id="
              << get_local_last_applied_sequence_id_locked_();
    return ErrorCode::OK;
}

ErrorCode P2PHotStandbyService::get_latest_op_log_sequence_id_(
    uint64_t& sequence_id) const {
    auto store = create_reader_store_();
    if (!store) {
        LOG_EVERY_N(WARNING, 50)
            << "P2PHotStandbyService: failed to create OpLog reader "
               "store when fetching latest sequence id"
            << ", cluster_id=" << config_.cluster_id;
        return ErrorCode::INTERNAL_ERROR;
    }
    return store->get_latest_sequence_id(sequence_id);
}

bool P2PHotStandbyService::wait_for_applied_sequence_locked_(
    uint64_t sequence_id, std::chrono::milliseconds timeout,
    bool stop_on_snapshot_resync) const {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (get_local_last_applied_sequence_id_locked_() >= sequence_id) {
            return true;
        }
        if (stop_on_snapshot_resync && snapshot_resync_required_.load()) {
            return false;
        }
        if (state_machine_.get_state() == StandbyState::FAILED) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return get_local_last_applied_sequence_id_locked_() >= sequence_id;
}

ErrorCode P2PHotStandbyService::start_snapshot_server_() {
    if (config_.snapshot_service_port == 0 || snapshot_server_) {
        return ErrorCode::OK;
    }
    snapshot_service_ = std::make_unique<P2PStandbySnapshotService>(this);
    snapshot_server_ = std::make_unique<coro_rpc::coro_rpc_server>(
        1, config_.snapshot_service_port);
    RegisterP2PStandbySnapshotRpcHandlers(*snapshot_server_,
                                          snapshot_service_.get());

    auto start_result = snapshot_server_->async_start();
    if (start_result.hasResult()) {
        snapshot_server_.reset();
        snapshot_service_.reset();
        LOG(ERROR) << "P2PHotStandbyService: snapshot RPC server failed"
                   << ", port=" << config_.snapshot_service_port;
        return ErrorCode::INTERNAL_ERROR;
    }
    snapshot_server_running_.store(true, std::memory_order_release);
    return ErrorCode::OK;
}

void P2PHotStandbyService::stop_snapshot_server_() {
    snapshot_server_running_.store(false, std::memory_order_release);
    if (snapshot_server_) {
        snapshot_server_->stop();
    }
    snapshot_server_.reset();
    snapshot_service_.reset();
}

std::vector<std::string> P2PHotStandbyService::discover_snapshot_sources_()
    const {
    std::vector<std::string> endpoints;
#ifdef STORE_USE_REDIS
    if (config_.oplog_store_type != OpLogStoreType::REDIS) {
        return endpoints;
    }
    auto store = create_reader_store_();
    uint64_t trimmed_sequence_id = 0;
    const auto trim_error =
        store ? store->get_trimmed_sequence_id(trimmed_sequence_id)
              : ErrorCode::INTERNAL_ERROR;
    if (trim_error != ErrorCode::OK) {
        LOG_EVERY_N(WARNING, 50)
            << "P2PHotStandbyService: failed to read trim horizon "
               "while discovering snapshot sources"
            << ", cluster_id=" << config_.cluster_id
            << ", has_store=" << (store != nullptr)
            << ", error=" << ToString(trim_error);
        return endpoints;
    }
    RedisMasterRegistry registry(config_.cluster_id, config_.redis_endpoint,
                                 config_.redis_username, config_.redis_password,
                                 config_.redis_db_index);
    std::vector<RedisMasterRegistryEntry> masters;
    auto err = registry.discover_alive(
        std::chrono::seconds(config_.master_registry_ttl_sec), masters);
    if (err != ErrorCode::OK) {
        VLOG(1) << "P2PHotStandbyService: snapshot source discovery "
                   "failed"
                << ", error=" << ToString(err);
        endpoints.clear();
        return endpoints;
    }
    auto selection = SelectP2PSnapshotSources(
        std::move(masters), config_.master_instance_id,
        config_.local_master_endpoint, config_.local_snapshot_endpoint,
        trimmed_sequence_id);
    endpoints = std::move(selection.endpoints);
    LOG_EVERY_N(INFO, 50) << "P2PHotStandbyService: snapshot source discovery"
                          << ", cluster_id=" << config_.cluster_id
                          << ", selected=" << endpoints.size()
                          << ", used_primary_fallback="
                          << selection.used_primary_fallback;
    VLOG(1) << "P2PHotStandbyService: snapshot source filtering"
            << ", cluster_id=" << config_.cluster_id
            << ", alive=" << selection.alive_count
            << ", qualified_standby=" << selection.qualified_standby_count
            << ", primary_fallback=" << selection.primary_fallback_count
            << ", excluded=" << selection.excluded_count
            << ", excluded_self=" << selection.excluded_self_count
            << ", excluded_unavailable=" << selection.excluded_unavailable_count
            << ", excluded_stale=" << selection.excluded_stale_count
            << ", excluded_primary_not_used="
            << selection.excluded_primary_not_used_count
            << ", excluded_role=" << selection.excluded_role_count
            << ", trimmed_sequence_id=" << trimmed_sequence_id;
#endif
    return endpoints;
}

void P2PHotStandbyService::on_watcher_event_(StandbyEvent event) {
    auto result = state_machine_.process_event(event);
    if (!result.allowed) {
        VLOG(1) << "P2PHotStandbyService: watcher event rejected"
                << ", event=" << StandbyEventToString(event)
                << ", reason=" << result.reason;
    }
    if (event == StandbyEvent::RESYNC_REQUIRED && result.allowed) {
        snapshot_resync_required_.store(true);
        LOG(WARNING) << "P2PHotStandbyService: OpLog trim horizon passed; "
                        "switching to snapshot bootstrap";
        request_recovery_();
    } else if (result.allowed &&
               result.new_state == StandbyState::RECONNECTING) {
        request_recovery_();
    }
}

void P2PHotStandbyService::start_recovery_worker_() {
    std::lock_guard<std::mutex> lock(recovery_mutex_);
    if (recovery_thread_.joinable()) {
        return;
    }
    recovery_stopping_.store(false);
    // Recheck pending reconnect/snapshot recovery on every worker start.
    // recovery_loop_ leaves a healthy reader running and waits for new events.
    recovery_requested_ = true;
    recovery_thread_ = std::thread(&P2PHotStandbyService::recovery_loop_, this);
}

void P2PHotStandbyService::stop_recovery_worker_() {
    {
        std::lock_guard<std::mutex> lock(recovery_mutex_);
        recovery_stopping_.store(true);
        recovery_requested_ = false;
    }
    recovery_cv_.notify_all();
    if (recovery_thread_.joinable()) {
        recovery_thread_.join();
    }
}

void P2PHotStandbyService::request_recovery_() {
    {
        std::lock_guard<std::mutex> lock(recovery_mutex_);
        if (recovery_stopping_.load()) {
            return;
        }
        recovery_requested_ = true;
    }
    recovery_cv_.notify_one();
}

void P2PHotStandbyService::recovery_loop_() {
    std::unique_lock<std::mutex> recovery_lock(recovery_mutex_);
    while (true) {
        recovery_cv_.wait(recovery_lock, [this] {
            return recovery_stopping_.load() || recovery_requested_;
        });
        if (recovery_stopping_.load()) {
            return;
        }
        recovery_requested_ = false;
        const int max_backoff_ms =
            std::max(1, config_.reconnect_max_backoff_ms);
        int backoff_ms = std::min(
            std::max(1, config_.reconnect_initial_backoff_ms), max_backoff_ms);

        while (!recovery_stopping_.load()) {
            recovery_lock.unlock();

            ErrorCode err = ErrorCode::INTERNAL_ERROR;
            uint64_t resume_sequence_id = 0;
            bool attempted_snapshot_resync = false;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                // Stop may arrive while we wait for metadata access. Check
                // again before reconnecting or fetching a snapshot.
                if (recovery_stopping_.load()) return;
                const bool snapshot_resync = snapshot_resync_required_.load();
                if (!snapshot_resync &&
                    state_machine_.get_state() != StandbyState::RECONNECTING) {
                    recovery_lock.lock();
                    break;
                }
                if (snapshot_resync) {
                    attempted_snapshot_resync = true;
                    // TODO(P2P HA): Move remote snapshot fetch out of mutex_
                    // and swap the restored state under lock to keep stop()
                    // and promote() responsive during long RPC waits.
                    err = resync_from_snapshot_locked_();
                    if (err == ErrorCode::OK) {
                        snapshot_resync_required_.store(false);
                        auto result = state_machine_.process_event(
                            StandbyEvent::SYNC_COMPLETE);
                        const bool watching = state_machine_.get_state() ==
                                              StandbyState::WATCHING;
                        const bool healthy = oplog_replicator_ &&
                                             oplog_replicator_->is_healthy();
                        if ((!result.allowed && !watching) || !healthy) {
                            if (watching) {
                                state_machine_.process_event(
                                    StandbyEvent::WATCH_BROKEN);
                            }
                            LOG_EVERY_N(WARNING, 50)
                                << "P2PHotStandbyService: snapshot resync "
                                   "reader is not healthy"
                                << ", state="
                                << StandbyStateToString(
                                       state_machine_.get_state())
                                << ", transition_allowed=" << result.allowed;
                            err = ErrorCode::INTERNAL_ERROR;
                        }
                    }
                } else {
                    resume_sequence_id =
                        get_local_last_applied_sequence_id_locked_();
                    HAMetricManager::instance()
                        .inc_oplog_reader_reconnect_attempts();
                    err = start_oplog_following_locked_(resume_sequence_id);
                    if (err == ErrorCode::OK) {
                        const bool watching = state_machine_.get_state() ==
                                              StandbyState::WATCHING;
                        const bool healthy = oplog_replicator_ &&
                                             oplog_replicator_->is_healthy();
                        if (!watching || !healthy) {
                            if (watching) {
                                state_machine_.process_event(
                                    StandbyEvent::WATCH_BROKEN);
                            }
                            LOG_EVERY_N(WARNING, 50)
                                << "P2PHotStandbyService: recovered OpLog "
                                   "reader is not healthy"
                                << ", state="
                                << StandbyStateToString(
                                       state_machine_.get_state());
                            err = ErrorCode::INTERNAL_ERROR;
                        }
                    } else {
                        state_machine_.process_event(
                            StandbyEvent::RECOVERY_FAILED);
                    }
                }
            }

            if (err == ErrorCode::OK) {
                // Commit successful recovery diagnostics before Promote can
                // acquire mutex_ and stop this worker.
                HAStatusManager::instance().set_doctor_issue(
                    "SNAPSHOT_RECOVERY_FAILED");
                HAStatusManager::instance().set_doctor_issue(
                    "OPLOG_RECONNECT_FAILED");
            }

            recovery_lock.lock();
            if (recovery_stopping_.load()) {
                return;
            }
            if (err == ErrorCode::OK) {
                if (!attempted_snapshot_resync) {
                    HAMetricManager::instance().inc_oplog_reader_reconnects();
                    LOG(INFO)
                        << "P2PHotStandbyService: OpLog reader reconnected"
                        << ", resume_sequence_id=" << resume_sequence_id;
                }
                break;
            }

            HAStatusManager::instance().set_doctor_issue(
                attempted_snapshot_resync ? "SNAPSHOT_RECOVERY_FAILED"
                                          : "OPLOG_RECONNECT_FAILED",
                "Recovery failed, retrying: " + std::string(ToString(err)));
            if (!attempted_snapshot_resync) {
                HAMetricManager::instance()
                    .inc_oplog_reader_reconnect_failures();
            }
            // Snapshot resync already reports a bounded, contextual failure.
            // Keep this loop's generic retry message for reader reconnection.
            if (!attempted_snapshot_resync) {
                LOG_EVERY_N(WARNING, 50)
                    << "P2PHotStandbyService: OpLog reader reconnect failed, "
                       "retrying"
                    << ", error=" << ToString(err)
                    << ", resume_sequence_id=" << resume_sequence_id
                    << ", retry_in_ms=" << backoff_ms;
            }
            recovery_cv_.wait_for(recovery_lock,
                                  std::chrono::milliseconds(backoff_ms),
                                  [this] { return recovery_stopping_.load(); });
            backoff_ms += std::min(backoff_ms, max_backoff_ms - backoff_ms);
        }
    }
}

}  // namespace mooncake
