mod cleanup;
mod control;
mod device;
mod registry;
pub(in crate::client) use device::ColdTierDeviceManager;
pub(in crate::client) use registry::{refresh_cold_tier_device_cache, register_devices};
mod eviction;
mod helpers;
mod layout;
mod metrics;
pub(crate) mod nof;
mod offload;
mod owner;
mod replica_policy;
mod resolve;
mod restore;
mod scheduler;
mod shutdown;
mod staging_pool;
mod target_selection;
mod worker;

const ENABLE_COLD_TIER_ENV: &str = "MC_STORE_RS_ENABLE_COLD_TIER";

pub(super) fn cold_tier_enabled() -> bool {
    env_flag_enabled(ENABLE_COLD_TIER_ENV)
}

pub(super) fn cold_tier_disabled() -> bool {
    !cold_tier_enabled()
}

pub(super) fn cold_paths_short_circuited() -> bool {
    static SHORT_CIRCUIT: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *SHORT_CIRCUIT.get_or_init(|| std::env::var_os("MC_SHORT_CIRCUIT_COLD_PATHS").is_some())
}

fn env_flag_enabled(name: &str) -> bool {
    std::env::var(name)
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(false)
}

pub(super) use eviction::{route_after_replica_eviction, EvictionReadySignal};
use helpers::{
    backend_load_cold_payload_batch_into, backend_remove_cold_payload,
    backend_store_pending_source, cold_backing_object_locator, cold_restore_flight_key,
    persistent_backing_contains_target, pin_local_hot_replica_payload,
    read_local_hot_replica_payload, with_disjoint_restore_caller_buffers,
};
pub(super) use helpers::{
    backend_load_cold_payload_batch_pinned, backend_remove_pending_source,
    backend_store_cold_payload_batch, cold_backing_placeholder, has_materialized_cold_backing,
    materialized_cold_backing, payload_checksum, pending_persistent_backing,
    persistent_backing_targets, resolved_cold_backing, same_cold_payload,
    validate_cold_restore_payload, validate_resolved_payload_checksum,
};
pub(super) use metrics::{
    record_cold_tier_ssd_read, set_cold_restore_max_concurrent_io_per_object,
};
use offload::prepare_pending_offload_entry;
#[cfg(test)]
pub(super) use offload::repair_initial_write_cold_backings;
pub(super) use offload::{
    enqueue_pending_offload, materialize_pending_offload_routes_bounded,
    materialize_pending_offloads_bounded, materialize_prepared_pending_offload_batch,
    prepare_pending_offload_entries, publish_initial_write_cold_backing,
    publish_pending_cold_backing_for_eviction,
};
pub(super) use resolve::resolved_uses_cold_backing;
use restore::batch_read_from_cold_staged;
pub(super) use restore::{
    enqueue_restore_promotion, execute_local_restore_batch_reads,
    execute_owner_cold_restore_promote_phase, read_from_cold_one_shot,
    restore_payload_from_cold_backing, wait_for_restore_promotions,
};
#[cfg(test)]
pub(super) use restore::{
    execute_owner_cold_restore_ssd_phase_staging, promote_owned_materialized_route_by_key,
};
pub(super) use scheduler::ColdTierHandle;
pub(super) use staging_pool::{ColdRestoreStagingPool, StagingSlot};
use target_selection::select_cold_backing_target;
use worker::{AsyncOffloadHandle, AsyncRestorePromotionHandle};

#[cfg(test)]
mod tests {
    use super::*;

    fn with_cold_tier_env<T>(enable_value: Option<&str>, f: impl FnOnce() -> T) -> T {
        let _guard = crate::observability::test_process_lock().lock();
        let previous_enable = std::env::var(ENABLE_COLD_TIER_ENV).ok();
        match enable_value {
            Some(value) => std::env::set_var(ENABLE_COLD_TIER_ENV, value),
            None => std::env::remove_var(ENABLE_COLD_TIER_ENV),
        }
        let result = f();
        match previous_enable {
            Some(value) => std::env::set_var(ENABLE_COLD_TIER_ENV, value),
            None => std::env::remove_var(ENABLE_COLD_TIER_ENV),
        }
        result
    }

    #[test]
    fn cold_tier_enable_env_defaults_to_disabled() {
        with_cold_tier_env(None, || assert!(cold_tier_disabled()));
    }

    #[test]
    fn cold_tier_enable_env_parses_truthy_values() {
        for value in ["1", "true", "TRUE", "yes", "on"] {
            with_cold_tier_env(Some(value), || assert!(cold_tier_enabled()));
        }
    }

    #[test]
    fn cold_tier_enable_env_ignores_falsey_values() {
        for value in ["0", "false", "FALSE", "no", "off", ""] {
            with_cold_tier_env(Some(value), || assert!(cold_tier_disabled()));
        }
    }
}
