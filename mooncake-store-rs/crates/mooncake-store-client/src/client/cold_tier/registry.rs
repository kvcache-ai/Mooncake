//! Cold device registration and the shared device snapshot.
use crate::client::{
    cold_tier_device_visible_in_cache, current_time_ms, ClientRuntimeId, ColdTierDeviceRecord,
    ColdTierKind, OperationTracker, ResolvedColdTierTarget, Result, SharedColdTierDeviceCache,
    StoreError,
};
use mooncake_store_core::MetadataBackend;

pub(in crate::client) fn register_devices(
    metadata: &dyn MetadataBackend,
    runtime: &ClientRuntimeId,
    resolved_cold_tier: &[ResolvedColdTierTarget],
) -> Result<Vec<(String, String)>> {
    let mut cold_tier_aliases: Vec<(String, String)> = Vec::new(); // (old_id, new_id)
    for resolved in resolved_cold_tier {
        if let Some(existing) = find_existing_device_by_target(metadata, resolved)? {
            tracing::info!(
                old_device_id = %existing.device_id,
                new_cold_tier_id = %resolved.cold_tier_id,
                target = ?resolved.target,
                "cold tier device previously registered under different ID, will register alias"
            );
            cold_tier_aliases.push((existing.device_id.clone(), resolved.cold_tier_id.clone()));
        }
        bootstrap_cold_tier_device(metadata, runtime, resolved)?;
    }
    Ok(cold_tier_aliases)
}

fn cold_tier_kind_name(kind: ColdTierKind) -> &'static str {
    match kind {
        ColdTierKind::Ssd => "ssd",
        ColdTierKind::Nfs => "nfs",
    }
}

fn find_existing_device_by_target(
    metadata: &dyn MetadataBackend,
    resolved: &ResolvedColdTierTarget,
) -> Result<Option<mooncake_store_core::ColdTierDeviceRecord>> {
    let devices =
        metadata.list_cold_tier_devices(&mooncake_store_core::ColdTierDeviceFilter::default())?;
    Ok(devices
        .into_iter()
        .find(|d| d.target == resolved.target && d.device_id != resolved.cold_tier_id))
}

fn bootstrap_cold_tier_device(
    metadata: &dyn MetadataBackend,
    runtime: &ClientRuntimeId,
    resolved: &ResolvedColdTierTarget,
) -> Result<()> {
    let device_id = resolved.cold_tier_id.clone();
    let record = mooncake_store_core::ColdTierDeviceRecord {
        device_id: device_id.clone(),
        stable_id: runtime.stable_id.0.clone(),
        epoch: Some(runtime.epoch.0),
        cold_tier_id: resolved.cold_tier_id.clone(),
        kind: cold_tier_kind_name(resolved.kind).to_string(),
        target: resolved.target.clone(),
        root_dir: Some(resolved.root_dir.display().to_string()),
        state: mooncake_store_core::ColdTierDeviceState::Healthy,
        capacity_bytes: resolved.capacity_override_bytes,
        used_bytes: 0,
        reserved_bytes: 0,
        failure_count: 0,
        last_error: None,
        tags: resolved.tags.clone(),
        updated_at_ms: current_time_ms(),
    };
    match metadata.put_cold_tier_device_if_absent(&record)? {
        mooncake_store_core::ColdTierPutDeviceResult::Created(_) => Ok(()),
        mooncake_store_core::ColdTierPutDeviceResult::Existing(existing) => {
            if existing.kind != record.kind || existing.target != record.target {
                return Err(StoreError::Conflict(format!(
                    "cold tier bootstrap device {} already exists with a different definition",
                    resolved.cold_tier_id
                )));
            }
            let mut update = mooncake_store_core::ColdTierDeviceUpdate::new(current_time_ms());
            update.expected_updated_at_ms = Some(existing.updated_at_ms);
            update.stable_id = Some(runtime.stable_id.0.clone());
            update.epoch = Some(Some(runtime.epoch.0));
            update.root_dir = Some(Some(resolved.root_dir.display().to_string()));
            update.state = Some(mooncake_store_core::ColdTierDeviceState::Healthy);
            update.capacity_bytes = Some(resolved.capacity_override_bytes);
            update.tags = Some(resolved.tags.clone());
            update.last_error = Some(None);
            metadata.update_cold_tier_device(&device_id, update)?;
            Ok(())
        }
    }
}

pub(in crate::client) fn refresh_cold_tier_device_cache(
    metadata: &dyn MetadataBackend,
    cold_tier_device_cache: &SharedColdTierDeviceCache,
    operation: &'static str,
) -> Result<Vec<ColdTierDeviceRecord>> {
    if super::cold_tier_disabled() {
        cold_tier_device_cache.lock().store(Vec::new());
        return Ok(Vec::new());
    }
    let tracker = OperationTracker::new(operation);
    let result =
        metadata.list_cold_tier_devices(&mooncake_store_core::ColdTierDeviceFilter::default());
    tracker.finish(&result, 0);
    match result {
        Ok(devices) => {
            let cached_devices = devices
                .iter()
                .filter(|device| cold_tier_device_visible_in_cache(device))
                .cloned()
                .collect::<Vec<_>>();
            cold_tier_device_cache.lock().store(cached_devices.clone());
            Ok(cached_devices)
        }
        Err(error) => Err(error),
    }
}
