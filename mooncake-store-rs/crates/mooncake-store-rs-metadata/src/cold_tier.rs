use mooncake_store_core::{ColdTierDeviceFilter, ColdTierDeviceRecord, ColdTierUsageDelta, Result};

pub(crate) fn cold_tier_device_matches_filter(
    device: &ColdTierDeviceRecord,
    filter: &ColdTierDeviceFilter,
) -> bool {
    filter
        .stable_id
        .as_ref()
        .is_none_or(|stable_id| device.stable_id == *stable_id)
        && filter.state.is_none_or(|state| device.state == state)
        && filter.kind.as_ref().is_none_or(|kind| device.kind == *kind)
        && filter
            .schedulable
            .is_none_or(|schedulable| device.schedulable() == schedulable)
}

pub(crate) fn apply_cold_tier_usage_delta_to_record(
    device: &mut ColdTierDeviceRecord,
    delta: &ColdTierUsageDelta,
    updated_at_ms: u64,
) -> Result<()> {
    device.apply_usage_delta(delta, updated_at_ms)
}
