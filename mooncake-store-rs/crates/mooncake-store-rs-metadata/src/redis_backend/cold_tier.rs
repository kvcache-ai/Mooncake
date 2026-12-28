use mooncake_store_core::{
    ColdTierDeviceFilter, ColdTierDeviceRecord, ColdTierDeviceUpdate, ColdTierPutDeviceResult,
    ColdTierUsageDelta, Result, StoreError,
};
use redis::{Commands, Script};

use crate::cold_tier::cold_tier_device_matches_filter;

use super::{json_error, metadata_error, scan_keys, RedisMetadataBackend};

const APPLY_COLD_TIER_USAGE_DELTA_SCRIPT: &str = r#"
local key = KEYS[1]
local used_delta = tonumber(ARGV[1])
local reserved_delta = tonumber(ARGV[2])
local updated_at_ms = tonumber(ARGV[3])

local payload = redis.call('GET', key)
if not payload then
    return {0, ''}
end
local device = cjson.decode(payload)
local tags = device['tags']
local used = tonumber(device['used_bytes'] or 0) + used_delta
local reserved = tonumber(device['reserved_bytes'] or 0) + reserved_delta
if used < 0 or reserved < 0 then
    return {1, payload}
end
device['used_bytes'] = used
device['reserved_bytes'] = reserved
device['updated_at_ms'] = updated_at_ms
if tags and next(tags) == nil then
    device['tags'] = cjson.empty_array
end
local next_payload = cjson.encode(device)
redis.call('SET', key, next_payload)
return {2, next_payload}
"#;

impl RedisMetadataBackend {
    pub(super) fn redis_put_cold_tier_device_if_absent(
        &self,
        device: &ColdTierDeviceRecord,
    ) -> Result<ColdTierPutDeviceResult> {
        let key = self.keyspace.cold_tier_device(&device.device_id);
        let payload = serde_json::to_string(device).map_err(json_error)?;
        let mut connection = self.connection("redis create cold tier device")?;
        let inserted: bool = connection
            .set_nx(key.as_str(), payload.as_str())
            .map_err(|error| metadata_error("redis setnx cold tier device", error))?;
        if inserted {
            connection
                .sadd::<_, _, ()>(self.keyspace.cold_tier_device_index(), key)
                .map_err(|error| metadata_error("redis sadd cold tier device index", error))?;
            self.mark_cold_device_replica_index_current(&device.device_id)?;
            return Ok(ColdTierPutDeviceResult::Created(device.clone()));
        }
        let payload: String = connection
            .get(key.as_str())
            .map_err(|error| metadata_error("redis get existing cold tier device", error))?;
        Ok(ColdTierPutDeviceResult::Existing(
            serde_json::from_str(&payload).map_err(json_error)?,
        ))
    }

    pub(super) fn redis_get_cold_tier_device(
        &self,
        device_id: &str,
    ) -> Result<Option<ColdTierDeviceRecord>> {
        let key = self.keyspace.cold_tier_device(device_id);
        let mut connection = self.connection("redis get cold tier device")?;
        let payload: Option<String> = connection
            .get(key)
            .map_err(|error| metadata_error("redis get cold tier device", error))?;
        payload
            .map(|payload| serde_json::from_str(&payload).map_err(json_error))
            .transpose()
    }

    pub(super) fn redis_list_cold_tier_devices(
        &self,
        filter: &ColdTierDeviceFilter,
    ) -> Result<Vec<ColdTierDeviceRecord>> {
        let index = self.keyspace.cold_tier_device_index();
        let prefix = self.keyspace.cold_tier_device_prefix();
        let mut connection = self.connection("redis list cold tier devices")?;
        let mut keys: Vec<String> = connection
            .smembers(&index)
            .map_err(|error| metadata_error("redis smembers cold tier device index", error))?;
        if keys.is_empty() {
            keys = scan_keys(&mut connection, &format!("{}*", prefix))?;
            if !keys.is_empty() {
                connection
                    .sadd::<_, _, ()>(&index, keys.clone())
                    .map_err(|error| metadata_error("redis sadd cold tier device index", error))?;
            }
        }
        let mut stale = Vec::new();
        let mut devices = Vec::new();
        for key in keys {
            let payload: Option<String> = connection
                .get(&key)
                .map_err(|error| metadata_error("redis get cold tier device list entry", error))?;
            let Some(payload) = payload else {
                stale.push(key);
                continue;
            };
            let device: ColdTierDeviceRecord =
                serde_json::from_str(&payload).map_err(json_error)?;
            if cold_tier_device_matches_filter(&device, filter) {
                devices.push(device);
            }
        }
        if !stale.is_empty() {
            connection
                .srem::<_, _, ()>(&index, stale)
                .map_err(|error| {
                    metadata_error("redis srem stale cold tier device index", error)
                })?;
        }
        devices.sort_by(|left, right| left.device_id.cmp(&right.device_id));
        Ok(devices)
    }

    pub(super) fn redis_update_cold_tier_device(
        &self,
        device_id: &str,
        update: ColdTierDeviceUpdate,
    ) -> Result<ColdTierDeviceRecord> {
        let key = self.keyspace.cold_tier_device(device_id);
        let mut connection = self.connection("redis update cold tier device")?;
        let payload: Option<String> = connection
            .get(&key)
            .map_err(|error| metadata_error("redis get cold tier device for update", error))?;
        let Some(payload) = payload else {
            return Err(StoreError::NotFound(format!(
                "cold tier device {device_id} not found"
            )));
        };
        let mut device: ColdTierDeviceRecord =
            serde_json::from_str(&payload).map_err(json_error)?;
        if let Some(expected) = update.expected_updated_at_ms {
            if device.updated_at_ms != expected {
                return Err(StoreError::Conflict(format!(
                    "cold tier device {device_id} changed concurrently"
                )));
            }
        }
        update.apply(&mut device);
        let payload = serde_json::to_string(&device).map_err(json_error)?;
        connection
            .set::<_, _, ()>(key, payload)
            .map_err(|error| metadata_error("redis set cold tier device", error))?;
        Ok(device)
    }

    pub(super) fn redis_apply_cold_tier_usage_delta(
        &self,
        device_id: &str,
        delta: ColdTierUsageDelta,
        updated_at_ms: u64,
    ) -> Result<ColdTierDeviceRecord> {
        let key = self.keyspace.cold_tier_device(device_id);
        let script = Script::new(APPLY_COLD_TIER_USAGE_DELTA_SCRIPT);
        let mut connection = self.connection("redis apply cold tier usage delta")?;
        let response: (u8, String) = script
            .key(key)
            .arg(delta.used_bytes)
            .arg(delta.reserved_bytes)
            .arg(updated_at_ms)
            .invoke(&mut connection)
            .map_err(|error| metadata_error("redis apply cold tier usage delta", error))?;
        match response.0 {
            0 => Err(StoreError::NotFound(format!(
                "cold tier device {device_id} not found"
            ))),
            1 => Err(StoreError::InvalidState(format!(
                "cold tier device {device_id} usage delta would make accounting negative"
            ))),
            2 => serde_json::from_str(&response.1).map_err(json_error),
            status => Err(StoreError::Transport(format!(
                "unexpected redis cold tier usage delta status {status}"
            ))),
        }
    }
}
