use std::collections::BTreeSet;

use mooncake_store_core::{
    CasResult, ColdBackingRouteFilter, ColdTierDeviceFilter, ColdTierDeviceRecord,
    ColdTierDeviceUpdate, ColdTierPutDeviceResult, ColdTierUsageDelta, MetadataBackend,
    NofBackingRouteFilter, ObjectKey, ObjectRoute, Result, RouteVersion, StoreError,
};
use redis::{Commands, Script};

use crate::cold_tier::cold_tier_device_matches_filter;

use super::{
    json_error, metadata_error, scan_keys, scan_set_members_bounded, RedisMetadataBackend,
    CAS_OBJECT_ROUTE_SCRIPT, MAX_REDIS_LIST_ITEMS, MAX_REDIS_SCAN_PAGES,
};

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

fn route_matches_cold_backing_filter(route: &ObjectRoute, filter: &ColdBackingRouteFilter) -> bool {
    if filter
        .after_key
        .as_ref()
        .is_some_and(|key| route.key <= *key)
    {
        return false;
    }
    let Some(backing) = route.cold_backing.as_ref() else {
        return false;
    };
    if filter
        .device_id
        .as_ref()
        .is_some_and(|device_id| !backing.contains_cold_tier_id(device_id))
    {
        return false;
    }
    if filter.state.is_some_and(|state| backing.state != state) {
        return false;
    }
    if filter
        .owner
        .as_ref()
        .is_some_and(|owner| backing.owner != *owner)
    {
        return false;
    }
    true
}

fn route_matches_nof_backing_filter(route: &ObjectRoute, filter: &NofBackingRouteFilter) -> bool {
    let Some(backing) = route.nof_backing.as_ref() else {
        return false;
    };
    if filter.state.is_some_and(|state| backing.state != state) {
        return false;
    }
    let Some(target_id) = filter.target_id.as_deref() else {
        return true;
    };
    backing
        .all_targets()
        .any(|(route_target_id, _, _)| route_target_id == target_id)
}

pub(super) struct ColdBackingIndexKeys {
    device_indexes: Vec<String>,
    state_index: String,
    owner_index: String,
}

const COLD_DEVICE_REPLICA_INDEX_EPOCH: &str = "1";

impl RedisMetadataBackend {
    pub(super) fn cold_backing_filter_index(
        &self,
        filter: &ColdBackingRouteFilter,
    ) -> Option<String> {
        if let Some(device_id) = filter.device_id.as_deref() {
            return Some(self.keyspace.object_cold_tier_device_index(device_id));
        }
        if let Some(state) = filter.state {
            return Some(self.keyspace.object_cold_backing_state_index(state));
        }
        filter
            .owner
            .as_ref()
            .map(|owner| self.keyspace.object_cold_backing_owner_index(owner))
    }

    pub(super) fn cold_backing_index_keys(
        &self,
        route: Option<&ObjectRoute>,
    ) -> ColdBackingIndexKeys {
        let Some(backing) = route.and_then(|route| route.cold_backing.as_ref()) else {
            return ColdBackingIndexKeys {
                device_indexes: Vec::new(),
                state_index: String::new(),
                owner_index: String::new(),
            };
        };
        let mut device_indexes = BTreeSet::new();
        for device_id in backing.all_cold_tier_ids() {
            device_indexes.insert(self.keyspace.object_cold_tier_device_index(device_id));
        }
        ColdBackingIndexKeys {
            device_indexes: device_indexes.into_iter().collect(),
            state_index: self.keyspace.object_cold_backing_state_index(backing.state),
            owner_index: self
                .keyspace
                .object_cold_backing_owner_index(&backing.owner),
        }
    }

    pub(super) fn nof_backing_filter_index(
        &self,
        filter: &NofBackingRouteFilter,
    ) -> Option<String> {
        if let Some(target_id) = filter.target_id.as_deref() {
            return Some(self.keyspace.object_nof_target_index(target_id));
        }
        filter
            .state
            .map(|state| self.keyspace.object_nof_backing_state_index(state))
    }

    pub(super) fn nof_backing_index_keys(&self, route: Option<&ObjectRoute>) -> Vec<String> {
        let Some(backing) = route.and_then(|route| route.nof_backing.as_ref()) else {
            return Vec::new();
        };
        let mut keys = BTreeSet::new();
        for (target_id, _, _) in backing.all_targets() {
            keys.insert(self.keyspace.object_nof_target_index(target_id));
        }
        keys.insert(self.keyspace.object_nof_backing_state_index(backing.state));
        keys.into_iter().collect()
    }

    fn cold_device_replica_index_current(&self, device_id: &str) -> Result<bool> {
        let key = self
            .keyspace
            .object_cold_tier_device_replica_epoch(device_id);
        let mut connection = self.connection("redis get cold device replica index epoch")?;
        let value: Option<String> = connection
            .get(key)
            .map_err(|error| metadata_error("redis get cold device replica index epoch", error))?;
        Ok(value.as_deref() == Some(COLD_DEVICE_REPLICA_INDEX_EPOCH))
    }

    fn mark_cold_device_replica_index_current(&self, device_id: &str) -> Result<()> {
        let key = self
            .keyspace
            .object_cold_tier_device_replica_epoch(device_id);
        let mut connection = self.connection("redis set cold device replica index epoch")?;
        connection
            .set::<_, _, ()>(key, COLD_DEVICE_REPLICA_INDEX_EPOCH)
            .map_err(|error| metadata_error("redis set cold device replica index epoch", error))?;
        Ok(())
    }

    /// Rebuild one device index so it contains primary and secondary copies.
    ///
    /// Indexes written before replica targets were recorded only contain the
    /// primary device. Orphan sweep must not trust that partial set. The marker
    /// makes the full scan happen once per device; later CAS updates maintain it.
    fn rebuild_cold_device_route_index(
        &self,
        filter: &ColdBackingRouteFilter,
    ) -> Result<Vec<ObjectRoute>> {
        let device_id = filter.device_id.as_deref().ok_or_else(|| {
            StoreError::InvalidState(
                "cold device route index rebuild requires a device filter".to_string(),
            )
        })?;
        let index = self.keyspace.object_cold_tier_device_index(device_id);
        let device_filter = ColdBackingRouteFilter {
            device_id: Some(device_id.to_string()),
            ..ColdBackingRouteFilter::default()
        };
        let mut all_routes = self.list_object_routes()?;
        all_routes.sort_by(|left, right| left.key.cmp(&right.key));
        let device_routes = all_routes
            .into_iter()
            .filter(|route| route_matches_cold_backing_filter(route, &device_filter))
            .collect::<Vec<_>>();
        if !device_routes.is_empty() {
            let index_keys = device_routes
                .iter()
                .map(|route| self.keyspace.object(&route.key))
                .collect::<Vec<_>>();
            let mut connection = self.connection("redis backfill cold device replica index")?;
            connection
                .sadd::<_, _, ()>(&index, index_keys)
                .map_err(|error| metadata_error("redis sadd cold device replica index", error))?;
        }
        self.mark_cold_device_replica_index_current(device_id)?;
        Ok(device_routes
            .into_iter()
            .filter(|route| route_matches_cold_backing_filter(route, filter))
            .take(filter.limit.unwrap_or(usize::MAX))
            .collect())
    }

    pub(super) fn redis_list_object_routes_by_cold_backing(
        &self,
        filter: &ColdBackingRouteFilter,
    ) -> Result<Vec<ObjectRoute>> {
        if let Some(device_id) = filter.device_id.as_deref() {
            if !self.cold_device_replica_index_current(device_id)? {
                return self.rebuild_cold_device_route_index(filter);
            }
        }
        let Some(index) = self.cold_backing_filter_index(filter) else {
            let mut routes = self.list_object_routes()?;
            routes.sort_by(|left, right| left.key.cmp(&right.key));
            return Ok(routes
                .into_iter()
                .filter(|route| route_matches_cold_backing_filter(route, filter))
                .take(filter.limit.unwrap_or(usize::MAX))
                .collect());
        };
        let keys =
            self.query_readonly("redis list object routes by cold backing", |connection| {
                scan_set_members_bounded(
                    connection,
                    &index,
                    MAX_REDIS_LIST_ITEMS,
                    MAX_REDIS_SCAN_PAGES,
                )
            })?;
        let entries =
            self.query_readonly("redis load cold backing object routes", |connection| {
                let mut entries = Vec::with_capacity(keys.len());
                for key in keys.iter() {
                    let payload: Option<String> = redis::cmd("HGET")
                        .arg(key.as_str())
                        .arg("payload")
                        .query(connection)?;
                    entries.push((key.clone(), payload));
                }
                Ok(entries)
            })?;
        let mut stale_keys = Vec::new();
        let mut live_keys = Vec::new();
        let mut routes = Vec::new();
        for (key, payload) in entries {
            if let Some(payload) = payload {
                live_keys.push(key);
                routes.push(serde_json::from_str(&payload).map_err(json_error)?);
            } else {
                stale_keys.push(key);
            }
        }
        if !stale_keys.is_empty() {
            let mut connection = self.connection("redis prune stale cold backing route index")?;
            connection
                .srem::<_, _, ()>(&index, stale_keys)
                .map_err(|error| metadata_error("redis srem cold backing route index", error))?;
        }
        if keys.is_empty() || routes.is_empty() {
            let mut all_routes = self.list_object_routes()?;
            all_routes.sort_by(|left, right| left.key.cmp(&right.key));
            // Repair the complete index before paging; backfilling only the
            // requested page would hide every subsequent page behind it.
            let mut index_filter = filter.clone();
            index_filter.after_key = None;
            routes = all_routes
                .into_iter()
                .filter(|route| route_matches_cold_backing_filter(route, &index_filter))
                .collect();
            if !routes.is_empty() {
                let index_keys = routes
                    .iter()
                    .map(|route| self.keyspace.object(&route.key))
                    .collect::<Vec<_>>();
                let mut connection = self.connection("redis backfill cold backing route index")?;
                connection
                    .sadd::<_, _, ()>(&index, index_keys)
                    .map_err(|error| {
                        metadata_error("redis sadd cold backing route index", error)
                    })?;
            }
            return Ok(routes
                .into_iter()
                .filter(|route| route_matches_cold_backing_filter(route, filter))
                .take(filter.limit.unwrap_or(usize::MAX))
                .collect());
        }
        if !live_keys.is_empty() {
            let mut connection = self.connection("redis refresh cold backing route index")?;
            connection
                .sadd::<_, _, ()>(&index, live_keys)
                .map_err(|error| metadata_error("redis sadd cold backing route index", error))?;
        }
        routes.sort_by(|left, right| left.key.cmp(&right.key));
        Ok(routes
            .into_iter()
            .filter(|route| route_matches_cold_backing_filter(route, filter))
            .take(filter.limit.unwrap_or(usize::MAX))
            .collect())
    }

    pub(super) fn redis_list_object_routes_by_nof_backing(
        &self,
        filter: &NofBackingRouteFilter,
    ) -> Result<Vec<ObjectRoute>> {
        let Some(index) = self.nof_backing_filter_index(filter) else {
            return self.scan_object_routes_by_nof_backing(filter);
        };
        let keys =
            self.query_readonly("redis list object routes by nof backing", |connection| {
                scan_set_members_bounded(
                    connection,
                    &index,
                    MAX_REDIS_LIST_ITEMS,
                    MAX_REDIS_SCAN_PAGES,
                )
            })?;
        let entries =
            self.query_readonly("redis load nof backing object routes", |connection| {
                let mut entries = Vec::with_capacity(keys.len());
                for key in &keys {
                    let payload: Option<String> = redis::cmd("HGET")
                        .arg(key.as_str())
                        .arg("payload")
                        .query(connection)?;
                    entries.push((key.clone(), payload));
                }
                Ok(entries)
            })?;
        let mut stale_keys = Vec::new();
        let mut routes = Vec::new();
        for (key, payload) in entries {
            if let Some(payload) = payload {
                routes.push(serde_json::from_str(&payload).map_err(json_error)?);
            } else {
                stale_keys.push(key);
            }
        }
        if !stale_keys.is_empty() {
            let mut connection = self.connection("redis prune stale nof backing route index")?;
            connection
                .srem::<_, _, ()>(&index, stale_keys)
                .map_err(|error| metadata_error("redis srem nof backing route index", error))?;
        }
        if routes.is_empty() {
            return self.scan_object_routes_by_nof_backing(filter);
        }
        Ok(routes
            .into_iter()
            .filter(|route| route_matches_nof_backing_filter(route, filter))
            .take(filter.limit.unwrap_or(usize::MAX))
            .collect())
    }

    fn scan_object_routes_by_nof_backing(
        &self,
        filter: &NofBackingRouteFilter,
    ) -> Result<Vec<ObjectRoute>> {
        // A qualified trait call would re-enter the Redis override rather than
        // invoke the trait's default implementation.
        Ok(self
            .list_object_routes()?
            .into_iter()
            .filter(|route| route_matches_nof_backing_filter(route, filter))
            .take(filter.limit.unwrap_or(usize::MAX))
            .collect())
    }

    pub(super) fn redis_compare_and_swap_object_route(
        &self,
        key: &ObjectKey,
        expected: Option<RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> Result<CasResult> {
        let payload = next
            .map(|route| serde_json::to_string(route).map_err(json_error))
            .transpose()?;
        let next_version = next.map(|route| route.version.0).unwrap_or_default();
        let object_key = self.keyspace.object(key);
        let current = self.get_object_route(key)?;
        let mut connection = self.connection("redis cas object route")?;
        let old_indexes = self.cold_backing_index_keys(current.as_ref());
        let new_indexes = self.cold_backing_index_keys(next);
        let old_nof_indexes = self.nof_backing_index_keys(current.as_ref());
        let new_nof_indexes = self.nof_backing_index_keys(next);
        let script = Script::new(CAS_OBJECT_ROUTE_SCRIPT);
        let mut invocation = script.prepare_invoke();
        invocation
            .key(&object_key)
            .key(self.keyspace.object_index())
            .key(old_indexes.state_index.as_str())
            .key(old_indexes.owner_index.as_str())
            .key(new_indexes.state_index.as_str())
            .key(new_indexes.owner_index.as_str());
        for index in &old_indexes.device_indexes {
            invocation.key(index.as_str());
        }
        for index in &old_nof_indexes {
            invocation.key(index.as_str());
        }
        for index in &new_indexes.device_indexes {
            invocation.key(index.as_str());
        }
        for index in &new_nof_indexes {
            invocation.key(index.as_str());
        }
        invocation
            .arg(
                expected
                    .map(|version| version.0.to_string())
                    .unwrap_or_else(|| "__none__".to_string()),
            )
            .arg(next_version.to_string())
            .arg(payload.clone().unwrap_or_else(|| "__delete__".to_string()))
            .arg(if old_indexes.state_index.is_empty() {
                "0"
            } else {
                "1"
            })
            .arg(if old_indexes.owner_index.is_empty() {
                "0"
            } else {
                "1"
            })
            .arg(if new_indexes.state_index.is_empty() {
                "0"
            } else {
                "1"
            })
            .arg(if new_indexes.owner_index.is_empty() {
                "0"
            } else {
                "1"
            })
            .arg(old_indexes.device_indexes.len())
            .arg(new_indexes.device_indexes.len())
            .arg(old_nof_indexes.len())
            .arg(new_nof_indexes.len());
        let current_payload = invocation
            .invoke::<(i32, String)>(&mut connection)
            .map_err(|error| metadata_error("redis cas object route", error))?;

        let current: Option<ObjectRoute> = if current_payload.1.is_empty() {
            None
        } else {
            Some(serde_json::from_str(&current_payload.1).map_err(json_error)?)
        };
        Ok(CasResult {
            applied: current_payload.0 == 1,
            current,
            delete_version: None,
            version_floor: None,
        })
    }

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
