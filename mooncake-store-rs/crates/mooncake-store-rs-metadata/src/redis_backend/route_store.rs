//! Object routes and conditional writes for the Redis backend.

use super::{
    json_error, metadata_error, scan_set_members_bounded, RedisMetadataBackend,
    MAX_REDIS_LIST_ITEMS, MAX_REDIS_SCAN_PAGES, ROUTE_READ_PIPELINE_SIZE,
};
use mooncake_store_core::{
    ColdBackingRouteFilter, MetadataBackend, NofBackingRouteFilter, ObjectKey, ObjectRoute, Result,
    RouteStore, RouteWriteResult, StoreError,
};
use redis::{Commands, Script};
use std::collections::BTreeSet;
use std::sync::Arc;

impl RouteStore for RedisMetadataBackend {
    fn compare_exchange(
        &self,
        key: &ObjectKey,
        expected: Option<mooncake_store_core::RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> Result<RouteWriteResult> {
        self.redis_compare_exchange(key, expected, next)
    }

    fn get_object_route(&self, key: &ObjectKey) -> Result<Option<ObjectRoute>> {
        let key = self.keyspace.object(key);
        let payload: Option<String> =
            self.query_readonly("redis hget route payload", |connection| {
                redis::cmd("HGET")
                    .arg(key.as_str())
                    .arg("payload")
                    .query(connection)
            })?;
        payload
            .map(|payload| serde_json::from_str(&payload).map_err(json_error))
            .transpose()
    }

    fn get_object_routes(&self, keys: &[ObjectKey]) -> Result<Vec<Option<ObjectRoute>>> {
        let mut routes = Vec::with_capacity(keys.len());
        for chunk in keys.chunks(ROUTE_READ_PIPELINE_SIZE) {
            let mut pipeline = redis::pipe();
            for key in chunk {
                pipeline
                    .cmd("HGET")
                    .arg(self.keyspace.object(key))
                    .arg("payload");
            }
            let payloads: Vec<Option<String>> = self
                .query_readonly("redis hget route payloads", |connection| {
                    pipeline.query(connection)
                })?;
            if payloads.len() != chunk.len() {
                return Err(StoreError::Metadata(format!(
                    "Redis route pipeline returned {} replies for {} keys",
                    payloads.len(),
                    chunk.len()
                )));
            }
            for payload in payloads {
                routes.push(
                    payload
                        .map(|value| serde_json::from_str(&value).map_err(json_error))
                        .transpose()?,
                );
            }
        }
        Ok(routes)
    }

    fn list_object_routes(&self) -> Result<Vec<ObjectRoute>> {
        let index = self.keyspace.object_index();
        let keys: Vec<String> =
            self.query_readonly("redis list object route index", |connection| {
                scan_set_members_bounded(
                    connection,
                    &index,
                    MAX_REDIS_LIST_ITEMS,
                    MAX_REDIS_SCAN_PAGES,
                )
            })?;
        let entries = self.query_readonly("redis list object routes", |connection| {
            let mut entries = Vec::with_capacity(keys.len());
            for key in &keys {
                let payload: Option<String> = redis::cmd("HGET")
                    .arg(key.as_str())
                    .arg("payload")
                    .query(connection)?;
                entries.push((key, payload));
            }
            Ok(entries)
        })?;

        let mut stale = Vec::new();
        let mut routes = Vec::with_capacity(entries.len());
        for (key, payload) in entries {
            if let Some(payload) = payload {
                routes.push(serde_json::from_str(&payload).map_err(json_error)?);
            } else {
                stale.push(key);
            }
        }
        if !stale.is_empty() {
            let mut connection = self.connection("redis srem stale object index")?;
            connection
                .srem::<_, _, ()>(&index, stale)
                .map_err(|error| metadata_error("redis srem stale object index", error))?;
        }
        Ok(routes)
    }

    fn list_object_routes_by_cold_backing(
        &self,
        filter: &ColdBackingRouteFilter,
    ) -> Result<Vec<ObjectRoute>> {
        self.redis_list_object_routes_by_cold_backing(filter)
    }

    fn list_object_routes_by_cold_backing_page(
        &self,
        device_id: &str,
        after_key: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<ObjectRoute>, Option<String>)> {
        if limit == 0 {
            return Ok((Vec::new(), None));
        }
        if !self.cold_device_replica_index_current(device_id)? {
            return Err(StoreError::Unsupported(
                "cold device route index is not initialized".to_string(),
            ));
        }
        let index = self.keyspace.object_cold_tier_device_index(device_id);
        let (keys, next) = self.index_page(&index, after_key, limit)?;
        if keys.is_empty() {
            return Ok((Vec::new(), next));
        }
        let mut pipe = redis::pipe();
        for key in &keys {
            pipe.hget(key, "payload");
        }
        let values: Vec<Option<String>> =
            self.query_readonly("page cold routes", |connection| pipe.query(connection))?;
        let mut routes = Vec::new();
        for payload in values.into_iter().flatten() {
            let route: ObjectRoute = serde_json::from_str(&payload).map_err(json_error)?;
            if route
                .cold_backing
                .as_ref()
                .is_some_and(|cold| cold.contains_cold_tier_id(device_id))
            {
                routes.push(route);
            }
        }
        Ok((routes, next))
    }

    fn list_object_routes_by_nof_backing(
        &self,
        filter: &NofBackingRouteFilter,
    ) -> Result<Vec<ObjectRoute>> {
        self.redis_list_object_routes_by_nof_backing(filter)
    }

    fn route_store_kind(&self) -> &'static str {
        "redis"
    }

    fn bound_route_tenant(&self) -> Option<&str> {
        self.bound_tenant()
    }

    fn for_route_tenant(&self, tenant: &str) -> Option<Arc<dyn RouteStore>> {
        self.tenant_view(tenant)
            .map(|view| view as Arc<dyn RouteStore>)
    }
}

const CAS_OBJECT_ROUTE_SCRIPT: &str = r#"
local key = KEYS[1]
local index = KEYS[2]
local old_state_index = KEYS[3]
local old_owner_index = KEYS[4]
local new_state_index = KEYS[5]
local new_owner_index = KEYS[6]
local expected = ARGV[1]
local next_version = ARGV[2]
local payload = ARGV[3]
local has_old_state_index = ARGV[4]
local has_old_owner_index = ARGV[5]
local has_new_state_index = ARGV[6]
local has_new_owner_index = ARGV[7]
local old_device_index_count = tonumber(ARGV[8])
local new_device_index_count = tonumber(ARGV[9])
local old_nof_index_count = tonumber(ARGV[10])
local new_nof_index_count = tonumber(ARGV[11])
local current_payload = redis.call('HGET', key, 'payload')
local current_version = redis.call('HGET', key, 'version')
if expected == '__none__' then
    if current_payload then
        return {0, current_payload}
    end
else
    if (not current_version) or current_version ~= expected then
        return {0, current_payload or ''}
    end
end
if has_old_state_index == '1' then redis.call('SREM', old_state_index, key) end
if has_old_owner_index == '1' then redis.call('SREM', old_owner_index, key) end
local old_device_index_offset = 6
for i = 1, old_device_index_count do
    redis.call('SREM', KEYS[old_device_index_offset + i], key)
end
local old_nof_index_offset = old_device_index_offset + old_device_index_count
for i = 1, old_nof_index_count do
    redis.call('SREM', KEYS[old_nof_index_offset + i], key)
end
if payload == '__delete__' then
    redis.call('DEL', key)
    redis.call('SREM', index, key)
    return {1, ''}
end
redis.call('HSET', key, 'version', next_version, 'payload', payload)
redis.call('SADD', index, key)
if has_new_state_index == '1' then redis.call('SADD', new_state_index, key) end
if has_new_owner_index == '1' then redis.call('SADD', new_owner_index, key) end
local new_device_index_offset = old_nof_index_offset + old_nof_index_count
for i = 1, new_device_index_count do
    redis.call('SADD', KEYS[new_device_index_offset + i], key)
end
local new_nof_index_offset = new_device_index_offset + new_device_index_count
for i = 1, new_nof_index_count do
    redis.call('SADD', KEYS[new_nof_index_offset + i], key)
end
return {1, payload}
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

struct ColdBackingIndexKeys {
    device_indexes: Vec<String>,
    state_index: String,
    owner_index: String,
}

const COLD_DEVICE_REPLICA_INDEX_EPOCH: &str = "1";

impl RedisMetadataBackend {
    fn cold_backing_filter_index(&self, filter: &ColdBackingRouteFilter) -> Option<String> {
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

    fn cold_backing_index_keys(&self, route: Option<&ObjectRoute>) -> ColdBackingIndexKeys {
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

    fn nof_backing_filter_index(&self, filter: &NofBackingRouteFilter) -> Option<String> {
        if let Some(target_id) = filter.target_id.as_deref() {
            return Some(self.keyspace.object_nof_target_index(target_id));
        }
        filter
            .state
            .map(|state| self.keyspace.object_nof_backing_state_index(state))
    }

    fn nof_backing_index_keys(&self, route: Option<&ObjectRoute>) -> Vec<String> {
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

    pub(super) fn mark_cold_device_replica_index_current(&self, device_id: &str) -> Result<()> {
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

    fn redis_list_object_routes_by_cold_backing(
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

    fn redis_list_object_routes_by_nof_backing(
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

    fn redis_compare_exchange(
        &self,
        key: &ObjectKey,
        expected: Option<mooncake_store_core::RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> Result<RouteWriteResult> {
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
        Ok(RouteWriteResult {
            applied: current_payload.0 == 1,
            current,
        })
    }
}
