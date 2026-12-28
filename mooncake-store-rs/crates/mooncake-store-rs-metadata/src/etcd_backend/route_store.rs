//! Object routes and conditional writes for the etcd backend.

use super::{etcd_error, json_error, EtcdMetadataBackend};
use crate::keyspace::decode_key_component_checked;
use etcd_client::{Compare, CompareOp, GetOptions, Txn, TxnOp};
use mooncake_store_core::{
    MetadataBackend, ObjectKey, ObjectRoute, Result, RouteStore, RouteWriteResult, StoreError,
};
use std::collections::BTreeSet;
use std::sync::Arc;

fn cold_device_ids(route: Option<&ObjectRoute>) -> BTreeSet<String> {
    route
        .and_then(|route| route.cold_backing.as_ref())
        .map(|backing| {
            backing
                .all_cold_tier_ids()
                .into_iter()
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

impl RouteStore for EtcdMetadataBackend {
    fn compare_exchange(
        &self,
        key: &ObjectKey,
        expected: Option<mooncake_store_core::RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> Result<RouteWriteResult> {
        let object_key = key.clone();
        let key = self.config.keyspace.object(key);
        self.block_on(async {
            let mut client = self.client().await?;
            loop {
                let response = client
                    .get(key.clone(), None)
                    .await
                    .map_err(etcd_error("etcd get object route"))?;
                let current = response
                    .kvs()
                    .first()
                    .map(|kv| serde_json::from_slice::<ObjectRoute>(kv.value()).map_err(json_error))
                    .transpose()?;
                if current.as_ref().map(|route| route.version) != expected {
                    return Ok(RouteWriteResult {
                        applied: false,
                        current,
                    });
                }

                let old_devices = cold_device_ids(current.as_ref());
                let new_devices = cold_device_ids(next);
                let mut index_ops = Vec::new();
                for device in old_devices.difference(&new_devices) {
                    index_ops.push(TxnOp::delete(
                        self.config
                            .keyspace
                            .object_cold_tier_device_route_index(device, &object_key),
                        None,
                    ));
                }
                for device in new_devices.difference(&old_devices) {
                    index_ops.push(TxnOp::put(
                        self.config
                            .keyspace
                            .object_cold_tier_device_route_index(device, &object_key),
                        "1",
                        None,
                    ));
                }
                let txn = if let Some(kv) = response.kvs().first() {
                    let compare =
                        Compare::mod_revision(key.clone(), CompareOp::Equal, kv.mod_revision());
                    let op = match next {
                        Some(route) => TxnOp::put(
                            key.clone(),
                            serde_json::to_string(route).map_err(json_error)?,
                            None,
                        ),
                        None => TxnOp::delete(key.clone(), None),
                    };
                    let mut ops = vec![op];
                    ops.extend(index_ops);
                    Txn::new().when([compare]).and_then(ops)
                } else {
                    if next.is_none() {
                        return Ok(RouteWriteResult {
                            applied: true,
                            current: None,
                        });
                    }
                    let mut ops = vec![TxnOp::put(
                        key.clone(),
                        serde_json::to_string(next.expect("checked above")).map_err(json_error)?,
                        None,
                    )];
                    ops.extend(index_ops);
                    Txn::new()
                        .when([Compare::version(key.clone(), CompareOp::Equal, 0)])
                        .and_then(ops)
                };
                let txn_response = client
                    .txn(txn)
                    .await
                    .map_err(etcd_error("etcd cas object route"))?;
                if txn_response.succeeded() {
                    return Ok(RouteWriteResult {
                        applied: true,
                        current: next.cloned(),
                    });
                }
            }
        })
    }

    fn get_object_route(&self, key: &ObjectKey) -> Result<Option<ObjectRoute>> {
        let key = self.config.keyspace.object(key);
        self.block_on(async {
            let mut client = self.client().await?;
            let response = client
                .get(key, None)
                .await
                .map_err(etcd_error("etcd get object route"))?;
            response
                .kvs()
                .first()
                .map(|kv| serde_json::from_slice(kv.value()).map_err(json_error))
                .transpose()
        })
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
        let marker = self
            .config
            .keyspace
            .object_cold_tier_device_replica_epoch(device_id);
        let prefix = format!(
            "{}/",
            self.config
                .keyspace
                .object_cold_tier_device_index(device_id)
        );
        self.block_on(async {
            let mut client = self.client().await?;
            let marker_missing = client
                .get(marker, None)
                .await
                .map_err(etcd_error("etcd read cold device route index epoch"))?
                .kvs()
                .is_empty();
            if marker_missing {
                return Err(StoreError::Unsupported(
                    "cold device route index is not initialized".to_string(),
                ));
            }
            let (entries, continuation) = self.index_page(&prefix, after_key, limit).await?;
            let mut routes = Vec::new();
            for kv in entries {
                let encoded = kv
                    .key_str()
                    .ok()
                    .and_then(|key| key.strip_prefix(&prefix))
                    .and_then(decode_key_component_checked)
                    .ok_or_else(|| StoreError::Metadata("corrupt cold device index".into()))?;
                let route_key = ObjectKey::new(encoded.into_owned());
                let object = client
                    .get(self.config.keyspace.object(&route_key), None)
                    .await
                    .map_err(etcd_error("read cold device route"))?;
                if let Some(kv) = object.kvs().first() {
                    let route: ObjectRoute =
                        serde_json::from_slice(kv.value()).map_err(json_error)?;
                    if route
                        .cold_backing
                        .as_ref()
                        .is_some_and(|cold| cold.contains_cold_tier_id(device_id))
                    {
                        routes.push(route);
                    }
                }
            }
            Ok((routes, continuation))
        })
    }

    fn list_object_routes(&self) -> Result<Vec<ObjectRoute>> {
        let prefix = self.config.keyspace.object_prefix();
        self.block_on(async {
            let mut client = self.client().await?;
            let response = client
                .get(prefix, Some(GetOptions::new().with_prefix()))
                .await
                .map_err(etcd_error("etcd list object routes"))?;
            let mut routes = Vec::with_capacity(response.kvs().len());
            for kv in response.kvs() {
                routes.push(serde_json::from_slice(kv.value()).map_err(json_error)?);
            }
            Ok(routes)
        })
    }

    fn route_store_kind(&self) -> &'static str {
        "etcd"
    }

    fn bound_route_tenant(&self) -> Option<&str> {
        self.bound_tenant()
    }

    fn for_route_tenant(&self, tenant: &str) -> Option<Arc<dyn RouteStore>> {
        self.tenant_view(tenant)
            .map(|view| view as Arc<dyn RouteStore>)
    }
}
