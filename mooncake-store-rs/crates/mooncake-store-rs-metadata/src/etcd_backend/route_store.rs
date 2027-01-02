//! Object routes and conditional writes for the etcd backend.

use super::{etcd_error, json_error, EtcdMetadataBackend};
use crate::keyspace::{decode_key_component_checked, MetadataKeyspace};
use etcd_client::{Compare, CompareOp, GetOptions, Txn, TxnOp, TxnOpResponse};
use mooncake_store_core::{
    MetadataBackend, ObjectKey, ObjectRoute, Result, RouteStore, RouteWriteResult, StoreError,
};
use std::collections::BTreeSet;
use std::future::Future;
use std::sync::Arc;

/// Maximum read operations per etcd `Txn` batch (matches etcd's default `--max-txn-ops=128`).
const ETCD_TXN_READ_BATCH_SIZE: usize = 128;
const MAX_INDEX_PAGE_SIZE: usize = 1024;

#[derive(Debug, Clone)]
pub(super) struct EtcdKvEntry {
    pub(super) key: Vec<u8>,
    pub(super) value: Vec<u8>,
}

#[derive(Debug, Default)]
struct EtcdGetPage {
    kvs: Vec<EtcdKvEntry>,
    more: bool,
}

trait EtcdRouteClient {
    fn get_page_if_marker_exists(
        &mut self,
        marker: Vec<u8>,
        start: Vec<u8>,
        end: Vec<u8>,
        limit: i64,
    ) -> impl Future<Output = Result<Option<EtcdGetPage>>>;

    fn get_keys_batch(
        &mut self,
        keys: Vec<Vec<u8>>,
    ) -> impl Future<Output = Result<Vec<Option<EtcdKvEntry>>>>;
}

impl EtcdRouteClient for etcd_client::Client {
    async fn get_page_if_marker_exists(
        &mut self,
        marker: Vec<u8>,
        start: Vec<u8>,
        end: Vec<u8>,
        limit: i64,
    ) -> Result<Option<EtcdGetPage>> {
        let txn = Txn::new()
            .when([Compare::create_revision(marker, CompareOp::NotEqual, 0)])
            .and_then([TxnOp::get(
                start,
                Some(GetOptions::new().with_range(end).with_limit(limit)),
            )]);
        let response = self
            .txn(txn)
            .await
            .map_err(etcd_error("etcd page cold device route index"))?;
        if !response.succeeded() {
            return Ok(None);
        }
        let Some(TxnOpResponse::Get(mut page)) = response.op_responses().into_iter().next() else {
            return Err(StoreError::Metadata(
                "missing etcd page response for cold device route index".into(),
            ));
        };
        let kvs = page
            .take_kvs()
            .into_iter()
            .map(|kv| {
                let (key, value) = kv.into_key_value();
                EtcdKvEntry { key, value }
            })
            .collect();
        Ok(Some(EtcdGetPage {
            kvs,
            more: page.more(),
        }))
    }

    async fn get_keys_batch(&mut self, keys: Vec<Vec<u8>>) -> Result<Vec<Option<EtcdKvEntry>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let ops: Vec<TxnOp> = keys.into_iter().map(|key| TxnOp::get(key, None)).collect();
        let response = self
            .txn(Txn::new().and_then(ops))
            .await
            .map_err(etcd_error("read cold device routes"))?;
        let mut results = Vec::with_capacity(response.op_responses().len());
        for op_response in response.op_responses() {
            let TxnOpResponse::Get(mut object) = op_response else {
                return Err(StoreError::Metadata(
                    "unexpected etcd txn response while reading cold device routes".into(),
                ));
            };
            let entry = object.take_kvs().into_iter().next().map(|kv| {
                let (key, value) = kv.into_key_value();
                EtcdKvEntry { key, value }
            });
            results.push(entry);
        }
        Ok(results)
    }
}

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

async fn list_object_routes_by_cold_backing_page_with_client<C: EtcdRouteClient>(
    client: &mut C,
    keyspace: &MetadataKeyspace,
    device_id: &str,
    marker: String,
    prefix: &str,
    after_key: Option<&str>,
    limit: usize,
) -> Result<(Vec<ObjectRoute>, Option<String>)> {
    if limit == 0 || limit > MAX_INDEX_PAGE_SIZE {
        return Err(StoreError::InvalidState("invalid index page size".into()));
    }
    let start = match after_key {
        Some(key) if key.starts_with(prefix) => format!("{key}\0").into_bytes(),
        Some(_) => {
            return Err(StoreError::InvalidState(
                "invalid index continuation".into(),
            ))
        }
        None => prefix.as_bytes().to_vec(),
    };
    let mut end = prefix.as_bytes().to_vec();
    let last = end
        .last_mut()
        .ok_or_else(|| StoreError::InvalidState("empty index prefix".into()))?;
    *last = last
        .checked_add(1)
        .ok_or_else(|| StoreError::InvalidState("invalid index prefix".into()))?;

    let Some(page) = client
        .get_page_if_marker_exists(marker.into_bytes(), start, end, limit as i64)
        .await?
    else {
        return Err(StoreError::Unsupported(
            "cold device route index is not initialized".to_string(),
        ));
    };

    let continuation = if page.more {
        let last = page
            .kvs
            .last()
            .ok_or_else(|| StoreError::Metadata("missing page continuation".into()))?;
        Some(
            std::str::from_utf8(&last.key)
                .map_err(|e| StoreError::Metadata(e.to_string()))?
                .to_string(),
        )
    } else {
        None
    };

    let mut route_keys = Vec::with_capacity(page.kvs.len());
    for kv in &page.kvs {
        let encoded = std::str::from_utf8(&kv.key)
            .ok()
            .and_then(|key| key.strip_prefix(prefix))
            .and_then(decode_key_component_checked)
            .ok_or_else(|| StoreError::Metadata("corrupt cold device index".into()))?;
        route_keys.push(ObjectKey::new(encoded.into_owned()));
    }

    let mut routes = Vec::with_capacity(route_keys.len());
    for chunk in route_keys.chunks(ETCD_TXN_READ_BATCH_SIZE) {
        let keys = chunk
            .iter()
            .map(|route_key| keyspace.object(route_key).into_bytes())
            .collect();
        let entries = client.get_keys_batch(keys).await?;
        if entries.len() != chunk.len() {
            return Err(StoreError::Metadata(format!(
                "etcd batch route lookup returned {} entries for {} keys",
                entries.len(),
                chunk.len()
            )));
        }
        for entry in entries.into_iter().flatten() {
            let route: ObjectRoute = serde_json::from_slice(&entry.value).map_err(json_error)?;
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
                            serde_json::to_vec(route).map_err(json_error)?,
                            None,
                        ),
                        None => TxnOp::delete(key.clone(), None),
                    };
                    let mut ops = Vec::with_capacity(1 + index_ops.len());
                    ops.push(op);
                    ops.extend(index_ops);
                    Txn::new().when([compare]).and_then(ops)
                } else {
                    if next.is_none() {
                        return Ok(RouteWriteResult {
                            applied: true,
                            current: None,
                        });
                    }
                    let mut ops = Vec::with_capacity(1 + index_ops.len());
                    ops.push(TxnOp::put(
                        key.clone(),
                        serde_json::to_vec(next.expect("checked above")).map_err(json_error)?,
                        None,
                    ));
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
            list_object_routes_by_cold_backing_page_with_client(
                &mut client,
                &self.config.keyspace,
                device_id,
                marker,
                &prefix,
                after_key,
                limit,
            )
            .await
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keyspace::encode_key_component;
    use mooncake_store_core::{
        ClientEpoch, ClientRuntimeId, ColdBackingReplica, ColdBackingRoute, ColdBackingState,
        CompatibilityDescriptor, ReplicaRoute, ReplicaTier, RouteState, RouteVersion,
    };
    use std::collections::BTreeMap;

    #[derive(Default)]
    struct MockEtcdRouteClient {
        store: BTreeMap<Vec<u8>, EtcdKvEntry>,
        marker_page_calls: usize,
        batch_get_calls: usize,
        batch_sizes: Vec<usize>,
    }

    impl MockEtcdRouteClient {
        fn put(&mut self, key: String, value: Vec<u8>) {
            self.store.insert(
                key.as_bytes().to_vec(),
                EtcdKvEntry {
                    key: key.into_bytes(),
                    value,
                },
            );
        }
    }

    impl EtcdRouteClient for MockEtcdRouteClient {
        async fn get_page_if_marker_exists(
            &mut self,
            marker: Vec<u8>,
            start: Vec<u8>,
            end: Vec<u8>,
            limit: i64,
        ) -> Result<Option<EtcdGetPage>> {
            self.marker_page_calls += 1;
            if !self.store.contains_key(&marker) {
                return Ok(None);
            }
            let mut matching: Vec<EtcdKvEntry> = self
                .store
                .range(start..end)
                .map(|(_, v)| v.clone())
                .take(limit as usize + 1)
                .collect();
            let more = matching.len() > limit as usize;
            if more {
                matching.truncate(limit as usize);
            }
            Ok(Some(EtcdGetPage {
                kvs: matching,
                more,
            }))
        }

        async fn get_keys_batch(&mut self, keys: Vec<Vec<u8>>) -> Result<Vec<Option<EtcdKvEntry>>> {
            self.batch_get_calls += 1;
            self.batch_sizes.push(keys.len());
            Ok(keys
                .into_iter()
                .map(|key| self.store.get(&key).cloned())
                .collect())
        }
    }

    fn make_route(key: &str, primary_device: &str, replica_device: Option<&str>) -> ObjectRoute {
        let owner = ClientRuntimeId::new("owner-1", ClientEpoch(1));
        let replicas = replica_device
            .map(|dev| {
                vec![ColdBackingReplica {
                    owner: owner.clone(),
                    cold_tier_id: dev.to_string(),
                    object_locator: format!("replica-{key}"),
                }]
            })
            .unwrap_or_default();
        ObjectRoute {
            key: ObjectKey::new(key),
            namespace: None,
            logical_key: None,
            canonical_key: None,
            sharing_scope: None,
            qos_tier: None,
            version: RouteVersion(1),
            state: RouteState::Active,
            compatibility: CompatibilityDescriptor::default(),
            replicas: vec![ReplicaRoute {
                owner: owner.clone(),
                segment_name: mooncake_store_core::SegmentName::new("seg-0"),
                allocation_id: None,
                offset: Some(0),
                segment_offset: 0,
                length: 16,
                checksum: None,
                tier: ReplicaTier::Dram,
                priority: 0,
            }],
            cold_backing: Some(ColdBackingRoute {
                owner,
                cold_tier_id: primary_device.to_string(),
                object_locator: format!("cold-{key}"),
                length: 16,
                checksum: None,
                state: ColdBackingState::Materialized,
                replicas,
            }),
            nof_backing: None,
            storage_policy: None,
        }
    }

    #[test]
    fn cold_backing_page_batches_reads_in_etcd_txn_chunks_and_preserves_order() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let keyspace = MetadataKeyspace::new("test/etcd");
        let device_id = "dev-a";
        let marker = keyspace.object_cold_tier_device_replica_epoch(device_id);
        let prefix = format!("{}/", keyspace.object_cold_tier_device_index(device_id));

        let mut client = MockEtcdRouteClient::default();
        client.put(marker.clone(), b"1".to_vec());

        let total = 300usize;
        for i in 0..total {
            let obj_key = format!("obj-{i:04}");
            let (primary, replica) = if i % 3 == 0 {
                ("dev-b", Some(device_id))
            } else {
                (device_id, None)
            };
            let route = make_route(&obj_key, primary, replica);
            let index_key = keyspace.object_cold_tier_device_route_index(device_id, &route.key);
            client.put(index_key, b"1".to_vec());
            client.put(
                keyspace.object(&route.key),
                serde_json::to_vec(&route).unwrap(),
            );
        }

        // Add one dangling index entry (deleted object) and one stale entry (moved off device).
        let dangling_key = ObjectKey::new("obj-0150-dangling");
        client.put(
            keyspace.object_cold_tier_device_route_index(device_id, &dangling_key),
            b"1".to_vec(),
        );
        let stale_route = make_route("obj-0250-stale", "dev-other", None);
        client.put(
            keyspace.object_cold_tier_device_route_index(device_id, &stale_route.key),
            b"1".to_vec(),
        );
        client.put(
            keyspace.object(&stale_route.key),
            serde_json::to_vec(&stale_route).unwrap(),
        );

        // Single-page fetch of 302 index entries (300 live + 2 dangling/stale) uses 1
        // marker+page call and ceil(302/128) = 3 batch reads.
        let (all_routes, next) = rt
            .block_on(list_object_routes_by_cold_backing_page_with_client(
                &mut client,
                &keyspace,
                device_id,
                marker.clone(),
                &prefix,
                None,
                total + 2,
            ))
            .unwrap();
        assert!(next.is_none());
        assert_eq!(all_routes.len(), total);
        assert_eq!(client.marker_page_calls, 1);
        assert_eq!(client.batch_get_calls, 3);
        assert_eq!(client.batch_sizes, vec![128, 128, 46]);
        for (i, route) in all_routes.iter().enumerate() {
            assert_eq!(route.key.0, format!("obj-{i:04}"));
        }

        // Multi-page walk with limit = 150 yields the exact same ordered sequence without gaps.
        client.marker_page_calls = 0;
        client.batch_get_calls = 0;
        client.batch_sizes.clear();
        let mut after: Option<String> = None;
        let mut walked = Vec::new();
        let mut pages = 0usize;
        loop {
            let (page, continuation) = rt
                .block_on(list_object_routes_by_cold_backing_page_with_client(
                    &mut client,
                    &keyspace,
                    device_id,
                    marker.clone(),
                    &prefix,
                    after.as_deref(),
                    150,
                ))
                .unwrap();
            pages += 1;
            walked.extend(page);
            after = continuation;
            if after.is_none() {
                break;
            }
        }
        assert_eq!(pages, 3);
        assert_eq!(walked.len(), total);
        for (i, route) in walked.iter().enumerate() {
            assert_eq!(route.key.0, format!("obj-{i:04}"));
        }
    }

    #[test]
    fn cold_backing_page_validates_marker_continuation_limit_and_corrupt_index() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let keyspace = MetadataKeyspace::new("test/etcd");
        let device_id = "dev-a";
        let marker = keyspace.object_cold_tier_device_replica_epoch(device_id);
        let prefix = format!("{}/", keyspace.object_cold_tier_device_index(device_id));

        let mut client = MockEtcdRouteClient::default();
        let err = rt
            .block_on(list_object_routes_by_cold_backing_page_with_client(
                &mut client,
                &keyspace,
                device_id,
                marker.clone(),
                &prefix,
                None,
                16,
            ))
            .unwrap_err();
        assert!(matches!(err, StoreError::Unsupported(_)));
        assert_eq!(client.marker_page_calls, 1);
        assert_eq!(client.batch_get_calls, 0);

        client.put(marker.clone(), b"1".to_vec());

        let bad_limit = rt
            .block_on(list_object_routes_by_cold_backing_page_with_client(
                &mut client,
                &keyspace,
                device_id,
                marker.clone(),
                &prefix,
                None,
                MAX_INDEX_PAGE_SIZE + 1,
            ))
            .unwrap_err();
        assert!(matches!(bad_limit, StoreError::InvalidState(_)));

        let bad_after_key = rt
            .block_on(list_object_routes_by_cold_backing_page_with_client(
                &mut client,
                &keyspace,
                device_id,
                marker.clone(),
                &prefix,
                Some("wrong/prefix/key"),
                16,
            ))
            .unwrap_err();
        assert!(matches!(bad_after_key, StoreError::InvalidState(_)));

        // Empty page triggers 0 batch route reads.
        let (empty_routes, next) = rt
            .block_on(list_object_routes_by_cold_backing_page_with_client(
                &mut client,
                &keyspace,
                device_id,
                marker.clone(),
                &prefix,
                None,
                16,
            ))
            .unwrap();
        assert!(empty_routes.is_empty());
        assert!(next.is_none());
        assert_eq!(client.batch_get_calls, 0);

        // Corrupt index key encoding fails cleanly.
        let corrupt_key = format!("{prefix}bad%ZZ{}", encode_key_component("tail"));
        client.put(corrupt_key, b"1".to_vec());
        let corrupt = rt
            .block_on(list_object_routes_by_cold_backing_page_with_client(
                &mut client,
                &keyspace,
                device_id,
                marker,
                &prefix,
                None,
                16,
            ))
            .unwrap_err();
        assert!(matches!(corrupt, StoreError::Metadata(_)));
    }
}
