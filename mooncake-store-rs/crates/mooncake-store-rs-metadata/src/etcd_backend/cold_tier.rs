use etcd_client::{Compare, CompareOp, GetOptions, Txn, TxnOp, TxnOpResponse};
use mooncake_store_core::{
    ColdTierDeviceFilter, ColdTierDeviceRecord, ColdTierDeviceState, ColdTierDeviceUpdate,
    ColdTierPutDeviceResult, ColdTierUsageDelta, Result, StoreError,
};
use serde::de::IgnoredAny;
use serde::Deserialize;
use std::borrow::Cow;
use std::future::Future;

use crate::cold_tier::{apply_cold_tier_usage_delta_to_record, cold_tier_device_matches_filter};

use super::route_store::EtcdKvEntry;
use super::{etcd_error, json_error, EtcdMetadataBackend};

trait EtcdColdTierClient {
    fn put_device_if_absent(
        &mut self,
        key: Vec<u8>,
        payload: Vec<u8>,
        replica_epoch_key: Vec<u8>,
    ) -> impl Future<Output = Result<Option<Option<EtcdKvEntry>>>>;

    fn scan_prefix(&mut self, prefix: Vec<u8>) -> impl Future<Output = Result<Vec<EtcdKvEntry>>>;
}

impl EtcdColdTierClient for etcd_client::Client {
    async fn put_device_if_absent(
        &mut self,
        key: Vec<u8>,
        payload: Vec<u8>,
        replica_epoch_key: Vec<u8>,
    ) -> Result<Option<Option<EtcdKvEntry>>> {
        let txn = Txn::new()
            .when([Compare::version(key.clone(), CompareOp::Equal, 0)])
            .and_then([
                TxnOp::put(key.clone(), payload, None),
                TxnOp::put(replica_epoch_key, "1", None),
            ])
            .or_else([TxnOp::get(key, None)]);
        let response = self
            .txn(txn)
            .await
            .map_err(etcd_error("etcd create cold tier device"))?;
        if response.succeeded() {
            return Ok(None);
        }
        let Some(TxnOpResponse::Get(mut existing)) = response.op_responses().into_iter().next()
        else {
            return Ok(Some(None));
        };
        let entry = existing.take_kvs().into_iter().next().map(|kv| {
            let (key, value) = kv.into_key_value();
            EtcdKvEntry { key, value }
        });
        Ok(Some(entry))
    }

    async fn scan_prefix(&mut self, prefix: Vec<u8>) -> Result<Vec<EtcdKvEntry>> {
        let mut response = self
            .get(prefix, Some(GetOptions::new().with_prefix()))
            .await
            .map_err(etcd_error("etcd list cold tier devices"))?;
        Ok(response
            .take_kvs()
            .into_iter()
            .map(|kv| {
                let (key, value) = kv.into_key_value();
                EtcdKvEntry { key, value }
            })
            .collect())
    }
}

/// Borrowed pre-filter view of a serialized [`ColdTierDeviceRecord`].
///
/// Only decodes fields inspected by [`ColdTierDeviceFilter`] and skips all
/// remaining fields (`tags`, `target`, `last_error`, `root_dir`, etc.) via
/// [`IgnoredAny`] without allocating heap `String`/`Vec` buffers for
/// non-matching records.
#[derive(Deserialize)]
struct ColdTierDeviceFilterProbe<'a> {
    #[serde(borrow)]
    stable_id: Cow<'a, str>,
    #[serde(borrow)]
    kind: Cow<'a, str>,
    state: ColdTierDeviceState,
    #[serde(default)]
    capacity_bytes: Option<u64>,
    #[serde(default)]
    used_bytes: u64,
    #[serde(default)]
    reserved_bytes: u64,
    #[serde(default, rename = "device_id")]
    _device_id: Option<IgnoredAny>,
    #[serde(default, rename = "epoch")]
    _epoch: Option<IgnoredAny>,
    #[serde(default, rename = "cold_tier_id")]
    _cold_tier_id: Option<IgnoredAny>,
    #[serde(default, rename = "target")]
    _target: Option<IgnoredAny>,
    #[serde(default, rename = "root_dir")]
    _root_dir: Option<IgnoredAny>,
    #[serde(default, rename = "failure_count")]
    _failure_count: Option<IgnoredAny>,
    #[serde(default, rename = "last_error")]
    _last_error: Option<IgnoredAny>,
    #[serde(default, rename = "tags")]
    _tags: Option<IgnoredAny>,
    #[serde(default, rename = "updated_at_ms")]
    _updated_at_ms: Option<IgnoredAny>,
}

impl ColdTierDeviceFilterProbe<'_> {
    fn schedulable(&self) -> bool {
        self.state == ColdTierDeviceState::Healthy
            && self.capacity_bytes.is_none_or(|capacity| {
                self.used_bytes.saturating_add(self.reserved_bytes) < capacity
            })
    }

    fn matches(&self, filter: &ColdTierDeviceFilter) -> bool {
        filter
            .stable_id
            .as_deref()
            .is_none_or(|stable_id| self.stable_id == stable_id)
            && filter.state.is_none_or(|state| self.state == state)
            && filter.kind.as_deref().is_none_or(|kind| self.kind == kind)
            && filter
                .schedulable
                .is_none_or(|schedulable| self.schedulable() == schedulable)
    }
}

fn filter_has_predicates(filter: &ColdTierDeviceFilter) -> bool {
    filter.stable_id.is_some()
        || filter.state.is_some()
        || filter.kind.is_some()
        || filter.schedulable.is_some()
}

fn decode_filtered_cold_tier_devices(
    entries: &[EtcdKvEntry],
    filter: &ColdTierDeviceFilter,
) -> Result<Vec<ColdTierDeviceRecord>> {
    if entries.is_empty() {
        return Ok(Vec::new());
    }
    let has_filter = filter_has_predicates(filter);
    let mut devices = if has_filter {
        Vec::new()
    } else {
        Vec::with_capacity(entries.len())
    };
    if !has_filter {
        for entry in entries {
            let device: ColdTierDeviceRecord =
                serde_json::from_slice(&entry.value).map_err(json_error)?;
            if cold_tier_device_matches_filter(&device, filter) {
                devices.push(device);
            }
        }
    } else {
        for entry in entries {
            let probe: ColdTierDeviceFilterProbe<'_> =
                serde_json::from_slice(&entry.value).map_err(json_error)?;
            if probe.matches(filter) {
                let device: ColdTierDeviceRecord =
                    serde_json::from_slice(&entry.value).map_err(json_error)?;
                devices.push(device);
            }
        }
    }
    devices.sort_by(|left, right| left.device_id.cmp(&right.device_id));
    Ok(devices)
}

async fn put_cold_tier_device_if_absent_with_client<C: EtcdColdTierClient>(
    client: &mut C,
    key: String,
    payload: Vec<u8>,
    replica_epoch_key: String,
    device: &ColdTierDeviceRecord,
) -> Result<ColdTierPutDeviceResult> {
    match client
        .put_device_if_absent(key.into_bytes(), payload, replica_epoch_key.into_bytes())
        .await?
    {
        None => Ok(ColdTierPutDeviceResult::Created(device.clone())),
        Some(Some(existing)) => Ok(ColdTierPutDeviceResult::Existing(
            serde_json::from_slice(&existing.value).map_err(json_error)?,
        )),
        Some(None) => Err(StoreError::Conflict(
            "cold tier device create raced with delete".to_string(),
        )),
    }
}

impl EtcdMetadataBackend {
    pub(super) fn etcd_put_cold_tier_device_if_absent(
        &self,
        device: &ColdTierDeviceRecord,
    ) -> Result<ColdTierPutDeviceResult> {
        let key = self.config.keyspace.cold_tier_device(&device.device_id);
        let payload = serde_json::to_vec(device).map_err(json_error)?;
        let replica_epoch_key = self
            .config
            .keyspace
            .object_cold_tier_device_replica_epoch(&device.device_id);
        self.block_on(async {
            let mut client = self.client().await?;
            put_cold_tier_device_if_absent_with_client(
                &mut client,
                key,
                payload,
                replica_epoch_key,
                device,
            )
            .await
        })
    }

    pub(super) fn etcd_get_cold_tier_device(
        &self,
        device_id: &str,
    ) -> Result<Option<ColdTierDeviceRecord>> {
        let key = self.config.keyspace.cold_tier_device(device_id);
        self.block_on(async {
            let mut client = self.client().await?;
            let response = client
                .get(key, None)
                .await
                .map_err(etcd_error("etcd get cold tier device"))?;
            response
                .kvs()
                .first()
                .map(|kv| serde_json::from_slice(kv.value()).map_err(json_error))
                .transpose()
        })
    }

    pub(super) fn etcd_list_cold_tier_devices(
        &self,
        filter: &ColdTierDeviceFilter,
    ) -> Result<Vec<ColdTierDeviceRecord>> {
        let prefix = self.config.keyspace.cold_tier_device_prefix();
        self.block_on(async {
            let mut client = self.client().await?;
            let entries = client.scan_prefix(prefix.into_bytes()).await?;
            decode_filtered_cold_tier_devices(&entries, filter)
        })
    }

    pub(super) fn etcd_update_cold_tier_device(
        &self,
        device_id: &str,
        update: ColdTierDeviceUpdate,
    ) -> Result<ColdTierDeviceRecord> {
        let key = self.config.keyspace.cold_tier_device(device_id);
        self.block_on(async {
            let mut client = self.client().await?;
            loop {
                let response = client
                    .get(key.clone(), None)
                    .await
                    .map_err(etcd_error("etcd get cold tier device for update"))?;
                let Some(kv) = response.kvs().first() else {
                    return Err(StoreError::NotFound(format!(
                        "cold tier device {device_id} not found"
                    )));
                };
                let mut device: ColdTierDeviceRecord =
                    serde_json::from_slice(kv.value()).map_err(json_error)?;
                if let Some(expected) = update.expected_updated_at_ms {
                    if device.updated_at_ms != expected {
                        return Err(StoreError::Conflict(format!(
                            "cold tier device {device_id} changed concurrently"
                        )));
                    }
                }
                update.clone().apply(&mut device);
                let payload = serde_json::to_vec(&device).map_err(json_error)?;
                let txn_response = client
                    .txn(
                        Txn::new()
                            .when([Compare::mod_revision(
                                key.clone(),
                                CompareOp::Equal,
                                kv.mod_revision(),
                            )])
                            .and_then([TxnOp::put(key.clone(), payload, None)]),
                    )
                    .await
                    .map_err(etcd_error("etcd update cold tier device"))?;
                if txn_response.succeeded() {
                    return Ok(device);
                }
            }
        })
    }

    pub(super) fn etcd_apply_cold_tier_usage_delta(
        &self,
        device_id: &str,
        delta: ColdTierUsageDelta,
        updated_at_ms: u64,
    ) -> Result<ColdTierDeviceRecord> {
        let key = self.config.keyspace.cold_tier_device(device_id);
        self.block_on(async {
            let mut client = self.client().await?;
            loop {
                let response = client
                    .get(key.clone(), None)
                    .await
                    .map_err(etcd_error("etcd get cold tier device for usage delta"))?;
                let Some(kv) = response.kvs().first() else {
                    return Err(StoreError::NotFound(format!(
                        "cold tier device {device_id} not found"
                    )));
                };
                let mut device: ColdTierDeviceRecord =
                    serde_json::from_slice(kv.value()).map_err(json_error)?;
                apply_cold_tier_usage_delta_to_record(&mut device, &delta, updated_at_ms)?;
                let payload = serde_json::to_vec(&device).map_err(json_error)?;
                let txn_response = client
                    .txn(
                        Txn::new()
                            .when([Compare::mod_revision(
                                key.clone(),
                                CompareOp::Equal,
                                kv.mod_revision(),
                            )])
                            .and_then([TxnOp::put(key.clone(), payload, None)]),
                    )
                    .await
                    .map_err(etcd_error("etcd apply cold tier usage delta"))?;
                if txn_response.succeeded() {
                    return Ok(device);
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MetadataKeyspace;
    use mooncake_store_core::ColdTierTargetSpec;
    use std::collections::BTreeMap;

    #[derive(Default)]
    struct MockColdTierClient {
        store: BTreeMap<Vec<u8>, EtcdKvEntry>,
        txn_calls: usize,
        scan_calls: usize,
        missing_on_conflict: bool,
    }

    impl MockColdTierClient {
        fn insert_device(&mut self, key: Vec<u8>, device: &ColdTierDeviceRecord) {
            let value = serde_json::to_vec(device).unwrap();
            self.store.insert(key.clone(), EtcdKvEntry { key, value });
        }
    }

    impl EtcdColdTierClient for MockColdTierClient {
        async fn put_device_if_absent(
            &mut self,
            key: Vec<u8>,
            payload: Vec<u8>,
            replica_epoch_key: Vec<u8>,
        ) -> Result<Option<Option<EtcdKvEntry>>> {
            self.txn_calls += 1;
            if let Some(existing) = self.store.get(&key) {
                if self.missing_on_conflict {
                    return Ok(Some(None));
                }
                return Ok(Some(Some(existing.clone())));
            }
            self.store.insert(
                key.clone(),
                EtcdKvEntry {
                    key,
                    value: payload,
                },
            );
            self.store.insert(
                replica_epoch_key.clone(),
                EtcdKvEntry {
                    key: replica_epoch_key,
                    value: b"1".to_vec(),
                },
            );
            Ok(None)
        }

        async fn scan_prefix(&mut self, prefix: Vec<u8>) -> Result<Vec<EtcdKvEntry>> {
            self.scan_calls += 1;
            Ok(self
                .store
                .iter()
                .filter(|(k, _)| k.starts_with(&prefix))
                .map(|(_, v)| v.clone())
                .collect())
        }
    }

    fn sample_device(
        device_id: &str,
        stable_id: &str,
        kind: &str,
        state: ColdTierDeviceState,
        capacity_bytes: Option<u64>,
        used_bytes: u64,
        reserved_bytes: u64,
    ) -> ColdTierDeviceRecord {
        ColdTierDeviceRecord {
            device_id: device_id.to_string(),
            stable_id: stable_id.to_string(),
            epoch: Some(3),
            cold_tier_id: device_id.to_string(),
            kind: kind.to_string(),
            target: ColdTierTargetSpec::Directory {
                path: format!("/mnt/nvme/{device_id}/deep/path/segment"),
            },
            root_dir: Some(format!("/mnt/nvme/{device_id}")),
            state,
            capacity_bytes,
            used_bytes,
            reserved_bytes,
            failure_count: 0,
            last_error: Some("historical transient io timeout message payload".repeat(4)),
            tags: vec![
                "rack-01".to_string(),
                "nvme-gen5".to_string(),
                "tier-cold".to_string(),
                "zone-a".to_string(),
            ],
            updated_at_ms: 1_700_000_000_000,
        }
    }

    #[test]
    fn put_cold_tier_device_if_absent_uses_single_txn_for_create_and_existing() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let keyspace = MetadataKeyspace::new("test/etcd");
        let mut client = MockColdTierClient::default();

        let first = sample_device(
            "dev-1",
            "node-a",
            "nvme",
            ColdTierDeviceState::Healthy,
            Some(1024),
            100,
            50,
        );
        let key = keyspace.cold_tier_device(&first.device_id);
        let epoch_key = keyspace.object_cold_tier_device_replica_epoch(&first.device_id);

        let created = rt
            .block_on(put_cold_tier_device_if_absent_with_client(
                &mut client,
                key.clone(),
                serde_json::to_vec(&first).unwrap(),
                epoch_key.clone(),
                &first,
            ))
            .unwrap();
        assert_eq!(created, ColdTierPutDeviceResult::Created(first.clone()));
        assert_eq!(client.txn_calls, 1);

        let duplicate_attempt = sample_device(
            "dev-1",
            "node-b",
            "ssd",
            ColdTierDeviceState::Draining,
            Some(2048),
            0,
            0,
        );
        let existing = rt
            .block_on(put_cold_tier_device_if_absent_with_client(
                &mut client,
                key.clone(),
                serde_json::to_vec(&duplicate_attempt).unwrap(),
                epoch_key.clone(),
                &duplicate_attempt,
            ))
            .unwrap();
        assert_eq!(existing, ColdTierPutDeviceResult::Existing(first));
        assert_eq!(client.txn_calls, 2);

        client.missing_on_conflict = true;
        let raced = rt
            .block_on(put_cold_tier_device_if_absent_with_client(
                &mut client,
                key,
                serde_json::to_vec(&duplicate_attempt).unwrap(),
                epoch_key,
                &duplicate_attempt,
            ))
            .unwrap_err();
        assert!(matches!(raced, StoreError::Conflict(_)));
        assert_eq!(client.txn_calls, 3);
    }

    #[test]
    fn filtered_cold_tier_device_list_matches_full_filter_and_validates_json() {
        let devices = vec![
            sample_device(
                "dev-c",
                "node-a",
                "nvme",
                ColdTierDeviceState::Healthy,
                Some(1000),
                400,
                100,
            ),
            sample_device(
                "dev-a",
                "node-a",
                "nvme",
                ColdTierDeviceState::Healthy,
                Some(1000),
                900,
                100,
            ),
            sample_device(
                "dev-b",
                "node-b",
                "ssd",
                ColdTierDeviceState::Healthy,
                None,
                999_999,
                0,
            ),
            sample_device(
                "dev-d",
                "node-b",
                "nvme",
                ColdTierDeviceState::Draining,
                Some(1000),
                0,
                0,
            ),
        ];

        let entries: Vec<EtcdKvEntry> = devices
            .iter()
            .enumerate()
            .map(|(idx, device)| {
                // Inject an escaped unicode character into one entry's stable_id to verify
                // borrowed Cow fallback matches deserialized String equality.
                let mut json = serde_json::to_string(device).unwrap();
                if idx == 0 {
                    json = json.replacen("\"node-a\"", "\"\\u006eode-a\"", 1);
                }
                EtcdKvEntry {
                    key: device.device_id.as_bytes().to_vec(),
                    value: json.into_bytes(),
                }
            })
            .collect();

        let all =
            decode_filtered_cold_tier_devices(&entries, &ColdTierDeviceFilter::default()).unwrap();
        let ids: Vec<&str> = all.iter().map(|d| d.device_id.as_str()).collect();
        assert_eq!(ids, vec!["dev-a", "dev-b", "dev-c", "dev-d"]);

        let schedulable = decode_filtered_cold_tier_devices(
            &entries,
            &ColdTierDeviceFilter {
                schedulable: Some(true),
                ..Default::default()
            },
        )
        .unwrap();
        let sched_ids: Vec<&str> = schedulable.iter().map(|d| d.device_id.as_str()).collect();
        assert_eq!(sched_ids, vec!["dev-b", "dev-c"]);

        let unschedulable = decode_filtered_cold_tier_devices(
            &entries,
            &ColdTierDeviceFilter {
                schedulable: Some(false),
                ..Default::default()
            },
        )
        .unwrap();
        let unsched_ids: Vec<&str> = unschedulable.iter().map(|d| d.device_id.as_str()).collect();
        assert_eq!(unsched_ids, vec!["dev-a", "dev-d"]);

        let combined = decode_filtered_cold_tier_devices(
            &entries,
            &ColdTierDeviceFilter {
                stable_id: Some("node-a".to_string()),
                kind: Some("nvme".to_string()),
                state: Some(ColdTierDeviceState::Healthy),
                schedulable: Some(true),
            },
        )
        .unwrap();
        assert_eq!(combined.len(), 1);
        assert_eq!(combined[0].device_id, "dev-c");

        // Corrupt JSON must still return an error even when filtering is active.
        let bad_entries = vec![EtcdKvEntry {
            key: b"bad".to_vec(),
            value: b"{\"stable_id\":\"node-a\",\"kind\":\"nvme\",\"state\":\"healthy\",\"tags\":["
                .to_vec(),
        }];
        let err = decode_filtered_cold_tier_devices(
            &bad_entries,
            &ColdTierDeviceFilter {
                stable_id: Some("node-other".to_string()),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(matches!(err, StoreError::Metadata(_)));

        client_insert_check(&entries, &devices);
    }

    fn client_insert_check(entries: &[EtcdKvEntry], devices: &[ColdTierDeviceRecord]) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let keyspace = MetadataKeyspace::new("test/etcd");
        let mut client = MockColdTierClient::default();
        for device in devices {
            let key = keyspace.cold_tier_device(&device.device_id).into_bytes();
            client.insert_device(key, device);
        }
        let scanned = rt
            .block_on(client.scan_prefix(keyspace.cold_tier_device_prefix().into_bytes()))
            .unwrap();
        assert_eq!(scanned.len(), entries.len());
    }
}
