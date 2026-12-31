use std::sync::{Arc, Mutex};

use mooncake_store_core::{
    ClientEndpointSet, ClientEpoch, ClientLease, ClientLifecycleState, ClientRuntimeId,
    CompatibilityDescriptor, ObjectKey, ObjectRoute, Result, RouteState, RouteStore, RouteUpdate,
    RouteVersion, RouteWriteResult, StoreError,
};
use mooncake_store_route::{build_metadata_route_directory, RouteOperations};
use mooncake_store_rs_metadata::InMemoryMetadataBackend;

fn test_lease(id: &str) -> ClientLease {
    ClientLease {
        runtime: ClientRuntimeId::new(id, ClientEpoch(1)),
        state: ClientLifecycleState::Active,
        expires_at_ms: u64::MAX,
        compatibility: CompatibilityDescriptor::mooncake_v1(),
        endpoints: ClientEndpointSet::default(),
    }
}

fn test_route(key: &ObjectKey, version: u64) -> ObjectRoute {
    ObjectRoute {
        key: key.clone(),
        namespace: None,
        logical_key: None,
        canonical_key: None,
        sharing_scope: None,
        qos_tier: None,
        version: RouteVersion(version),
        state: RouteState::Active,
        compatibility: CompatibilityDescriptor::mooncake_v1(),
        replicas: Vec::new(),
        cold_backing: None,
        nof_backing: None,
        storage_policy: None,
    }
}

#[derive(Default)]
struct RecordingStore {
    writes: Mutex<Vec<(Option<RouteVersion>, Option<RouteState>)>>,
    records: InMemoryMetadataBackend,
}

impl RouteStore for RecordingStore {
    fn get_object_route(&self, key: &ObjectKey) -> Result<Option<ObjectRoute>> {
        self.records.get_object_route(key)
    }

    fn list_object_routes(&self) -> Result<Vec<ObjectRoute>> {
        self.records.list_object_routes()
    }

    fn compare_exchange(
        &self,
        key: &ObjectKey,
        expected: Option<RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> Result<RouteWriteResult> {
        self.writes
            .lock()
            .unwrap()
            .push((expected, next.map(|route| route.state)));
        if key.0 == "atomic-error" {
            return Err(StoreError::Metadata("atomic failure".into()));
        }
        self.records.compare_exchange(key, expected, next)
    }
}

fn setup() -> (Arc<RecordingStore>, RouteOperations) {
    let store = Arc::new(RecordingStore::default());
    let directory =
        build_metadata_route_directory(Arc::new(InMemoryMetadataBackend::new()), store.clone());
    (
        store,
        RouteOperations::new(directory, test_lease("central")),
    )
}

#[test]
fn applied_and_conflicting_writes_report_the_observed_route() {
    let (store, ops) = setup();
    let key = ObjectKey::new("atomic-key");
    let first = test_route(&key, 1);
    let second = test_route(&key, 2);
    let applied = ops.publish_route(&key, None, &first).unwrap();
    assert!(applied.applied);
    assert_eq!(applied.current, Some(first.clone()));
    assert_eq!(applied.delete_version, None);
    let mismatch = ops.publish_route(&key, None, &second).unwrap();
    assert!(!mismatch.applied);
    assert_eq!(mismatch.current.as_ref(), Some(&first));
    assert_eq!(mismatch.version_floor, None);
    assert!(
        ops.publish_route(&key, Some(first.version), &second)
            .unwrap()
            .applied
    );
    store.writes.lock().unwrap().clear();
    let stale = ops.remove_route(&first).unwrap();
    assert!(!stale.applied);
    assert_eq!(stale.current.as_ref(), Some(&second));
    let deleted = ops.remove_route(&second).unwrap();
    assert!(deleted.applied);
    assert_eq!(deleted.delete_version, None);
    assert_eq!(ops.load_route(&key).unwrap(), None);
    assert_eq!(
        *store.writes.lock().unwrap(),
        [(Some(first.version), None), (Some(second.version), None)]
    );
    assert_eq!(ops.next_route_version(None, &key), RouteVersion(1));
    assert!(ops.publish_route(&key, None, &first).unwrap().applied);
    assert!(ops.directory().recovery_hint(&key).unwrap().is_none());
}

#[test]
fn drain_routes_page_is_bounded_and_device_scoped() {
    let directory = build_metadata_route_directory(
        Arc::new(InMemoryMetadataBackend::new()),
        Arc::new(InMemoryMetadataBackend::new()),
    );
    let ops = RouteOperations::new(directory, test_lease("owner"));
    for index in 0..2050 {
        let key = ObjectKey::new(format!("drain-{index:04}"));
        let mut route = test_route(&key, 1);
        route.cold_backing = Some(mooncake_store_core::ColdBackingRoute {
            cold_tier_id: if index % 2 == 0 {
                "device-a"
            } else {
                "device-b"
            }
            .into(),
            object_locator: format!("drain-{index:04}"),
            state: mooncake_store_core::ColdBackingState::Materialized,
            owner: test_lease("owner").runtime,
            length: 1,
            checksum: None,
            replicas: Vec::new(),
        });
        assert!(ops.publish_route(&key, None, &route).unwrap().applied);
    }

    let mut cursor = None;
    let mut seen = Vec::new();
    loop {
        let (page, next) = ops
            .drain_routes_page("device-a", cursor.as_deref(), 128)
            .unwrap();
        assert!(page.len() <= 128);
        seen.extend(page.into_iter().map(|route| route.key));
        cursor = next;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(seen.len(), 1025);
    assert!(seen.windows(2).all(|window| window[0] < window[1]));
}

#[test]
fn propagates_atomic_storage_errors() {
    let (store, ops) = setup();
    let key = ObjectKey::new("atomic-error");
    let failure = ops.delete_route(&key, None).unwrap_err();
    assert!(matches!(failure, StoreError::Metadata(message) if message == "atomic failure"));
    assert_eq!(store.writes.lock().unwrap().len(), 1);
}

#[test]
fn batch_conflicts_and_errors_are_per_key_without_protocol_retries() {
    let (store, ops) = setup();
    let request = |name| {
        let key = ObjectKey::new(name);
        RouteUpdate {
            next: Some(test_route(&key, 1)),
            expected: None,
            key,
        }
    };
    let replies = ops
        .publish_routes(&[request("ok"), request("atomic-error"), request("ok")])
        .unwrap();
    assert!(replies[0].as_ref().unwrap().applied);
    assert!(matches!(replies[1], Err(StoreError::Metadata(_))));
    assert!(!replies[2].as_ref().unwrap().applied);
    assert_eq!(store.writes.lock().unwrap().len(), 3);
}

#[cfg(feature = "embedded-wrh")]
#[test]
fn put_publication_uses_one_atomic_update_per_key_on_conflict() {
    use mooncake_store_core::RouteControlMode::MetadataOnly;
    let (store, ops) = setup();
    let key = ObjectKey::new("create-only");
    let mut first = test_route(&key, 1);
    assert!(
        ops.publish_put(MetadataOnly, None, &mut first)
            .unwrap()
            .applied
    );
    let mut competing = test_route(&key, 2);
    assert!(
        !ops.publish_put(MetadataOnly, None, &mut competing)
            .unwrap()
            .applied
    );
    let mut requests = [RouteUpdate {
        key: key.clone(),
        expected: None,
        next: Some(competing),
    }];
    let results = ops.publish_put_batch(MetadataOnly, &mut requests).unwrap();
    assert!(!results[0].as_ref().unwrap().applied);
    assert_eq!(ops.load_route(&key).unwrap(), Some(first));
    assert_eq!(store.writes.lock().unwrap().len(), 3);
}
