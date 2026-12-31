use super::*;
use crate::update_readable_filter;
use crate::LocalRouteAuthority;
use mooncake_store_core::{
    ClientEpoch, CompatibilityDescriptor, ReplicaRoute, ReplicaTier, RouteState, SegmentName,
};
use std::collections::BTreeSet;
use std::sync::{mpsc, Barrier};
use std::time::{Duration, Instant};

fn fixture(namespace: &str) -> (ClientStableId, LocalRouteAuthority, Vec<ObjectKey>) {
    let authority = ClientStableId::new("shared-read-authority");
    register_local_authority(namespace, &authority, 1024, None);
    let keys = vec![ObjectKey::new("first"), ObjectKey::new("second")];
    for key in &keys {
        let route = ObjectRoute {
            storage_policy: None,
            key: key.clone(),
            namespace: None,
            logical_key: None,
            canonical_key: None,
            sharing_scope: None,
            qos_tier: None,
            version: RouteVersion(1),
            state: RouteState::Active,
            compatibility: CompatibilityDescriptor::default(),
            replicas: vec![ReplicaRoute {
                owner: ClientRuntimeId::new("shared-read-owner", ClientEpoch(1)),
                segment_name: SegmentName::new("segment"),
                allocation_id: Some(1),
                offset: Some(0),
                segment_offset: 0,
                length: 1,
                checksum: None,
                tier: ReplicaTier::Dram,
                priority: 0,
            }],
            cold_backing: None,
            nof_backing: None,
        };
        authority_replace(namespace, &authority, key, Some(&route)).unwrap();
    }
    let local = LocalRouteAuthority::new(namespace, authority.clone());
    (authority, local, keys)
}

fn assert_contains_with_shared_reader(
    namespace: &str,
    authority: &ClientStableId,
    local: &LocalRouteAuthority,
    keys: &[ObjectKey],
) {
    let mesh = route_mesh(namespace);
    let reader = mesh.authorities.get(&authority.0).unwrap();
    let barrier = Arc::new(Barrier::new(5));
    let (tx, rx) = mpsc::channel();
    let handles: Vec<_> = (0..4)
        .map(|index| {
            let barrier = barrier.clone();
            let tx = tx.clone();
            let local = local.clone();
            let mut requested = keys.to_vec();
            let expected = if index % 2 == 0 {
                requested.truncate(1);
                vec![true]
            } else {
                requested.push(ObjectKey::new("missing"));
                vec![true, true, false]
            };
            std::thread::spawn(move || {
                barrier.wait();
                let result = local.contains_routes(&requested);
                tx.send(()).unwrap();
                (result, expected)
            })
        })
        .collect();
    barrier.wait();
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut completed = 0;
    for _ in 0..handles.len() {
        if rx
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .is_err()
        {
            break;
        }
        completed += 1;
    }
    // Release the guard before joining or asserting so a regression cannot deadlock the test.
    drop(reader);
    let results: Vec<_> = handles.into_iter().map(|handle| handle.join()).collect();
    assert_eq!(
        completed, 4,
        "contains_routes blocked behind a shared reader"
    );
    for result in results {
        let (actual, expected) = result.unwrap();
        assert_eq!(actual.unwrap(), expected);
    }
}

#[test]
fn contains_routes_without_suspects_shares_authority_read_lock() {
    let namespace = "contains-shared-read-clean";
    let (authority, local, keys) = fixture(namespace);
    assert_contains_with_shared_reader(namespace, &authority, &local, &keys);
    unregister_local_authority(namespace, &authority);
}

#[test]
fn contains_routes_clears_suspects_before_resuming_shared_reads() {
    let namespace = "contains-shared-read-recovered";
    let (authority, local, keys) = fixture(namespace);
    update_readable_filter(namespace, Some(BTreeSet::new()));
    assert_eq!(local.contains_routes(&keys).unwrap(), vec![false, false]);
    update_readable_filter(namespace, None);
    assert_eq!(local.contains_routes(&keys).unwrap(), vec![true, true]);
    assert_contains_with_shared_reader(namespace, &authority, &local, &keys);
    unregister_local_authority(namespace, &authority);
}
