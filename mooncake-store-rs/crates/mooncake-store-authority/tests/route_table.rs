use mooncake_store_authority::{
    CasResult, RouteAuthorityPresence, RouteAuthorityRecord, RouteCasRequest, RouteGaugeSnapshot,
    RouteOwnerPage, RouteTable,
};
use mooncake_store_core::{
    ClientEndpointSet, ClientEpoch, ClientLease, ClientLifecycleState, ClientRuntimeId,
    CompatibilityDescriptor, ObjectKey, ObjectRoute, RouteState, RouteVersion,
};

fn proposal(key: &ObjectKey) -> ObjectRoute {
    ObjectRoute {
        key: key.clone(),
        namespace: None,
        logical_key: None,
        canonical_key: None,
        sharing_scope: None,
        qos_tier: None,
        version: RouteVersion(1),
        state: RouteState::Active,
        compatibility: CompatibilityDescriptor::mooncake_v1(),
        replicas: Vec::new(),
        cold_backing: None,
        nof_backing: None,
        storage_policy: None,
    }
}

#[test]
fn route_table_rejects_a_stale_publish_after_delete() {
    let mut table = <dyn RouteTable>::new(<dyn RouteTable>::DEFAULT_DELETE_MARKER_BUDGET_BYTES);
    let key = ObjectKey::new("tenant::key");
    let mut route = proposal(&key);

    assert!(table.compare_and_swap(&key, None, Some(&route)).applied);
    let record: RouteAuthorityRecord = table.get_record(&key);
    assert_eq!(record.route.as_ref(), Some(&route));
    let gauges: &RouteGaugeSnapshot = table.gauge_snapshot();
    assert_eq!(gauges.objects_by_tenant["tenant"], 1);
    let owner = ClientRuntimeId::new("owner", ClientEpoch(1));
    let page: RouteOwnerPage =
        table.list_by_replica_owner_page(&owner, None, RouteOwnerPage::DEFAULT_PAGE_SIZE);
    assert!(page.routes.is_empty());
    let deletion = table.compare_and_swap(&key, Some(route.version), None);
    assert!(deletion.applied);
    assert_eq!(deletion.delete_version, Some(route.version));
    assert!(!table.compare_and_swap(&key, None, Some(&route)).applied);
    assert!(table.get(&key).is_none());
    let presence: Vec<RouteAuthorityPresence> = table.get_presence_many(std::slice::from_ref(&key));
    assert_eq!(
        presence,
        [RouteAuthorityPresence {
            live_version: None,
            delete_version: Some(route.version)
        }]
    );

    route.version = RouteVersion(2);
    assert!(
        table
            .compare_and_swap(&key, deletion.delete_version, Some(&route))
            .applied
    );
    assert_eq!(table.get_record(&key).delete_version, None);
}

#[test]
fn fenced_delete_blocks_delayed_successor_and_allows_recreate() {
    let mut table = <dyn RouteTable>::new(1024);
    let key = ObjectKey::new("fenced");
    let route = proposal(&key);
    assert!(table.compare_and_swap(&key, None, Some(&route)).applied);
    let deleted = <dyn mooncake_store_authority::RouteCas>::delete_with_version_fence(
        &route,
        |expected, next| Ok(table.compare_and_swap(&key, Some(expected), next)),
    )
    .unwrap();
    assert!(deleted.applied);
    assert_eq!(table.delete_marker(&key), Some(RouteVersion(2)));
    let mut stale = route;
    stale.version = RouteVersion(2);
    let conflict = table.compare_and_swap(&key, None, Some(&stale));
    assert!(!conflict.applied);
    stale.version = <dyn mooncake_store_authority::RouteCas>::retry_create_version(
        &conflict,
        None,
        stale.version,
        || panic!("marker supplied"),
    )
    .unwrap();
    assert_eq!(stale.version, RouteVersion(3));
    assert!(table.compare_and_swap(&key, None, Some(&stale)).applied);
}

#[test]
fn only_committed_deletes_reach_retained_peers_and_skip_the_writer() {
    let lease = |id: &str| ClientLease {
        runtime: ClientRuntimeId::new(id, ClientEpoch(1)),
        state: ClientLifecycleState::Active,
        expires_at_ms: u64::MAX,
        compatibility: CompatibilityDescriptor::mooncake_v1(),
        endpoints: ClientEndpointSet::default(),
    };
    let primary = lease("primary");
    let peer = lease("retained");
    let key = ObjectKey::new("mirror");
    let mut tombstone = proposal(&key);
    tombstone.state = RouteState::Tombstone;
    tombstone.version = RouteVersion(2);
    let request = RouteCasRequest {
        key,
        expected: Some(RouteVersion(1)),
        next: Some(tombstone),
    };
    let mut result = CasResult {
        applied: false,
        current: None,
        delete_version: Some(RouteVersion(2)),
        version_floor: None,
    };
    <dyn mooncake_store_authority::RouteCas>::visit_mirrors(
        &request,
        &result,
        &primary.runtime.stable_id,
        &[],
        || panic!("conflict"),
        |_, _| panic!("conflict"),
    );
    result.applied = true;
    let mut updates = Vec::new();
    <dyn mooncake_store_authority::RouteCas>::visit_mirrors(
        &request,
        &result,
        &primary.runtime.stable_id,
        &[],
        || vec![primary.clone(), peer.clone()],
        |target, update| updates.push((target.runtime.clone(), update)),
    );
    assert_eq!(
        updates,
        [(
            peer.runtime,
            RouteCasRequest {
                key: request.key,
                expected: Some(RouteVersion(2)),
                next: None
            }
        )]
    );
}

#[test]
fn create_retry_skips_existing_objects_and_advances_past_delete_markers() {
    let keys = [ObjectKey::new("existing"), ObjectKey::new("removed")];
    let mut requests = keys.each_ref().map(|key| RouteCasRequest {
        key: key.clone(),
        expected: None,
        next: Some(proposal(key)),
    });
    let mut results = [
        Ok(CasResult {
            applied: false,
            current: Some(proposal(&keys[0])),
            delete_version: None,
            version_floor: None,
        }),
        Ok(CasResult {
            applied: false,
            current: None,
            delete_version: Some(RouteVersion(5)),
            version_floor: None,
        }),
    ];
    <dyn mooncake_store_authority::RouteCas>::retry_publications(
        &mut requests,
        &mut results,
        |_| panic!("the delete marker supplies the version"),
        |batch| {
            assert_eq!(batch.len(), 1);
            assert_eq!(batch[0].key, keys[1]);
            assert_eq!(batch[0].expected, None);
            assert_eq!(batch[0].next.as_ref().unwrap().version, RouteVersion(6));
            Ok(vec![Ok(CasResult {
                applied: true,
                current: None,
                delete_version: None,
                version_floor: None,
            })])
        },
    );
    assert!(!results[0].as_ref().unwrap().applied);
    assert!(results[1].as_ref().unwrap().applied);
}
