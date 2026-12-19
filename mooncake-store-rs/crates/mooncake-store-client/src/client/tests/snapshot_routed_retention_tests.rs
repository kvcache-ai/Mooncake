use super::super::{BatchPutItem, BatchPutRouteConflictPolicy};
use super::*;

fn routed_snapshot_client(name: &str) -> StoreClient {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let client = StoreClientBuilder::new(metadata.clone(), name)
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(crate::RouteControlMode::MetadataOnly)
        .transport(Arc::new(TestTransport::new(name)))
        .local_memory(storage_config_with_bytes(4096))
        .routed_writes(
            PlacementPlanner::new(metadata).require_label("storage", "true"),
            1,
        )
        .build(test_future_expiry_ms())
        .unwrap();
    client.register_local_memory().unwrap();
    client
}

fn protect_snapshot(client: &StoreClient) -> ObjectRoute {
    let policy =
        ReplicationPolicy::new().storage_policy(mooncake_store_core::ObjectStoragePolicy {
            with_hard_pin: true,
            group_ids: vec!["snapshot/routed".to_string()],
            data_type: "weight".to_string(),
        });
    client
        .put_with_policy("snapshot", b"original", &policy)
        .unwrap()
}

#[test]
fn routed_batch_preserves_existing_hardpin() {
    let client = routed_snapshot_client("snapshot-hardpin-routed");
    let original = protect_snapshot(&client);
    let result = client.batch_put(&[PutRequest::new("snapshot", b"modified")]);
    assert_eq!(client.get("snapshot").unwrap(), b"original");
    assert_eq!(client.query_route("snapshot").unwrap(), Some(original));
    assert!(matches!(result, Err(StoreError::Conflict(_))));
}

#[test]
fn routed_mixed_batch_keeps_status_order_and_protected_route() {
    let client = routed_snapshot_client("snapshot-hardpin-mixed");
    let original = protect_snapshot(&client);
    client.put("ordinary", b"old").unwrap();
    let requests = [
        PutRequest::new("ordinary", b"updated"),
        PutRequest::new("snapshot", b"modified"),
        PutRequest::new("new", b"created"),
    ];
    let items = requests
        .iter()
        .map(BatchPutItem::from_put_request)
        .collect::<Vec<_>>();
    let statuses = client
        .batch_put_scoped_routed_with_route_conflicts_statuses(
            &items,
            None,
            BatchPutRouteConflictPolicy::Strict,
        )
        .unwrap();
    assert_eq!(statuses.len(), 3);
    assert_eq!(
        statuses[0].as_ref().unwrap().logical_key.as_deref(),
        Some("ordinary")
    );
    assert!(matches!(&statuses[1], Err(StoreError::Conflict(_))));
    assert_eq!(
        statuses[2].as_ref().unwrap().logical_key.as_deref(),
        Some("new")
    );
    assert_eq!(client.get("ordinary").unwrap(), b"updated");
    assert_eq!(client.get("new").unwrap(), b"created");
    assert_eq!(client.get("snapshot").unwrap(), b"original");
    assert_eq!(client.query_route("snapshot").unwrap(), Some(original));
}

#[test]
fn routed_registered_batch_preserves_existing_hardpin() {
    let client = routed_snapshot_client("snapshot-hardpin-registered");
    let original = protect_snapshot(&client);
    let source = *b"modified";
    client
        .register_buffer(source.as_ptr() as *mut c_void, source.len())
        .unwrap();
    let statuses = client.batch_put_from_statuses(&[
        PutFromRequest::new("snapshot", source.as_ptr().cast(), source.len()),
        PutFromRequest::new("new", source.as_ptr().cast(), source.len()),
    ]);
    assert_eq!(statuses.len(), 2);
    assert!(matches!(&statuses[0], Err(StoreError::Conflict(_))));
    assert!(statuses[1].is_ok());
    assert_eq!(client.get("snapshot").unwrap(), b"original");
    assert_eq!(client.query_route("snapshot").unwrap(), Some(original));
    assert_eq!(client.get("new").unwrap(), b"modified");
    client
        .unregister_buffer(source.as_ptr() as *mut c_void, source.len())
        .unwrap();
}

#[test]
fn routed_accept_existing_rejects_unrelated_hardpin() {
    let client = routed_snapshot_client("snapshot-hardpin-accept");
    let original = protect_snapshot(&client);
    let requests = [PutRequest::new("snapshot", b"modified")];
    let items = requests
        .iter()
        .map(BatchPutItem::from_put_request)
        .collect::<Vec<_>>();
    let statuses = client
        .batch_put_scoped_routed_with_route_conflicts_statuses(
            &items,
            None,
            BatchPutRouteConflictPolicy::AcceptExistingActiveRoute,
        )
        .unwrap();
    assert!(matches!(&statuses[0], Err(StoreError::Conflict(_))));
    assert_eq!(client.get("snapshot").unwrap(), b"original");
    assert_eq!(client.query_route("snapshot").unwrap(), Some(original));
}
