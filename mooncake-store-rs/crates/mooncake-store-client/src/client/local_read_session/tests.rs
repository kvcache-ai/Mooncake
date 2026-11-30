use super::super::{
    now_ms, AllocationSpan, ClientLifecycleState, LocalMemoryConfig, MooncakeCompatibilityFacade,
    ObjectRef, ObjectRoute, StoreClient, StoreClientBuilder,
};
use mooncake_store_core::StoreError;
use mooncake_store_rs_metadata::InMemoryMetadataBackend;
use mooncake_store_test_utils::transport::TestTransport;
use std::sync::Arc;
use std::time::{Duration, Instant};

const KEY: &str = "two-layers";
const TTL: Duration = Duration::from_secs(30);

fn local_client(name: &str, storage_bytes: usize) -> StoreClient {
    let client = StoreClientBuilder::new(Arc::new(InMemoryMetadataBackend::new()), name)
        .state(ClientLifecycleState::Active)
        .transport(Arc::new(TestTransport::new(name)))
        .local_memory(
            LocalMemoryConfig::new()
                .numa_aware(false)
                .storage_bytes(storage_bytes)
                .scratch_bytes(4096)
                .alignment(1)
                .reclaim_grace_ms(0)
                .eviction_poll_interval(Duration::ZERO),
        )
        .build(now_ms().saturating_add(30_000))
        .expect("build local client");
    client
        .register_local_memory()
        .expect("register local memory");
    client
}

fn allocation(route: &ObjectRoute) -> (AllocationSpan, u64) {
    let replica = route.replicas.first().expect("local replica");
    (
        AllocationSpan {
            segment_name: replica.segment_name.clone(),
            offset_bytes: replica.segment_offset,
            length_bytes: replica.length,
        },
        replica.allocation_id.expect("allocation generation"),
    )
}

fn assert_allocation(client: &StoreClient, span: &AllocationSpan, allocation_id: Option<u64>) {
    assert_eq!(
        client
            .allocator
            .lock()
            .allocation_identity(span)
            .map(|identity| identity.allocation_id),
        allocation_id
    );
}

#[test]
fn end_keeps_the_source_until_all_admitted_reads_finish() {
    let client = local_client("local-read-session-end", 64);
    let original = client.put(KEY, b"old0old1").expect("publish original");
    let (span, original_id) = allocation(&original);
    let session = client
        .start_local_read_session(&ObjectRef::new(KEY), TTL)
        .expect("start session");
    let first = session.borrow().expect("admit first read");
    let second = session.borrow().expect("admit second read");

    client.put(KEY, b"new0new1").expect("publish replacement");
    client
        .storage_owner
        .process_pending_deletes(1)
        .expect("process old allocation release");

    session.end();
    session.end();
    assert!(matches!(session.borrow(), Err(StoreError::InvalidState(_))));
    assert!(matches!(
        session.renew(TTL),
        Err(StoreError::InvalidState(_))
    ));
    assert_allocation(&client, &span, Some(original_id));

    let mut layer = [0; 4];
    assert_eq!(
        first
            .copy_range_into(0, &mut layer)
            .expect("read first layer"),
        4
    );
    assert_eq!(&layer, b"old0");
    drop(first);
    assert_allocation(&client, &span, Some(original_id));

    assert_eq!(
        second
            .copy_range_into(4, &mut layer)
            .expect("read second layer"),
        4
    );
    assert_eq!(&layer, b"old1");
    drop(second);
    assert_allocation(&client, &span, None);
    assert_eq!(client.get(KEY).expect("read replacement"), b"new0new1");
}

#[test]
fn active_session_renews_its_original_pin_after_same_key_replacement() {
    let client = local_client("local-read-session-active-renew", 64);
    let original = client.put(KEY, b"old0old1").expect("publish original");
    let (span, original_id) = allocation(&original);
    let session = client
        .start_local_read_session(&ObjectRef::new(KEY), TTL)
        .expect("start session");
    let old_deadline_bound = Instant::now() + TTL;

    let replacement = client.put(KEY, b"new0new1").expect("publish replacement");
    assert_ne!(allocation(&replacement).1, original_id);
    client
        .storage_owner
        .process_pending_deletes(1)
        .expect("process old allocation release");

    session
        .renew(TTL * 2)
        .expect("renew original pinned allocation");
    assert!(!session.expire_if_due(old_deadline_bound));
    let mut layer = [0; 4];
    session
        .borrow()
        .expect("admit read after renewal")
        .copy_range_into(4, &mut layer)
        .expect("read original layer");
    assert_eq!(&layer, b"old1");
    assert_eq!(client.get(KEY).expect("read current route"), b"new0new1");

    session.end();
    assert_allocation(&client, &span, None);
}

#[test]
fn expired_session_renews_the_original_pin_still_held_by_a_read() {
    let client = local_client("local-read-session-borrowed-renew", 64);
    let original = client.put(KEY, b"old0old1").expect("publish original");
    let (span, original_id) = allocation(&original);
    let session = client
        .start_local_read_session(&ObjectRef::new(KEY), TTL)
        .expect("start session");
    let old_read = session.borrow().expect("admit old read");
    assert!(session.expire_if_due(Instant::now() + TTL));
    assert!(session.borrow().is_err());

    let replacement = client.put(KEY, b"new0new1").expect("publish replacement");
    assert_ne!(allocation(&replacement).1, original_id);
    client
        .storage_owner
        .process_pending_deletes(1)
        .expect("process old allocation release");
    assert_allocation(&client, &span, Some(original_id));

    session
        .renew(TTL)
        .expect("renew original allocation from read pin");
    drop(old_read);
    assert_allocation(&client, &span, Some(original_id));

    let renewed_read = session.borrow().expect("admit renewed read");
    session.end();
    assert_allocation(&client, &span, Some(original_id));
    let mut layer = [0; 4];
    renewed_read
        .copy_range_into(4, &mut layer)
        .expect("read original layer after renewal");
    assert_eq!(&layer, b"old1");
    drop(renewed_read);
    assert_allocation(&client, &span, None);
    assert_eq!(client.get(KEY).expect("read current route"), b"new0new1");
}

#[test]
fn expired_session_rejects_renewal_after_original_allocation_is_reclaimed() {
    let client = local_client("local-read-session-wrong-generation", 64);
    let original = client.put(KEY, b"old0old1").expect("publish original");
    let (span, original_id) = allocation(&original);
    let session = client
        .start_local_read_session(&ObjectRef::new(KEY), TTL)
        .expect("start session");
    assert!(session.expire_if_due(Instant::now() + TTL));

    let replacement = client.put(KEY, b"new0new1").expect("publish replacement");
    assert_ne!(allocation(&replacement).1, original_id);
    client
        .storage_owner
        .process_pending_deletes(1)
        .expect("process old allocation release");
    assert_allocation(&client, &span, None);
    assert!(matches!(session.renew(TTL), Err(StoreError::Conflict(_))));
    assert!(session.borrow().is_err());

    let new_session = client
        .start_local_read_session(&ObjectRef::new(KEY), TTL)
        .expect("start separate session for replacement");
    let mut layer = [0; 4];
    new_session
        .borrow()
        .expect("admit new read")
        .copy_range_into(4, &mut layer)
        .expect("new layer");
    assert_eq!(&layer, b"new1");
}

#[test]
fn expired_session_rejects_a_reused_slot_after_delete_and_recreate() {
    let client = local_client("local-read-session-reused-slot", 8);
    let original = client.put(KEY, b"old0old1").expect("publish original");
    let (span, original_id) = allocation(&original);
    let session = client
        .start_local_read_session(&ObjectRef::new(KEY), TTL)
        .expect("start session");
    assert!(session.expire_if_due(Instant::now() + TTL));

    client.remove(KEY, true).expect("remove original");
    client
        .storage_owner
        .process_pending_deletes(1)
        .expect("process old allocation release");
    assert_allocation(&client, &span, None);
    let replacement = client.put(KEY, b"new0new1").expect("recreate same key");
    let (replacement_span, replacement_id) = allocation(&replacement);
    assert_eq!(replacement_span, span, "the only slot must be reused");
    assert_ne!(replacement_id, original_id);

    assert!(matches!(session.renew(TTL), Err(StoreError::Conflict(_))));
    assert!(session.borrow().is_err());
    assert_eq!(client.get(KEY).expect("read replacement"), b"new0new1");
}

#[test]
fn expired_session_can_repin_the_original_generation() {
    let client = local_client("local-read-session-renew", 64);
    let original = client.put(KEY, b"old0old1").expect("publish original");
    let (span, original_id) = allocation(&original);
    let session = client
        .start_local_read_session(&ObjectRef::new(KEY), TTL)
        .expect("start session");
    assert!(session.expire_if_due(Instant::now() + TTL));
    assert!(session.borrow().is_err());
    session
        .renew(TTL)
        .expect("renew against original allocation");
    let renewed_read = session.borrow().expect("admit renewed read");

    client.put(KEY, b"new0new1").expect("publish replacement");
    client
        .storage_owner
        .process_pending_deletes(1)
        .expect("process old allocation release");
    session.end();
    assert_allocation(&client, &span, Some(original_id));

    let mut layer = [0; 4];
    renewed_read
        .copy_range_into(4, &mut layer)
        .expect("read original from renewed session");
    assert_eq!(&layer, b"old1");
    drop(renewed_read);
    assert_allocation(&client, &span, None);
}
