use super::*;

#[test]
fn orphan_reconcile_retains_offload_pin_until_borrower_drops() {
    let _cold_guard = enable_cold_tier_for_test();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("pinned-orphan-segment"));
    let client = StoreClientBuilder::new(metadata, "pinned-orphan")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::EmbeddedWrh)
        .transport(transport)
        .local_memory(storage_config_with_bytes(128))
        .cold_tier_target(
            ColdTierTargetConfig::directory(
                "pinned-orphan",
                ColdTierKind::Ssd,
                cold_tier_test_root("pinned-orphan"),
            )
            .extent_store_engine(),
        )
        .build(test_future_expiry_ms())
        .expect("client should build");
    client
        .register_local_memory()
        .expect("memory should register");
    let payload = vec![0x5au8; 128];
    client
        .put("pinned-orphan", &payload)
        .expect("put should publish");
    let route = client
        .query_route("pinned-orphan")
        .expect("route should query")
        .expect("route should exist");
    client.storage_owner.track_route(&route);
    wait_for_storage_clock_route(&client, &route, false);
    let replica = route
        .replicas
        .iter()
        .find(|replica| replica.owner == *client.runtime_id())
        .expect("route should contain the local allocation");
    let identity = AllocationIdentity {
        segment_name: replica.segment_name.clone(),
        offset_bytes: replica.segment_offset,
        length_bytes: replica.length,
        allocation_id: replica
            .allocation_id
            .expect("allocation should have a generation"),
    };
    let entry = client
        .storage_owner
        .pending_offloads
        .claim(&route.key, route.version)
        .expect("offload should be claimable");
    let prepared = client
        .storage_owner
        .prepare_pending_offload_entries(vec![entry])
        .expect("offload should prepare");
    assert_eq!(prepared.len(), 1);
    assert!(client.allocator.lock().allocation_is_pinned(&identity));

    // Model an authoritative delete whose owner notification has not arrived.
    let cas = client
        .route_directory
        .compare_and_swap_object_route(&client.lease, &route.key, Some(route.version), None)
        .expect("authoritative delete should succeed");
    assert!(cas.applied);
    client.storage_owner.hot_replicas.remove_key(&route.key);
    let deadline = Instant::now() + Duration::from_secs(2);
    let reconciled = loop {
        let reconciled = client
            .storage_owner
            .reconcile_stale_clock_candidates(None, true)
            .expect("reconciliation while pinned should succeed");
        if reconciled != 0 || Instant::now() >= deadline {
            break reconciled;
        }
        // Honor the production reconciliation cadence while the borrower remains pinned.
        sleep(Duration::from_millis(20));
    };
    assert_eq!(reconciled, 1);
    assert_eq!(
        client.allocator.lock().allocation_pins[&identity]
            .deferred_release_owner
            .as_ref(),
        Some(client.runtime_id())
    );
    assert_eq!(client.allocator.lock().usage_bytes().0, 128);
    assert!(client
        .allocator
        .lock()
        .reserve_any(client.runtime_id(), 128)
        .is_err());
    assert_eq!(prepared[0].payload.as_slice(), payload);

    drop(prepared);
    assert!(!client.allocator.lock().allocation_is_pinned(&identity));
    assert_eq!(client.allocator.lock().usage_bytes().0, 0);
    assert!(client
        .query_route("pinned-orphan")
        .expect("deleted route should remain queryable as absent")
        .is_none());
    assert_eq!(client.allocator.lock().usage_bytes().0, 0);
    let reused = client
        .allocator
        .lock()
        .reserve_any(client.runtime_id(), 128)
        .expect("unborrowed orphan should be reusable");
    assert_eq!(reused.offset_bytes, identity.offset_bytes);
    assert_ne!(reused.allocation_id, identity.allocation_id);
}

#[test]
fn reconcile_does_not_recount_release_deferred_by_offload_pin() {
    let _cold_guard = enable_cold_tier_for_test();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("pinned-recount-segment"));
    let client = StoreClientBuilder::new(metadata, "pinned-recount")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::EmbeddedWrh)
        .transport(transport)
        .local_memory(storage_config_with_bytes(128))
        .cold_tier_target(
            ColdTierTargetConfig::directory(
                "pinned-recount",
                ColdTierKind::Ssd,
                cold_tier_test_root("pinned-recount"),
            )
            .extent_store_engine(),
        )
        .build(test_future_expiry_ms())
        .expect("client should build");
    client
        .register_local_memory()
        .expect("memory should register");
    let payload = vec![0x3cu8; 128];
    client
        .put("pinned-recount", &payload)
        .expect("put should publish");
    let route = client
        .query_route("pinned-recount")
        .expect("route should query")
        .expect("route should exist");
    client.storage_owner.track_route(&route);
    wait_for_storage_clock_route(&client, &route, false);
    let replica = route
        .replicas
        .iter()
        .find(|replica| replica.owner == *client.runtime_id())
        .expect("route should contain the local allocation");
    let identity = AllocationIdentity {
        segment_name: replica.segment_name.clone(),
        offset_bytes: replica.segment_offset,
        length_bytes: replica.length,
        allocation_id: replica
            .allocation_id
            .expect("allocation should have a generation"),
    };
    let entry = client
        .storage_owner
        .pending_offloads
        .claim(&route.key, route.version)
        .expect("offload should be claimable");
    let prepared = client
        .storage_owner
        .prepare_pending_offload_entries(vec![entry])
        .expect("offload should prepare");
    assert_eq!(prepared.len(), 1);
    assert!(client.allocator.lock().allocation_is_pinned(&identity));

    let cas = client
        .route_directory
        .compare_and_swap_object_route(&client.lease, &route.key, Some(route.version), None)
        .expect("authoritative delete should succeed");
    assert!(cas.applied);
    client.storage_owner.hot_replicas.remove_key(&route.key);

    let reconcile_now = || {
        // Clear the cadence gate so every call runs a full pass.
        client
            .storage_owner
            .stale_candidate_reconcile_completed_at_ms
            .store(0, std::sync::atomic::Ordering::Relaxed);
        let released = client
            .storage_owner
            .reconcile_stale_clock_candidates(None, false)
            .expect("reconciliation while pinned should succeed");
        assert_ne!(
            client
                .storage_owner
                .stale_candidate_reconcile_completed_at_ms
                .load(std::sync::atomic::Ordering::Relaxed),
            0,
            "reconciliation pass should have run"
        );
        released
    };
    assert_eq!(reconcile_now(), 1, "first release should be counted");
    assert_eq!(
        client.allocator.lock().allocation_pins[&identity]
            .deferred_release_owner
            .as_ref(),
        Some(client.runtime_id())
    );

    // The pinned allocation is still in the allocator, so the next pass
    // confirms it again. That duplicate release must not count as progress.
    assert_eq!(reconcile_now(), 0, "deferred release was counted twice");
    assert!(client.allocator.lock().allocation_is_pinned(&identity));
    assert_eq!(client.allocator.lock().usage_bytes().0, 128);
    assert!(client.storage_owner.pending_evictions.lock().is_empty());

    drop(prepared);
    assert!(!client.allocator.lock().allocation_is_pinned(&identity));
    assert_eq!(client.allocator.lock().usage_bytes().0, 0);
}

fn unpin_during_clock_confirmation(name: &str, capacity: usize) -> Result<(StoreClient, u64)> {
    let metadata = Arc::new(CountingMetadataBackend::new(Arc::new(
        InMemoryMetadataBackend::new(),
    )));
    let client = StoreClientBuilder::new(metadata.clone(), name)
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(Arc::new(TestTransport::new(name)))
        .local_memory(storage_config_with_bytes(capacity))
        .build(test_future_expiry_ms())?;
    client.register_local_memory()?;
    let route = client.put("victim", &[1; 64])?;
    wait_for_storage_clock_route(&client, &route, false);
    let replica = &route.replicas[0];
    let identity = AllocationIdentity {
        segment_name: replica.segment_name.clone(),
        offset_bytes: replica.segment_offset,
        length_bytes: replica.length,
        allocation_id: replica.allocation_id.unwrap(),
    };
    client.allocator.lock().pin_allocation(&identity)?;
    assert_eq!(client.debug_evict_all()?.evicted, 1);
    assert_eq!(client.allocator.lock().usage_bytes().0, 64);
    client.storage_owner.sync_route(&route);

    // MetadataOnly reads the stale key first to select a victim, then again
    // to confirm absence. Drop the pin only once the token is in flight.
    let owner = Arc::downgrade(&client.storage_owner);
    let backend = Arc::downgrade(&metadata);
    *metadata.before_route_read.lock() = Some((
        route.key.clone(),
        Box::new(move || {
            *backend.upgrade().unwrap().before_route_read.lock() = Some((
                route.key,
                Box::new(move || {
                    let owner = owner.upgrade().unwrap();
                    assert!(owner.pending_evictions.lock()[&identity].confirmation_in_progress);
                    owner.allocator.lock().unpin_allocation(&identity).unwrap();
                }),
            ));
        }),
    ));
    Ok((client, replica.segment_offset))
}

#[test]
fn eviction_retries_reservation_after_last_pin_drops() -> Result<()> {
    let (client, freed_offset) = unpin_during_clock_confirmation("reserve-after-unpin", 64)?;
    let reserved = client.reserve_segment_allocation(client.runtime_id(), None, 64, true)?;
    assert_eq!(reserved.offset_bytes, freed_offset);
    assert!(client.storage_owner.pending_evictions.lock().is_empty());
    Ok(())
}

#[test]
fn eviction_reuses_unpinned_space_before_evicting_another_key() -> Result<()> {
    let (client, freed_offset) = unpin_during_clock_confirmation("keep-after-unpin", 128)?;
    let keep = client.put("keep", &[2; 64])?;
    wait_for_storage_clock_route(&client, &keep, false);
    assert_eq!(client.allocator.lock().usage_bytes().0, 128);

    let new = client.put("new", &[3; 64])?;
    assert_eq!(client.query_route("keep")?, Some(keep));
    assert_eq!(new.replicas[0].segment_offset, freed_offset);
    assert_eq!(client.allocator.lock().usage_bytes().0, 128);
    Ok(())
}

fn pending_eviction_after_lost_cas_reply(
    name: &str,
) -> Result<(StoreClient, Arc<StorageOwnerState>, AllocationIdentity)> {
    let client = StoreClientBuilder::new(Arc::new(InMemoryMetadataBackend::new()), name)
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(Arc::new(TestTransport::new(name)))
        .local_memory(storage_config_with_bytes(32))
        .build(test_future_expiry_ms())?;
    client.register_local_memory()?;
    let route = client.put("victim", &[1; 16])?;
    let owner = test_storage_owner_state_with_route_directory(
        &client,
        Arc::new(ApplyThenFailRouteDirectory {
            inner: client.route_directory.clone(),
            fail_once: AtomicBool::new(true),
            confirmation_fails: AtomicBool::new(false),
        }),
        ColdTierOffloadPriorityConfig::default(),
    );
    owner.track_route(&route);
    assert!(!owner.evict_one_blocking(None)?);
    assert!(client.query_route("victim")?.is_none());
    assert_eq!(owner.allocator.lock().usage_bytes().0, 16);
    let identity = {
        let mut pending = owner.pending_evictions.lock();
        assert_eq!(pending.len(), 1);
        let entry = pending.values_mut().next().unwrap();
        assert_eq!(entry.phase, PendingEvictionPhase::PendingConfirmation);
        entry.next_attempt_at_ms = 0;
        entry.token.identity.clone()
    };
    Ok((client, owner, identity))
}

#[test]
fn eviction_claim_survives_lost_cas_reply_until_commit_finishes() -> Result<()> {
    let (_client, owner, _) = pending_eviction_after_lost_cas_reply("cas-concurrent-commit")?;
    std::thread::scope(|scope| -> Result<()> {
        // Stop the first worker after local release but before CLOCK and token removal.
        let clock = owner.hot_replicas.clock.lock();
        let first = scope.spawn(|| owner.process_pending_evictions(1));
        let deadline = Instant::now() + Duration::from_secs(2);
        while !owner
            .allocator
            .try_lock()
            .is_some_and(|a| a.usage_bytes().0 == 0)
        {
            assert!(
                Instant::now() < deadline,
                "first worker did not release the span"
            );
            std::thread::yield_now();
        }

        // A competing pass must skip this token without waiting for CLOCK.
        let second = scope.spawn(|| owner.process_pending_evictions(1));
        let deadline = Instant::now() + Duration::from_secs(2);
        while !second.is_finished() && Instant::now() < deadline {
            std::thread::yield_now();
        }
        let skipped = second.is_finished();
        drop(clock);
        let counts = (first.join().unwrap()?, second.join().unwrap()?);
        assert_eq!(counts, (1, 0), "one applied CAS must count exactly once");
        assert!(skipped, "competing worker waited for CLOCK");
        Ok(())
    })?;
    assert!(owner.pending_evictions.lock().is_empty());
    assert_eq!(owner.process_pending_evictions(1)?, 0);
    Ok(())
}

#[test]
fn eviction_claim_is_released_when_a_reader_defers_commit() -> Result<()> {
    let (_client, owner, identity) = pending_eviction_after_lost_cas_reply("cas-deferred-commit")?;
    owner
        .read_pin_registry
        .pin(&identity.segment_name, identity.offset_bytes);
    let before = now_ms();
    assert_eq!(owner.process_pending_evictions(1)?, 0);
    assert_eq!(owner.allocator.lock().usage_bytes().0, 16);
    {
        let mut pending = owner.pending_evictions.lock();
        let entry = pending.get_mut(&identity).unwrap();
        assert_eq!(entry.phase, PendingEvictionPhase::ReadyToCommit);
        assert!(!entry.confirmation_in_progress);
        assert!(entry.next_attempt_at_ms > before);
        entry.next_attempt_at_ms = 0;
    }

    owner
        .read_pin_registry
        .unpin(&identity.segment_name, identity.offset_bytes);
    assert_eq!(owner.process_pending_evictions(1)?, 1);
    assert_eq!(owner.process_pending_evictions(1)?, 0);
    assert!(owner.pending_evictions.lock().is_empty());
    assert_eq!(owner.allocator.lock().usage_bytes().0, 0);
    Ok(())
}
