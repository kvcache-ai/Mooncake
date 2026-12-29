use super::*;

struct WaveBackend {
    inner: LocalDirPersistentStorageBackend,
    rendezvous: Option<Arc<(StdMutex<usize>, Condvar)>>,
    fail_once: AtomicBool,
}

impl PersistentStorageBackend for WaveBackend {
    fn put_object(
        &self,
        backing: &mooncake_store_core::ColdBackingRoute,
        payload: &[u8],
    ) -> mooncake_store_core::Result<mooncake_store_core::ColdBackingRoute> {
        if let Some(gate) = &self.rendezvous {
            let (lock, ready) = &**gate;
            let mut arrived = lock.lock().unwrap();
            *arrived += 1;
            ready.notify_all();
            let (arrived, _) = ready
                .wait_timeout_while(arrived, Duration::from_secs(2), |arrived| *arrived < 2)
                .unwrap();
            if *arrived < 2 {
                return Err(StoreError::Transport("device groups ran serially".into()));
            }
        }
        if self.fail_once.swap(false, Ordering::SeqCst) {
            return Err(StoreError::Transport(
                "injected offload write failure".into(),
            ));
        }
        self.inner.put_object(backing, payload)
    }

    fn get_object(
        &self,
        backing: &mooncake_store_core::ColdBackingRoute,
    ) -> mooncake_store_core::Result<Option<Vec<u8>>> {
        self.inner.get_object(backing)
    }

    fn delete_object(
        &self,
        backing: &mooncake_store_core::ColdBackingRoute,
    ) -> mooncake_store_core::Result<bool> {
        self.inner.delete_object(backing)
    }
    fn put_pending_source(
        &self,
        backing: &mooncake_store_core::ColdBackingRoute,
        payload: &[u8],
    ) -> mooncake_store_core::Result<()> {
        self.inner.put_pending_source(backing, payload)
    }
    fn get_pending_source(
        &self,
        backing: &mooncake_store_core::ColdBackingRoute,
    ) -> mooncake_store_core::Result<Option<Vec<u8>>> {
        self.inner.get_pending_source(backing)
    }
    fn delete_pending_source(
        &self,
        backing: &mooncake_store_core::ColdBackingRoute,
    ) -> mooncake_store_core::Result<bool> {
        self.inner.delete_pending_source(backing)
    }
}

fn wave_client(
    name: &str,
    devices: usize,
    device_limit: usize,
    parallel: bool,
    fail: bool,
) -> StoreClient {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let gate = Arc::new((StdMutex::new(0), Condvar::new()));
    let mut builder = StoreClientBuilder::new(metadata, name)
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(Arc::new(TestTransport::new(&format!("{name}-segment"))))
        .local_memory(storage_config_with_bytes(4096))
        .cold_tier_rate_limits(
            ColdTierRateLimitConfig {
                pressure_offload_boost: device_limit,
                pressure_soft_threshold: usize::MAX - 1,
                pressure_hard_threshold: usize::MAX,
                offload_poll_interval_ms: 60_000,
                ..ColdTierRateLimitConfig::default()
            }
            .offload_runtime_max_in_flight(8)
            .offload_device_max_in_flight(device_limit),
        );
    let mut targets = Vec::new();
    for index in 0..devices {
        let id = format!("{name}-{index}");
        let root = cold_tier_test_root(&id);
        targets.push(ColdTierTargetConfig::directory(
            &id,
            ColdTierKind::Ssd,
            root.clone(),
        ));
        builder = builder.cold_tier_backend_override(
            &id,
            Arc::new(WaveBackend {
                inner: LocalDirPersistentStorageBackend::new_with_root(root),
                rendezvous: parallel.then(|| gate.clone()),
                fail_once: AtomicBool::new(fail && index == 0),
            }),
        );
    }
    let client = builder
        .cold_tier_targets(targets)
        .build(test_future_expiry_ms())
        .unwrap();
    client.register_local_memory().unwrap();
    client
}

fn wave_route(client: &StoreClient, name: &str, device: &str) -> ObjectRoute {
    client.put(name, &[17; 32]).unwrap();
    let route = client.query_route(name).unwrap().unwrap();
    let mut next = route.clone();
    next.version = route.version.next();
    let backing = next
        .cold_backing
        .as_mut()
        .expect("put should publish pending backing");
    backing.cold_tier_id = device.into();
    backing.state = mooncake_store_core::ColdBackingState::PendingOffload;
    assert!(
        client
            .route_ops()
            .compare_and_swap_route(&route.key, Some(route.version), Some(&next))
            .unwrap()
            .applied
    );
    client
        .storage_owner
        .pending_offloads
        .discard_for_debug_evict_all(&next.key);
    client.storage_owner.enqueue_pending_offload(&next);
    next
}

#[test]
fn offload_waves_advance_admission_deferred_in_same_round() {
    let _guard = enable_cold_tier_for_test();
    let client = wave_client("wave-admission", 1, 1, false, false);
    let routes = (0..3)
        .map(|i| wave_route(&client, &format!("admission-{i}"), "wave-admission-0"))
        .collect::<Vec<_>>();
    assert_eq!(
        cold_tier::materialize_pending_offload_routes_bounded(&client.storage_owner, &routes)
            .unwrap(),
        3
    );
    for route in routes {
        assert_eq!(
            client
                .route_ops()
                .load_route(&route.key)
                .unwrap()
                .unwrap()
                .cold_backing
                .unwrap()
                .state,
            mooncake_store_core::ColdBackingState::Materialized
        );
    }
}

#[test]
fn offload_waves_execute_device_groups_concurrently() {
    let _guard = enable_cold_tier_for_test();
    let client = wave_client("wave-parallel", 2, 1, true, false);
    let routes = vec![
        wave_route(&client, "parallel-a", "wave-parallel-0"),
        wave_route(&client, "parallel-b", "wave-parallel-1"),
    ];
    assert_eq!(
        cold_tier::materialize_pending_offload_routes_bounded(&client.storage_owner, &routes)
            .unwrap(),
        2
    );
}

#[test]
fn offload_waves_retry_failed_claim_without_losing_other_device() {
    let _guard = enable_cold_tier_for_test();
    let client = wave_client("wave-error", 2, 1, false, true);
    let routes = vec![
        wave_route(&client, "error-a", "wave-error-0"),
        wave_route(&client, "error-b", "wave-error-1"),
    ];
    assert_eq!(
        cold_tier::materialize_pending_offload_routes_bounded(&client.storage_owner, &routes)
            .unwrap(),
        1
    );
    assert_eq!(
        cold_tier::materialize_pending_offload_routes_bounded(&client.storage_owner, &routes)
            .unwrap(),
        1
    );
    for route in routes {
        assert_eq!(
            client
                .route_ops()
                .load_route(&route.key)
                .unwrap()
                .unwrap()
                .cold_backing
                .unwrap()
                .state,
            mooncake_store_core::ColdBackingState::Materialized
        );
    }
}

#[test]
fn offload_waves_retry_all_claims_after_prepare_lookup_failure() {
    let _guard = enable_cold_tier_for_test();
    let metadata = Arc::new(RecoverableMetadataBackend::new(Arc::new(
        InMemoryMetadataBackend::new(),
    )));
    let root = cold_tier_test_root("wave-prepare-error");
    let client = StoreClientBuilder::new(metadata.clone(), "wave-prepare-error")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(Arc::new(TestTransport::new("wave-prepare-error-segment")))
        .local_memory(storage_config_with_bytes(4096))
        .cold_tier_target(ColdTierTargetConfig::directory(
            "wave-prepare-error-0",
            ColdTierKind::Ssd,
            root,
        ))
        .build(test_future_expiry_ms())
        .unwrap();
    client.register_local_memory().unwrap();
    let routes = (0..3)
        .map(|i| {
            wave_route(
                &client,
                &format!("prepare-error-{i}"),
                "wave-prepare-error-0",
            )
        })
        .collect::<Vec<_>>();
    metadata.fail_route_reads_for(routes[1].key.clone());
    assert!(
        cold_tier::materialize_pending_offload_routes_bounded(&client.storage_owner, &routes)
            .is_err()
    );
    metadata.allow_route_reads_for(&routes[1].key);
    assert_eq!(
        cold_tier::materialize_pending_offload_routes_bounded(&client.storage_owner, &routes)
            .unwrap(),
        3
    );
}

struct LostColdCasReply {
    inner: Arc<dyn RouteDirectory>,
    batch_error: bool,
    delayed: Option<Arc<OnceLock<ObjectRoute>>>,
}

impl RouteDirectory for LostColdCasReply {
    fn get_object_route(
        &self,
        observer: &ClientLease,
        key: &ObjectKey,
    ) -> mooncake_store_core::Result<Option<ObjectRoute>> {
        self.inner.get_object_route(observer, key)
    }

    fn compare_and_swap_object_route(
        &self,
        observer: &ClientLease,
        key: &ObjectKey,
        expected: Option<RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> mooncake_store_core::Result<mooncake_store_core::CasResult> {
        if let (Some(delayed), Some(route)) = (&self.delayed, next) {
            if self
                .inner
                .get_object_route(observer, key)?
                .is_some_and(|r| r.replicas.is_empty())
            {
                delayed.set(route.clone()).unwrap();
                return Err(
                    StoreError::Transport("delayed restore CAS".into()).into_route_cas_unknown()
                );
            }
        }
        let cas = self
            .inner
            .compare_and_swap_object_route(observer, key, expected, next)?;
        assert!(cas.applied);
        Err(StoreError::Transport("lost cold CAS reply".into()).into_route_cas_unknown())
    }

    fn compare_and_swap_object_routes(
        &self,
        observer: &ClientLease,
        requests: &[RouteCasRequest],
    ) -> mooncake_store_core::Result<Vec<mooncake_store_core::Result<mooncake_store_core::CasResult>>>
    {
        let results = requests
            .iter()
            .map(|r| {
                self.compare_and_swap_object_route(observer, &r.key, r.expected, r.next.as_ref())
            })
            .collect::<Vec<_>>();
        if self.batch_error {
            Err(StoreError::Transport("lost cold batch reply".into()).into_route_cas_unknown())
        } else {
            Ok(results)
        }
    }

    fn metadata(&self) -> &dyn MetadataBackend {
        self.inner.metadata()
    }
}

#[test]
fn route_cas_unknown_retains_cold_payload_and_owner_restore_allocation() {
    check_cold_cas_reply(false);
}

#[test]
fn route_cas_unknown_delayed_owner_restore_survives_cleanup() {
    check_cold_cas_reply(true);
}

fn check_cold_cas_reply(delay_restore: bool) {
    let _guard = enable_cold_tier_for_test();
    for batch_error in [false, true] {
        let delayed = delay_restore.then(|| Arc::new(OnceLock::new()));
        let name = format!("cold-unknown-{batch_error}");
        let device = format!("{name}-0");
        let client = wave_client(&name, 1, 1, false, false);
        let route = wave_route(&client, "lost-reply", &device);
        let backend = client
            .storage_owner
            .cold_tier_devices
            .backend_for(route.cold_backing.as_ref().unwrap())
            .unwrap();
        let mut owner = test_storage_owner_state_with_route_directory(
            &client,
            Arc::new(LostColdCasReply {
                inner: client.route_directory.clone(),
                batch_error,
                delayed: delayed.clone(),
            }),
            ColdTierOffloadPriorityConfig::default(),
        );
        let devices = &mut Arc::get_mut(&mut owner).unwrap().cold_tier_devices;
        devices.devices = client.storage_owner.cold_tier_devices.devices.clone();
        *devices.resolver.lock() = ColdTierBackendResolver::from_handles(
            device.clone(),
            BTreeMap::from([(device.clone(), backend.clone())]),
        );

        let result = cold_tier::materialize_pending_offload_routes_bounded(&owner, &[route]);
        assert!(
            matches!(result, Err(StoreError::RouteCasUnknown(_))),
            "{result:?}"
        );
        let mut cold = client.query_route("lost-reply").unwrap().unwrap();
        let backing = cold.cold_backing.as_ref().unwrap();
        assert_eq!(
            backing.state,
            mooncake_store_core::ColdBackingState::Materialized
        );
        assert_eq!(backend.get_object(backing).unwrap(), Some(vec![17; 32]));
        let usage = client
            .metadata
            .get_cold_tier_device(&device)
            .unwrap()
            .unwrap();
        assert_eq!((usage.used_bytes, usage.reserved_bytes), (0, 32));
        assert!(owner.pending_offloads.is_empty());

        let version = cold.version;
        cold.version = version.next();
        cold.replicas.clear();
        assert!(
            client
                .route_ops()
                .compare_and_swap_route(&cold.key, Some(version), Some(&cold))
                .unwrap()
                .applied
        );
        if batch_error {
            let (_, ctx) =
                cold_tier::execute_owner_cold_restore_ssd_phase_staging(&owner, &cold.key).unwrap();
            cold_tier::execute_owner_cold_restore_promote_phase(&owner, &owner.allocator, ctx);
        } else {
            assert!(matches!(
                cold_tier::promote_owned_materialized_route_by_key(&owner, &cold.key),
                Err(StoreError::RouteCasUnknown(_))
            ));
        }
        if let Some(delayed) = delayed {
            let next = delayed.get().unwrap();
            let replica = &next.replicas[0];
            let span = AllocationSpan {
                segment_name: replica.segment_name.clone(),
                offset_bytes: replica.segment_offset,
                length_bytes: replica.length,
            };
            // Expire the restore lease before the delayed CAS reaches the directory.
            if let Some(PendingAllocation::Legacy { deadline_ms }) =
                owner.allocator.lock().pending_allocations.get_mut(&span)
            {
                *deadline_ms = 0;
            }
            client
                .release_stale_local_allocations(&BTreeSet::new())
                .unwrap();
            assert!(
                client
                    .route_ops()
                    .compare_and_swap_route(&cold.key, Some(cold.version), Some(next))
                    .unwrap()
                    .applied
            );
            assert_eq!(client.get("lost-reply").unwrap(), vec![17; 32]);
        }
        let restored = client.query_route("lost-reply").unwrap().unwrap();
        let replica = &restored.replicas[0];
        let span = AllocationSpan {
            segment_name: replica.segment_name.clone(),
            offset_bytes: replica.segment_offset,
            length_bytes: replica.length,
        };
        assert_eq!(
            owner.allocator.lock().allocation_id(&span),
            replica.allocation_id
        );
    }
}
