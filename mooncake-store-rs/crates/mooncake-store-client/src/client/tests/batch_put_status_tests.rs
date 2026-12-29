use super::*;

fn routed_status_writer(
    metadata: Arc<dyn MetadataBackend>,
    name: &str,
) -> (StoreClient, StoreClient, Arc<TestTransport>) {
    let storage_transport = Arc::new(TestTransport::new(&format!("{name}-storage-segment")));
    let writer_transport = Arc::new(storage_transport.peer(&format!("{name}-writer-segment")));
    let storage = StoreClientBuilder::new(metadata.clone(), format!("{name}-storage"))
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(storage_transport)
        .local_memory(storage_config_with_bytes(256 * 1024))
        .build(test_future_expiry_ms())
        .expect("storage should build");
    storage
        .register_local_memory()
        .expect("storage should register");
    let writer = StoreClientBuilder::new(metadata.clone(), name)
        .state(ClientLifecycleState::Active)
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport.clone())
        .local_memory(storage_config_with_bytes(0).scratch_bytes(64 * 1024))
        .routed_writes(
            PlacementPlanner::new(metadata).require_label("storage", "true"),
            1,
        )
        .build(test_future_expiry_ms())
        .expect("writer should build");
    writer
        .register_local_memory()
        .expect("writer should register");
    wait_for_membership_convergence(&[&storage, &writer]);
    (storage, writer, writer_transport)
}

#[test]
fn routed_batch_statuses_preserve_mixed_publish_results_without_replay() {
    let metadata = Arc::new(NoHotPathMetadataBackend::new(Arc::new(
        InMemoryMetadataBackend::new(),
    )));
    let (_storage, mut writer, transport) = routed_status_writer(metadata, "mixed-status");
    let directory = Arc::new(CountingRouteDirectory::new(writer.route_directory.clone()));
    writer.route_directory = directory.clone();
    let first_value = vec![1u8; 4096];
    let mut batch_value = vec![2u8; 4096];
    writer
        .register_buffer(batch_value.as_mut_ptr().cast(), batch_value.len())
        .expect("batch source should register");

    for registered in [false, true] {
        for fresh_first in [false, true] {
            let keys = (0..6)
                .map(|index| format!("mixed-{registered}-{fresh_first}-{index}"))
                .collect::<Vec<_>>();
            for key in &keys[..3] {
                writer
                    .put(key, &first_value)
                    .expect("initial put should succeed");
            }
            let mut ordered_keys = keys.iter().collect::<Vec<_>>();
            if fresh_first {
                ordered_keys.rotate_left(3);
            }
            let cas_before = directory.batch_cas_calls();
            let reads_before = directory.full_reads() + directory.bounded_reads();
            let transfers_before = transport.submitted_batch_bytes().len();
            let statuses = writer.batch_put_from_statuses(
                &ordered_keys
                    .iter()
                    .map(|key| {
                        PutFromRequest::new(key, batch_value.as_ptr().cast(), batch_value.len())
                    })
                    .collect::<Vec<_>>(),
            );
            assert_eq!(statuses.len(), 6);
            for (index, status) in statuses.iter().enumerate() {
                let existing = (index < 3) != fresh_first;
                if existing {
                    assert!(
                        matches!(status, Err(StoreError::Conflict(_))),
                        "existing routes should report create-only conflicts: {statuses:?}"
                    );
                } else {
                    assert!(status.is_ok(), "{statuses:?}");
                }
            }
            assert_eq!(directory.batch_cas_calls() - cas_before, 1);
            assert_eq!(directory.max_cas_batch_size(), 6);
            assert_eq!(
                directory.full_reads() + directory.bounded_reads() - reads_before,
                0
            );
            assert_eq!(
                &transport.submitted_batch_bytes()[transfers_before..],
                &[6 * 4096]
            );
            for (index, key) in keys.iter().enumerate() {
                let expected = if index < 3 {
                    &first_value
                } else {
                    &batch_value
                };
                assert_eq!(
                    &writer.get(key).expect("written key should be readable"),
                    expected
                );
            }
        }
    }
    writer
        .unregister_buffer(batch_value.as_mut_ptr().cast(), batch_value.len())
        .expect("batch source should unregister");
}

#[test]
fn routed_duplicate_cannot_evict_its_only_replica() {
    for remote in [false, true] {
        let (storage, writer) = pressure_clients(12);
        let client = if remote { &writer } else { &storage };
        let initial = client.put("existing", b"original").unwrap();
        wait_for_storage_clock_route(&storage, &initial, false);

        // Either payload fits alone. The duplicate would have to evict its
        // own route to fit a second allocation before the create CAS.
        let items = [PutRequest::new("existing", b"replaced")];
        let result = client.batch_put(&items);
        assert!(matches!(result, Err(StoreError::Conflict(_))), "{result:?}");
        let statuses = registered_batch_statuses(client, &items);
        assert!(
            matches!(statuses[0], Err(StoreError::Conflict(_))),
            "{statuses:?}"
        );
        assert_eq!(client.query_route("existing").unwrap(), Some(initial));
        assert_eq!(client.get("existing").unwrap(), b"original");
    }
}

#[test]
fn split_batch_keeps_sibling_keys_protected_during_eviction() {
    let (storage, writer) = pressure_clients(12);
    let initial = writer.put("existing", b"original").unwrap();
    wait_for_storage_clock_route(&storage, &initial, false);

    // Neither write can reserve space. The fresh key must not evict its
    // sibling when the client retries the two items separately.
    let statuses = writer.batch_put_statuses(&[
        PutRequest::new("fresh", b"new-data"),
        PutRequest::new("existing", b"replaced"),
    ]);
    assert!(statuses[0].is_err(), "{statuses:?}");
    assert!(
        matches!(statuses[1], Err(StoreError::Conflict(_))),
        "{statuses:?}"
    );
    assert_eq!(writer.query_route("existing").unwrap(), Some(initial));
    assert_eq!(writer.get("existing").unwrap(), b"original");
    assert!(!writer.is_exist("fresh").unwrap());
}

#[test]
fn mixed_batch_evicts_only_unrelated_keys_on_a_specific_segment() {
    let (storage, writer) = pressure_clients(24);
    let initial = writer.put("existing", b"original").unwrap();
    wait_for_storage_clock_route(&storage, &initial, false);
    for key in ["victim-a", "victim-b"] {
        let route = writer.put(key, b"evict-me").unwrap();
        wait_for_storage_clock_route(&storage, &route, false);
    }
    let policy =
        ReplicationPolicy::new().preferred_segment(initial.replicas[0].segment_name.0.clone());
    let statuses = registered_batch_statuses(
        &writer,
        &[
            PutRequest::new("fresh", b"new-data").replication(policy.clone()),
            PutRequest::new("existing", b"replaced").replication(policy),
        ],
    );
    assert!(statuses[0].is_ok(), "{statuses:?}");
    assert!(
        matches!(statuses[1], Err(StoreError::Conflict(_))),
        "{statuses:?}"
    );
    assert_eq!(writer.query_route("existing").unwrap(), Some(initial));
    assert_eq!(writer.get("existing").unwrap(), b"original");
    assert_eq!(writer.get("fresh").unwrap(), b"new-data");
}

fn pressure_clients(capacity: usize) -> (StoreClient, StoreClient) {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("pressure-storage-segment"));
    let peer = Arc::new(transport.peer("pressure-writer-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");
    let build = |name: &str, transport: Arc<TestTransport>, bytes| {
        let client = StoreClientBuilder::new(metadata.clone(), name)
            .state(ClientLifecycleState::Active)
            .label("storage", if bytes == 0 { "false" } else { "true" })
            .live_client_sync_interval(fast_live_client_sync_interval())
            .local_memory(storage_config_with_bytes(bytes))
            .transport(transport)
            .routed_writes(planner.clone(), 1)
            .build(test_future_expiry_ms())
            .unwrap();
        client.register_local_memory().unwrap();
        client
    };
    let storage = build("pressure-storage", transport, capacity);
    let writer = build("pressure-writer", peer, 0);
    wait_for_membership_convergence(&[&storage, &writer]);
    (storage, writer)
}

#[test]
fn routed_batch_statuses_quota_prefilters_existing_items_without_splitting() {
    let inner = Arc::new(InMemoryMetadataBackend::new());
    let scope = TenantPolicyScope::new("default", None::<String>, None::<String>);
    inner
        .put_tenant_policy(
            &TenantPolicy {
                scope,
                spec: TenantPolicySpec {
                    quota: Some(TenantQuotaPolicy {
                        max_bytes: Some(1 << 20),
                        max_objects: Some(1024),
                    }),
                    ..TenantPolicySpec::default()
                },
                version: 1,
                updated_at_ms: 10,
                updated_by: "test".to_string(),
            },
            None,
        )
        .expect("quota policy should store");
    let (_storage, mut writer, transport) = routed_status_writer(inner, "quota-prefilter");
    writer
        .put("existing", b"old")
        .expect("initial put should succeed");
    let directory = Arc::new(CountingRouteDirectory::new(writer.route_directory.clone()));
    writer.route_directory = directory.clone();

    let reads_before = directory.full_reads() + directory.bounded_reads();
    let transfers_before = transport.submitted_batch_bytes().len();
    let statuses = registered_batch_statuses(
        &writer,
        &[
            PutRequest::new("existing", b"replacement"),
            PutRequest::new("new-a", b"alpha"),
            PutRequest::new("new-b", b"bravo"),
        ],
    );

    assert!(matches!(statuses[0], Err(StoreError::Conflict(_))));
    assert!(statuses[1].is_ok(), "{statuses:?}");
    assert!(statuses[2].is_ok(), "{statuses:?}");
    assert_eq!(
        directory.full_reads() + directory.bounded_reads() - reads_before,
        1,
        "quota batch should preload routes once"
    );
    assert_eq!(directory.batch_cas_calls(), 1);
    assert_eq!(directory.max_cas_batch_size(), 2);
    assert_eq!(
        &transport.submitted_batch_bytes()[transfers_before..],
        &[10]
    );
    assert_eq!(
        writer.get("existing").expect("existing value should read"),
        b"old"
    );
    assert_eq!(writer.get("new-a").expect("new-a should read"), b"alpha");
    assert_eq!(writer.get("new-b").expect("new-b should read"), b"bravo");

    let aggregate = writer.batch_put(&[
        PutRequest::new("aggregate-new", b"new"),
        PutRequest::new("existing", b"replacement"),
    ]);
    assert!(matches!(aggregate, Err(StoreError::Conflict(_))));
    assert!(!writer.is_exist("aggregate-new").unwrap());
}

#[test]
fn serial_and_multi_buffer_batches_keep_existing_and_new_siblings_under_pressure() {
    for multi in [false, true] {
        let metadata = Arc::new(InMemoryMetadataBackend::new());
        let client = StoreClientBuilder::new(metadata, "serial-pressure")
            .state(ClientLifecycleState::Active)
            .label("storage", "true")
            .transport(Arc::new(TestTransport::new("serial-pressure-seg")))
            .local_memory(storage_config_with_bytes(12))
            .build(test_future_expiry_ms())
            .unwrap();
        client.register_local_memory().unwrap();
        let initial = client.put("existing", b"original").unwrap();
        wait_for_storage_clock_route(&client, &initial, false);
        let write = |first: &str, second: &str| {
            if multi {
                let parts = [b"orig".as_slice(), b"inal".as_slice()];
                client.batch_put_from_multi_buffers_statuses(&[
                    crate::MultiBufferPutRequest::new(first, &parts),
                    crate::MultiBufferPutRequest::new(second, &parts),
                ])
            } else {
                client.batch_put_statuses(&[
                    PutRequest::new(first, b"original"),
                    PutRequest::new(second, b"original"),
                ])
            }
        };
        let results = write("fresh", "existing");
        assert!(results[0].is_err(), "{results:?}");
        assert!(
            matches!(results[1], Err(StoreError::Conflict(_))),
            "{results:?}"
        );
        assert_eq!(client.query_route("existing").unwrap(), Some(initial));
        client.remove("existing", true).unwrap();
        let results = write("first", "second");
        assert!(results[0].is_ok() && results[1].is_err(), "{results:?}");
        assert_eq!(client.get("first").unwrap(), b"original");
        assert!(!client.is_exist("second").unwrap());
    }
}

#[test]
fn batch_statuses_quota_protects_all_batch_keys_during_tenant_eviction() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    metadata
        .put_tenant_policy(
            &TenantPolicy {
                scope: TenantPolicyScope::new("default", None::<String>, None::<String>),
                spec: TenantPolicySpec {
                    quota: Some(TenantQuotaPolicy {
                        max_bytes: Some(8),
                        max_objects: Some(2),
                    }),
                    ..TenantPolicySpec::default()
                },
                version: 1,
                updated_at_ms: 10,
                updated_by: "test".to_string(),
            },
            None,
        )
        .expect("quota policy should store");
    let (_storage, writer, _) = routed_status_writer(metadata, "quota-protected-eviction");
    writer
        .put("existing", b"old!")
        .expect("existing value should fit quota");
    writer
        .put("unrelated", b"keep")
        .expect("unrelated value should fit quota");

    let statuses = writer.batch_put_statuses(&[
        PutRequest::new("fresh", b"new!"),
        PutRequest::new("existing", b"old!"),
    ]);
    assert!(statuses[0].is_ok(), "{statuses:?}");
    assert!(
        matches!(statuses[1], Err(StoreError::Conflict(_))),
        "{statuses:?}"
    );
    assert_eq!(
        writer.get("existing").expect("existing should remain"),
        b"old!"
    );
    assert_eq!(
        writer.get("fresh").expect("fresh should be written"),
        b"new!"
    );
    assert!(!writer
        .is_exist("unrelated")
        .expect("unrelated lookup should succeed"));
}

struct BatchReplyFaultRouteDirectory {
    inner: Arc<dyn RouteDirectory>,
    key: ObjectKey,
    version_retry: bool,
    reply_error: fn(String) -> StoreError,
    calls: AtomicUsize,
    delayed: Option<OnceLock<ObjectRoute>>,
}

impl RouteDirectory for BatchReplyFaultRouteDirectory {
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
        self.calls.fetch_add(1, Ordering::SeqCst);
        if let Some(delayed) = &self.delayed {
            if *key == self.key && delayed.set(next.unwrap().clone()).is_ok() {
                assert!(expected.is_none());
                return Err((self.reply_error)("injected delayed CAS".to_string()));
            }
            return self
                .inner
                .compare_and_swap_object_route(observer, key, expected, next);
        }
        let result = self
            .inner
            .compare_and_swap_object_route(observer, key, expected, next)?;
        if result.applied && *key == self.key {
            return Err((self.reply_error)("injected single reply loss".to_string()));
        }
        Ok(result)
    }

    fn compare_and_swap_object_routes(
        &self,
        observer: &ClientLease,
        requests: &[RouteCasRequest],
    ) -> mooncake_store_core::Result<Vec<mooncake_store_core::Result<mooncake_store_core::CasResult>>>
    {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        if self.delayed.is_some() || (self.version_retry && call > 0) {
            self.inner
                .compare_and_swap_object_routes(observer, requests)?;
            return Err((self.reply_error)("injected batch reply loss".to_string()));
        }
        Ok(requests
            .iter()
            .map(|request| {
                if request.key == self.key && self.version_retry {
                    Ok(mooncake_store_core::CasResult {
                        applied: false,
                        current: None,
                        delete_version: None,
                        version_floor: Some(request.next.as_ref().unwrap().version.next()),
                    })
                } else {
                    let result = self.inner.compare_and_swap_object_route(
                        observer,
                        &request.key,
                        request.expected,
                        request.next.as_ref(),
                    );
                    if request.key == self.key {
                        result?;
                        Err((self.reply_error)("injected item reply loss".to_string()))
                    } else {
                        result
                    }
                }
            })
            .collect())
    }

    fn metadata(&self) -> &dyn MetadataBackend {
        self.inner.metadata()
    }
}

#[test]
fn route_cas_unknown_retains_put_allocation_and_quota() {
    for (mode, batch, version_retry) in [
        (RouteControlMode::MetadataOnly, false, false),
        (RouteControlMode::MetadataOnly, true, false),
        (RouteControlMode::MetadataOnly, true, true),
        (RouteControlMode::EmbeddedWrh, false, false),
    ] {
        let metadata = Arc::new(InMemoryMetadataBackend::new());
        let name = format!("unknown-quota-{mode:?}-{batch}-{version_retry}");
        let mut client = StoreClientBuilder::new(metadata.clone(), name.clone())
            .state(ClientLifecycleState::Active)
            .route_control(mode)
            .namespace_quota(NamespaceQuota::new().max_bytes(64))
            .label("storage", "true")
            .transport(Arc::new(TestTransport::new(&name)))
            .local_memory(storage_config())
            .routed_writes(PlacementPlanner::new(metadata.clone()), 1)
            .build(test_future_expiry_ms())
            .unwrap();
        client.register_local_memory().unwrap();
        let directory = Arc::new(BatchReplyFaultRouteDirectory {
            inner: client.route_directory.clone(),
            key: ObjectKey::from_logical_id(&LogicalObjectId::new(
                NamespaceScope::default(),
                "unknown",
            )),
            version_retry,
            reply_error: |message| StoreError::Transport(message).into_route_cas_unknown(),
            calls: AtomicUsize::new(0),
            delayed: None,
        });
        client.route_directory = directory.clone();
        let error = if batch {
            client
                .batch_put(&[
                    PutRequest::new("success", b"first"),
                    PutRequest::new("unknown", b"second"),
                ])
                .unwrap_err()
        } else {
            client.put("unknown", b"second").unwrap_err()
        };
        assert!(matches!(error, StoreError::RouteCasUnknown(_)), "{error:?}");
        assert_eq!(
            directory.calls.load(Ordering::SeqCst),
            if version_retry { 2 } else { 1 }
        );
        let route = client.query_route("unknown").unwrap().unwrap();
        let replica = &route.replicas[0];
        let span = AllocationSpan {
            segment_name: replica.segment_name.clone(),
            offset_bytes: replica.segment_offset,
            length_bytes: replica.length,
        };
        assert_eq!(
            client.allocator.lock().allocation_id(&span),
            replica.allocation_id
        );
        let quota = metadata
            .get_tenant_quota_state(&TenantPolicyScope::new(
                client.default_tenant(),
                None::<String>,
                None::<String>,
            ))
            .unwrap()
            .unwrap();
        assert_eq!(quota.pending_reserved_bytes, 6);
        assert_eq!(quota.pending_reserved_objects, 1);
        assert_eq!(quota.used_bytes, if batch { 5 } else { 0 });
    }
}

fn unknown_put_client(
    mode: RouteControlMode,
) -> (
    StoreClient,
    Arc<CountingMetadataBackend>,
    Arc<BatchReplyFaultRouteDirectory>,
) {
    let metadata = Arc::new(CountingMetadataBackend::new(Arc::new(
        InMemoryMetadataBackend::new(),
    )));
    let name = "delayed-unknown-put";
    let transport = Arc::new(TestTransport::new(name));
    let mut client = StoreClientBuilder::new(metadata.clone(), name)
        .state(ClientLifecycleState::Active)
        .route_control(mode)
        .allocation_lifecycle(AllocationLifecycleConfig::new().max_pending_publications(1))
        .label("storage", "true")
        .transport(transport.clone())
        .transport_factory(transport.factory())
        .local_memory(storage_config_with_bytes(4096))
        .routed_writes(PlacementPlanner::new(metadata.clone()), 1)
        .build(test_future_expiry_ms())
        .unwrap();
    client.register_local_memory().unwrap();
    let directory = Arc::new(BatchReplyFaultRouteDirectory {
        inner: client.route_directory.clone(),
        key: ObjectKey::from_logical_id(&LogicalObjectId::new(
            NamespaceScope::default(),
            "unknown",
        )),
        version_retry: false,
        reply_error: |message| StoreError::Transport(message).into_route_cas_unknown(),
        calls: AtomicUsize::new(0),
        delayed: Some(OnceLock::new()),
    });
    client.route_directory = directory.clone();
    (client, metadata, directory)
}

#[test]
fn route_cas_unknown_rechecks_without_backpressure() {
    let (client, _, directory) = unknown_put_client(RouteControlMode::MetadataOnly);
    assert!(matches!(
        client.put("unknown", b"tiny"),
        Err(StoreError::RouteCasUnknown(_))
    ));
    assert!(!client.allocator.lock().unknown_over_budget());
    let route = directory.delayed.as_ref().unwrap().get().unwrap();
    assert!(
        directory
            .inner
            .compare_and_swap_object_route(&client.lease, &route.key, None, Some(route))
            .unwrap()
            .applied
    );
    wait_for_unknown_put(|| client.allocator.lock().unknown_bytes == 0);
    assert_eq!(client.get("unknown").unwrap(), b"tiny");
}

#[test]
fn route_cas_unknown_full_ledger_rechecks_below_byte_budget() {
    let (client, _, directory) = unknown_put_client(RouteControlMode::EmbeddedWrh);
    assert!(matches!(
        client.put("unknown", b"tiny"),
        Err(StoreError::RouteCasUnknown(_))
    ));
    assert!(!client.allocator.lock().unknown_over_budget());
    assert!(client.put("blocked", b"x").is_err());
    let route = directory.delayed.as_ref().unwrap().get().unwrap();
    assert!(
        directory
            .inner
            .compare_and_swap_object_route(&client.lease, &route.key, None, Some(route))
            .unwrap()
            .applied
    );
    wait_for_unknown_put(|| client.allocator.lock().unknown_bytes == 0);
    client.put("unblocked", b"x").unwrap();
    assert_eq!(client.get("unknown").unwrap(), b"tiny");
}

#[test]
fn route_cas_unknown_batch_recovers_published_allocations() {
    let (client, metadata, _) = unknown_put_client(RouteControlMode::MetadataOnly);
    let keys: Vec<_> = (0..65).map(|n| format!("batch-{n}")).collect();
    let requests: Vec<_> = keys
        .iter()
        .map(|k| PutRequest::new(k.as_str(), &[5; 48]))
        .collect();
    assert!(matches!(
        client.batch_put(&requests),
        Err(StoreError::RouteCasUnknown(_))
    ));
    wait_for_unknown_put(|| client.allocator.lock().unknown_bytes == 0);
    assert!(metadata.get_object_routes_calls.load(Ordering::Relaxed) > 0);
    assert_eq!(client.allocator.lock().usage_bytes().0, 65 * 48);
    assert_eq!(client.get("batch-64").unwrap(), vec![5; 48]);
}

fn delayed_unknown_put() -> (
    StoreClient,
    Arc<CountingMetadataBackend>,
    ObjectRoute,
    AllocationSpan,
) {
    let (client, metadata, directory) = unknown_put_client(RouteControlMode::MetadataOnly);
    client.put("donor", &[9; 64]).unwrap();
    // A single 64-byte allocation exceeds 1% of this 4096-byte pool.
    let error = client.put("unknown", &[7; 64]).unwrap_err();
    assert!(matches!(error, StoreError::RouteCasUnknown(_)), "{error:?}");
    let reads = metadata.get_object_route_calls();
    wait_for_unknown_put(|| metadata.get_object_route_calls() >= reads + 2);
    let route = directory.delayed.as_ref().unwrap().get().unwrap().clone();
    let replica = &route.replicas[0];
    let span = AllocationSpan {
        segment_name: replica.segment_name.clone(),
        offset_bytes: replica.segment_offset,
        length_bytes: replica.length,
    };
    assert!(replica.allocation_id.is_some());
    assert_eq!(
        client.allocator.lock().allocation_id(&span),
        replica.allocation_id
    );
    assert_eq!(client.allocator.lock().unknown_bytes, 64);
    assert_eq!(client.next_pending_publish_deadline_ms(), None);
    assert!(client.put("blocked", b"x").is_err());
    (client, metadata, route, span)
}

fn wait_for_unknown_put(mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !done() {
        assert!(
            Instant::now() < deadline,
            "unknown PUT reconciliation timed out"
        );
        sleep(Duration::from_millis(5));
    }
}

#[test]
fn route_cas_unknown_preserves_delayed_publication_after_missing_reads() {
    let (client, metadata, route, span) = delayed_unknown_put();
    let result = metadata
        .compare_and_swap_object_route(&route.key, None, Some(&route))
        .unwrap();
    assert!(result.applied);
    let replica = &route.replicas[0];
    wait_for_unknown_put(|| {
        !client
            .allocator
            .lock()
            .pending_allocations
            .contains_key(&span)
    });
    assert_eq!(
        client.allocator.lock().allocation_id(&span),
        replica.allocation_id
    );
    assert_eq!(client.get("unknown").unwrap(), vec![7; 64]);
    assert_eq!(client.allocator.lock().unknown_bytes, 0);
    client.put("unblocked", b"x").unwrap();
}

#[test]
fn route_cas_unknown_survives_intervening_insert_and_delete() {
    let (client, metadata, route, span) = delayed_unknown_put();
    let mut competing = route.clone();
    competing.replicas = client.query_route("donor").unwrap().unwrap().replicas;
    let cas = |expected, next| {
        metadata
            .compare_and_swap_object_route(&route.key, expected, next)
            .unwrap()
            .applied
    };
    assert!(cas(None, Some(&competing)));
    let reads = metadata.get_object_route_calls();
    wait_for_unknown_put(|| metadata.get_object_route_calls() >= reads + 2);
    assert_eq!(
        client.allocator.lock().allocation_id(&span),
        route.replicas[0].allocation_id
    );
    assert!(cas(Some(competing.version), None));
    assert!(cas(None, Some(&route)));
    wait_for_unknown_put(|| client.allocator.lock().unknown_bytes == 0);
    assert_eq!(client.get("unknown").unwrap(), vec![7; 64]);
    assert_eq!(client.get("donor").unwrap(), vec![9; 64]);
}

#[test]
fn route_cas_unknown_budget_follows_pool_growth() {
    let (client, _, route, span) = delayed_unknown_put();
    client.expand_local_memory(4096).unwrap();
    assert!(!client.allocator.lock().unknown_over_budget());
    client.put("after-growth", b"x").unwrap();
    assert_eq!(
        client.allocator.lock().allocation_id(&span),
        route.replicas[0].allocation_id
    );
}

fn assert_pending_publication_retains_allocation(storage: &StoreClient, route: &ObjectRoute) {
    let replica = route
        .replicas
        .first()
        .expect("published route should keep its replica");
    assert_eq!(replica.owner, *storage.runtime_id());
    let pending = PendingPublication {
        identity: AllocationIdentity {
            segment_name: replica.segment_name.clone(),
            offset_bytes: replica.segment_offset,
            length_bytes: replica.length,
            allocation_id: replica
                .allocation_id
                .expect("lifecycle route needs allocation id"),
        },
    };
    let allocation = AllocationSpan {
        segment_name: pending.identity.segment_name.clone(),
        offset_bytes: pending.identity.offset_bytes,
        length_bytes: pending.identity.length_bytes,
    };
    let allocator = storage.allocator.lock();
    assert_eq!(
        allocator.allocation_identity(&allocation),
        Some(pending.identity.clone())
    );
    assert!(
        matches!(
            allocator.pending_allocations.get(&allocation),
            Some(PendingAllocation::Publication { allocation_id, .. })
                if *allocation_id == pending.identity.allocation_id
        ),
        "unknown publication must retain its exact pending allocation"
    );
}

#[test]
fn routed_batch_statuses_preserve_success_when_another_publish_reply_is_lost() {
    for version_retry in [false, true] {
        let metadata = Arc::new(InMemoryMetadataBackend::new());
        let name = format!("reply-status-{version_retry}");
        let (storage, mut writer, transport) = routed_status_writer(metadata, &name);
        let directory = Arc::new(BatchReplyFaultRouteDirectory {
            inner: writer.route_directory.clone(),
            key: ObjectKey::from_logical_id(&LogicalObjectId::new(
                NamespaceScope::default(),
                "unknown",
            )),
            version_retry,
            reply_error: StoreError::Transport,
            calls: AtomicUsize::new(0),
            delayed: None,
        });
        writer.route_directory = directory.clone();
        let statuses = registered_batch_statuses(
            &writer,
            &[
                PutRequest::new("success", b"first"),
                PutRequest::new("unknown", b"second"),
            ],
        );
        assert_eq!(statuses.len(), 2);
        assert!(statuses[0].is_ok(), "{statuses:?}");
        assert!(
            matches!(&statuses[1], Err(StoreError::Transport(_))),
            "{statuses:?}"
        );
        assert_eq!(
            directory.calls.load(Ordering::SeqCst),
            if version_retry { 2 } else { 1 }
        );
        assert_eq!(transport.submitted_batch_bytes(), vec![11]);
        let unknown_route = writer
            .query_route("unknown")
            .expect("unknown route lookup should succeed")
            .expect("unknown publication should have applied");
        assert_pending_publication_retains_allocation(&storage, &unknown_route);
        wait_for_storage_clock_route(&storage, statuses[0].as_ref().unwrap(), false);
        assert_eq!(
            writer.get("success").expect("successful value should read"),
            b"first"
        );
        assert_eq!(
            writer
                .get("unknown")
                .expect("applied value should remain allocated"),
            b"second"
        );
    }
}

#[test]
fn routed_batch_statuses_retain_unknown_batch_outcomes_without_replay() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let (storage, mut writer, transport) = routed_status_writer(metadata, "unknown-batch-status");
    let counter = Arc::new(CountingRouteDirectory::new(writer.route_directory.clone()));
    writer.route_directory = Arc::new(ApplyBatchThenFailRouteDirectory {
        inner: counter.clone(),
        fail_once: AtomicBool::new(true),
    });
    let statuses = registered_batch_statuses(
        &writer,
        &[
            PutRequest::new("first", b"first"),
            PutRequest::new("second", b"second"),
        ],
    );
    assert_eq!(statuses.len(), 2);
    assert!(
        statuses
            .iter()
            .all(|status| matches!(status, Err(StoreError::Transport(_)))),
        "{statuses:?}"
    );
    assert_eq!(counter.batch_cas_calls(), 1);
    assert_eq!(transport.submitted_batch_bytes(), vec![11]);
    for key in ["first", "second"] {
        let route = writer
            .query_route(key)
            .expect("unknown route lookup should succeed")
            .expect("unknown publication should have applied");
        assert_pending_publication_retains_allocation(&storage, &route);
    }
    assert_eq!(
        writer
            .get("first")
            .expect("first applied value should read"),
        b"first"
    );
    assert_eq!(
        writer
            .get("second")
            .expect("second applied value should read"),
        b"second"
    );
}

#[test]
fn routed_batch_statuses_preserve_pending_quota_after_finalize_failure() {
    let inner = Arc::new(InMemoryMetadataBackend::new());
    let scope = TenantPolicyScope::new("default", None::<String>, None::<String>);
    inner
        .put_tenant_policy(
            &TenantPolicy {
                scope: scope.clone(),
                spec: TenantPolicySpec {
                    quota: Some(TenantQuotaPolicy {
                        max_bytes: Some(16),
                        max_objects: Some(2),
                    }),
                    ..TenantPolicySpec::default()
                },
                version: 1,
                updated_at_ms: 10,
                updated_by: "admin".to_string(),
            },
            None,
        )
        .expect("quota policy should store");
    let metadata = Arc::new(FinalizeFailureMetadataBackend::new(
        inner.clone(),
        "quota-status:1:default:1",
    ));
    let (_storage, mut writer, _) = routed_status_writer(metadata, "quota-status");
    let directory = Arc::new(CountingRouteDirectory::new(writer.route_directory.clone()));
    writer.route_directory = directory.clone();
    let statuses = registered_batch_statuses(
        &writer,
        &[
            PutRequest::new("a-failed", b"1234"),
            PutRequest::new("b-success", b"5678"),
        ],
    );
    assert_eq!(statuses.len(), 2);
    assert!(
        matches!(&statuses[0], Err(StoreError::InvalidState(message)) if message.contains("injected finalize failure")),
        "{statuses:?}"
    );
    assert!(statuses[1].is_ok(), "{statuses:?}");
    assert_eq!(directory.batch_cas_calls(), 1);
    let quota = inner
        .get_tenant_quota_state(&scope)
        .expect("quota should load")
        .expect("quota should exist");
    assert_eq!(quota.used_bytes, 4);
    assert_eq!(quota.used_objects, 1);
    assert_eq!(quota.pending_reserved_bytes, 4);
    assert_eq!(quota.pending_reserved_objects, 1);
    assert!(writer
        .query_route("a-failed")
        .expect("published route lookup should succeed")
        .is_some());
    assert_eq!(
        writer
            .get("b-success")
            .expect("successful value should read"),
        b"5678"
    );
}

// The community status API consumes registered buffers.
fn registered_batch_statuses(
    writer: &StoreClient,
    requests: &[PutRequest<'_>],
) -> Vec<Result<ObjectRoute>> {
    let regions = requests
        .iter()
        .map(|request| (request.value.as_ptr() as usize, request.value.len()))
        .collect::<BTreeSet<_>>();
    for (address, length) in &regions {
        writer
            .register_buffer(*address as *mut std::ffi::c_void, *length)
            .expect("status source should register");
    }
    let from = requests
        .iter()
        .map(|request| PutFromRequest {
            tenant: request.tenant,
            domain: request.domain,
            object_set: request.object_set,
            qos_tier: request.qos_tier,
            key: request.key,
            buffer: request.value.as_ptr().cast(),
            size: request.value.len(),
            policy: request.policy.clone(),
        })
        .collect::<Vec<_>>();
    let statuses = writer.batch_put_from_statuses(&from);
    for (address, length) in regions {
        writer
            .unregister_buffer(address as *mut std::ffi::c_void, length)
            .expect("status source should unregister");
    }
    statuses
}
