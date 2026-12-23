pub trait MooncakeCompatibilityFacade {
    fn heartbeat(&mut self, expires_at_ms: u64) -> Result<()>;
    fn enter_standby(&mut self) -> Result<()>;
    fn activate(&mut self) -> Result<()>;
    fn enter_draining(&mut self) -> Result<()>;
    fn plan_handoff(
        &self,
        successor_epoch: ClientEpoch,
        kind: HandoffKind,
        barrier_version: u64,
        created_at_ms: u64,
        deadline_ms: Option<u64>,
    ) -> Result<HandoffPlan>;
    fn mount_segment(&self, capacity_bytes: u64, used_bytes: u64, tags: Vec<String>) -> Result<()>;
    fn list_segments(&self) -> Result<Vec<SegmentAnnouncement>>;
    fn expand_local_memory(&self, storage_bytes: usize) -> Result<SegmentAnnouncement>;
    fn drain_segment(&self, segment: &SegmentName) -> Result<()>;
    fn retire_segment(&self, segment: &SegmentName) -> Result<bool>;
    fn evacuate_owned_replicas(&mut self) -> Result<usize> {
        Err(StoreError::Unsupported(
            "client evacuation is not supported".to_string(),
        ))
    }
    fn query_route(&self, key: &str) -> Result<Option<ObjectRoute>>;
    fn query_route_in_tenant(&self, tenant: &str, key: &str) -> Result<Option<ObjectRoute>>;
    fn query_route_in_scope(
        &self,
        scope: &NamespaceScope,
        logical_key: &str,
    ) -> Result<Option<ObjectRoute>>;
    fn query_route_by_object_id(&self, object_id: &LogicalObjectId) -> Result<Option<ObjectRoute>>;
    fn batch_query_read_cache_in_tenant(
        &self,
        tenant: &str,
        keys: &[&str],
    ) -> Result<ReadQueryResultCache>;
    fn list_routes_in_scope(&self, scope: &NamespaceScope) -> Result<Vec<ObjectRoute>>;
    fn list_reuse_candidates(&self, reuse: &mooncake_store_core::ReuseIdentity) -> Result<Vec<ObjectRoute>>;
    fn cas_route(
        &self,
        key: &str,
        expected: Option<RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> Result<CasResult>;
    fn cas_route_in_tenant(
        &self,
        tenant: &str,
        key: &str,
        expected: Option<RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> Result<CasResult>;
    fn register_local_memory(&self) -> Result<()>;
    fn register_buffer(&self, buffer: *mut c_void, size: usize) -> Result<()>;
    fn unregister_buffer(&self, buffer: *mut c_void, size: usize) -> Result<()>;
    fn get_hostname(&self) -> Result<String>;
    fn get_size(&self, key: &str) -> Result<usize>;
    fn get_size_in_tenant(&self, tenant: &str, key: &str) -> Result<usize>;
    fn is_exist(&self, key: &str) -> Result<bool>;
    fn is_exist_in_tenant(&self, tenant: &str, key: &str) -> Result<bool>;
    fn batch_is_exist(&self, objects: &[ObjectRef<'_>]) -> Result<Vec<bool>>;
    fn remove(&self, key: &str, force: bool) -> Result<()>;
    fn remove_in_tenant(&self, tenant: &str, key: &str, force: bool) -> Result<()>;
    fn batch_remove(&self, objects: &[ObjectRef<'_>], force: bool) -> Result<()>;
    fn put(&self, key: &str, value: &[u8]) -> Result<ObjectRoute>;
    fn put_in_tenant(&self, tenant: &str, key: &str, value: &[u8]) -> Result<ObjectRoute>;
    fn put_with_policy(
        &self,
        key: &str,
        value: &[u8],
        policy: &ReplicationPolicy,
    ) -> Result<ObjectRoute>;
    fn put_in_tenant_with_policy(
        &self,
        tenant: &str,
        key: &str,
        value: &[u8],
        policy: &ReplicationPolicy,
    ) -> Result<ObjectRoute>;
    fn put_from(&self, key: &str, buffer: *const c_void, size: usize) -> Result<ObjectRoute>;
    fn put_from_in_tenant(
        &self,
        tenant: &str,
        key: &str,
        buffer: *const c_void,
        size: usize,
    ) -> Result<ObjectRoute>;
    fn put_from_with_policy(
        &self,
        key: &str,
        buffer: *const c_void,
        size: usize,
        policy: &ReplicationPolicy,
    ) -> Result<ObjectRoute>;
    fn put_from_in_tenant_with_policy(
        &self,
        tenant: &str,
        key: &str,
        buffer: *const c_void,
        size: usize,
        policy: &ReplicationPolicy,
    ) -> Result<ObjectRoute>;
    fn batch_put(&self, requests: &[PutRequest<'_>]) -> Result<Vec<ObjectRoute>>;
    fn batch_put_statuses(&self, requests: &[PutRequest<'_>]) -> Vec<Result<ObjectRoute>>;
    fn batch_put_from(&self, requests: &[PutFromRequest<'_>]) -> Result<Vec<ObjectRoute>>;
    fn batch_put_from_multi_buffers(
        &self,
        requests: &[MultiBufferPutRequest<'_>],
    ) -> Result<Vec<ObjectRoute>>;
    /// Create or explicitly replace objects from caller-provided buffer slices.
    fn batch_upsert_from_multi_buffers(
        &self,
        requests: &[MultiBufferPutRequest<'_>],
    ) -> Result<Vec<ObjectRoute>>;
    fn get(&self, key: &str) -> Result<Vec<u8>>;
    fn get_in_tenant(&self, tenant: &str, key: &str) -> Result<Vec<u8>>;
    fn get_into(&self, key: &str, buffer: &mut [u8]) -> Result<usize>;
    fn get_into_in_tenant(&self, tenant: &str, key: &str, buffer: &mut [u8]) -> Result<usize>;
    fn batch_get(&self, objects: &[ObjectRef<'_>]) -> Result<Vec<Vec<u8>>>;
    fn batch_get_buffer(&self, objects: &[ObjectRef<'_>]) -> Result<Vec<Vec<u8>>>;
    fn batch_get_into(&self, requests: &mut [GetRequest<'_>]) -> Result<Vec<usize>>;
    fn batch_get_into_multi_buffers(
        &self,
        requests: &mut [MultiBufferGetRequest<'_>],
    ) -> Result<Vec<usize>>;
    /// # Safety
    /// `buffer` must point to a valid allocation of at least `buffer_size` bytes.
    #[allow(clippy::too_many_arguments)]
    unsafe fn get_into_range(
        &self,
        tenant: &str,
        key: &str,
        buffer: *mut u8,
        buffer_size: usize,
        dst_offset: usize,
        src_offset: usize,
        size: usize,
    ) -> Result<usize>;
    /// Batch scatter-gather range read with metadata cache.
    ///
    /// Each unique key is resolved at most once; subsequent references reuse
    /// the cached route metadata (analogous to the C++ `metadata_cache` pattern).
    ///
    /// # Safety
    /// Each pointer in `buffer_ptrs` must be valid for `buffer_sizes[i]` bytes
    /// and the underlying memory must be registered for RDMA transfer.
    #[allow(clippy::too_many_arguments)]
    unsafe fn get_into_ranges(
        &self,
        tenant: &str,
        buffer_ptrs: &[*mut u8],
        buffer_sizes: &[usize],
        all_keys: &[&[&str]],
        all_dst_offsets: &[&[&[usize]]],
        all_src_offsets: &[&[&[usize]]],
        all_sizes: &[&[&[usize]]],
    ) -> Vec<Vec<Vec<i64>>>;
    /// Batch scatter-gather range read reusing fresh route-query results from
    /// the same higher-level request.
    ///
    /// # Safety
    /// Each pointer in `buffer_ptrs` must be valid for `buffer_sizes[i]` bytes
    /// and the underlying memory must be registered for RDMA transfer.
    #[allow(clippy::too_many_arguments)]
    unsafe fn get_into_ranges_with_query_cache(
        &self,
        tenant: &str,
        buffer_ptrs: &[*mut u8],
        buffer_sizes: &[usize],
        all_keys: &[&[&str]],
        all_dst_offsets: &[&[&[usize]]],
        all_src_offsets: &[&[&[usize]]],
        all_sizes: &[&[&[usize]]],
        query_cache: Option<&ReadQueryResultCache>,
    ) -> Vec<Vec<Vec<i64>>>;
}

fn common_value<'a>(mut values: impl Iterator<Item = &'a str>) -> String {
    let Some(first) = values.next() else {
        return "mixed".to_string();
    };
    if values.all(|value| value == first) {
        first.to_string()
    } else {
        "mixed".to_string()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum AllocationLifecycleOwnerMode {
    Lifecycle,
    Legacy,
    Unknown,
}

impl StoreClient {
    /// Write one object with its complete namespace, QoS, and replication policy.
    ///
    /// This is the single-object entry point shared by the compatibility facade
    /// and the Python `put` path, so a `None` policy selects the C++-compatible
    /// default (see `compat_put_policy`) instead of Store-RS' library default.
    pub fn put_request(&self, request: &PutRequest<'_>) -> Result<ObjectRoute> {
        let tenant = request.tenant.unwrap_or(self.default_tenant());
        let _span = info_span!(
            "store.put",
            runtime = %self.lease.runtime,
            tenant,
            key = request.key,
            bytes = request.value.len()
        )
        .entered();
        let tracker = OperationTracker::new("put")
            .attribute_str("mooncake.tenant", tenant)
            .attribute_u64("mooncake.item_count", 1)
            .input_bytes(request.value.len() as u64);
        let object = ObjectRef {
            tenant: request.tenant,
            domain: request.domain,
            object_set: request.object_set,
            qos_tier: request.qos_tier,
            key: request.key,
        };
        let policy = compat_put_policy(request.policy.as_ref());
        let result = self.put_object(&object, request.value, policy.as_ref());
        tracker.finish(&result, request.value.len() as u64);
        result
    }

    fn expect_exactly_one<T>(mut items: Vec<T>, operation: &str) -> Result<T> {
        match items.len() {
            1 => Ok(items.pop().expect("single-item vector should contain one element")),
            0 => Err(StoreError::InvalidState(format!(
                "expected exactly one {operation} result, got 0"
            ))),
            len => Err(StoreError::InvalidState(format!(
                "expected exactly one {operation} result, got {len}"
            ))),
        }
    }

    fn query_routes_by_object_keys_bounded(
        &self,
        keys: &[ObjectKey],
    ) -> Result<Vec<Option<ObjectRoute>>> {
        let tracker = OperationTracker::new("route_lookup_many")
            .scope("route_lookup")
            .attribute_u64("mooncake.item_count", keys.len() as u64);
        let result: Result<Vec<Option<ObjectRoute>>> =
            self.route_ops().load_active_routes_bounded(keys);
        tracker.finish(&result, result.as_ref().map(|routes| routes.len()).unwrap_or(0) as u64);
        result
    }

    fn query_readable_routes_by_object_keys_bounded(
        &self,
        keys: &[ObjectKey],
    ) -> Result<Vec<Option<ObjectRoute>>> {
        self.filter_routes_to_readable(self.query_routes_by_object_keys_bounded(keys)?)
    }

    fn route_delete_can_follow_rollout_handoff(
        &self,
        previous: &ObjectRoute,
        current: &ObjectRoute,
    ) -> bool {
        if current.state != RouteState::Active
            || previous.compatibility != current.compatibility
            || previous.replicas.len() != current.replicas.len()
        {
            return false;
        }

        let mut changed_replica = false;
        let mut handoffs =
            std::collections::BTreeMap::<String, Option<mooncake_store_core::HandoffPlan>>::new();
        for (before, after) in previous.replicas.iter().zip(current.replicas.iter()) {
            if before.owner.stable_id != after.owner.stable_id
                || before.length != after.length
                || before.checksum.is_none()
                || before.checksum != after.checksum
                || before.tier != after.tier
                || before.priority != after.priority
            {
                return false;
            }
            if before.owner == after.owner {
                continue;
            }
            if after.owner.epoch <= before.owner.epoch {
                return false;
            }

            changed_replica = true;
            let handoff = handoffs
                .entry(before.owner.stable_id.0.clone())
                .or_insert_with(|| match self.metadata.get_handoff(&before.owner.stable_id) {
                    Ok(handoff) => handoff,
                    Err(error) => {
                        warn!(
                            runtime = %self.lease.runtime,
                            stable_id = %before.owner.stable_id,
                            error = %error,
                            "failed to load handoff plan while validating rollout delete follow"
                        );
                        None
                    }
                });
            let Some(handoff) = handoff.as_ref() else {
                return false;
            };
            if !matches!(
                handoff.kind,
                HandoffKind::HotUpgrade | HandoffKind::HotStandbyPromotion
            ) || handoff.from != before.owner
                || handoff.to != after.owner
            {
                return false;
            }
        }

        changed_replica
    }

    fn route_delete_can_follow_cold_restore(
        previous: &ObjectRoute,
        current: &ObjectRoute,
    ) -> bool {
        if previous.state != RouteState::Active
            || current.state != RouteState::Active
            || !previous.replicas.is_empty()
            || current.replicas.is_empty()
            || current.version <= previous.version
        {
            return false;
        }

        let mut restored = current.clone();
        restored.version = previous.version;
        restored.replicas.clear();
        restored == *previous
    }

    fn delete_nof_content(&self, route: &ObjectRoute) -> Result<()> {
        self
            .storage_owner
            .cold_tier_devices
            .nof_targets
            .delete_object(route)
            .map(|_| ())
    }

    fn retry_route_delete_conflict(
        &self,
        previous: &ObjectRoute,
        current: Option<ObjectRoute>,
        force: bool,
        attempt: usize,
        tenant: &str,
        key: &str,
    ) -> Result<Option<ObjectRoute>> {
        match current {
            Some(current)
                if force
                    && attempt < DEFAULT_PUT_WRITE_RETRY_LIMIT
                    && (Self::route_delete_can_follow_cold_restore(previous, &current)
                        || self.route_delete_can_follow_rollout_handoff(previous, &current)) =>
            {
                Ok(Some(current))
            }
            Some(current) if current.state == RouteState::Active => Err(StoreError::Conflict(
                format!("route delete lost race for tenant={tenant} key={key}"),
            )),
            _ if force => Ok(None),
            _ => Err(StoreError::NotFound(format!("tenant={tenant} key={key}"))),
        }
    }



    /// Prepare every lifecycle-capable allocation owner before deleting the route.
    /// The same owner-local queue used by post-delete notifications is used as the
    /// durable token store; `prepare_only` keeps a token alive while the old route
    /// is still referenced and makes retries idempotent.
    fn prepare_route_storage_reclaim(&self, route: &ObjectRoute) -> Result<()> {
        let mut local = Vec::new();
        let mut remote = BTreeMap::<ClientRuntimeId, Vec<DeletePendingEntry>>::new();
        for replica in &route.replicas {
            let Some(allocation_id) = replica.allocation_id.filter(|id| *id != 0) else {
                continue;
            };
            let entry = DeletePendingEntry {
                route_key: route.key.clone(),
                identity: Some(mooncake_store_core::AllocationRouteIdentity {
                    owner: replica.owner.clone(),
                    segment_name: replica.segment_name.clone(),
                    offset_bytes: replica.segment_offset,
                    length_bytes: replica.length,
                    allocation_id,
                }),
                cold_backing: None,
                reclaim_grace_ms: self.local_memory.reclaim_grace_ms,
                prepare_only: true,
                expected_route_version: Some(route.version),
            };
            match self.allocation_lifecycle_owner_mode(&replica.owner) {
                AllocationLifecycleOwnerMode::Lifecycle if replica.owner == self.lease.runtime => {
                    local.push(entry);
                }
                AllocationLifecycleOwnerMode::Lifecycle => {
                    remote.entry(replica.owner.clone()).or_default().push(entry);
                }
                AllocationLifecycleOwnerMode::Legacy => {}
                AllocationLifecycleOwnerMode::Unknown => {
                    // Preserve the main-branch compatibility path while membership
                    // refresh resolves the owner capability. The post-delete
                    // notification path will hand off to a lifecycle owner when it
                    // becomes known; no destructive release is performed here.
                    debug!(
                        runtime = %self.lease.runtime,
                        storage_owner = %replica.owner,
                        key = %route.key.0,
                        allocation_id,
                        "deferring delete prepare until allocation-owner capability is known"
                    );
                }
            }
        }
        if !local.is_empty() {
            self.storage_owner.enqueue_delete_pending(&local)?;
        }
        for (owner, entries) in remote {
            let lease = self.lookup_runtime_lease(&owner)?;
            if !lease.compatibility.supports(ALLOCATION_LIFECYCLE_CLOCK_CAPABILITY) {
                return Err(StoreError::Unsupported(format!(
                    "allocation owner {} does not support owner-local delete reclaim",
                    owner
                )));
            }
            self.control_client.batch_notify_delete_pending(&lease, &entries)?;
        }
        Ok(())
    }







    pub(super) fn remove_object_route_with_retry(
        &self,
        object_id: &LogicalObjectId,
        object_key: &ObjectKey,
        force: bool,
    ) -> Result<()> {
        let tenant = object_id.scope.tenant.as_str();
        let key = object_id.logical_key.as_str();
        let mut current = self.route_ops().load_route(object_key)?;
        let mut attempt = 0usize;

        loop {
            let Some(mut route) = current.take() else {
                return if force {
                    Ok(())
                } else {
                    Err(StoreError::NotFound(format!("tenant={tenant} key={key}")))
                };
            };
            if route.is_hard_pinned() && !force {
                return Err(StoreError::Conflict(format!(
                    "snapshot object requires explicit force removal: tenant={tenant} key={key}"
                )));
            }
            let has_nof = !self.storage_owner.cold_tier_devices.nof_targets.is_empty();
            let has_cold_backing = route.cold_backing.is_some();
            if route.state != RouteState::Active
                && !(has_nof && route.state == RouteState::Deleting)
                && !(has_cold_backing && route.state == RouteState::Deleting)
            {
                return if force {
                    Ok(())
                } else {
                    Err(StoreError::NotFound(format!("tenant={tenant} key={key}")))
                };
            }

            attempt = attempt.saturating_add(1);
            if route.state == RouteState::Active {
                self.prepare_route_storage_reclaim(&route)?;
            }
            if !has_nof && has_cold_backing {
                if route.state == RouteState::Deleting {
                    // A re-delete of an already-Deleting cold route re-arms the
                    // owner-local reclaim token (idempotent: the queue dedups by
                    // cold target and the drain is a version-fenced point lookup).
                    // This recovers the window where a prior delete was killed
                    // between the route CAS and the enqueue, which under
                    // EmbeddedWrh has no index-scan fallback.
                    self.dispatch_cold_backing_delete(&route);
                    return Ok(());
                }
                let mut deleting = route.clone();
                deleting.version = route.version.next();
                deleting.state = RouteState::Deleting;
                if let Some(backing) = deleting.cold_backing.as_mut() {
                    backing.state = mooncake_store_core::ColdBackingState::PendingDelete;
                }
                let quota_reservation =
                    self.reserve_tenant_quota_for_delete(object_id, object_key, &route)?;
                let cas = self.route_ops().compare_and_swap_route(
                    object_key,
                    Some(route.version),
                    Some(&deleting),
                )?;
                if cas.applied {
                    self.finalize_tenant_quota_delete(quota_reservation.as_ref())?;
                    self.storage_owner.sync_route(&deleting);
                    self.dispatch_cold_backing_delete(&deleting);
                    return Ok(());
                }
                let _ = self.abort_tenant_quota_reservation(
                    quota_reservation.as_ref(),
                    "cold_route_delete_compare_and_swap_conflict",
                );
                current = self.retry_route_delete_conflict(
                    &route,
                    cas.current,
                    force,
                    attempt,
                    tenant,
                    key,
                )?;
                continue;
            }
            if has_nof && route.state == RouteState::Active {
                let mut deleting = route.clone();
                deleting.version = route.version.next();
                deleting.state = RouteState::Deleting;
                let cas = self.route_ops().compare_and_swap_route(
                    object_key,
                    Some(route.version),
                    Some(&deleting),
                )?;
                if cas.applied {
                    route = deleting;
                } else {
                    current = self.retry_route_delete_conflict(
                        &route,
                        cas.current,
                        force,
                        attempt,
                        tenant,
                        key,
                    )?;
                    continue;
                }
            }
            if has_nof {
                // Keep a deleting route while the provider delete is in progress so a failed
                // provider operation remains retryable without persisted provider placement.
                self.delete_nof_content(&route)?;
            }
            let quota_reservation =
                self.reserve_tenant_quota_for_delete(object_id, object_key, &route)?;
            let cas = if has_nof {
                self.route_ops()
                    .delete_route(object_key, Some(route.version))?
            } else {
                self.route_ops().delete_route_with_version_fence(&route)?
            };
            if cas.applied {
                let finalize_result = self.finalize_tenant_quota_delete(quota_reservation.as_ref());
                self.schedule_reclaim_after_logical_remove(&route);
                finalize_result?;
                return Ok(());
            }

            let _ = self.abort_tenant_quota_reservation(
                quota_reservation.as_ref(),
                "route_delete_compare_and_swap_conflict",
            );
            current = self.retry_route_delete_conflict(
                &route,
                cas.current,
                force,
                attempt,
                tenant,
                key,
            )?;
        }
    }

    pub fn batch_is_readable(&self, objects: &[ObjectRef<'_>]) -> Result<Vec<bool>> {
        let tracker = OperationTracker::new("batch_is_readable")
            .attribute_u64("mooncake.item_count", objects.len() as u64);
        let result: Result<Vec<bool>> = (|| {
            for object in objects {
                self.ensure_control_plane_tenant(
                    object.tenant.unwrap_or(self.default_tenant()),
                )?;
            }
            let keys = objects
                .iter()
                .map(|object| {
                    let tenant = object.tenant.unwrap_or(self.default_tenant());
                    let scope =
                        NamespaceScope::with_defaults(Some(tenant), object.domain, object.object_set);
                    ObjectKey::from_scope(&scope, object.key)
                })
                .collect::<Vec<_>>();
            let result = self
                .query_readable_routes_by_object_keys_bounded(&keys)?
                .into_iter()
                .map(|route| route.is_some())
                .collect();
            Ok(result)
        })();
        tracker.finish(&result, result.as_ref().map(|items| items.len()).unwrap_or(0) as u64);
        result
    }

    fn query_route_by_object_id_inner(
        &self,
        object_id: &LogicalObjectId,
    ) -> Result<Option<ObjectRoute>> {
        self.route_ops().load_active_route_and_report(
            &mooncake_store_core::ObjectKey::from_logical_id(object_id),
            self,
        )
    }

    fn shared_batch_replication_policy(
        requests: &[PutRequest<'_>],
    ) -> Option<Option<ReplicationPolicy>> {
        if requests.is_empty() {
            return Some(None);
        }
        if requests.iter().all(|request| request.policy.is_none()) {
            return Some(None);
        }
        let shared = requests[0].policy.clone().unwrap_or_default();
        requests
            .iter()
            .all(|request| request.policy.clone().unwrap_or_default() == shared)
            .then_some(Some(shared))
    }

    fn shared_batch_put_from_replication_policy(
        requests: &[PutFromRequest<'_>],
    ) -> Option<Option<ReplicationPolicy>> {
        if requests.is_empty() {
            return Some(None);
        }
        if requests.iter().all(|request| request.policy.is_none()) {
            return Some(None);
        }
        let shared = requests[0].policy.clone().unwrap_or_default();
        requests
            .iter()
            .all(|request| request.policy.clone().unwrap_or_default() == shared)
            .then_some(Some(shared))
    }

    fn record_batch_put_from_items(
        &self,
        tracker: &OperationTracker,
        requests: &[PutFromRequest<'_>],
        statuses: &[Result<ObjectRoute>],
        batch_bytes: u64,
    ) {
        let Some(trace_request_id) = tracker.trace_request_id() else {
            return;
        };
        let (tenant, domain, object_set) = self.put_from_batch_namespace(requests);
        let runtime_id = self.lease.runtime.to_string();
        let items = requests
            .iter()
            .enumerate()
            .map(|(index, request)| ApiItemTrace {
                index,
                key: request.key,
                tenant: request.tenant.unwrap_or(self.default_tenant()),
                domain: request.domain.unwrap_or(mooncake_store_core::DEFAULT_DOMAIN),
                object_set: request
                    .object_set
                    .unwrap_or(mooncake_store_core::DEFAULT_OBJECT_SET),
                size: Some(request.size as u64),
                read_len: None,
                status: if statuses.get(index).is_some_and(|status| status.is_ok()) {
                    "ok"
                } else {
                    "error"
                },
            })
            .collect::<Vec<_>>();
        record_api_items(ApiItemsTraceRecord {
            trace_request_id,
            operation: "batch_put_from",
            tenant: &tenant,
            domain: &domain,
            object_set: &object_set,
            runtime_id: &runtime_id,
            batch_bytes,
            items,
        });
    }

    fn record_batch_get_into_items(
        &self,
        tracker: &OperationTracker,
        requests: &[GetRequest<'_>],
        sizes: &[usize],
        batch_bytes: u64,
    ) {
        let Some(trace_request_id) = tracker.trace_request_id() else {
            return;
        };
        let (tenant, domain, object_set) = self.get_batch_namespace(requests);
        let runtime_id = self.lease.runtime.to_string();
        let items = requests
            .iter()
            .enumerate()
            .map(|(index, request)| {
                let read_len = sizes.get(index).copied().unwrap_or_default() as u64;
                ApiItemTrace {
                    index,
                    key: request.key,
                    tenant: request.tenant.unwrap_or(self.default_tenant()),
                    domain: request.domain.unwrap_or(mooncake_store_core::DEFAULT_DOMAIN),
                    object_set: request
                        .object_set
                        .unwrap_or(mooncake_store_core::DEFAULT_OBJECT_SET),
                    size: None,
                    read_len: Some(read_len),
                    status: if read_len == 0 { "soft_miss" } else { "ok" },
                }
            })
            .collect::<Vec<_>>();
        record_api_items(ApiItemsTraceRecord {
            trace_request_id,
            operation: "batch_get_into",
            tenant: &tenant,
            domain: &domain,
            object_set: &object_set,
            runtime_id: &runtime_id,
            batch_bytes,
            items,
        });
    }

    fn put_from_batch_namespace(&self, requests: &[PutFromRequest<'_>]) -> (String, String, String) {
        let tenant = common_value(
            requests
                .iter()
                .map(|request| request.tenant.unwrap_or(self.default_tenant())),
        );
        let domain = common_value(
            requests
                .iter()
                .map(|request| request.domain.unwrap_or(mooncake_store_core::DEFAULT_DOMAIN)),
        );
        let object_set = common_value(requests.iter().map(|request| {
            request
                .object_set
                .unwrap_or(mooncake_store_core::DEFAULT_OBJECT_SET)
        }));
        (tenant, domain, object_set)
    }

    fn get_batch_namespace(&self, requests: &[GetRequest<'_>]) -> (String, String, String) {
        let tenant = common_value(
            requests
                .iter()
                .map(|request| request.tenant.unwrap_or(self.default_tenant())),
        );
        let domain = common_value(
            requests
                .iter()
                .map(|request| request.domain.unwrap_or(mooncake_store_core::DEFAULT_DOMAIN)),
        );
        let object_set = common_value(requests.iter().map(|request| {
            request
                .object_set
                .unwrap_or(mooncake_store_core::DEFAULT_OBJECT_SET)
        }));
        (tenant, domain, object_set)
    }

    pub fn batch_put_from_statuses(
        &self,
        requests: &[PutFromRequest<'_>],
    ) -> Vec<Result<ObjectRoute>> {
        self.batch_put_from_statuses_with_protection(requests, &[])
    }

    /// Write a shard of a registered-buffer batch. When nonempty, protected_keys
    /// contains all scoped keys from the original batch, including this shard.
    pub fn batch_put_from_statuses_with_protection(
        &self,
        requests: &[PutFromRequest<'_>],
        protected_keys: &[ObjectKey],
    ) -> Vec<Result<ObjectRoute>> {
        let bytes_in = requests
            .iter()
            .map(|request| request.size as u64)
            .sum::<u64>();
        let _span = info_span!(
            "store.batch_put_from",
            runtime = %self.lease.runtime,
            items = requests.len(),
            bytes_in
        )
        .entered();
        let tracker = OperationTracker::new("batch_put_from").input_bytes(bytes_in);
        let statuses = self.batch_put_from_statuses_inner(requests, protected_keys);
        let aggregate = Self::aggregate_batch_put_statuses(&statuses);
        self.record_batch_put_from_items(&tracker, requests, &statuses, bytes_in);
        tracker.finish(&aggregate, bytes_in);
        statuses
    }

    pub fn batch_put_statuses(&self, requests: &[PutRequest<'_>]) -> Vec<Result<ObjectRoute>> {
        let bytes_in = requests
            .iter()
            .map(|request| request.value.len() as u64)
            .sum::<u64>();
        let _span = info_span!(
            "store.batch_put",
            runtime = %self.lease.runtime,
            items = requests.len(),
            bytes_in
        )
        .entered();
        let tracker = OperationTracker::new("batch_put")
            .attribute_u64("mooncake.item_count", requests.len() as u64)
            .input_bytes(bytes_in);
        let statuses = if matches!(self.write_mode, WriteMode::Routed { .. }) {
            if let Some(shared_policy) = Self::shared_batch_replication_policy(requests) {
                let items = requests
                    .iter()
                    .map(BatchPutItem::from_put_request)
                    .collect::<Vec<_>>();
                self.batch_put_scoped_routed_statuses(&items, shared_policy.as_ref())
            } else {
                self.batch_put_serial(requests)
            }
        } else {
            self.batch_put_serial(requests)
        };
        let aggregate = Self::aggregate_batch_put_statuses(&statuses);
        tracker.finish(&aggregate, bytes_in);
        statuses
    }

    /// Return a status for every request, continuing after individual failures.
    pub fn batch_put_from_multi_buffers_statuses(
        &self,
        requests: &[MultiBufferPutRequest<'_>],
    ) -> Vec<Result<ObjectRoute>> {
        self.write_multi_buffers(requests, true)
    }

    // Collecting into Result stops on the first error. Collecting into Vec
    // keeps each result so that Python can invalidate only successful keys.
    fn write_multi_buffers<T: FromIterator<Result<ObjectRoute>>>(
        &self,
        requests: &[MultiBufferPutRequest<'_>],
        create_only: bool,
    ) -> T {
        let bytes_in = requests
            .iter()
            .flat_map(|request| request.buffers.iter())
            .map(|buffer| buffer.len() as u64)
            .sum::<u64>();
        let _span = info_span!(
            "store.batch_put_from_multi_buffers",
            runtime = %self.lease.runtime,
            items = requests.len(),
            bytes_in
        )
        .entered();
        let operation = if create_only {
            "batch_put_from_multi_buffers"
        } else {
            "batch_upsert_from_multi_buffers"
        };
        let tracker = OperationTracker::new(operation)
            .attribute_u64("mooncake.item_count", requests.len() as u64)
            .input_bytes(bytes_in);
        let mut plan = if create_only {
            BatchCreatePlan::new(requests.iter().map(|request| {
                self.batch_scoped_key(
                    request.tenant,
                    request.domain,
                    request.object_set,
                    request.key,
                )
            }))
        } else {
            BatchCreatePlan::default()
        };
        let mut outcome = Ok(());
        let results = requests
            .iter()
            .enumerate()
            .map(|(index, request)| match plan.duplicates.remove(&index) {
                Some(error) => Err(error),
                None => self.write_multi_buffer(request, create_only, &plan.keys),
            })
            .inspect(|result| {
                if let Err(error) = result {
                    if outcome.is_ok() {
                        outcome = Err(error.clone());
                    }
                }
            })
            .collect();
        tracker.finish(&outcome, bytes_in);
        results
    }

    fn write_multi_buffer(
        &self,
        request: &MultiBufferPutRequest<'_>,
        create_only: bool,
        protected_keys: &[ObjectKey],
    ) -> Result<ObjectRoute> {
        self.ensure_control_plane_tenant(request.tenant.unwrap_or(self.default_tenant()))?;
        let payload = flatten_buffers_with_device_staging(request.buffers)?;
        let object = ObjectRef {
            tenant: request.tenant,
            domain: request.domain,
            object_set: request.object_set,
            qos_tier: request.qos_tier,
            key: request.key,
        };
        let policy = compat_put_policy(request.policy.as_ref());
        self.put_object_with_mode_protected(
            &object,
            &payload,
            policy.as_ref(),
            create_only,
            protected_keys,
        )
    }

    fn batch_put_serial<T: FromIterator<Result<ObjectRoute>>>(
        &self,
        requests: &[PutRequest<'_>],
    ) -> T {
        let mut plan = BatchCreatePlan::new(requests.iter().map(|request| {
            self.batch_scoped_key(
                request.tenant,
                request.domain,
                request.object_set,
                request.key,
            )
        }));
        requests
            .iter()
            .enumerate()
            .map(|(index, request)| {
                if let Some(error) = plan.duplicates.remove(&index) {
                    return Err(error);
                }
                let object = ObjectRef {
                    tenant: request.tenant,
                    domain: request.domain,
                    object_set: request.object_set,
                    qos_tier: request.qos_tier,
                    key: request.key,
                };
                let policy = compat_put_policy(request.policy.as_ref());
                self.put_object_with_mode_protected(
                    &object,
                    request.value,
                    policy.as_ref(),
                    true,
                    &plan.keys,
                )
            })
            .collect()
    }

    fn aggregate_batch_put_statuses(statuses: &[Result<ObjectRoute>]) -> Result<Vec<ObjectRoute>> {
        let mut routes = Vec::with_capacity(statuses.len());
        for status in statuses {
            match status {
                Ok(route) => routes.push(route.clone()),
                Err(error) => return Err(error.clone()),
            }
        }
        Ok(routes)
    }

    fn batch_put_from_statuses_inner(
        &self,
        requests: &[PutFromRequest<'_>],
        protected_keys: &[ObjectKey],
    ) -> Vec<Result<ObjectRoute>> {
        let mut plan = BatchCreatePlan::new(requests.iter().map(|request| {
            self.batch_scoped_key(
                request.tenant,
                request.domain,
                request.object_set,
                request.key,
            )
        }));
        let protected_keys = if protected_keys.is_empty() {
            &plan.keys
        } else {
            protected_keys
        };
        let mut statuses = std::iter::repeat_with(|| None)
            .take(requests.len())
            .collect::<Vec<_>>();
        let mut routed_indices = Vec::with_capacity(requests.len());
        let mut routed_requests = Vec::with_capacity(requests.len());
        let shared_put_from_policy = Self::shared_batch_put_from_replication_policy(requests);
        let use_batch_put_from = shared_put_from_policy.is_some();

        for (index, request) in requests.iter().enumerate() {
            if let Some(error) = plan.duplicates.remove(&index) {
                statuses[index] = Some(Err(error));
                continue;
            }
            let tenant = request.tenant.unwrap_or(self.default_tenant());
            if let Err(error) = self.ensure_control_plane_tenant(tenant) {
                statuses[index] = Some(Err(error));
                continue;
            }
            if request.buffer.is_null() {
                statuses[index] = Some(Err(StoreError::Allocator(
                    "put_from buffer must not be null".to_string(),
                )));
                continue;
            }
            {
                let state = self.state.lock();
                if !state.buffer_is_registered(request.buffer.cast_mut(), request.size) {
                    statuses[index] = Some(Err(StoreError::Allocator(format!(
                        "put_from buffer is not registered for tenant={tenant} key={}",
                        request.key
                    ))));
                    continue;
                }
            }

            if use_batch_put_from {
                let routed = BatchPutItem {
                    tenant: request.tenant,
                    domain: request.domain,
                    object_set: request.object_set,
                    qos_tier: request.qos_tier,
                    key: request.key,
                    value: None,
                    value_len: request.size,
                    registered_source: Some(request.buffer.cast_mut()),
                };
                routed_indices.push(index);
                routed_requests.push(routed);
                continue;
            }

            let mut object = ObjectRef::new(request.key);
            if let Some(tenant) = request.tenant {
                object = object.tenant(tenant);
            }
            if let Some(domain) = request.domain {
                object = object.domain(domain);
            }
            if let Some(object_set) = request.object_set {
                object = object.object_set(object_set);
            }
            if let Some(qos_tier) = request.qos_tier {
                object = object.qos_tier(qos_tier);
            }
            statuses[index] = Some(self.put_object_from_registered_protected(
                &object,
                request.buffer.cast_mut(),
                request.size,
                request.policy.as_ref(),
                protected_keys,
            ));
        }

        if !routed_requests.is_empty() {
            let routed_statuses = if let Some(shared_policy) = shared_put_from_policy {
                self.batch_put_scoped_routed_statuses_inner(
                    &routed_requests,
                    shared_policy.as_ref(),
                    protected_keys,
                )
            } else {
                unreachable!("routed requests are only built for shared put_from policy")
            };

            for (index, status) in routed_indices.into_iter().zip(routed_statuses) {
                statuses[index] = Some(status);
            }
        }

        statuses
            .into_iter()
            .map(|status| {
                status.unwrap_or_else(|| {
                    Err(StoreError::InvalidState(
                        "batch_put_from status was not recorded".to_string(),
                    ))
                })
            })
            .collect()
    }
    fn allocation_lifecycle_owner_mode(
        &self,
        owner: &ClientRuntimeId,
    ) -> AllocationLifecycleOwnerMode {
        if *owner == self.lease.runtime {
            return if self
                .lease
                .compatibility
                .supports(ALLOCATION_LIFECYCLE_CLOCK_CAPABILITY)
            {
                AllocationLifecycleOwnerMode::Lifecycle
            } else {
                AllocationLifecycleOwnerMode::Legacy
            };
        }
        self.live_client_cache
            .lock()
            .snapshot()
            .into_iter()
            .flatten()
            .find(|lease| lease.runtime == *owner)
            .map_or(AllocationLifecycleOwnerMode::Unknown, |lease| {
                if lease
                    .compatibility
                    .supports(ALLOCATION_LIFECYCLE_CLOCK_CAPABILITY)
                {
                    AllocationLifecycleOwnerMode::Lifecycle
                } else {
                    AllocationLifecycleOwnerMode::Legacy
                }
            })
    }

    fn schedule_reclaim_after_logical_remove(&self, route: &ObjectRoute) {
        let mut legacy_route = route.clone();
        legacy_route.replicas.clear();
        legacy_route.cold_backing = None;
        let mut local_entries = Vec::new();
        let mut remote_entries = Vec::new();
        let reclaim_grace_ms = self.local_memory.reclaim_grace_ms;

        for replica in &route.replicas {
            let Some(allocation_id) = replica.allocation_id.filter(|allocation_id| *allocation_id != 0)
            else {
                legacy_route.replicas.push(replica.clone());
                continue;
            };
            let entry = DeletePendingEntry {
                route_key: route.key.clone(),
                identity: Some(mooncake_store_core::AllocationRouteIdentity {
                    owner: replica.owner.clone(),
                    segment_name: replica.segment_name.clone(),
                    offset_bytes: replica.segment_offset,
                    length_bytes: replica.length,
                    allocation_id,
                }),
                cold_backing: None,
                reclaim_grace_ms,
                prepare_only: false,
                expected_route_version: Some(route.version),
            };
            match self.allocation_lifecycle_owner_mode(&replica.owner) {
                AllocationLifecycleOwnerMode::Lifecycle => {
                    if replica.owner == self.lease.runtime {
                        local_entries.push(entry);
                    } else {
                        remote_entries.push(entry);
                    }
                }
                AllocationLifecycleOwnerMode::Legacy => legacy_route.replicas.push(replica.clone()),
                AllocationLifecycleOwnerMode::Unknown => {
                    // A stale membership cache must not downgrade an upgraded owner to
                    // the destructive legacy reclaim path. The async resolver refreshes
                    // membership and notifies a lifecycle-capable owner when it returns.
                    debug!(
                        runtime = %self.lease.runtime,
                        storage_owner = %replica.owner,
                        key = %route.key.0,
                        allocation_id,
                        "deferring delete reclaim until allocation-owner capability is known"
                    );
                    remote_entries.push(entry);
                }
            }
        }

        if !local_entries.is_empty() {
            if let Err(error) = self.storage_owner.enqueue_delete_pending(&local_entries) {
                debug!(
                    runtime = %self.lease.runtime,
                    entries = local_entries.len(),
                    error = %error,
                    "best-effort local delete pending notification failed"
                );
            }
        }
        self.retain_remote_delete_pending_for_shutdown(&remote_entries);
        self.async_delete_pending.enqueue(&remote_entries);

        if !legacy_route.replicas.is_empty() {
            if let Err(error) = self.schedule_route_reclaim(&legacy_route) {
                warn!(
                    runtime = %self.lease.runtime,
                    key = %route.key.0,
                    error = %error,
                    "legacy route delete reclaim scheduling failed after authoritative delete"
                );
            }
        }
        self.dispatch_cold_backing_delete(route);
    }

    /// Dispatch the cold backing delete for `route` through the same durable
    /// owner-local pending-delete queue used for DRAM allocations. Called from
    /// both the cold-backed authoritative delete path and the post-delete
    /// storage reclaim scheduler, so a short-lived writer that shuts down
    /// before draining cannot leak the cold backing's used_bytes. A remote
    /// owner receives it via the shutdown-retained delete-pending notification.
    fn dispatch_cold_backing_delete(&self, route: &ObjectRoute) {
        let Some(cold_backing) = route.cold_backing.as_ref() else {
            return;
        };
        // Preserve the prior local untrack of the cold-only route view.
        let mut cold_backing_route = route.clone();
        cold_backing_route.replicas.clear();
        self.storage_owner.untrack_route(&cold_backing_route);
        let cold_entry = DeletePendingEntry {
            route_key: route.key.clone(),
            identity: None,
            cold_backing: Some(crate::control_plane::ColdDeleteTarget {
                owner: cold_backing.owner.clone(),
                cold_tier_id: cold_backing.cold_tier_id.clone(),
                object_locator: cold_backing.object_locator.clone(),
                length: cold_backing.length,
                checksum: cold_backing.checksum,
            }),
            reclaim_grace_ms: self.local_memory.reclaim_grace_ms,
            prepare_only: false,
            expected_route_version: Some(route.version),
        };
        if cold_backing.owner == self.lease.runtime {
            if let Err(error) = self
                .storage_owner
                .enqueue_delete_pending(std::slice::from_ref(&cold_entry))
            {
                warn!(
                    runtime = %self.lease.runtime,
                    key = %route.key.0,
                    error = %error,
                    "local cold delete pending enqueue failed after authoritative delete"
                );
            }
        } else {
            self.retain_remote_delete_pending_for_shutdown(std::slice::from_ref(&cold_entry));
            self.async_delete_pending.enqueue(std::slice::from_ref(&cold_entry));
        }
    }

    fn retain_remote_delete_pending_for_shutdown(&self, entries: &[DeletePendingEntry]) {
        if entries.is_empty() {
            return;
        }
        let overflow = {
            let mut state = self.state.lock();
            state.pending_delete_notifications.extend(entries.iter().cloned());
            if state.pending_delete_notifications.len() <= PENDING_DELETE_SHUTDOWN_FLUSH_CAPACITY {
                BTreeSet::new()
            } else {
                std::mem::take(&mut state.pending_delete_notifications)
            }
        };
        if !overflow.is_empty() {
            self.flush_remote_delete_pending_now(overflow);
        }
    }

    fn flush_remote_delete_pending_now(&self, entries: BTreeSet<DeletePendingEntry>) {
        if entries.is_empty() {
            return;
        }
        let mut forced = entries.into_iter().collect::<Vec<_>>();
        for entry in &mut forced {
            entry.reclaim_grace_ms = 0;
        }
        flush_async_delete_pending(
            &self.lease.runtime,
            self.metadata.as_ref(),
            self.control_client.as_ref(),
            &self.live_client_cache,
            &forced,
        );
    }

    fn flush_pending_delete_notifications_on_shutdown(&self) {
        let entries = {
            let mut state = self.state.lock();
            std::mem::take(&mut state.pending_delete_notifications)
        };
        self.flush_remote_delete_pending_now(entries);
    }


}

impl MooncakeCompatibilityFacade for StoreClient {
    fn heartbeat(&mut self, expires_at_ms: u64) -> Result<()> {
        let _ = self.flush_due_reclaims();
        let update = self.prepare_heartbeat(expires_at_ms);
        self.heartbeat_recovery.renew(
            || update.publish(),
            || self.repair_local_metadata_after_heartbeat_recovery(),
        )
    }

    fn enter_standby(&mut self) -> Result<()> {
        self.prepare_state_update(ClientLifecycleState::Standby, "enter_standby")
            .publish()
    }

    fn activate(&mut self) -> Result<()> {
        self.prepare_state_update(ClientLifecycleState::Active, "activate")
            .publish()
    }

    fn enter_draining(&mut self) -> Result<()> {
        self.prepare_state_update(ClientLifecycleState::Draining, "enter_draining")
            .publish()
    }

    fn plan_handoff(
        &self,
        successor_epoch: ClientEpoch,
        kind: HandoffKind,
        barrier_version: u64,
        created_at_ms: u64,
        deadline_ms: Option<u64>,
    ) -> Result<HandoffPlan> {
        let _span = info_span!(
            "store.plan_handoff",
            runtime = %self.lease.runtime,
            successor_epoch = successor_epoch.0,
            barrier_version,
            kind = ?kind
        )
        .entered();
        let tracker = OperationTracker::new("plan_handoff");
        let plan = HandoffPlan {
            stable_id: self.lease.runtime.stable_id.clone(),
            from: self.lease.runtime.clone(),
            to: ClientRuntimeId {
                stable_id: self.lease.runtime.stable_id.clone(),
                epoch: successor_epoch,
            },
            kind,
            barrier_version,
            created_at_ms,
            deadline_ms,
        };
        let put_result = self.metadata.put_handoff(&plan);
        tracker.finish(&put_result, 0);
        put_result?;
        Ok(plan)
    }

    fn mount_segment(&self, capacity_bytes: u64, used_bytes: u64, tags: Vec<String>) -> Result<()> {
        let _span = info_span!(
            "store.mount_segment",
            runtime = %self.lease.runtime,
            capacity_bytes,
            used_bytes
        )
        .entered();
        let tracker = OperationTracker::new("mount_segment").input_bytes(capacity_bytes);
        let segment_name = self.segment_name()?;
        let segment = SegmentAnnouncement {
            owner: self.lease.runtime.clone(),
            transport_endpoint: self.local_transport_endpoint(&segment_name),
            transport_segment_descriptor: self.local_transport_segment_descriptor(&segment_name),
            segment_name,
            capacity_bytes,
            used_bytes,
            target_chunks: Vec::new(),
            state: SegmentLifecycleState::Active,
            alignment_bytes: self.local_memory.alignment as u64,
            tags,
        };
        self.allocator.lock().upsert(&segment);
        let result = self.metadata.publish_segment(&segment);
        tracker.finish(&result, used_bytes);
        registry::record_segment_lifecycle(
            "mount_segment",
            if result.is_ok() { "ok" } else { "error" },
        );
        result
    }

    fn list_segments(&self) -> Result<Vec<SegmentAnnouncement>> {
        let local = self.allocator.lock().announcements();
        if !local.is_empty() {
            return Ok(local);
        }
        self.metadata.list_segments(Some(&self.lease.runtime))
    }

    fn expand_local_memory(&self, storage_bytes: usize) -> Result<SegmentAnnouncement> {
        let _span = info_span!(
            "store.expand_local_memory",
            runtime = %self.lease.runtime,
            storage_bytes
        )
        .entered();
        let tracker =
            OperationTracker::new("expand_local_memory").input_bytes(storage_bytes as u64);
        self.ensure_local_memory()?;
        if storage_bytes == 0 {
            let result = Err(StoreError::Allocator(
                "expanded storage_bytes must be greater than zero".to_string(),
            ));
            tracker.finish(&result, 0);
            return result;
        }
        let primary = self.segment_name()?;
        let page_mode = self.local_memory.page_mode()?;
        let mut announcements = Vec::new();
        for plan in self.storage_segment_plans(storage_bytes)? {
            let attach_primary = {
                let state = self.state.lock();
                let memory = state.memory_ref()?;
                !memory.has_storage_segment(&primary) && memory.storage_segments().is_empty()
            };
            let segment_name = if attach_primary {
                primary.clone()
            } else {
                let mut state = self.state.lock();
                state.next_segment_name(&primary)
            };
            let transport = if attach_primary {
                self.transport.clone().ok_or_else(|| {
                    StoreError::Unsupported("transport is not configured".to_string())
                })?
            } else {
                self.transport_factory()?.create(&segment_name.0)?
            };
            {
                let mut state = self.state.lock();
                state.memory_mut()?.add_storage_segment(
                    transport.as_ref(),
                    StorageSegmentSpec {
                        segment_name: segment_name.clone(),
                        capacity_bytes: plan.capacity_bytes,
                        state: SegmentLifecycleState::Active,
                        tags: self.local_memory.tags.clone(),
                        location: plan.location,
                        alignment: self.local_memory.alignment,
                        page_mode,
                    },
                )?;
                if !attach_primary {
                    state
                        .local_transports
                        .insert(segment_name.0.clone(), transport);
                }
            };
            let segment_info = self
                .state
                .lock()
                .memory_ref()?
                .storage_segments()
                .into_iter()
                .find(|entry| entry.segment_name == segment_name)
                .ok_or_else(|| {
                    StoreError::InvalidState(format!(
                        "expanded storage segment {} is missing",
                        segment_name.0
                    ))
                })?;
            let mut announcement = segment_info.announcement(self.lease.runtime.clone(), 0);
            announcement.transport_endpoint =
                self.local_transport_endpoint(&announcement.segment_name);
            announcement.transport_segment_descriptor =
                self.local_transport_segment_descriptor(&announcement.segment_name);
            self.allocator.lock().upsert(&announcement);
            info!(
                runtime = %self.lease.runtime,
                segment = %announcement.segment_name.0,
                storage_bytes = announcement.capacity_bytes,
                "expanded local memory with a new active segment"
            );
            self.metadata.publish_segment(&announcement)?;
            announcements.push(announcement);
        }
        let result = announcements.into_iter().next().ok_or_else(|| {
            StoreError::InvalidState("expand_local_memory produced no segment".to_string())
        });
        tracker.finish(&result, 0);
        registry::record_segment_lifecycle(
            "expand_local_memory",
            if result.is_ok() { "ok" } else { "error" },
        );
        result
    }

    fn drain_segment(&self, segment: &SegmentName) -> Result<()> {
        let _span = info_span!(
            "store.drain_segment",
            runtime = %self.lease.runtime,
            segment = %segment.0
        )
        .entered();
        let tracker = OperationTracker::new("drain_segment");
        let result = self.drain_segment_internal(segment, false);
        if result.is_ok() {
            info!(
                runtime = %self.lease.runtime,
                segment = %segment.0,
                "segment entered draining state"
            );
        }
        tracker.finish(&result, 0);
        registry::record_segment_lifecycle(
            "drain_segment",
            if result.is_ok() { "ok" } else { "error" },
        );
        result
    }

    fn retire_segment(&self, segment: &SegmentName) -> Result<bool> {
        let _span = info_span!(
            "store.retire_segment",
            runtime = %self.lease.runtime,
            segment = %segment.0
        )
        .entered();
        let tracker = OperationTracker::new("retire_segment");
        self.ensure_local_memory()?;
        let announcement = self
            .allocator
            .lock()
            .announcement(segment)
            .ok_or_else(|| StoreError::NotFound(format!("segment {} not found", segment.0)))?;
        if announcement.state != SegmentLifecycleState::Draining {
            let result = Err(StoreError::InvalidState(format!(
                "segment {} is not draining",
                segment.0
            )));
            tracker.finish(&result, 0);
            return result;
        }
        if announcement.used_bytes != 0 {
            let result = Ok(false);
            tracker.finish(&result, 0);
            return result;
        }
        {
            let mut state = self.state.lock();
            let transport = if segment == &self.segment_name()? {
                self.transport.clone().ok_or_else(|| {
                    StoreError::Unsupported("transport is not configured".to_string())
                })?
            } else {
                state.local_transports.remove(&segment.0).ok_or_else(|| {
                    StoreError::NotFound(format!(
                        "local transport for segment {} not found",
                        segment.0
                    ))
                })?
            };
            state
                .memory_mut()?
                .remove_storage_segment(transport.as_ref(), segment)?;
            self.allocator.lock().remove(segment);
        }
        info!(
            runtime = %self.lease.runtime,
            segment = %segment.0,
            "retired drained segment"
        );
        let result = self
            .metadata
            .unpublish_segment(&self.lease.runtime, segment)
            .map(|_| true);
        tracker.finish(&result, 0);
        if result.as_ref().copied().unwrap_or(false) {
            registry::record_segment_lifecycle("retire_segment", "ok");
        } else if result.is_err() {
            registry::record_segment_lifecycle("retire_segment", "error");
        }
        result
    }

    fn evacuate_owned_replicas(&mut self) -> Result<usize> {
        let _span = info_span!(
            "store.evacuate_owned_replicas",
            runtime = %self.lease.runtime
        )
        .entered();
        let tracker = OperationTracker::new("evacuate_owned_replicas");
        let result: Result<usize> = (|| {
            self.ensure_local_memory()?;
            if self.lifecycle_state() != ClientLifecycleState::Draining {
                self.enter_draining()?;
            }
            self.evacuate_owned_replicas_when_draining()
        })();
        tracker.finish(&result, 0);
        result
    }

    fn query_route(&self, key: &str) -> Result<Option<ObjectRoute>> {
        self.query_route_in_tenant(self.default_tenant(), key)
    }

    fn query_route_in_tenant(&self, tenant: &str, key: &str) -> Result<Option<ObjectRoute>> {
        self.query_route_in_scope(&NamespaceScope::with_defaults(Some(tenant), None, None), key)
    }

    fn query_route_in_scope(
        &self,
        scope: &NamespaceScope,
        logical_key: &str,
    ) -> Result<Option<ObjectRoute>> {
        self.ensure_control_plane_tenant(&scope.tenant)?;
        self.query_route_by_object_id(&LogicalObjectId::new(scope.clone(), logical_key))
    }

    fn query_route_by_object_id(&self, object_id: &LogicalObjectId) -> Result<Option<ObjectRoute>> {
        let tracker = OperationTracker::new("query_route");
        let result = self
            .ensure_control_plane_tenant(&object_id.scope.tenant)
            .and_then(|()| self.query_route_by_object_id_inner(object_id));
        tracker.finish(&result, result.as_ref().map(|route| route.is_some() as u64).unwrap_or(0));
        result
    }

    fn batch_query_read_cache_in_tenant(
        &self,
        tenant: &str,
        keys: &[&str],
    ) -> Result<ReadQueryResultCache> {
        self.batch_query_read_cache_in_scope(
            &NamespaceScope::with_defaults(Some(tenant), None, None),
            keys,
        )
    }

    fn list_routes_in_scope(&self, scope: &NamespaceScope) -> Result<Vec<ObjectRoute>> {
        self.ensure_control_plane_tenant(&scope.tenant)?;
        self.route_ops().list_routes_in_scope(scope)
    }

    fn list_reuse_candidates(&self, reuse: &mooncake_store_core::ReuseIdentity) -> Result<Vec<ObjectRoute>> {
        self.ensure_control_plane_tenant(&reuse.tenant)?;
        self.route_ops().list_reuse_candidates(reuse)
    }

    fn cas_route(
        &self,
        key: &str,
        expected: Option<RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> Result<CasResult> {
        self.cas_route_in_tenant(self.default_tenant(), key, expected, next)
    }

    fn cas_route_in_tenant(
        &self,
        tenant: &str,
        key: &str,
        expected: Option<RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> Result<CasResult> {
        self.ensure_control_plane_tenant(tenant)?;
        let object_id = mooncake_store_core::scoped_logical_object_id(tenant, key);
        let object_key = mooncake_store_core::ObjectKey::from_logical_id(&object_id);
        self.route_ops()
            .compare_and_swap_route(&object_key, expected, next)
    }

    fn register_local_memory(&self) -> Result<()> {
        let _span =
            info_span!("store.register_local_memory", runtime = %self.lease.runtime).entered();
        let tracker = OperationTracker::new("register_local_memory");
        let result: Result<()> = (|| {
            self.ensure_local_memory()?;
            self.complete_startup_activation_after_local_memory_registration()
        })();
        tracker.finish(&result, 0);
        result
    }

    fn register_buffer(&self, buffer: *mut c_void, size: usize) -> Result<()> {
        let _span = info_span!(
            "store.register_buffer",
            runtime = %self.lease.runtime,
            size
        )
        .entered();
        let tracker = OperationTracker::new("register_buffer").input_bytes(size as u64);
        if size == 0 {
            let result = Err(StoreError::Allocator(
                "registered buffer size must be greater than zero".to_string(),
            ));
            tracker.finish(&result, 0);
            return result;
        }
        let transport = self.transport()?;
        let mut state = self.state.lock();
        let result = state.register_external_buffer(transport, buffer, size);
        tracker.finish(&result, 0);
        result
    }

    fn unregister_buffer(&self, buffer: *mut c_void, size: usize) -> Result<()> {
        let _span = info_span!(
            "store.unregister_buffer",
            runtime = %self.lease.runtime,
            size
        )
        .entered();
        let tracker = OperationTracker::new("unregister_buffer").input_bytes(size as u64);
        let transport = self.transport()?;
        let mut state = self.state.lock();
        let result = state.unregister_external_buffer(transport, buffer, size);
        tracker.finish(&result, 0);
        result
    }

    fn get_hostname(&self) -> Result<String> {
        Ok(self.lease.endpoints.rpc_address.clone())
    }

    fn get_size(&self, key: &str) -> Result<usize> {
        self.get_size_in_tenant(self.default_tenant(), key)
    }

    fn get_size_in_tenant(&self, tenant: &str, key: &str) -> Result<usize> {
        let tracker = OperationTracker::new("get_size");
        let result = (|| {
            self.ensure_control_plane_tenant(tenant)?;
            let object_id = mooncake_store_core::scoped_logical_object_id(tenant, key);
            let Some(route) = self.query_route_by_object_id_inner(&object_id)? else {
                return Ok(0);
            };
            if let Some(replica) = self.select_readable_replica_with_refresh(&route)? {
                return Ok(replica.length as usize);
            }
            if let Some(cold_backing) = cold_tier::materialized_cold_backing(&route) {
                return Ok(cold_backing.length as usize);
            }
            self.storage_owner
                .cold_tier_devices
                .nof_targets
                .read_backing(&route)?
                .map(|backing| backing.length as usize)
                .ok_or_else(|| StoreError::NotFound(format!("tenant={tenant} key={key}")))
        })();
        tracker.finish(&result, result.as_ref().copied().unwrap_or_default() as u64);
        result
    }

    fn is_exist(&self, key: &str) -> Result<bool> {
        self.is_exist_in_tenant(self.default_tenant(), key)
    }

    fn is_exist_in_tenant(&self, tenant: &str, key: &str) -> Result<bool> {
        self.ensure_control_plane_tenant(tenant)?;
        let scope = NamespaceScope::with_defaults(Some(tenant), None, None);
        let object_key = ObjectKey::from_scope(&scope, key);
        self.route_ops().contains_active_route(&object_key)
    }

    fn batch_is_exist(&self, objects: &[ObjectRef<'_>]) -> Result<Vec<bool>> {
        let tracker = OperationTracker::new("batch_is_exist")
            .attribute_u64("mooncake.item_count", objects.len() as u64);
        let keys = objects
            .iter()
            .map(|object| -> Result<ObjectKey> {
                let tenant = object.tenant.unwrap_or(self.default_tenant());
                self.ensure_control_plane_tenant(tenant)?;
                let scope =
                    NamespaceScope::with_defaults(Some(tenant), object.domain, object.object_set);
                Ok(ObjectKey::from_scope(&scope, object.key))
            })
            .collect::<Result<Vec<_>>>()?;
        let result = self.route_ops().contains_active_routes_bounded(&keys);
        tracker.finish(&result, result.as_ref().map(|items| items.len()).unwrap_or(0) as u64);
        result
    }

    fn remove(&self, key: &str, force: bool) -> Result<()> {
        self.remove_in_tenant(self.default_tenant(), key, force)
    }

    fn remove_in_tenant(&self, tenant: &str, key: &str, force: bool) -> Result<()> {
        self.remove_in_scope(&NamespaceScope::with_defaults(Some(tenant), None, None), key, force)
    }

    fn batch_remove(&self, objects: &[ObjectRef<'_>], force: bool) -> Result<()> {
        let _span = info_span!(
            "store.batch_remove",
            runtime = %self.lease.runtime,
            items = objects.len(),
            force
        )
        .entered();
        let tracker = OperationTracker::new("batch_remove");
        for object in objects {
            let tenant = object.tenant.unwrap_or(self.default_tenant());
            self.ensure_control_plane_tenant(tenant)?;
            let object_id = LogicalObjectId::new(
                NamespaceScope::with_defaults(Some(tenant), object.domain, object.object_set),
                object.key,
            );
            let object_key = mooncake_store_core::ObjectKey::from_logical_id(&object_id);
            if let Err(error) = self.remove_object_route_with_retry(&object_id, &object_key, force) {
                let result: Result<()> = Err(error.clone());
                tracker.finish(&result, 0);
                return Err(error);
            }
        }
        let _ = self.flush_due_reclaims();
        let result = Ok(());
        tracker.finish(&result, 0);
        result
    }

    fn put(&self, key: &str, value: &[u8]) -> Result<ObjectRoute> {
        self.put_in_tenant(self.default_tenant(), key, value)
    }

    fn put_in_tenant(&self, tenant: &str, key: &str, value: &[u8]) -> Result<ObjectRoute> {
        self.put_request(&PutRequest::new(key, value).tenant(tenant))
    }

    fn put_with_policy(
        &self,
        key: &str,
        value: &[u8],
        policy: &ReplicationPolicy,
    ) -> Result<ObjectRoute> {
        self.put_in_tenant_with_policy(self.default_tenant(), key, value, policy)
    }

    fn put_in_tenant_with_policy(
        &self,
        tenant: &str,
        key: &str,
        value: &[u8],
        policy: &ReplicationPolicy,
    ) -> Result<ObjectRoute> {
        self.put_request(
            &PutRequest::new(key, value)
                .tenant(tenant)
                .replication(policy.clone()),
        )
    }

    fn put_from(&self, key: &str, buffer: *const c_void, size: usize) -> Result<ObjectRoute> {
        self.put_from_in_tenant(self.default_tenant(), key, buffer, size)
    }

    fn put_from_in_tenant(
        &self,
        tenant: &str,
        key: &str,
        buffer: *const c_void,
        size: usize,
    ) -> Result<ObjectRoute> {
        let _span = info_span!(
            "store.put_from",
            runtime = %self.lease.runtime,
            tenant,
            key,
            size
        )
        .entered();
        let tracker = OperationTracker::new("put_from")
            .attribute_str("mooncake.tenant", tenant)
            .attribute_u64("mooncake.item_count", 1)
            .input_bytes(size as u64);
        self.ensure_control_plane_tenant(tenant)?;
        if buffer.is_null() {
            let result = Err(StoreError::Allocator(
                "put_from buffer must not be null".to_string(),
            ));
            tracker.finish(&result, 0);
            return result;
        }
        {
            let state = self.state.lock();
            if !state.buffer_is_registered(buffer.cast_mut(), size) {
                let result = Err(StoreError::Allocator(format!(
                    "put_from buffer is not registered for tenant={tenant} key={key}"
                )));
                tracker.finish(&result, 0);
                return result;
            }
        }
        let result = self.put_object_from_registered(
            &ObjectRef::new(key).tenant(tenant),
            buffer.cast_mut(),
            size,
            None,
        );
        tracker.finish(&result, size as u64);
        result
    }

    fn put_from_with_policy(
        &self,
        key: &str,
        buffer: *const c_void,
        size: usize,
        policy: &ReplicationPolicy,
    ) -> Result<ObjectRoute> {
        self.put_from_in_tenant_with_policy(self.default_tenant(), key, buffer, size, policy)
    }

    fn put_from_in_tenant_with_policy(
        &self,
        tenant: &str,
        key: &str,
        buffer: *const c_void,
        size: usize,
        policy: &ReplicationPolicy,
    ) -> Result<ObjectRoute> {
        let _span = info_span!(
            "store.put_from",
            runtime = %self.lease.runtime,
            tenant,
            key,
            size
        )
        .entered();
        let tracker = OperationTracker::new("put_from")
            .attribute_str("mooncake.tenant", tenant)
            .attribute_u64("mooncake.item_count", 1)
            .input_bytes(size as u64);
        self.ensure_control_plane_tenant(tenant)?;
        if buffer.is_null() {
            let result = Err(StoreError::Allocator(
                "put_from buffer must not be null".to_string(),
            ));
            tracker.finish(&result, 0);
            return result;
        }
        {
            let state = self.state.lock();
            if !state.buffer_is_registered(buffer.cast_mut(), size) {
                let result = Err(StoreError::Allocator(format!(
                    "put_from buffer is not registered for tenant={tenant} key={key}"
                )));
                tracker.finish(&result, 0);
                return result;
            }
        }
        let result = self.put_object_from_registered(
            &ObjectRef::new(key).tenant(tenant),
            buffer.cast_mut(),
            size,
            Some(policy),
        );
        tracker.finish(&result, size as u64);
        result
    }

    fn batch_put(&self, requests: &[PutRequest<'_>]) -> Result<Vec<ObjectRoute>> {
        let bytes_in = requests
            .iter()
            .map(|request| request.value.len() as u64)
            .sum::<u64>();
        let _span = info_span!(
            "store.batch_put",
            runtime = %self.lease.runtime,
            items = requests.len(),
            bytes_in
        )
        .entered();
        let tracker = OperationTracker::new("batch_put")
            .attribute_u64("mooncake.item_count", requests.len() as u64)
            .input_bytes(bytes_in);
        if matches!(self.write_mode, WriteMode::Routed { .. }) {
            if let Some(shared_policy) = Self::shared_batch_replication_policy(requests) {
                let result = self.batch_put_scoped_routed(requests, shared_policy.as_ref());
                tracker.finish(&result, bytes_in);
                return result;
            }
        }
        let result = self.batch_put_serial(requests);
        tracker.finish(&result, bytes_in);
        result
    }

    fn batch_put_statuses(&self, requests: &[PutRequest<'_>]) -> Vec<Result<ObjectRoute>> {
        StoreClient::batch_put_statuses(self, requests)
    }

    fn batch_put_from(&self, requests: &[PutFromRequest<'_>]) -> Result<Vec<ObjectRoute>> {
        let statuses = self.batch_put_from_statuses(requests);
        Self::aggregate_batch_put_statuses(&statuses)
    }

    fn batch_put_from_multi_buffers(
        &self,
        requests: &[MultiBufferPutRequest<'_>],
    ) -> Result<Vec<ObjectRoute>> {
        self.write_multi_buffers(requests, true)
    }

    fn batch_upsert_from_multi_buffers(
        &self,
        requests: &[MultiBufferPutRequest<'_>],
    ) -> Result<Vec<ObjectRoute>> {
        self.write_multi_buffers(requests, false)
    }

    fn get(&self, key: &str) -> Result<Vec<u8>> {
        self.get_in_tenant(self.default_tenant(), key)
    }

    fn get_in_tenant(&self, tenant: &str, key: &str) -> Result<Vec<u8>> {
        let _span = info_span!(
            "store.get",
            runtime = %self.lease.runtime,
            tenant,
            key
        )
        .entered();
        let tracker = OperationTracker::new("get")
            .attribute_str("mooncake.tenant", tenant)
            .attribute_u64("mooncake.item_count", 1);
        let objects = [ObjectRef::new(key).tenant(tenant)];
        let result = Self::expect_exactly_one(self.batch_get(&objects)?, "batch_get");
        let bytes_out = result.as_ref().map(|value| value.len() as u64).unwrap_or(0);
        tracker.finish(&result, bytes_out);
        result
    }

    fn get_into(&self, key: &str, buffer: &mut [u8]) -> Result<usize> {
        self.get_into_in_tenant(self.default_tenant(), key, buffer)
    }

    fn get_into_in_tenant(&self, tenant: &str, key: &str, buffer: &mut [u8]) -> Result<usize> {
        self.get_into_request(GetRequest::new(key, buffer).tenant(tenant))
    }

    fn batch_get(&self, objects: &[ObjectRef<'_>]) -> Result<Vec<Vec<u8>>> {
        let _span = info_span!(
            "store.batch_get",
            runtime = %self.lease.runtime,
            items = objects.len()
        )
        .entered();
        let tracker = OperationTracker::new("batch_get")
            .attribute_u64("mooncake.item_count", objects.len() as u64);
        let (mut resolved, resolved_indices) = self.resolve_objects(objects)?;
        if resolved.is_empty() && !objects.is_empty() {
            let result: Result<Vec<Vec<u8>>> =
                Err(StoreError::NotFound("no resolvable objects in batch".into()));
            tracker.finish(&result, 0);
            return result;
        }
        let mut dense_buffers = resolved
            .iter()
            .map(|entry| vec![0u8; entry.replica.length as usize])
            .collect::<Vec<_>>();
        let mut dense_slices = dense_buffers
            .iter_mut()
            .map(Vec::as_mut_slice)
            .collect::<Vec<_>>();
        self.report_get_hits_best_effort(&resolved);
        self.execute_batch_get_into(&mut resolved, &mut dense_slices)?;
        let mut buffers = vec![Vec::new(); objects.len()];
        for (dense_idx, &orig_idx) in resolved_indices.iter().enumerate() {
            buffers[orig_idx] = std::mem::take(&mut dense_buffers[dense_idx]);
        }
        let bytes_out = buffers
            .iter()
            .map(|buffer| buffer.len() as u64)
            .sum::<u64>();
        let result = Ok(buffers);
        tracker.finish(&result, bytes_out);
        result
    }

    fn batch_get_buffer(&self, objects: &[ObjectRef<'_>]) -> Result<Vec<Vec<u8>>> {
        self.batch_get(objects)
    }

    fn batch_get_into(&self, requests: &mut [GetRequest<'_>]) -> Result<Vec<usize>> {
        let _span = info_span!(
            "store.batch_get_into",
            runtime = %self.lease.runtime,
            items = requests.len()
        )
        .entered();
        let tracker = OperationTracker::new("batch_get_into")
            .attribute_u64("mooncake.item_count", requests.len() as u64);
        let objects = requests
            .iter()
            .map(|request| {
                let mut object = ObjectRef::new(request.key);
                if let Some(tenant) = request.tenant {
                    object = object.tenant(tenant);
                }
                if let Some(domain) = request.domain {
                    object = object.domain(domain);
                }
                if let Some(object_set) = request.object_set {
                    object = object.object_set(object_set);
                }
                if let Some(qos_tier) = request.qos_tier {
                    object = object.qos_tier(qos_tier);
                }
                object
            })
            .collect::<Vec<_>>();
        let (mut resolved, resolved_indices) = self.resolve_objects(&objects)?;
        if resolved.is_empty() && !requests.is_empty() {
            let result: Result<Vec<usize>> =
                Err(StoreError::NotFound("no resolvable objects in batch".into()));
            tracker.finish(&result, 0);
            return result;
        }
        let mut all_buffers: Vec<&mut [u8]> = requests
            .iter_mut()
            .map(|request| &mut *request.buffer)
            .collect();
        let mut dense_buffers: Vec<&mut [u8]> = resolved_indices
            .iter()
            .map(|&i| std::mem::take(&mut all_buffers[i]))
            .collect();
        drop(all_buffers);
        self.report_get_hits_best_effort(&resolved);
        let dense_sizes = self.execute_batch_get_into(&mut resolved, &mut dense_buffers)?;
        drop(dense_buffers);
        let mut sizes = vec![0usize; requests.len()];
        for (dense_idx, &orig_idx) in resolved_indices.iter().enumerate() {
            sizes[orig_idx] = dense_sizes[dense_idx];
        }
        let bytes_out = sizes.iter().copied().sum::<usize>() as u64;
        self.record_batch_get_into_items(&tracker, requests, &sizes, bytes_out);
        let result = Ok(sizes);
        tracker.finish(&result, bytes_out);
        result
    }

    fn batch_get_into_multi_buffers(
        &self,
        requests: &mut [MultiBufferGetRequest<'_>],
    ) -> Result<Vec<usize>> {
        // Record the operation from this single entry point: the direct path
        // finishes it on success, and the payload fallback reuses the same
        // tracker instead of creating a second one. A second tracker would
        // double the in-flight gauge while both are alive (0 -> 1 -> 2 -> 1
        // -> 0) and leave the entry tracker to be dropped unfinished, which
        // shows up in traces as a "dropped" span for the same request.
        let tracker = OperationTracker::new("batch_get_into_multi_buffers")
            .attribute_u64("mooncake.item_count", requests.len() as u64);
        match self.batch_get_into_multi_buffers_direct(requests) {
            Ok(sizes) => {
                let bytes_out = sizes.iter().copied().sum::<usize>() as u64;
                let result = Ok(sizes.len());
                tracker.finish(&result, bytes_out);
                Ok(sizes)
            }
            Err(error) => {
                // The payload fallback copies through the CPU into the caller's
                // buffers; that is invalid for NPU device memory. Surface the
                // original error instead of corrupting the device buffer.
                if multi_buffer_requests_have_device_targets(requests) {
                    let result: Result<Vec<usize>> = Err(error.clone());
                    tracker.finish(&result, 0);
                    Err(error)
                } else {
                    debug!(
                        runtime = %self.lease.runtime,
                        items = requests.len(),
                        error = %error,
                        "direct multi-buffer read unavailable, falling back to payload path"
                    );
                    self.batch_get_into_multi_buffers_payload(requests, tracker)
                }
            }
        }
    }

    unsafe fn get_into_range(
        &self,
        tenant: &str,
        key: &str,
        buffer: *mut u8,
        buffer_size: usize,
        dst_offset: usize,
        src_offset: usize,
        size: usize,
    ) -> Result<usize> {
        let _span = info_span!(
            "store.get_into_range",
            runtime = %self.lease.runtime,
            tenant,
            key,
            src_offset,
            dst_offset,
            size,
        )
        .entered();
        let tracker = OperationTracker::new("get_into_range")
            .attribute_str("mooncake.tenant", tenant)
            .attribute_u64("mooncake.src_offset", src_offset as u64)
            .attribute_u64("mooncake.size", size as u64);
        self.ensure_control_plane_tenant(tenant)?;
        if buffer.is_null() {
            let result: Result<usize> = Err(StoreError::InvalidState(
                "buffer pointer is null".to_string(),
            ));
            tracker.finish(&result, 0);
            return result;
        }
        if size == 0 {
            tracker.finish(&Ok(0), 0);
            return Ok(0);
        }
        if buffer_size > isize::MAX as usize {
            let result: Result<usize> = Err(StoreError::InvalidState(format!(
                "buffer_size={buffer_size} exceeds isize::MAX"
            )));
            tracker.finish(&result, 0);
            return result;
        }
        if dst_offset.checked_add(size).is_none_or(|end| end > buffer_size) {
            let result: Result<usize> = Err(StoreError::InvalidState(format!(
                "destination overflow: dst_offset={dst_offset} + size={size} > buffer_size={buffer_size}"
            )));
            tracker.finish(&result, 0);
            return result;
        }
        let object = ObjectRef::new(key).tenant(tenant);
        let (mut resolved, _) = self.resolve_objects(std::slice::from_ref(&object))?;
        let entry = resolved.first().ok_or_else(|| {
            StoreError::NotFound(format!("tenant={tenant} key={key} could not be resolved"))
        })?;
        let object_length = entry.replica.length as usize;
        if src_offset.checked_add(size).is_none_or(|end| end > object_length) {
            let result: Result<usize> = Err(StoreError::InvalidState(format!(
                "source overflow: src_offset={src_offset} + size={size} > object_length={object_length}"
            )));
            tracker.finish(&result, 0);
            return result;
        }
        let dst_ptr = buffer.add(dst_offset);
        let target_slice = std::slice::from_raw_parts_mut(dst_ptr, size);
        let result = self.execute_range_read(&mut resolved[0], target_slice, src_offset);
        let bytes_out = result.as_ref().map_or(0u64, |&n| n as u64);
        tracker.finish(&result, bytes_out);
        result
    }

    unsafe fn get_into_ranges(
        &self,
        tenant: &str,
        buffer_ptrs: &[*mut u8],
        buffer_sizes: &[usize],
        all_keys: &[&[&str]],
        all_dst_offsets: &[&[&[usize]]],
        all_src_offsets: &[&[&[usize]]],
        all_sizes: &[&[&[usize]]],
    ) -> Vec<Vec<Vec<i64>>> {
        self.get_into_ranges_with_query_cache(
            tenant,
            buffer_ptrs,
            buffer_sizes,
            all_keys,
            all_dst_offsets,
            all_src_offsets,
            all_sizes,
            None,
        )
    }

    unsafe fn get_into_ranges_with_query_cache(
        &self,
        tenant: &str,
        buffer_ptrs: &[*mut u8],
        buffer_sizes: &[usize],
        all_keys: &[&[&str]],
        all_dst_offsets: &[&[&[usize]]],
        all_src_offsets: &[&[&[usize]]],
        all_sizes: &[&[&[usize]]],
        query_cache: Option<&ReadQueryResultCache>,
    ) -> Vec<Vec<Vec<i64>>> {
        self.get_into_ranges_in_scope_with_query_cache(
            &NamespaceScope::with_defaults(Some(tenant), None, None),
            buffer_ptrs,
            buffer_sizes,
            all_keys,
            all_dst_offsets,
            all_src_offsets,
            all_sizes,
            query_cache,
        )
    }
}

impl StoreClient {
    pub fn batch_query_read_cache_in_scope(
        &self,
        scope: &NamespaceScope,
        keys: &[&str],
    ) -> Result<ReadQueryResultCache> {
        let tracker = OperationTracker::new("route_lookup_many")
            .scope("route_lookup")
            .attribute_u64("mooncake.item_count", keys.len() as u64);
        let result = (|| {
            self.ensure_control_plane_tenant(&scope.tenant)?;
            let object_keys = keys
                .iter()
                .map(|key| ObjectKey::from_scope(scope, key))
                .collect::<Vec<_>>();
            let routes = self.route_ops().load_routes(&object_keys)?;
            let mut cache = ReadQueryResultCache::default();
            for (object_key, route) in object_keys.into_iter().zip(routes) {
                cache.entries.insert(object_key, route);
            }
            Ok(cache)
        })();
        tracker.finish(&result, result.as_ref().map(|cache| cache.len()).unwrap_or(0) as u64);
        result
    }

    pub fn remove_in_scope(&self, scope: &NamespaceScope, key: &str, force: bool) -> Result<()> {
        let tenant = scope.tenant.as_str();
        let _span = info_span!(
            "store.remove",
            runtime = %self.lease.runtime,
            tenant,
            key,
            force
        )
        .entered();
        let tracker = OperationTracker::new("remove");
        self.ensure_control_plane_tenant(tenant)?;
        let object_id = LogicalObjectId::new(scope.clone(), key);
        let object_key = mooncake_store_core::ObjectKey::from_logical_id(&object_id);
        let result = self.remove_object_route_with_retry(&object_id, &object_key, force);
        let _ = self.flush_due_reclaims();
        tracker.finish(&result, 0);
        result
    }

    pub fn get_into_request(&self, mut request: GetRequest<'_>) -> Result<usize> {
        let tenant = request.tenant.unwrap_or(self.default_tenant());
        let key = request.key;
        let buffer_capacity = request.buffer.len();
        let _span = info_span!(
            "store.get_into",
            runtime = %self.lease.runtime,
            tenant,
            key,
            buffer_capacity
        )
        .entered();
        let tracker = OperationTracker::new("get_into")
            .attribute_str("mooncake.tenant", tenant)
            .attribute_u64("mooncake.item_count", 1)
            .attribute_u64("mooncake.buffer_capacity", buffer_capacity as u64);
        let result = Self::expect_exactly_one(
            self.batch_get_into(std::slice::from_mut(&mut request))?,
            "batch_get_into",
        );
        let bytes_out = result.as_ref().copied().unwrap_or(0) as u64;
        tracker.finish(&result, bytes_out);
        result
    }

    // Fetch only routes. Resolve membership and read each object in caller order.
    fn prefetch_range_routes<'a>(
        &self,
        scope: &NamespaceScope,
        keys: impl Iterator<Item = &'a str>,
        cache: Option<&ReadQueryResultCache>,
    ) -> (u64, HashMap<ObjectKey, Option<ObjectRoute>>) {
        let mut seen = HashSet::new();
        let pending: Vec<_> = keys
            .filter(|&key| seen.insert(key))
            .map(|key| ObjectKey::from_scope(scope, key))
            .filter(|key| !cache.is_some_and(|cache| cache.entries.contains_key(key)))
            .collect();
        if pending.len() < 2 {
            return Default::default();
        }
        // Snapshot before the lookup, without holding the allocator lock over I/O.
        let epoch = self.allocator.lock().segment_epoch;
        if epoch == u64::MAX {
            return Default::default();
        }
        // A batch error must not turn a single unreadable key into a batch of misses.
        match self.route_ops().load_routes(&pending) {
            Ok(routes) if routes.len() == pending.len() => {
                (epoch, pending.into_iter().zip(routes).collect())
            }
            _ => Default::default(),
        }
    }

    /// Read fragments using the same namespace for cached and fresh route lookups.
    ///
    /// # Safety
    /// Each destination must be writable for its advertised size and registered
    /// for RDMA transfer. All nested slices must match the shape of `all_keys`.
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn get_into_ranges_in_scope_with_query_cache(
        &self,
        scope: &NamespaceScope,
        buffer_ptrs: &[*mut u8],
        buffer_sizes: &[usize],
        all_keys: &[&[&str]],
        all_dst_offsets: &[&[&[usize]]],
        all_src_offsets: &[&[&[usize]]],
        all_sizes: &[&[&[usize]]],
        query_cache: Option<&ReadQueryResultCache>,
    ) -> Vec<Vec<Vec<i64>>> {
        let tenant = scope.tenant.as_str();
        const RANGE_READ_ERROR: i64 = -1;

        let buffer_count = buffer_ptrs.len();
        let _span = info_span!(
            "store.get_into_ranges",
            runtime = %self.lease.runtime,
            tenant,
            buffers = buffer_count,
        )
        .entered();

        if self.ensure_control_plane_tenant(tenant).is_err() {
            return (0..buffer_count)
                .map(|i| {
                    let key_count = all_keys.get(i).map_or(1, |keys| keys.len().max(1));
                    (0..key_count)
                        .map(|j| {
                            let fragment_count = all_dst_offsets
                                .get(i)
                                .and_then(|keys| keys.get(j))
                                .map_or(1, |fragments| fragments.len().max(1));
                            vec![RANGE_READ_ERROR; fragment_count]
                        })
                        .collect()
                })
                .collect();
        }

        let mut metadata_cache: HashMap<&str, Result<ResolvedObject>> = HashMap::new();
        let local_segments = self.local_storage_segments();
        let readable_runtimes = match self.readable_runtime_set(false) {
            Ok(readable) => readable,
            Err(_) => {
                return (0..buffer_count)
                    .map(|i| {
                        let key_count = all_keys.get(i).map_or(1, |keys| keys.len().max(1));
                        (0..key_count)
                            .map(|j| {
                                let fragment_count = all_dst_offsets
                                    .get(i)
                                    .and_then(|keys| keys.get(j))
                                    .map_or(1, |fragments| fragments.len().max(1));
                                vec![RANGE_READ_ERROR; fragment_count]
                            })
                            .collect()
                    })
                    .collect();
            }
        };
        let refreshed_readable_runtimes = ReadableRuntimeRefresh::new();
        let mut results: Vec<Vec<Vec<i64>>> = Vec::with_capacity(buffer_count);

        // Both route directories support batches. Only a pinned local allocation
        // can safely reuse a route fetched before its turn.
        let mut prefetched = None;
        let mut range_pins = Vec::new();
        let load_uncached = || {
            let keys = (0..buffer_count).flat_map(|i| {
                all_keys[i].iter().enumerate().filter_map(move |(j, &key)| {
                    let n = all_dst_offsets[i][j].len();
                    (n == all_src_offsets[i][j].len() && n == all_sizes[i][j].len()).then_some(key)
                })
            });
            self.prefetch_range_routes(scope, keys, query_cache)
        };
        for i in 0..buffer_count {
            let buffer_ptr = buffer_ptrs[i];
            let buffer_size = buffer_sizes[i];
            let key_count = all_keys[i].len();
            let mut key_results: Vec<Vec<i64>> = Vec::with_capacity(key_count);

            for j in 0..key_count {
                let key = all_keys[i][j];
                let fragment_count = all_dst_offsets[i][j].len();
                if fragment_count != all_src_offsets[i][j].len()
                    || fragment_count != all_sizes[i][j].len()
                {
                    key_results.push(vec![RANGE_READ_ERROR; fragment_count.max(1)]);
                    continue;
                }

                let resolved = metadata_cache.entry(key).or_insert_with(|| {
                    let object_key = ObjectKey::from_scope(scope, key);
                    if let Some(cached) =
                        query_cache.and_then(|cache| cache.entries.get(&object_key))
                    {
                        self.resolve_readable_route(
                            tenant,
                            key,
                            cached.clone(),
                            &local_segments,
                            &readable_runtimes,
                            &refreshed_readable_runtimes,
                        )
                    } else {
                        // A membership refresh may coincide with a new publication.
                        // Keep subsequent lookups lazy in that case.
                        let lookup = if !local_segments.is_empty()
                            && (buffer_count > 1 || key_count > 1)
                            && refreshed_readable_runtimes.get().is_none()
                        {
                            let (epoch, routes) = prefetched.get_or_insert_with(load_uncached);
                            routes
                                .remove(&object_key)
                                .flatten()
                                .map(|route| (*epoch, route))
                        } else {
                            None
                        };
                        let guarded = lookup.and_then(|(epoch, route)| {
                            if route.state != RouteState::Active {
                                return None;
                            }
                            let replica = Self::select_readable_replica(
                                &route,
                                &self.lease.runtime,
                                &local_segments,
                                &readable_runtimes,
                            )?;
                            if replica.owner != self.lease.runtime || replica.allocation_id.is_none()
                            {
                                return None;
                            }
                            let pin = LocalAllocationPin::acquire(
                                &self.allocator,
                                &replica,
                                Some(epoch),
                            )
                            .ok()?;
                            // Repeated keys reuse the resolved replica across buffers.
                            range_pins.push(pin);
                            Some(route)
                        });
                        let route = guarded
                            .map_or_else(
                                || self.route_ops().load_route(&object_key),
                                |route| Ok(Some(route)),
                            )
                            .and_then(|route| {
                                self.resolve_readable_route(
                                    tenant,
                                    key,
                                    route,
                                    &local_segments,
                                    &readable_runtimes,
                                    &refreshed_readable_runtimes,
                                )
                            });
                        if route.is_err() {
                            warn!(
                                runtime = %self.lease.runtime,
                                tenant,
                                key,
                                "skipping unresolvable object in ranged read"
                            );
                        }
                        route
                    }
                });

                let resolved_obj = match resolved {
                    Err(_) => {
                        key_results.push(vec![RANGE_READ_ERROR; fragment_count.max(1)]);
                        continue;
                    }
                    Ok(obj) => obj,
                };

                let mut fragment_results: Vec<i64> = Vec::with_capacity(fragment_count);
                for k in 0..fragment_count {
                    let dst_offset = all_dst_offsets[i][j][k];
                    let src_offset = all_src_offsets[i][j][k];
                    let size = all_sizes[i][j][k];

                    if size == 0 {
                        fragment_results.push(0);
                        continue;
                    }
                    if buffer_ptr.is_null() {
                        fragment_results.push(RANGE_READ_ERROR);
                        continue;
                    }
                    if dst_offset.checked_add(size).is_none_or(|end| end > buffer_size) {
                        fragment_results.push(RANGE_READ_ERROR);
                        continue;
                    }
                    let object_length = resolved_obj.replica.length as usize;
                    if src_offset.checked_add(size).is_none_or(|end| end > object_length) {
                        fragment_results.push(RANGE_READ_ERROR);
                        continue;
                    }

                    let dst_ptr = buffer_ptr.add(dst_offset);
                    let target_slice = std::slice::from_raw_parts_mut(dst_ptr, size);
                    let mut obj_clone = resolved_obj.clone();
                    match self.execute_range_read(&mut obj_clone, target_slice, src_offset) {
                        Ok(n) => fragment_results.push(n as i64),
                        Err(_) => fragment_results.push(RANGE_READ_ERROR),
                    }
                }
                key_results.push(fragment_results);
            }
            results.push(key_results);
        }
        results
    }
}

impl StoreClient {
    pub fn sync_lifecycle_state(&self, next_state: ClientLifecycleState) {
        let _route_write_guard = self.route_write_gate.lock();
        self.set_lifecycle_state(next_state);
    }

    pub fn health_channel(&self) -> HealthChannel {
        HealthChannel::new(self.metadata.clone(), self.lease(), self.lease_ttl_ms)
    }

    pub fn evacuate_owned_replicas_when_draining(&self) -> Result<usize> {
        self.evacuate_draining_routes_until_stable(
            "client shrink still has live bytes on local segments",
            |route| self.migrate_owned_route(route),
        )
    }

    pub fn flush_pending_cold_tier_offloads(&self) {
        self.flush_pending_offloads_before_drain();
    }

    pub fn set_cold_tier_shutdown_mode(&mut self, mode: ColdTierShutdownMode) {
        self.cold_tier_shutdown_mode = mode;
    }

    pub fn prepare_heartbeat(&mut self, expires_at_ms: u64) -> HeartbeatLease {
        let state = self.lifecycle_state();
        HealthUpdate(mooncake_store_lifecycle::LeaseUpdate::heartbeat(
            Arc::new(ClientLeasePublisher(self.metadata.clone())),
            &mut self.lease,
            state,
            expires_at_ms,
        ))
    }

    pub fn prepare_state_update(
        &mut self,
        next_state: ClientLifecycleState,
        operation: &'static str,
    ) -> HealthUpdate {
        let _route_write_guard = self.route_write_gate.lock();
        mooncake_store_lifecycle::LeaseUpdate::stage_transition(
            &mut self.lease,
            next_state,
            self.lease_ttl_ms,
        );
        self.set_lifecycle_state(next_state);
        HealthUpdate(mooncake_store_lifecycle::LeaseUpdate::transition(
            Arc::new(ClientLeasePublisher(self.metadata.clone())),
            &self.lease,
            operation,
        ))
    }
}

impl Drop for StoreClient {
    fn drop(&mut self) {
        self.membership_sync.shutdown();
        self._async_eviction.shutdown();
        self.async_replica_tracking.shutdown();
        self.async_delete_pending.shutdown();
        if self.owns_local_state_lifecycle {
            self.flush_pending_delete_notifications_on_shutdown();
        }
        self.async_route_hit_reporting.shutdown();
        if self.owns_local_state_lifecycle
            && self.cold_tier_shutdown_mode == ColdTierShutdownMode::Restart
        {
            self.flush_pending_offloads_before_drain();
        }
        if self.owns_cold_tier_lifecycle {
            // Complete the local NoF drain while this runtime still owns its
            // targets. Only then withdraw the owner label so a replacement
            // cannot start recovery while accepted writes are still flushing.
            self.storage_owner
                .release_nof_ownership_on_shutdown(self.control_client.as_ref());
        }
        self.cold_tier.shutdown();
        if self.owns_local_state_lifecycle
            && self.cold_tier_shutdown_mode == ColdTierShutdownMode::Restart
        {
            self.flush_pending_offloads_before_drain();
        }
        if self.owns_cold_tier_lifecycle {
            self.cleanup_owned_routes_on_shutdown();
            self.storage_owner.unregister_cold_tier_devices_on_shutdown();
        }
        if !self.owns_local_state_lifecycle {
            self._control_plane.shutdown();
            return;
        }
        match self.cold_tier_shutdown_mode {
            ColdTierShutdownMode::Restart => {
                // Preserve cold tier files on disk for startup reconcile.
                // Only release hot segment DRAM allocations.
                let _ = self.flush_all_reclaims_preserve_cold_tier();
            }
            ColdTierShutdownMode::Decommission => {
                let _ = self.flush_all_reclaims();
            }
        }
        self.control_client.clear_channels();
        self._control_plane.shutdown();
        // Worker clones (restore-promotion threads) share the same
        // Arc<Mutex<StoreState>> as the primary client.  They must NOT
        // clean up shared state (memory, remote segments, local transports)
        // because the primary client is still using it.
        if !self.owns_cold_tier_lifecycle {
            return;
        }
        let Some(transport) = self.transport.as_deref() else {
            return;
        };
        let mut state = self.state.lock();
        for (_, handle) in std::mem::take(&mut state.remote_segments) {
            let _ = transport.close_segment(handle);
        }
        if let Some(mut memory) = state.memory.take() {
            let segments = memory.storage_segments();
            for segment in segments {
                let local_transport = if segment.segment_name
                    == self
                        .segment_name()
                        .unwrap_or_else(|_| SegmentName::new("__missing_primary_segment__"))
                {
                    self.transport.clone()
                } else {
                    state.local_transports.remove(&segment.segment_name.0)
                };
                if let Some(local_transport) = local_transport {
                    let _ = memory
                        .remove_storage_segment(local_transport.as_ref(), &segment.segment_name);
                }
            }
            let _ = memory.release_scratch(transport);
        }
    }

}

impl StoreClient {
    fn batch_get_into_multi_buffers_payload(
        &self,
        requests: &mut [MultiBufferGetRequest<'_>],
        // Reuse the caller's tracker so a fallback records exactly one
        // operation, starting from the entry point (including the direct
        // attempt). See `batch_get_into_multi_buffers`.
        tracker: OperationTracker,
    ) -> Result<Vec<usize>> {
        let _span = info_span!(
            "store.batch_get_into_multi_buffers",
            runtime = %self.lease.runtime,
            items = requests.len()
        )
        .entered();
        let objects = requests
            .iter()
            .map(|request| {
                let mut object = ObjectRef::new(request.key);
                if let Some(tenant) = request.tenant {
                    object = object.tenant(tenant);
                }
                if let Some(domain) = request.domain {
                    object = object.domain(domain);
                }
                if let Some(object_set) = request.object_set {
                    object = object.object_set(object_set);
                }
                if let Some(qos_tier) = request.qos_tier {
                    object = object.qos_tier(qos_tier);
                }
                object
            })
            .collect::<Vec<_>>();
        let payloads = self.batch_get(&objects)?;
        let mut sizes = Vec::with_capacity(requests.len());
        for (request, payload) in requests.iter_mut().zip(payloads.iter()) {
            let total = request
                .buffers
                .iter()
                .map(|buffer| buffer.len())
                .sum::<usize>();
            if total < payload.len() {
                return Err(StoreError::Allocator(format!(
                    "multi-buffer capacity too small for key {}: have={} need={}",
                    request.key,
                    total,
                    payload.len()
                )));
            }
            scatter_into_buffers(payload, request.buffers);
            sizes.push(payload.len());
        }
        let bytes_out = sizes.iter().copied().sum::<usize>() as u64;
        let result = Ok(sizes);
        tracker.finish(&result, bytes_out);
        result
    }
}

fn multi_buffer_requests_have_device_targets(requests: &[MultiBufferGetRequest<'_>]) -> bool {
    use std::ffi::c_void;
    requests.iter().any(|request| {
        request.buffers.iter().any(|buffer| {
            !buffer.is_empty()
                && mooncake_store_rs_transport::ascend_pointer_is_device(
                    buffer.as_ptr() as *mut c_void,
                ) == Some(true)
        })
    })
}

/// C++ Store's `ReplicateConfig` defaults `prefer_alloc_in_same_node` to
/// false and lets the master spread replicas over all segments. Store-RS'
/// library default prefers the writer's own segment, which concentrates every
/// object of a single writer on one owner and turns multi-reader reads into a
/// single-owner bottleneck. The compatibility facade follows the C++ default:
/// `None` selects it, and an explicit policy is passed through unchanged.
fn compat_put_policy(policy: Option<&ReplicationPolicy>) -> Option<ReplicationPolicy> {
    match policy {
        Some(policy) => Some(policy.clone()),
        None => Some(ReplicationPolicy::default().prefer_local(false)),
    }
}

fn flatten_buffers_with_device_staging<'a>(
    buffers: &'a [&'a [u8]],
) -> Result<std::borrow::Cow<'a, [u8]>> {
    use std::ffi::c_void;
    if let [buffer] = buffers {
        if buffer.is_empty()
            || mooncake_store_rs_transport::ascend_pointer_is_device(
                buffer.as_ptr() as *mut c_void,
            ) != Some(true)
        {
            return Ok(std::borrow::Cow::Borrowed(buffer));
        }
    }
    let total = buffers.iter().map(|buffer| buffer.len()).sum::<usize>();
    let mut flattened = Vec::with_capacity(total);
    for buffer in buffers {
        if !buffer.is_empty()
            && mooncake_store_rs_transport::ascend_pointer_is_device(
                buffer.as_ptr() as *mut c_void,
            ) == Some(true)
        {
            let mut host = vec![0u8; buffer.len()];
            mooncake_store_rs_transport::ascend_copy_d2h(
                host.as_mut_ptr().cast::<c_void>(),
                buffer.as_ptr().cast::<c_void>(),
                buffer.len(),
            )
            .map_err(StoreError::Transport)?;
            flattened.extend_from_slice(&host);
        } else {
            flattened.extend_from_slice(buffer);
        }
    }
    Ok(std::borrow::Cow::Owned(flattened))
}
