use super::super::{
    cold_tier_device_id, current_time_ms, nof_backing_clock_segment, now_ms, registry,
    ClockEntryId, ColdReclaimDisposition, ColdTierCleanupResult, ColdTierCompactionResult,
    ColdTierDeviceState, ColdTierDeviceUpdate, ColdTierMaintenanceStats, ObjectRoute,
    OperationTracker, PendingDeleteGcResult, PendingOffloadEntry, PendingOffloadMaterialization,
    PendingOffloadPrepareOutcome, Result, RouteState, StorageOwnerState, StoreError,
    DEFAULT_COLD_TIER_CLEANUP_DEVICE_BATCH, DEFAULT_COLD_TIER_CLEANUP_VICTIM_BATCH,
    DEFAULT_OFFLOAD_MATERIALIZE_BATCH, DEFAULT_PENDING_DELETE_GC_BATCH,
};
use super::{
    backend_remove_cold_payload, backend_remove_pending_source, persistent_backing_contains_target,
    same_cold_payload,
};
use mooncake_store_core::{ClientRuntimeId, ColdTierDeviceRecord};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;
use tracing::{info, warn};

impl StorageOwnerState {
    /// Put a locally-owned device into drain mode. This is idempotent and uses
    /// the metadata timestamp as the compare-and-swap fence, so a stale owner
    /// cannot take over a device after a runtime epoch change.
    pub(in crate::client) fn begin_device_drain(&self, device_id: &str) -> Result<()> {
        let Some(device) = self.ensure_cold_tier_device_loaded(device_id)? else {
            return Err(StoreError::NotFound(format!(
                "cold tier device {device_id} not found"
            )));
        };
        if device.state == ColdTierDeviceState::Draining {
            return Ok(());
        }
        if !matches!(
            device.state,
            ColdTierDeviceState::Healthy
                | ColdTierDeviceState::Full
                | ColdTierDeviceState::DisabledByAdmin
        ) {
            return Err(StoreError::InvalidState(format!(
                "cold tier device {device_id} is not drainable in state {:?}",
                device.state
            )));
        }
        let mut update = ColdTierDeviceUpdate::new(current_time_ms());
        update.expected_updated_at_ms = Some(device.updated_at_ms);
        update.state = Some(ColdTierDeviceState::Draining);
        let updated = self.cold_tier_devices.update_device(device_id, update)?;
        self.cold_tier_devices.upsert(updated);
        Ok(())
    }

    /// Fence the device epoch on every page and before declaring it empty.
    pub(in crate::client) fn device_drain_inflight(&self, device_id: &str) -> Result<bool> {
        let Some(device) = self.ensure_cold_tier_device_loaded(device_id)? else {
            return Err(StoreError::NotFound(format!(
                "cold tier device {device_id} not found"
            )));
        };
        if device.state != ColdTierDeviceState::Draining {
            return Err(StoreError::InvalidState(format!(
                "cold tier device {device_id} is not draining"
            )));
        }
        Ok(device.reserved_bytes != 0
            || self
                .cold_tier_devices
                .admission()
                .device_restore_in_flight(device_id)
                != 0)
    }

    /// Reclaim one backing after migration has published a readable hot route.
    /// The route CAS first marks the exact backing pending-delete. Payload
    /// removal then reuses the existing fail-closed cleanup path.
    pub(in crate::client) fn reclaim_drain_backing(
        &self,
        device_id: &str,
        route: &ObjectRoute,
    ) -> Result<bool> {
        let Some(backing) = route.cold_backing.as_ref() else {
            return Ok(true);
        };
        if cold_tier_device_id(backing) != device_id || backing.owner != self.runtime {
            return Ok(false);
        }
        let Some(current) = self.route_ops.load_route(&route.key)? else {
            return Ok(true);
        };
        if current.version != route.version
            || current
                .cold_backing
                .as_ref()
                .is_none_or(|candidate| !same_cold_payload(candidate, backing))
        {
            self.sync_route(&current);
            return Ok(false);
        }
        let pending = if backing.state == mooncake_store_core::ColdBackingState::PendingDelete
            || current.state == RouteState::Deleting
        {
            current
        } else {
            let mut readable = false;
            for replica in &current.replicas {
                if self
                    .nodes
                    .get_client_lease(&replica.owner)?
                    .is_some_and(|lease| {
                        lease.state == mooncake_store_core::ClientLifecycleState::Active
                    })
                {
                    readable = true;
                    break;
                }
            }
            if !readable {
                return Ok(false);
            }
            let Some(pending) =
                self.mark_materialized_cold_backing_pending_delete(&current, backing, true)?
            else {
                return Ok(false);
            };
            pending
        };
        let pending_backing = pending
            .cold_backing
            .as_ref()
            .expect("pending drain route retains cold backing")
            .clone();
        let mut result = PendingDeleteGcResult::default();
        Ok(matches!(
            self.reclaim_pending_delete_cold_route(&pending, &pending_backing, &mut result)?,
            ColdReclaimDisposition::Reclaimed | ColdReclaimDisposition::Gone
        ))
    }

    pub(in crate::client) fn accept_nof_owner_snapshot(
        &self,
        target_id: String,
        from: ClientRuntimeId,
        to: ClientRuntimeId,
        routes: Vec<ObjectRoute>,
    ) -> Result<usize> {
        self.cold_tier_devices
            .accept_nof_owner_snapshot(target_id, from, to, routes)
    }

    pub(in super::super) fn enqueue_pending_offload(&self, route: &ObjectRoute) {
        crate::client::cold_tier::enqueue_pending_offload(self, route)
    }

    pub(in super::super) fn garbage_collect_pending_delete_backings(&self) -> Result<usize> {
        Ok(self
            .garbage_collect_pending_delete_backings_bounded(DEFAULT_PENDING_DELETE_GC_BATCH)?
            .cas_removed_routes)
    }

    pub(in crate::client) fn garbage_collect_pending_delete_backings_for_device_bounded(
        &self,
        device_id: &str,
        max_backings: usize,
    ) -> Result<usize> {
        self.ensure_cold_tier_device_loaded(device_id)?;
        Ok(self
            .garbage_collect_pending_delete_backings_bounded_for_device(
                Some(device_id),
                max_backings,
            )?
            .cas_removed_routes)
    }

    fn garbage_collect_pending_delete_backings_bounded(
        &self,
        max_backings: usize,
    ) -> Result<PendingDeleteGcResult> {
        self.garbage_collect_pending_delete_backings_bounded_for_device(None, max_backings)
    }

    pub(in crate::client) fn maintain_cold_tier_backends(&self) -> ColdTierMaintenanceStats {
        let mut stats = ColdTierMaintenanceStats::default();
        let Some(devices) = self.cold_tier_devices.devices.lock().snapshot() else {
            return stats;
        };
        for device in devices {
            let cold_backing = mooncake_store_core::ColdBackingRoute {
                owner: self.runtime.clone(),
                cold_tier_id: device.device_id.clone(),
                object_locator: String::new(),
                length: 0,
                checksum: None,
                state: mooncake_store_core::ColdBackingState::Materialized,
                replicas: vec![],
            };
            let Ok(backend) = self.cold_tier_devices.backend_for(&cold_backing) else {
                continue;
            };
            if let Ok(device_stats) = backend.maintenance_stats() {
                stats.devices.insert(device.device_id, device_stats);
            }
        }
        stats
    }
    /// Reclaims extent store payload that no route references any more.
    ///
    /// Runs at most once per interval. The live locator index is rebuilt from
    /// the route index for each device before a pass; a failed listing skips
    /// that device because a partial view would make live payload look
    /// orphaned.
    pub(in crate::client) fn sweep_extent_store_orphans(&self) -> Result<()> {
        let now = current_time_ms();
        let last = self
            .extent_orphan_sweep_at_ms
            .load(std::sync::atomic::Ordering::Acquire);
        if now.saturating_sub(last) < extent_orphan_sweep_interval_ms() {
            return Ok(());
        }
        if self
            .extent_orphan_sweep_at_ms
            .compare_exchange(
                last,
                now,
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
            )
            .is_err()
        {
            return Ok(());
        }
        let Some(devices) = self.cold_tier_devices.devices.lock().snapshot() else {
            return Ok(());
        };
        let cutoff = std::time::SystemTime::now()
            .checked_sub(std::time::Duration::from_millis(
                extent_orphan_sweep_grace_ms(),
            ))
            .unwrap_or(std::time::SystemTime::UNIX_EPOCH);
        let max_segments = extent_orphan_sweep_max_segments();
        for device in devices {
            let backing = mooncake_store_core::ColdBackingRoute {
                owner: self.runtime.clone(),
                cold_tier_id: device.device_id.clone(),
                object_locator: String::new(),
                length: 0,
                checksum: None,
                state: mooncake_store_core::ColdBackingState::Materialized,
                replicas: Vec::new(),
            };
            let Ok(backend) = self.cold_tier_devices.backend_for(&backing) else {
                continue;
            };
            if !backend.wants_orphan_sweep() {
                continue;
            }
            // The route snapshot must not overlap a materialization that has
            // written payload but has not published or rolled it back yet.
            #[cfg(test)]
            self.pending_offloads.note_orphan_sweep_wait();
            let _publication_guard = self.pending_offloads.publication_gate.write();
            #[cfg(test)]
            self.pending_offloads.note_orphan_sweep_acquired();
            let live = match self.extent_store_live_index(&device.device_id) {
                Ok(live) => live,
                Err(error) => {
                    warn!(
                        cold_tier_id = %device.device_id,
                        %error,
                        "extent store orphan sweep skipped: route index unavailable"
                    );
                    continue;
                }
            };
            match backend.orphan_sweep(&live, max_segments, cutoff) {
                Ok(Some(stats)) if stats.scanned_segments > 0 => {
                    info!(
                        cold_tier_id = %device.device_id,
                        scanned_segments = stats.scanned_segments,
                        reclaimed_records = stats.reclaimed_records,
                        reclaimed_bytes = stats.reclaimed_bytes,
                        unlinked_segments = stats.unlinked_segments,
                        skipped_segments = stats.skipped_segments,
                        deferred_records = stats.deferred_records,
                        "extent store orphan sweep finished"
                    );
                }
                Ok(_) => {}
                Err(error) => {
                    warn!(
                        cold_tier_id = %device.device_id,
                        %error,
                        "extent store orphan sweep failed"
                    );
                }
            }
        }
        Ok(())
    }

    /// Builds the set of payload blocks that live routes still reference on
    /// one device. Primary and secondary copies on that device are both pinned.
    /// Any listing error fails the whole pass for that device.
    fn extent_store_live_index(
        &self,
        device_id: &str,
    ) -> Result<super::super::extent_store_format::ExtentStoreLiveIndex> {
        let routes = self.route_ops.list_routes_by_cold_backing(
            &mooncake_store_core::ColdBackingRouteFilter {
                device_id: Some(device_id.to_string()),
                ..mooncake_store_core::ColdBackingRouteFilter::default()
            },
        )?;
        let mut live = super::super::extent_store_format::ExtentStoreLiveIndex::default();
        for route in routes {
            let Some(cold_backing) = route.cold_backing.as_ref() else {
                continue;
            };
            for locator in cold_backing.locators_on_cold_tier(device_id) {
                live.insert_locator(locator);
            }
        }
        Ok(live)
    }

    pub(in super::super) fn garbage_collect_pending_delete_backings_bounded_for_device(
        &self,
        device_id: Option<&str>,
        max_backings: usize,
    ) -> Result<PendingDeleteGcResult> {
        let tracker = OperationTracker::new("storage_owner_pending_delete_gc");
        let result = (|| {
            let limit = max_backings.max(1);
            // Serialize scan progress, including calls made by device cleanup.
            // Global and device-specific sweeps each retain their own position.
            let mut cursors = self.pending_delete_gc_cursors.lock();
            let scope = device_id.map(str::to_string);
            let routes = self.route_ops.list_routes_by_cold_backing(
                &mooncake_store_core::ColdBackingRouteFilter {
                    device_id: scope.clone(),
                    after_key: cursors.get(&scope).cloned(),
                    limit: Some(limit),
                    ..mooncake_store_core::ColdBackingRouteFilter::default()
                },
            )?;
            let exhausted = routes.len() < limit;
            let mut result = PendingDeleteGcResult::default();
            let mut live_foreign_owners = BTreeSet::new();
            for listed_route in routes {
                if result.scanned_routes >= limit {
                    break;
                }
                result.scanned_routes = result.scanned_routes.saturating_add(1);
                // Advance even when this entry is deferred or its reclaim fails.
                // Update per entry so an error cannot skip the rest of the page.
                cursors.insert(scope.clone(), listed_route.key.clone());
                let Some(listed_backing) = listed_route.cold_backing.as_ref() else {
                    continue;
                };
                // Device-scoped GC reclaims the primary record. Replica copies are
                // removed with that primary, not by a sweep of the replica device.
                if scope
                    .as_deref()
                    .is_some_and(|device_id| listed_backing.cold_tier_id != device_id)
                {
                    continue;
                }
                if listed_backing.state != mooncake_store_core::ColdBackingState::PendingDelete
                    && !(listed_route.state == RouteState::Deleting
                        && listed_backing.state
                            == mooncake_store_core::ColdBackingState::Materialized)
                {
                    continue;
                }
                // Only the backing owner can see its in-flight offload. Keep the
                // index fallback for expired owners, whose local queue is gone.
                let owner = &listed_backing.owner;
                if *owner != self.runtime
                    && (live_foreign_owners.contains(owner)
                        || self.nodes.get_client_lease(owner)?.is_some())
                {
                    live_foreign_owners.insert(owner.clone());
                    continue;
                }
                self.reclaim_pending_delete_cold_route(&listed_route, listed_backing, &mut result)?;
            }
            if exhausted {
                cursors.remove(&scope);
            }
            Ok(result)
        })();
        tracker.finish(
            &result,
            result
                .as_ref()
                .map(|result| result.cas_removed_routes as u64)
                .unwrap_or_default(),
        );
        result
    }

    /// Reclaim one pending-delete cold backing that has already been listed by
    /// the Redis index GC or queued by the owner-local cold reclaim queue. The
    /// route is re-claimed under CAS via claim_cold_backing_for_gc, so the
    /// confirmation stays fail-closed; the payload delete and unconditional
    /// used_bytes release are shared by both callers.
    fn reclaim_pending_delete_cold_route(
        &self,
        listed_route: &ObjectRoute,
        listed_backing: &mooncake_store_core::ColdBackingRoute,
        result: &mut PendingDeleteGcResult,
    ) -> Result<ColdReclaimDisposition> {
        let Some(route) = self.claim_cold_backing_for_gc(listed_route, listed_backing)? else {
            return Ok(ColdReclaimDisposition::NotEligible);
        };
        let cold_backing = route
            .cold_backing
            .as_ref()
            .expect("GC claim retains cold backing")
            .clone();

        let backend = match self.cold_tier_devices.backend_for(&cold_backing) {
            Ok(backend) => backend,
            Err(error) => {
                result.backend_errors = result.backend_errors.saturating_add(1);
                self.record_cold_tier_cleanup_error(cold_tier_device_id(&cold_backing), &error);
                return Ok(ColdReclaimDisposition::NotEligible);
            }
        };
        let removed_cold_payload =
            match backend_remove_cold_payload(backend.as_ref(), &cold_backing) {
                Ok(removed) => removed,
                Err(error) => {
                    result.backend_errors = result.backend_errors.saturating_add(1);
                    self.record_cold_tier_cleanup_error(cold_tier_device_id(&cold_backing), &error);
                    return Ok(ColdReclaimDisposition::NotEligible);
                }
            };
        let removed_pending_source =
            match backend_remove_pending_source(backend.as_ref(), &cold_backing) {
                Ok(removed) => removed,
                Err(error) => {
                    result.backend_errors = result.backend_errors.saturating_add(1);
                    self.record_cold_tier_cleanup_error(cold_tier_device_id(&cold_backing), &error);
                    return Ok(ColdReclaimDisposition::NotEligible);
                }
            };

        // Remove replicas (best-effort).
        for replica in &cold_backing.replicas {
            let replica_backing = mooncake_store_core::ColdBackingRoute {
                owner: replica.owner.clone(),
                cold_tier_id: replica.cold_tier_id.clone(),
                object_locator: replica.object_locator.clone(),
                ..cold_backing.clone()
            };
            if let Ok(replica_backend) = self.cold_tier_devices.backend_for(&replica_backing) {
                let _ = backend_remove_cold_payload(replica_backend.as_ref(), &replica_backing);
                let _ = backend_remove_pending_source(replica_backend.as_ref(), &replica_backing);
            }
        }

        let next = if route.state == RouteState::Deleting || route.replicas.is_empty() {
            None
        } else {
            let mut next = route.clone();
            next.version = next.version.next();
            next.cold_backing = None;
            Some(next)
        };
        let cas = self.route_ops.compare_and_swap_route(
            &route.key,
            Some(route.version),
            next.as_ref(),
        )?;
        if cas.applied {
            info!(
                runtime = %self.runtime,
                key = %route.key.0,
                cold_tier_id = %cold_tier_device_id(&cold_backing),
                object_locator = %cold_backing.object_locator,
                length = cold_backing.length,
                removed_cold_payload,
                removed_pending_source,
                route_deleted = next.is_none(),
                "cold_tier_gc_backing_removed"
            );
            result.cas_removed_routes = result.cas_removed_routes.saturating_add(1);
            if removed_cold_payload {
                result.backend_deleted = result.backend_deleted.saturating_add(1);
            } else {
                result.backend_missing = result.backend_missing.saturating_add(1);
            }
            if removed_pending_source {
                result.pending_source_deleted = result.pending_source_deleted.saturating_add(1);
            }
            // A provider-addressed physical target accounts its own bytes; the route only holds
            // placement, so there is no local device usage to release.
            if !self
                .cold_tier_devices
                .nof_targets
                .is_physical_target(cold_tier_device_id(&cold_backing))
            {
                self.apply_cold_tier_usage_delta(
                    cold_tier_device_id(&cold_backing),
                    -(cold_backing.length as i64),
                    0,
                )?;
            }
            result.used_bytes_released = result
                .used_bytes_released
                .saturating_add(cold_backing.length);
            if let Some(next) = next.as_ref() {
                self.sync_route(next);
            } else {
                self.enqueue_local_hot_reclaims(&route);
                self.hot_replicas.remove_key(&route.key);
            }
            Ok(ColdReclaimDisposition::Reclaimed)
        } else if let Some(current) = cas.current.as_ref() {
            result.cas_conflicts = result.cas_conflicts.saturating_add(1);
            self.sync_route(current);
            Ok(ColdReclaimDisposition::Conflict)
        } else {
            result.cas_conflicts = result.cas_conflicts.saturating_add(1);
            self.hot_replicas.remove_key(&route.key);
            Ok(ColdReclaimDisposition::Gone)
        }
    }

    /// Owner-local drain step for one queued cold delete token. Returns Ok(true)
    /// when the token can be completed (payload reclaimed, or the route/backing
    /// is already gone or replaced by a newer generation) and Ok(false) when the
    /// reclaim must be retried later. Confirmation is a point lookup by route
    /// key; no metadata scan is performed on this path.
    pub(in super::super) fn reclaim_queued_cold_delete(
        &self,
        route_key: &mooncake_store_core::ObjectKey,
        identity: &crate::control_plane::ColdDeleteTarget,
    ) -> Result<bool> {
        let Some(route) = self.route_ops.load_route(route_key)? else {
            return Ok(true);
        };
        let Some(backing) = route.cold_backing.as_ref() else {
            return Ok(true);
        };
        if backing.owner != identity.owner
            || backing.cold_tier_id != identity.cold_tier_id
            || backing.object_locator != identity.object_locator
        {
            // The route now carries a different cold generation; token is stale.
            return Ok(true);
        }
        let mut result = PendingDeleteGcResult::default();
        match self.reclaim_pending_delete_cold_route(&route, backing, &mut result)? {
            ColdReclaimDisposition::Reclaimed | ColdReclaimDisposition::Gone => Ok(true),
            ColdReclaimDisposition::NotEligible | ColdReclaimDisposition::Conflict => Ok(false),
        }
    }

    fn claim_cold_backing_for_gc(
        &self,
        listed_route: &ObjectRoute,
        listed_backing: &mooncake_store_core::ColdBackingRoute,
    ) -> Result<Option<ObjectRoute>> {
        let Some(current) = self.route_ops.load_route(&listed_route.key)? else {
            self.hot_replicas.remove_key(&listed_route.key);
            return Ok(None);
        };
        let Some(current_backing) = current.cold_backing.as_ref() else {
            self.sync_route(&current);
            return Ok(None);
        };
        if !same_cold_payload(current_backing, listed_backing) {
            self.sync_route(&current);
            return Ok(None);
        }
        let eligible = match current.state {
            RouteState::Active => {
                current_backing.state == mooncake_store_core::ColdBackingState::PendingDelete
            }
            RouteState::Deleting => matches!(
                current_backing.state,
                mooncake_store_core::ColdBackingState::Materialized
                    | mooncake_store_core::ColdBackingState::PendingDelete
            ),
            _ => false,
        };
        if !eligible {
            self.sync_route(&current);
            return Ok(None);
        }
        // Materialized becomes visible before the offload settles device usage.
        if self.pending_offloads.is_settling(current_backing) {
            return Ok(None);
        }
        let mut claimed = current.clone();
        claimed.version = claimed.version.next();
        if let Some(backing) = claimed.cold_backing.as_mut() {
            backing.state = mooncake_store_core::ColdBackingState::PendingDelete;
        }
        let cas = self.route_ops.compare_and_swap_route(
            &current.key,
            Some(current.version),
            Some(&claimed),
        )?;
        if cas.applied {
            self.sync_route(&claimed);
            Ok(Some(claimed))
        } else {
            if let Some(current) = cas.current.as_ref() {
                self.sync_route(current);
            }
            Ok(None)
        }
    }

    /// CAS a Materialized backing into PendingDelete, keeping the payload described by
    /// `expected_backing`.
    fn mark_materialized_cold_backing_pending_delete(
        &self,
        route: &ObjectRoute,
        expected_backing: &mooncake_store_core::ColdBackingRoute,
        require_hot_replica: bool,
    ) -> Result<Option<ObjectRoute>> {
        let Some(current_backing) = route.cold_backing.as_ref() else {
            self.sync_route(route);
            return Ok(None);
        };
        if route.state != RouteState::Active
            || current_backing.state != mooncake_store_core::ColdBackingState::Materialized
            || !same_cold_payload(current_backing, expected_backing)
            || (require_hot_replica && route.replicas.is_empty())
        {
            self.sync_route(route);
            return Ok(None);
        }
        let mut pending = route.clone();
        pending.version = pending.version.next();
        pending
            .cold_backing
            .as_mut()
            .expect("materialized cold backing was checked")
            .state = mooncake_store_core::ColdBackingState::PendingDelete;
        let cas = self.route_ops.compare_and_swap_route(
            &route.key,
            Some(route.version),
            Some(&pending),
        )?;
        if cas.applied {
            self.sync_route(&pending);
            return Ok(Some(pending));
        }
        if let Some(current) = cas.current.as_ref() {
            self.sync_route(current);
        } else {
            self.hot_replicas.remove_key(&route.key);
        }
        Ok(None)
    }

    /// Reconcile an explicit provider miss: drop only the replica the caller observed, and only
    /// while the route still has the version that observed it.
    pub(in super::super) fn reconcile_missing_physical_nof_backing(
        &self,
        listed_route: &ObjectRoute,
        listed_backing: &mooncake_store_core::ColdBackingRoute,
    ) -> Result<bool> {
        if !self
            .cold_tier_devices
            .nof_targets
            .is_physical_target(cold_tier_device_id(listed_backing))
        {
            return Ok(false);
        }
        let Some(current) = self.route_ops.load_route(&listed_route.key)? else {
            self.hot_replicas.remove_key(&listed_route.key);
            return Ok(true);
        };
        if current.version != listed_route.version {
            self.sync_route(&current);
            return Ok(false);
        }
        let Some(pending) =
            self.mark_materialized_cold_backing_pending_delete(&current, listed_backing, false)?
        else {
            return Ok(false);
        };
        let backing = pending
            .cold_backing
            .as_ref()
            .expect("pending route retains its cold backing")
            .clone();
        let mut result = PendingDeleteGcResult::default();
        Ok(matches!(
            self.reclaim_pending_delete_cold_route(&pending, &backing, &mut result)?,
            ColdReclaimDisposition::Reclaimed | ColdReclaimDisposition::Gone
        ))
    }

    fn enqueue_local_hot_reclaims(&self, route: &ObjectRoute) {
        let entries = route
            .replicas
            .iter()
            .filter(|replica| replica.owner == self.runtime)
            .filter_map(|replica| {
                let allocation_id = replica.allocation_id.filter(|id| *id != 0)?;
                Some(crate::control_plane::DeletePendingEntry {
                    route_key: route.key.clone(),
                    identity: Some(mooncake_store_core::AllocationRouteIdentity {
                        owner: replica.owner.clone(),
                        segment_name: replica.segment_name.clone(),
                        offset_bytes: replica.segment_offset,
                        length_bytes: replica.length,
                        allocation_id,
                    }),
                    cold_backing: None,
                    reclaim_grace_ms: 0,
                    prepare_only: false,
                    expected_route_version: Some(route.version),
                })
            })
            .collect::<Vec<_>>();
        if !entries.is_empty() {
            let _ = self.enqueue_delete_pending(&entries);
        }
    }

    pub(in super::super) fn free_cold_tier_until_low_watermark(&self) -> Result<usize> {
        Ok(self
            .free_cold_tier_until_low_watermark_bounded(
                DEFAULT_COLD_TIER_CLEANUP_DEVICE_BATCH,
                DEFAULT_COLD_TIER_CLEANUP_VICTIM_BATCH,
            )?
            .freed_backings)
    }

    pub(in crate::client) fn compact_cold_tier_backends(&self) -> ColdTierCompactionResult {
        let maintenance = self.maintain_cold_tier_backends();
        let mut result = ColdTierCompactionResult {
            scanned_devices: maintenance.devices.len(),
            ..ColdTierCompactionResult::default()
        };
        for (device_id, stats) in maintenance.devices {
            if stats.extent_dead_bytes == 0 {
                continue;
            }
            let Some(_guard) = self.cold_tier_cleanup.try_start_device(&device_id) else {
                result.skipped_devices = result.skipped_devices.saturating_add(1);
                continue;
            };
            result.candidate_devices = result.candidate_devices.saturating_add(1);
            result.backend_dead_bytes = result
                .backend_dead_bytes
                .saturating_add(stats.extent_dead_bytes);
            let cold_backing = mooncake_store_core::ColdBackingRoute {
                owner: self.runtime.clone(),
                cold_tier_id: device_id.clone(),
                object_locator: String::new(),
                length: 0,
                checksum: None,
                state: mooncake_store_core::ColdBackingState::Materialized,
                replicas: vec![],
            };
            if let Ok(backend) = self.cold_tier_devices.backend_for(&cold_backing) {
                if let Ok(compaction) = backend.compact(stats.extent_dead_bytes) {
                    if compaction.supported {
                        result.compacted_candidate_bytes = result
                            .compacted_candidate_bytes
                            .saturating_add(compaction.candidate_bytes);
                        result.reclaimed_bytes = result
                            .reclaimed_bytes
                            .saturating_add(compaction.reclaimed_bytes);
                    } else {
                        result.unsupported_devices = result.unsupported_devices.saturating_add(1);
                    }
                }
            }
        }
        result
    }

    pub(in super::super) fn free_cold_tier_until_low_watermark_bounded(
        &self,
        max_devices: usize,
        max_victims_per_device: usize,
    ) -> Result<ColdTierCleanupResult> {
        // Recovery is retried in the background, but an unavailable target must not prevent the
        // same maintenance pass from reaching long-failure downline processing.
        let _ = self
            .cold_tier_devices
            .nof_targets
            .recover_owned_managed_targets();
        let mut nof_pending =
            self.retry_managed_nof_deletes(max_devices, max_victims_per_device)?;
        let low_bytes = self.cold_tier_devices.low_bytes();
        let restored_before = self.restore_full_cold_tier_devices_below_low_watermark(low_bytes)?;
        let mut nof_downline =
            self.downline_unhealthy_managed_nof_targets(max_devices, max_victims_per_device)?;
        Self::merge_cleanup_result(&mut nof_pending, nof_downline);
        nof_downline = nof_pending;
        let Some(high_bytes) = self.cold_tier_devices.high_bytes() else {
            nof_downline.restored_devices = nof_downline
                .restored_devices
                .saturating_add(restored_before);
            nof_downline.reached_low_watermark = true;
            return Ok(nof_downline);
        };
        let low_bytes = low_bytes.unwrap_or(high_bytes);
        let nof_watermark = self.free_managed_nof_targets_until_low_watermark(
            high_bytes,
            low_bytes,
            max_devices,
            max_victims_per_device,
        )?;
        Self::merge_cleanup_result(&mut nof_downline, nof_watermark);
        let physical_nof_watermark = self.free_physical_nof_targets_until_low_watermark(
            high_bytes,
            low_bytes,
            max_devices,
            max_victims_per_device,
        )?;
        Self::merge_cleanup_result(&mut nof_downline, physical_nof_watermark);
        let nof_result = nof_downline;
        let devices = self
            .cold_tier_devices
            .list_devices(&mooncake_store_core::ColdTierDeviceFilter::default())?;
        let devices = devices
            .into_iter()
            .filter(|device| device.stable_id == self.runtime.stable_id.0)
            .filter(|device| device.used_bytes.saturating_add(device.reserved_bytes) >= high_bytes)
            .map(|device| {
                (
                    device.device_id,
                    device.used_bytes.saturating_add(device.reserved_bytes),
                )
            })
            .collect::<Vec<_>>();
        let mut result =
            self.free_targets_until_low_watermark(devices, low_bytes, max_devices, |device_id| {
                self.free_cold_tier_device_until_low_watermark(
                    device_id,
                    low_bytes,
                    max_victims_per_device,
                )
            })?;
        result.restored_devices = restored_before;
        Self::merge_cleanup_result(&mut result, nof_result);
        result.restored_devices = result.restored_devices.saturating_add(
            self.restore_full_cold_tier_devices_below_low_watermark(Some(low_bytes))?,
        );
        Ok(result)
    }

    fn merge_cleanup_result(into: &mut ColdTierCleanupResult, add: ColdTierCleanupResult) {
        into.scanned_devices = into.scanned_devices.saturating_add(add.scanned_devices);
        into.attempted_victims = into.attempted_victims.saturating_add(add.attempted_victims);
        into.freed_backings = into.freed_backings.saturating_add(add.freed_backings);
        into.skipped_backings = into.skipped_backings.saturating_add(add.skipped_backings);
        into.restored_devices = into.restored_devices.saturating_add(add.restored_devices);
        into.reached_low_watermark |= add.reached_low_watermark;
    }

    fn free_managed_nof_targets_until_low_watermark(
        &self,
        high_bytes: u64,
        low_bytes: u64,
        max_targets: usize,
        max_victims_per_target: usize,
    ) -> Result<ColdTierCleanupResult> {
        let targets = self
            .cold_tier_devices
            .nof_targets
            .locally_owned_managed_target_ids()
            .into_iter()
            .filter_map(|target_id| match self.managed_nof_used_bytes(&target_id) {
                Ok(Some(used_bytes)) if used_bytes >= high_bytes => {
                    Some(Ok((target_id, used_bytes)))
                }
                Ok(_) => None,
                Err(error) => Some(Err(error)),
            })
            .collect::<Result<Vec<_>>>()?;
        self.free_targets_until_low_watermark(targets, low_bytes, max_targets, |target_id| {
            self.free_managed_nof_target_until_low_watermark(
                target_id,
                low_bytes,
                max_victims_per_target,
            )
        })
    }

    fn free_physical_nof_targets_until_low_watermark(
        &self,
        high_bytes: u64,
        low_bytes: u64,
        max_targets: usize,
        max_victims_per_target: usize,
    ) -> Result<ColdTierCleanupResult> {
        let targets = self
            .cold_tier_devices
            .nof_targets
            .physical_target_ids()
            .into_iter()
            .filter_map(|target_id| {
                if !self
                    .cold_tier_devices
                    .nof_targets
                    .controls_physical_target(&target_id)
                {
                    return None;
                }
                match self.physical_nof_used_bytes(&target_id) {
                    Ok(Some(used_bytes)) if used_bytes >= high_bytes => {
                        Some(Ok((target_id, used_bytes)))
                    }
                    Ok(_) => None,
                    Err(error) => Some(Err(error)),
                }
            })
            .collect::<Result<Vec<_>>>()?;
        self.free_targets_until_low_watermark(targets, low_bytes, max_targets, |target_id| {
            Self::free_backings_until_low_watermark(
                low_bytes,
                max_victims_per_target,
                || self.physical_nof_used_bytes(target_id),
                || self.free_one_cold_tier_backing_lru(target_id, true),
            )
        })
    }

    fn physical_nof_used_bytes(&self, target_id: &str) -> Result<Option<u64>> {
        let Some(health) = self
            .cold_tier_devices
            .nof_targets
            .refresh_physical_target_health(target_id)?
        else {
            return Ok(None);
        };
        Ok(match (health.capacity_bytes, health.available_bytes) {
            (Some(capacity), Some(available)) => Some(capacity.saturating_sub(available)),
            _ => None,
        })
    }

    fn free_targets_until_low_watermark(
        &self,
        mut targets: Vec<(String, u64)>,
        low_bytes: u64,
        max_targets: usize,
        mut free_target: impl FnMut(&str) -> Result<ColdTierCleanupResult>,
    ) -> Result<ColdTierCleanupResult> {
        targets.sort_by_key(|(_, used_bytes)| std::cmp::Reverse(*used_bytes));
        let mut result = ColdTierCleanupResult {
            scanned_devices: targets.len(),
            reached_low_watermark: targets.is_empty(),
            ..ColdTierCleanupResult::default()
        };
        for (target_id, used_bytes) in targets.into_iter().take(max_targets.max(1)) {
            if used_bytes <= low_bytes {
                result.reached_low_watermark = true;
                continue;
            }
            let Some(_guard) = self.cold_tier_cleanup.try_start_device(&target_id) else {
                result.skipped_backings = result.skipped_backings.saturating_add(1);
                continue;
            };
            Self::merge_cleanup_result(&mut result, free_target(&target_id)?);
        }
        Ok(result)
    }

    fn free_managed_nof_target_until_low_watermark(
        &self,
        target_id: &str,
        low_bytes: u64,
        max_victims: usize,
    ) -> Result<ColdTierCleanupResult> {
        Self::free_backings_until_low_watermark(
            low_bytes,
            max_victims,
            || self.managed_nof_used_bytes(target_id),
            || self.free_one_managed_nof_backing(target_id),
        )
    }

    fn managed_nof_used_bytes(&self, target_id: &str) -> Result<Option<u64>> {
        let Some(health) = self
            .cold_tier_devices
            .nof_targets
            .refresh_managed_target_health(target_id)?
        else {
            return Ok(None);
        };
        Ok(match (health.capacity_bytes, health.available_bytes) {
            (Some(capacity), Some(available)) => Some(capacity.saturating_sub(available)),
            _ => None,
        })
    }

    pub(in crate::client) fn manual_free_cold_tier_device_bounded(
        &self,
        device_id: &str,
        max_victims: usize,
    ) -> Result<ColdTierCleanupResult> {
        let Some(device) = self.ensure_cold_tier_device_loaded(device_id)? else {
            return Ok(ColdTierCleanupResult {
                reached_low_watermark: true,
                ..ColdTierCleanupResult::default()
            });
        };
        let low_bytes = self.cold_tier_devices.low_bytes().unwrap_or(0);
        let Some(_guard) = self.cold_tier_cleanup.try_start_device(device_id) else {
            return Ok(ColdTierCleanupResult {
                scanned_devices: 1,
                skipped_backings: 1,
                reached_low_watermark: device.used_bytes.saturating_add(device.reserved_bytes)
                    <= low_bytes,
                ..ColdTierCleanupResult::default()
            });
        };
        let mut result =
            self.free_cold_tier_device_until_low_watermark(device_id, low_bytes, max_victims)?;
        result.scanned_devices = 1;
        Ok(result)
    }

    fn free_cold_tier_device_until_low_watermark(
        &self,
        device_id: &str,
        low_bytes: u64,
        max_victims: usize,
    ) -> Result<ColdTierCleanupResult> {
        Self::free_backings_until_low_watermark(
            low_bytes,
            max_victims,
            || {
                Ok(self
                    .cold_tier_devices
                    .get_device(device_id)?
                    .map(|device| device.used_bytes.saturating_add(device.reserved_bytes)))
            },
            || self.free_one_cold_tier_backing_lru(device_id, false),
        )
    }

    fn free_backings_until_low_watermark(
        low_bytes: u64,
        max_victims: usize,
        mut used_bytes: impl FnMut() -> Result<Option<u64>>,
        mut free_one: impl FnMut() -> Result<bool>,
    ) -> Result<ColdTierCleanupResult> {
        let mut result = ColdTierCleanupResult::default();
        for _ in 0..max_victims.max(1) {
            let Some(used_bytes) = used_bytes()? else {
                result.reached_low_watermark = true;
                break;
            };
            if used_bytes <= low_bytes {
                result.reached_low_watermark = true;
                break;
            }
            result.attempted_victims = result.attempted_victims.saturating_add(1);
            if free_one()? {
                result.freed_backings = result.freed_backings.saturating_add(1);
            } else {
                result.skipped_backings = result.skipped_backings.saturating_add(1);
                break;
            }
        }
        Ok(result)
    }

    /// Inline GC triggered by offload device selection failure.
    ///
    /// When offload cannot find a device with enough capacity for `needed_length`
    /// bytes, this function tries to free cold backings on local devices to make
    /// room.  It marks Materialized cold backings as PendingDelete and immediately
    /// garbage-collects them (deleting disk data and updating `used_bytes`).
    ///
    /// Uses the same per-device `try_start_device` guard as background GC,
    /// ensuring at most one GC operation per device at any time.  If the
    /// background GC already holds the guard for a device, that device is
    /// skipped (and vice versa).
    ///
    /// Returns the total bytes freed across all devices.
    pub(in super::super) fn try_inline_gc_for_offload(&self, needed_length: u64) -> Result<u64> {
        const MAX_INLINE_GC_VICTIMS: usize = 8;

        let snapshot = match self.cold_tier_devices.devices.lock().snapshot() {
            Some(s) => s,
            None => return Ok(0),
        };

        let mut total_freed = 0u64;
        for device in &snapshot {
            // Only GC on devices owned by this runtime.
            if device.stable_id != self.runtime.stable_id.0
                || device.epoch != Some(self.runtime.epoch.0)
            {
                continue;
            }
            // GC both Healthy (capacity tight) and Full (need to reclaim) devices.
            if !matches!(
                device.state,
                ColdTierDeviceState::Healthy | ColdTierDeviceState::Full
            ) {
                continue;
            }
            let Some(capacity) = device.capacity_bytes else {
                continue;
            };
            let projected = device
                .used_bytes
                .saturating_add(device.reserved_bytes)
                .saturating_add(needed_length)
                .saturating_add(self.cold_tier_devices.watermarks.reserve_bytes);
            if projected <= capacity {
                continue; // Already has room — no GC needed.
            }

            // Per-device mutual exclusion with background GC.
            let Some(_guard) = self.cold_tier_cleanup.try_start_device(&device.device_id) else {
                continue; // Another GC in progress on this device — skip.
            };

            // Step 1: Mark Materialized cold backings as PendingDelete.
            let mut marked = 0usize;
            for _ in 0..MAX_INLINE_GC_VICTIMS {
                if self.free_one_cold_tier_backing_lru(&device.device_id, false)? {
                    marked += 1;
                } else {
                    break;
                }
            }

            // Step 2: Garbage-collect PendingDelete backings to free disk space.
            if marked > 0 {
                let gc = self.garbage_collect_pending_delete_backings_bounded_for_device(
                    Some(&device.device_id),
                    marked,
                )?;
                total_freed = total_freed.saturating_add(gc.used_bytes_released);
                info!(
                    runtime = %self.runtime,
                    device_id = %device.device_id,
                    marked,
                    freed_bytes = gc.used_bytes_released,
                    needed_length,
                    "inline_gc_for_offload"
                );
            }
        }

        Ok(total_freed)
    }

    pub(in super::super) fn reclaim_cold_backing_for_route_delete(
        &self,
        route_key: &mooncake_store_core::ObjectKey,
        cold_backing: &mooncake_store_core::ColdBackingRoute,
    ) -> Result<crate::control_plane::ColdReclaimResult> {
        let expected_owner = self
            .cold_tier_devices
            .current_target_owner(cold_tier_device_id(cold_backing), Some(&cold_backing.owner))?;
        if expected_owner != self.runtime {
            return Err(StoreError::InvalidState(format!(
                "cold backing {} belongs to runtime {}, not {}",
                cold_tier_device_id(cold_backing),
                expected_owner,
                self.runtime
            )));
        }
        if self
            .ensure_cold_tier_device_loaded(cold_tier_device_id(cold_backing))?
            .is_none()
        {
            return Err(StoreError::NotFound(format!(
                "cold tier device {} not found",
                cold_tier_device_id(cold_backing)
            )));
        }
        if self.persistent_backing_still_referenced_by_active_route(route_key, cold_backing)? {
            return Ok(crate::control_plane::ColdReclaimResult {
                skipped_still_referenced: true,
                ..crate::control_plane::ColdReclaimResult::default()
            });
        }
        if self.pending_offloads.is_settling(cold_backing) {
            return Err(StoreError::Backpressure(
                "cold backing usage settlement is still in flight".to_string(),
            ));
        }
        let backend = self.cold_tier_devices.backend_for(cold_backing)?;
        let removed_cold_payload = backend_remove_cold_payload(backend.as_ref(), cold_backing)?;
        let removed_pending_source =
            match backend_remove_pending_source(backend.as_ref(), cold_backing) {
                Ok(removed) => removed,
                Err(error) => {
                    self.record_cold_tier_cleanup_error(cold_tier_device_id(cold_backing), &error);
                    tracing::warn!(
                        error = %error,
                        cold_tier_id = %cold_tier_device_id(cold_backing),
                        object_locator = %cold_backing.object_locator,
                        "failed to remove pending source during owner reclaim"
                    );
                    false
                }
            };
        if removed_cold_payload
            && cold_backing.state == mooncake_store_core::ColdBackingState::Materialized
        {
            self.apply_cold_tier_usage_delta(
                cold_tier_device_id(cold_backing),
                -(cold_backing.length as i64),
                0,
            )?;
        }
        info!(
            runtime = %self.runtime,
            cold_tier_id = %cold_tier_device_id(cold_backing),
            object_locator = %cold_backing.object_locator,
            length = cold_backing.length,
            removed_cold_payload,
            removed_pending_source,
            "cold_reclaim_payload_deleted_by_owner"
        );
        Ok(crate::control_plane::ColdReclaimResult {
            removed_cold_payload,
            removed_pending_source,
            skipped_still_referenced: false,
        })
    }

    fn persistent_backing_still_referenced_by_active_route(
        &self,
        route_key: &mooncake_store_core::ObjectKey,
        backing: &mooncake_store_core::ColdBackingRoute,
    ) -> Result<bool> {
        let Some(route) = self.route_ops.directory().cold_backing_route(route_key)? else {
            return Ok(false);
        };
        Ok(route.state == RouteState::Active
            && route
                .cold_backing
                .as_ref()
                .is_some_and(|current| persistent_backing_contains_target(current, backing)))
    }

    pub(in crate::client) fn probe_cold_tier_device(
        &self,
        device_id: &str,
    ) -> Result<ColdTierDeviceRecord> {
        let Some(device) = self.ensure_cold_tier_device_loaded(device_id)? else {
            return Err(StoreError::NotFound(format!(
                "cold tier device {device_id} not found"
            )));
        };
        let cold_backing = mooncake_store_core::ColdBackingRoute {
            owner: self.runtime.clone(),
            cold_tier_id: device.device_id.clone(),
            object_locator: String::new(),
            length: 0,
            checksum: None,
            state: mooncake_store_core::ColdBackingState::Materialized,
            replicas: vec![],
        };
        let mut update = ColdTierDeviceUpdate::new(current_time_ms());
        update.expected_updated_at_ms = Some(device.updated_at_ms);
        match self
            .cold_tier_devices
            .backend_for(&cold_backing)
            .and_then(|backend| backend.health())
        {
            Ok(health) => {
                // Prefer the user-configured capacity (from --cold-tier-capacity-bytes / bootstrap)
                // over the filesystem-reported capacity.  Only fall back to the disk probe
                // when no explicit capacity was ever set.
                update.capacity_bytes = Some(device.capacity_bytes.or(health.capacity_bytes));
                if device.state == ColdTierDeviceState::Failed {
                    update.state = Some(ColdTierDeviceState::Healthy);
                }
                update.last_error = Some(None);
            }
            Err(error) => {
                update.state = Some(ColdTierDeviceState::Failed);
                update.failure_count = Some(device.failure_count.saturating_add(1));
                update.last_error = Some(Some(error.to_string()));
            }
        }
        let updated = self.cold_tier_devices.update_device(device_id, update)?;
        self.cold_tier_devices.upsert(updated.clone());
        Ok(updated)
    }

    fn ensure_cold_tier_device_loaded(
        &self,
        device_id: &str,
    ) -> Result<Option<mooncake_store_core::ColdTierDeviceRecord>> {
        let device = self.cold_tier_devices.get_device(device_id)?;
        if let Some(device) = device.as_ref() {
            self.ensure_cold_tier_device_owned_by_runtime(device)?;
            self.cold_tier_devices.upsert(device.clone());
        }
        Ok(device)
    }

    fn ensure_cold_tier_device_owned_by_runtime(
        &self,
        device: &mooncake_store_core::ColdTierDeviceRecord,
    ) -> Result<()> {
        if device.stable_id != self.runtime.stable_id.0 {
            return Err(StoreError::InvalidState(format!(
                "cold tier device {} belongs to runtime {}, not {}",
                device.device_id, device.stable_id, self.runtime.stable_id.0
            )));
        }
        if let Some(epoch) = device.epoch {
            if epoch != self.runtime.epoch.0 {
                return Err(StoreError::StaleEpoch(format!(
                    "cold tier device {} belongs to epoch {}, not {}",
                    device.device_id, epoch, self.runtime.epoch.0
                )));
            }
        }
        Ok(())
    }

    fn restore_full_cold_tier_devices_below_low_watermark(
        &self,
        low_bytes: Option<u64>,
    ) -> Result<usize> {
        let Some(low_bytes) = low_bytes else {
            return Ok(0);
        };
        let devices = self
            .cold_tier_devices
            .list_devices(&mooncake_store_core::ColdTierDeviceFilter::default())?;
        let mut restored = 0usize;
        for device in devices
            .into_iter()
            .filter(|device| device.stable_id == self.runtime.stable_id.0)
            .filter(|device| device.state == mooncake_store_core::ColdTierDeviceState::Full)
            .filter(|device| device.used_bytes.saturating_add(device.reserved_bytes) <= low_bytes)
        {
            let mut update = mooncake_store_core::ColdTierDeviceUpdate::new(current_time_ms());
            update.expected_updated_at_ms = Some(device.updated_at_ms);
            update.state = Some(mooncake_store_core::ColdTierDeviceState::Healthy);
            update.last_error = Some(None);
            let updated = self
                .cold_tier_devices
                .update_device(&device.device_id, update)?;
            self.cold_tier_devices.upsert(updated);
            restored = restored.saturating_add(1);
        }
        Ok(restored)
    }

    fn free_one_cold_tier_backing_lru(
        &self,
        device_id: &str,
        reclaim_immediately: bool,
    ) -> Result<bool> {
        Self::free_one_clock_backing(
            || self.hot_replicas.candidate_budget(),
            || {
                self.hot_replicas.pick_victim(
                    None,
                    self.offload_priority.eviction_policy,
                    self.offload_priority.eviction_scan_limit,
                )
            },
            |victim| {
                if !self.free_cold_tier_candidate(victim, device_id)? {
                    return Ok(false);
                }
                if !reclaim_immediately {
                    return Ok(true);
                }
                // The provider reports capacity, not per-route usage, so a watermark pass must
                // delete the value in the same pass that marks it.
                let Some(route) = self.route_ops.load_route(&victim.route_key)? else {
                    return Ok(true);
                };
                let Some(backing) = route.cold_backing.clone() else {
                    return Ok(true);
                };
                let mut result = PendingDeleteGcResult::default();
                Ok(matches!(
                    self.reclaim_pending_delete_cold_route(&route, &backing, &mut result)?,
                    ColdReclaimDisposition::Reclaimed | ColdReclaimDisposition::Gone
                ))
            },
            || self.rebuild_clock(),
        )
    }

    fn free_cold_tier_candidate(&self, victim: &ClockEntryId, device_id: &str) -> Result<bool> {
        let Some(route) = self.route_ops.load_route(&victim.route_key)? else {
            self.hot_replicas.remove_id(victim);
            return Ok(false);
        };
        if route.is_hard_pinned() {
            return Ok(false);
        }
        if route.state != RouteState::Active {
            self.hot_replicas.remove_id(victim);
            return Ok(false);
        }
        let Some(cold_backing) = route.cold_backing.as_ref() else {
            self.sync_route(&route);
            return Ok(false);
        };
        if cold_backing.cold_tier_id != device_id {
            self.sync_route(&route);
            return Ok(false);
        }
        if self
            .mark_materialized_cold_backing_pending_delete(&route, cold_backing, true)?
            .is_some()
        {
            info!(
                runtime = %self.runtime,
                key = %route.key.0,
                device_id,
                cold_backing_length = cold_backing.length,
                "cold_tier_backing_marked_pending_delete"
            );
            return Ok(true);
        }
        Ok(false)
    }

    fn free_one_managed_nof_backing(&self, target_id: &str) -> Result<bool> {
        let preferred = nof_backing_clock_segment(target_id);
        Self::free_one_clock_backing(
            || self.nof_backings.candidate_budget(),
            || {
                self.nof_backings.pick_victim(
                    Some(&preferred),
                    self.offload_priority.eviction_policy,
                    self.offload_priority.eviction_scan_limit,
                )
            },
            |victim| self.free_managed_nof_candidate(victim, target_id),
            || {
                let routes = self
                    .cold_tier_devices
                    .nof_targets
                    .list_managed_routes(target_id)?;
                self.nof_backings.sync_nof_routes(&routes, &self.runtime);
                Ok(())
            },
        )
    }

    fn free_one_clock_backing(
        candidate_budget: impl Fn() -> usize,
        mut pick_victim: impl FnMut() -> Option<ClockEntryId>,
        mut free_candidate: impl FnMut(&ClockEntryId) -> Result<bool>,
        mut rebuild: impl FnMut() -> Result<()>,
    ) -> Result<bool> {
        for pass in 0..=1usize {
            for _ in 0..candidate_budget().max(1) {
                let Some(victim) = pick_victim() else {
                    break;
                };
                if free_candidate(&victim)? {
                    return Ok(true);
                }
            }
            if pass == 0 {
                rebuild()?;
            }
        }
        Ok(false)
    }

    fn free_managed_nof_candidate(&self, victim: &ClockEntryId, target_id: &str) -> Result<bool> {
        let Some(route) = self.route_ops.load_route(&victim.route_key)? else {
            self.nof_backings.remove_id(victim);
            return Ok(false);
        };
        if route.is_hard_pinned() {
            return Ok(false);
        }
        let Some(backing) = route.nof_backing.as_ref() else {
            self.nof_backings.remove_id(victim);
            return Ok(false);
        };
        if route.state != RouteState::Active
            || backing.state != mooncake_store_core::ColdBackingState::Materialized
            || !backing
                .all_targets()
                .any(|(backing_target_id, _, _)| backing_target_id == target_id)
        {
            self.sync_route(&route);
            return Ok(false);
        }
        match self
            .cold_tier_devices
            .nof_targets
            .release_managed_target(target_id, route.clone())
        {
            Ok(next) => {
                info!(
                    runtime = %self.runtime,
                    key = %route.key.0,
                    target_id,
                    nof_backing_length = backing.length,
                    "managed_nof_backing_released_for_watermark"
                );
                self.sync_route(&next);
                Ok(true)
            }
            Err(StoreError::Conflict(_)) => Ok(false),
            Err(error) => Err(error),
        }
    }

    fn retry_managed_nof_deletes(
        &self,
        max_targets: usize,
        max_routes_per_target: usize,
    ) -> Result<ColdTierCleanupResult> {
        let targets = self
            .cold_tier_devices
            .nof_targets
            .locally_owned_managed_target_ids();
        let mut result = ColdTierCleanupResult::default();
        for target_id in targets.into_iter().take(max_targets.max(1)) {
            for indexed in self
                .cold_tier_devices
                .nof_targets
                .list_managed_routes(&target_id)?
                .into_iter()
                .take(max_routes_per_target.max(1))
            {
                let Some(route) = self.route_ops.load_route(&indexed.key)? else {
                    continue;
                };
                let Some(backing) = route.nof_backing.as_ref() else {
                    continue;
                };
                if route.state != RouteState::Deleting {
                    continue;
                }
                if !backing
                    .all_targets()
                    .any(|(backing_target_id, _, _)| backing_target_id == target_id)
                {
                    continue;
                }
                let route_key = route.key.clone();
                result.attempted_victims = result.attempted_victims.saturating_add(1);
                match self
                    .cold_tier_devices
                    .nof_targets
                    .release_managed_target(&target_id, route)
                {
                    Ok(next) => {
                        result.freed_backings = result.freed_backings.saturating_add(1);
                        self.sync_route(&next);
                    }
                    Err(StoreError::Conflict(_)) => {
                        result.skipped_backings = result.skipped_backings.saturating_add(1);
                    }
                    Err(error) => {
                        result.skipped_backings = result.skipped_backings.saturating_add(1);
                        warn!(
                            runtime = %self.runtime,
                            key = %route_key.0,
                            target_id,
                            error = %error,
                            "managed NoF pending release will be retried"
                        );
                    }
                }
            }
        }
        Ok(result)
    }

    fn downline_unhealthy_managed_nof_targets(
        &self,
        max_targets: usize,
        max_routes_per_target: usize,
    ) -> Result<ColdTierCleanupResult> {
        let targets = self
            .cold_tier_devices
            .nof_targets
            .managed_downline_ready_target_ids();
        let mut result = ColdTierCleanupResult {
            scanned_devices: targets.len(),
            reached_low_watermark: targets.is_empty(),
            ..ColdTierCleanupResult::default()
        };
        for target_id in targets.into_iter().take(max_targets.max(1)) {
            let Some(_guard) = self.cold_tier_cleanup.try_start_device(&target_id) else {
                result.skipped_backings = result.skipped_backings.saturating_add(1);
                continue;
            };
            let target_result =
                self.downline_managed_nof_target(&target_id, max_routes_per_target)?;
            Self::merge_cleanup_result(&mut result, target_result);
        }
        Ok(result)
    }

    fn downline_managed_nof_target(
        &self,
        target_id: &str,
        max_routes: usize,
    ) -> Result<ColdTierCleanupResult> {
        let routes = self
            .cold_tier_devices
            .nof_targets
            .list_managed_routes(target_id)?;
        let mut result = ColdTierCleanupResult::default();
        for indexed_route in routes.into_iter().take(max_routes.max(1)) {
            result.attempted_victims = result.attempted_victims.saturating_add(1);
            let Some(route) = self.route_ops.load_route(&indexed_route.key)? else {
                self.hot_replicas.remove_key(&indexed_route.key);
                self.nof_backings.remove_key(&indexed_route.key);
                continue;
            };
            let Some(backing) = route.nof_backing.as_ref() else {
                continue;
            };
            if !backing
                .all_targets()
                .any(|(backing_target_id, _, _)| backing_target_id == target_id)
            {
                self.sync_route(&route);
                continue;
            }
            match self
                .cold_tier_devices
                .nof_targets
                .forget_managed_target_route(target_id, route.clone())
            {
                Ok(next) => {
                    result.freed_backings = result.freed_backings.saturating_add(1);
                    self.sync_route(&next);
                    info!(
                        runtime = %self.runtime,
                        key = %route.key.0,
                        target_id,
                        "managed_nof_target_downlined"
                    );
                }
                Err(StoreError::Conflict(_)) => {
                    result.skipped_backings = result.skipped_backings.saturating_add(1);
                    if let Some(current) = self.route_ops.load_route(&route.key)? {
                        self.sync_route(&current);
                    } else {
                        self.hot_replicas.remove_key(&route.key);
                        self.nof_backings.remove_key(&route.key);
                    }
                }
                Err(error) => {
                    result.skipped_backings = result.skipped_backings.saturating_add(1);
                    tracing::warn!(
                        target_id,
                        key = %route.key.0,
                        error = %error,
                        "managed NoF target downline failed"
                    );
                }
            }
        }
        Ok(result)
    }

    pub(in super::super) fn materialize_pending_offloads(&self) -> Result<usize> {
        self.materialize_pending_offloads_bounded(DEFAULT_OFFLOAD_MATERIALIZE_BATCH)
    }

    pub(in super::super) fn materialize_pending_offloads_foreground_kick(&self) -> Result<usize> {
        self.materialize_pending_offloads_bounded(
            self.cold_tier_devices.foreground_offload_kick_batch(),
        )
    }

    pub(in super::super) fn record_cold_tier_observability_snapshots(&self) {
        let device_snapshot = self.cold_tier_devices.observability_snapshot();
        registry::record_cold_tier_device_metrics(registry::ColdTierDeviceMetrics {
            runtime: &self.runtime.stable_id.0,
            total_devices: device_snapshot.total_devices,
            schedulable_devices: device_snapshot.schedulable_devices,
            total_used_bytes: device_snapshot.total_used_bytes,
            total_reserved_bytes: device_snapshot.total_reserved_bytes,
            total_capacity_bytes: device_snapshot.total_capacity_bytes,
            by_state: device_snapshot.by_state.into_iter().collect(),
        });
        let offload_snapshot = self.pending_offloads.observability_snapshot(Instant::now());
        registry::record_cold_tier_pending_offload_metrics(
            registry::ColdTierPendingOffloadMetrics {
                runtime: &self.runtime.stable_id.0,
                total_pending: offload_snapshot.total_pending,
                ready: offload_snapshot.ready,
                delayed: offload_snapshot.delayed,
                max_attempts: offload_snapshot.max_attempts,
                total_attempts: offload_snapshot.total_attempts,
            },
        );
        let reclaim_snapshot = self.state.lock().reclaim_queue_snapshot(now_ms());
        registry::record_cold_tier_reclaim_metrics(registry::ColdTierReclaimMetrics {
            runtime: &self.runtime.stable_id.0,
            total_pending: reclaim_snapshot.total_pending,
            due: reclaim_snapshot.due,
            cold_backing_reclaims: reclaim_snapshot.cold_backing_reclaims,
            hot_segment_reclaims: reclaim_snapshot.hot_segment_reclaims,
            by_qos_tier: reclaim_snapshot
                .by_qos_tier
                .iter()
                .map(|(qos_tier, count)| (qos_tier.as_str(), *count))
                .collect(),
            by_policy_rank: reclaim_snapshot.by_policy_rank.into_iter().collect(),
        });
    }

    pub(in crate::client) fn materialize_pending_offloads_bounded(
        &self,
        max_tasks: usize,
    ) -> Result<usize> {
        crate::client::cold_tier::materialize_pending_offloads_bounded(self, max_tasks)
    }

    pub(in super::super) fn prepare_pending_offload_entries(
        &self,
        entries: Vec<PendingOffloadEntry>,
    ) -> Result<Vec<PendingOffloadMaterialization>> {
        crate::client::cold_tier::prepare_pending_offload_entries(self, entries)
    }

    pub(in super::super) fn prepare_pending_offload_entry(
        &self,
        entry: PendingOffloadEntry,
        route: Option<super::super::ObjectRoute>,
        devices: &BTreeMap<String, ColdTierDeviceRecord>,
    ) -> Result<PendingOffloadPrepareOutcome> {
        crate::client::cold_tier::prepare_pending_offload_entry(self, entry, route, devices)
    }

    pub(in super::super) fn materialize_prepared_pending_offload_batch(
        &self,
        pending: &[PendingOffloadMaterialization],
        first_error: &mut Option<StoreError>,
    ) -> Result<usize> {
        crate::client::cold_tier::materialize_prepared_pending_offload_batch(
            self,
            pending,
            first_error,
        )
    }

    fn record_cold_tier_cleanup_error(&self, device_id: &str, error: &StoreError) {
        let Ok(Some(device)) = self.cold_tier_devices.get_device(device_id) else {
            return;
        };
        let mut update = mooncake_store_core::ColdTierDeviceUpdate::new(current_time_ms());
        update.expected_updated_at_ms = Some(device.updated_at_ms);
        update.failure_count = Some(device.failure_count.saturating_add(1));
        update.last_error = Some(Some(error.to_string()));
        if let Ok(updated) = self.cold_tier_devices.update_device(device_id, update) {
            self.cold_tier_devices.upsert(updated);
        }
    }

    pub(in crate::client) fn unregister_cold_tier_devices_on_shutdown(&self) {
        let devices = match self.cold_tier_devices.list_devices(
            &mooncake_store_core::ColdTierDeviceFilter {
                stable_id: Some(self.runtime.stable_id.0.clone()),
                ..mooncake_store_core::ColdTierDeviceFilter::default()
            },
        ) {
            Ok(devices) => devices,
            Err(error) => {
                tracing::warn!(error = %error, runtime = %self.runtime, "cold-tier device shutdown unregister failed to list devices");
                return;
            }
        };
        let mut unregistered = 0usize;
        for device in devices.into_iter().filter(|device| {
            device.epoch == Some(self.runtime.epoch.0)
                && device.state != mooncake_store_core::ColdTierDeviceState::Unregistered
        }) {
            let mut update = mooncake_store_core::ColdTierDeviceUpdate::new(current_time_ms());
            update.expected_updated_at_ms = Some(device.updated_at_ms);
            update.epoch = Some(None);
            update.root_dir = Some(None);
            update.state = Some(mooncake_store_core::ColdTierDeviceState::Unregistered);
            update.reserved_bytes = Some(0);
            update.last_error = Some(None);
            match self
                .cold_tier_devices
                .update_device(&device.device_id, update)
            {
                Ok(updated) => {
                    self.cold_tier_devices.upsert(updated);
                    unregistered = unregistered.saturating_add(1);
                }
                Err(error) => {
                    tracing::warn!(
                        error = %error,
                        runtime = %self.runtime,
                        device_id = %device.device_id,
                        "cold-tier device shutdown unregister failed"
                    );
                }
            }
        }
    }

    pub(in crate::client) fn release_nof_ownership_on_shutdown(
        &self,
        remote: &crate::client::remote::RemoteAccess,
    ) {
        self.cold_tier_devices
            .release_nof_ownership_on_shutdown(remote);
    }
}

const DEFAULT_EXTENT_ORPHAN_SWEEP_INTERVAL_MS: u64 = 300_000;
const DEFAULT_EXTENT_ORPHAN_SWEEP_GRACE_MS: u64 = 300_000;
const DEFAULT_EXTENT_ORPHAN_SWEEP_SEGMENTS: usize = 8;

fn extent_orphan_sweep_env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(default)
}

fn extent_orphan_sweep_interval_ms() -> u64 {
    extent_orphan_sweep_env_u64(
        "MC_STORE_RS_EXTENT_ORPHAN_SWEEP_INTERVAL_MS",
        DEFAULT_EXTENT_ORPHAN_SWEEP_INTERVAL_MS,
    )
    .max(1_000)
}

/// Payload written this recently may still be waiting for its route CAS, so a
/// sweep never treats it as an orphan.
fn extent_orphan_sweep_grace_ms() -> u64 {
    extent_orphan_sweep_env_u64(
        "MC_STORE_RS_EXTENT_ORPHAN_SWEEP_GRACE_MS",
        DEFAULT_EXTENT_ORPHAN_SWEEP_GRACE_MS,
    )
}

fn extent_orphan_sweep_max_segments() -> usize {
    usize::try_from(extent_orphan_sweep_env_u64(
        "MC_STORE_RS_EXTENT_ORPHAN_SWEEP_SEGMENTS",
        DEFAULT_EXTENT_ORPHAN_SWEEP_SEGMENTS as u64,
    ))
    .unwrap_or(DEFAULT_EXTENT_ORPHAN_SWEEP_SEGMENTS)
    .max(1)
}
