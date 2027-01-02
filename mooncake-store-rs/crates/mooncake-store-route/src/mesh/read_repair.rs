use std::collections::BTreeMap;

use mooncake_store_authority::{RouteAuthorityObservation, RouteAuthorityValue, RouteCasRequest};
use mooncake_store_core::{ClientLease, ObjectKey};

pub(crate) type RouteReadRepairState = Vec<RouteAuthorityObservation>;

pub(crate) fn set_repair_observation(
    state: &mut RouteReadRepairState,
    rank: usize,
    observation: RouteAuthorityObservation,
) {
    if let Some(slot) = state.get_mut(rank) {
        *slot = observation;
    }
}

pub(crate) fn compute_backfill_requests<S: AsRef<[ClientLease]>>(
    keys: &[ObjectKey],
    selections: &[S],
    resolved: &[Option<RouteAuthorityValue>],
    repairs: &[RouteReadRepairState],
) -> BTreeMap<String, (ClientLease, Vec<RouteCasRequest>)> {
    debug_assert_eq!(keys.len(), resolved.len());
    debug_assert_eq!(keys.len(), selections.len());
    debug_assert_eq!(keys.len(), repairs.len());
    let mut backfills = BTreeMap::<String, (ClientLease, Vec<RouteCasRequest>)>::new();
    for (index, route) in resolved.iter().enumerate() {
        let Some(route) = route.as_ref() else {
            continue;
        };
        for (rank, authority) in selections[index].as_ref().iter().enumerate() {
            if let Some(request) = repairs[index].get(rank).and_then(|observed| {
                RouteAuthorityObservation::repair_request(&keys[index], route, observed)
            }) {
                backfills
                    .entry(authority.runtime.stable_id.0.clone())
                    .or_insert_with(|| (authority.clone(), Vec::new()))
                    .1
                    .push(request);
            }
        }
    }
    backfills
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mesh::selection::RouteAuthoritySelection;
    use mooncake_store_core::{
        ClientEndpointSet, ClientEpoch, ClientLifecycleState, ClientRuntimeId,
        CompatibilityDescriptor, ObjectRoute, ReplicaRoute, ReplicaTier, RouteState, RouteVersion,
        SegmentName,
    };

    fn test_lease(id: &str) -> ClientLease {
        ClientLease {
            runtime: ClientRuntimeId::new(id, ClientEpoch(1)),
            state: ClientLifecycleState::Active,
            expires_at_ms: u64::MAX,
            compatibility: CompatibilityDescriptor::mooncake_v1(),
            endpoints: ClientEndpointSet::default(),
        }
    }

    fn test_route(key: &str, version: u64) -> ObjectRoute {
        ObjectRoute {
            storage_policy: None,
            key: ObjectKey::new(key.to_string()),
            namespace: None,
            logical_key: None,
            canonical_key: None,
            sharing_scope: None,
            qos_tier: None,
            version: RouteVersion(version),
            state: RouteState::Active,
            compatibility: CompatibilityDescriptor::mooncake_v1(),
            replicas: vec![ReplicaRoute {
                owner: ClientRuntimeId::new("owner", ClientEpoch(1)),
                segment_name: SegmentName::new("seg".to_string()),
                allocation_id: None,
                segment_offset: 0,
                length: 100,
                checksum: Some(42),
                offset: Some(0),
                tier: ReplicaTier::Dram,
                priority: 0,
            }],
            cold_backing: None,
            nof_backing: None,
        }
    }

    #[test]
    fn compute_backfill_groups_by_authority() {
        let auth_a = test_lease("auth-a");
        let auth_b = test_lease("auth-b");
        let keys = vec![
            ObjectKey::new("k1".to_string()),
            ObjectKey::new("k2".to_string()),
        ];
        let selections = vec![
            RouteAuthoritySelection {
                authorities: vec![auth_a.clone(), auth_b.clone()],
            },
            RouteAuthoritySelection {
                authorities: vec![auth_a.clone(), auth_b.clone()],
            },
        ];
        let resolved = vec![
            Some(RouteAuthorityValue::Route(Box::new(test_route("k1", 3)))),
            Some(RouteAuthorityValue::Route(Box::new(test_route("k2", 2)))),
        ];
        let repairs = vec![
            vec![
                RouteAuthorityObservation::Present(RouteAuthorityValue::Route(Box::new(
                    test_route("k1", 3),
                ))),
                RouteAuthorityObservation::Missing,
            ],
            vec![
                RouteAuthorityObservation::Present(RouteAuthorityValue::Route(Box::new(
                    test_route("k2", 2),
                ))),
                RouteAuthorityObservation::Missing,
            ],
        ];
        let backfills = compute_backfill_requests(&keys, &selections, &resolved, &repairs);
        assert_eq!(backfills.len(), 1);
        let (_, (lease, reqs)) = backfills.into_iter().next().unwrap();
        assert_eq!(lease.runtime.stable_id.0, "auth-b");
        assert_eq!(reqs.len(), 2);
    }

    #[test]
    fn merge_fresher_route_prefers_materialized_nof_only_route_over_unreadable() {
        struct ReadableFilterGuard(&'static str);
        impl Drop for ReadableFilterGuard {
            fn drop(&mut self) {
                crate::update_readable_filter(self.0, None);
            }
        }

        let namespace = "read-repair-nof-readable-test";
        let _guard = ReadableFilterGuard(namespace);
        crate::update_readable_filter(namespace, Some(std::collections::BTreeSet::new()));

        let key = ObjectKey::new("key-nof".to_string());
        let mut unreadable = test_route("key-nof", 3);
        unreadable.replicas.clear();
        unreadable.nof_backing = Some(mooncake_store_core::NofBackingRoute {
            target_id: "nof-target".to_string(),
            owner: ClientRuntimeId::new("owner", ClientEpoch(1)),
            object_locator: "loc-pending".to_string(),
            length: 100,
            checksum: Some(42),
            state: mooncake_store_core::ColdBackingState::PendingOffload,
            replicas: Vec::new(),
        });

        let mut materialized_nof = unreadable.clone();
        materialized_nof.nof_backing.as_mut().unwrap().state =
            mooncake_store_core::ColdBackingState::Materialized;

        for (first, second) in [
            (unreadable.clone(), materialized_nof.clone()),
            (materialized_nof.clone(), unreadable.clone()),
        ] {
            let mut current = Some(RouteAuthorityValue::Route(Box::new(first.clone())));
            RouteAuthorityValue::merge_into(
                &mut current,
                RouteAuthorityValue::Route(Box::new(second.clone())),
                "auth-a",
                &key,
                |route| crate::route_has_readable_replicas(namespace, route),
            );
            assert_eq!(
                current.and_then(RouteAuthorityValue::into_route),
                Some(materialized_nof.clone())
            );

            let mut routes = BTreeMap::new();
            RouteAuthorityValue::merge_listing(&mut routes, first, "auth-a", |route| {
                crate::route_has_readable_replicas(namespace, route)
            });
            RouteAuthorityValue::merge_listing(&mut routes, second, "auth-b", |route| {
                crate::route_has_readable_replicas(namespace, route)
            });
            assert_eq!(routes.get("key-nof"), Some(&materialized_nof));
        }
    }

    #[test]
    fn merge_equal_version_deleting_precedes_readable_active_in_all_orders_and_filter_modes() {
        struct ReadableFilterGuard(&'static str);
        impl Drop for ReadableFilterGuard {
            fn drop(&mut self) {
                crate::update_readable_filter(self.0, None);
            }
        }

        let namespace = "read-repair-equal-version-deleting-test";
        let _guard = ReadableFilterGuard(namespace);

        let key = ObjectKey::new("key-del-fence".to_string());
        let owner = ClientRuntimeId::new("owner", ClientEpoch(1));
        let nof_backing = mooncake_store_core::NofBackingRoute {
            target_id: "nof-target".to_string(),
            owner: owner.clone(),
            object_locator: "loc-fence".to_string(),
            length: 100,
            checksum: Some(42),
            state: mooncake_store_core::ColdBackingState::Materialized,
            replicas: Vec::new(),
        };

        let mut active = test_route("key-del-fence", 4);
        active.state = RouteState::Active;
        active.nof_backing = Some(nof_backing.clone());

        let mut deleting = active.clone();
        deleting.state = RouteState::Deleting;
        deleting.replicas.clear();

        for filter in [
            None,
            Some(std::collections::BTreeSet::new()),
            Some(std::collections::BTreeSet::from([owner.clone()])),
        ] {
            crate::update_readable_filter(namespace, filter);

            for (first, second) in [
                (deleting.clone(), active.clone()),
                (active.clone(), deleting.clone()),
            ] {
                let mut merged_val = Some(RouteAuthorityValue::Route(Box::new(first.clone())));
                RouteAuthorityValue::merge_into(
                    &mut merged_val,
                    RouteAuthorityValue::Route(Box::new(second.clone())),
                    "auth-b",
                    &key,
                    |route| crate::route_has_readable_replicas(namespace, route),
                );
                assert_eq!(
                    merged_val,
                    Some(RouteAuthorityValue::Route(Box::new(deleting.clone())))
                );

                // Read repair must never replace Deleting(v4) with Active(v4); instead
                // it repairs Active(v4) to Deleting(v4) while preserving nof_backing.
                let best = merged_val.unwrap();
                assert!(RouteAuthorityObservation::repair_request(
                    &key,
                    &best,
                    &RouteAuthorityObservation::Present(RouteAuthorityValue::Route(Box::new(
                        deleting.clone(),
                    ))),
                )
                .is_none());
                let repair = RouteAuthorityObservation::repair_request(
                    &key,
                    &best,
                    &RouteAuthorityObservation::Present(RouteAuthorityValue::Route(Box::new(
                        active.clone(),
                    ))),
                )
                .expect("stale Active(v4) authority should be repaired to Deleting(v4)");
                assert_eq!(repair.expected, Some(RouteVersion(4)));
                assert_eq!(repair.next, Some(deleting.clone()));

                let mut routes = BTreeMap::new();
                RouteAuthorityValue::merge_listing(&mut routes, first, "auth-a", |route| {
                    crate::route_has_readable_replicas(namespace, route)
                });
                RouteAuthorityValue::merge_listing(&mut routes, second, "auth-b", |route| {
                    crate::route_has_readable_replicas(namespace, route)
                });
                assert_eq!(routes.get("key-del-fence"), Some(&deleting));
            }
        }
    }
}
