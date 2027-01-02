use std::cmp::Ordering;
use std::ops::Range;

use mooncake_store_authority::RouteCasRequest;
use mooncake_store_core::{ClientLease, ClientLifecycleState, ObjectKey, Result};

use crate::shim::RouteMembershipProvider;
use crate::util::{
    compatibility_matches, fnv_finish_stable_id, fnv_key_hash, fnv_prefix_with_namespace,
    route_authority_lifetime, route_capable, route_weight, weighted_rendezvous_score_from_hash,
    RouteAuthorityLifetime,
};

const ROUTE_SCOPE_LABEL: &str = "route_scope";
const INLINE_TOPK_CAP: usize = 8;

#[derive(Clone)]
pub(crate) struct RouteAuthoritySelection {
    pub(crate) authorities: Vec<ClientLease>,
}

impl AsRef<[ClientLease]> for RouteAuthoritySelection {
    fn as_ref(&self) -> &[ClientLease] {
        &self.authorities
    }
}

#[derive(Clone, Copy)]
struct PreparedCandidate<'a> {
    lease: &'a ClientLease,
    stable_id: &'a str,
    weight: f64,
}

/// Precomputed candidate metadata for a fixed `(namespace, candidates)` snapshot.
///
/// Pre-parses `route_ephemeral` and `route_weight` once per snapshot, partitions
/// candidates contiguously by `RouteAuthorityLifetime` (`Durable < Legacy < Ephemeral`),
/// caches the FNV-1a namespace prefix, and tracks whether each tier has uniform
/// weights so homogeneous clusters rank directly by raw `u64` hash without
/// transcendental `f64::ln()` calls.
pub(crate) struct PreparedAuthoritySet<'a> {
    namespace_prefix: u64,
    entries: Vec<PreparedCandidate<'a>>,
    legacy_start: usize,
    ephemeral_start: usize,
    durable_uniform_weight: bool,
    legacy_uniform_weight: bool,
    ephemeral_uniform_weight: bool,
}

impl<'a> PreparedAuthoritySet<'a> {
    pub(crate) fn new(namespace: &str, candidates: &'a [ClientLease]) -> Self {
        let namespace_prefix = fnv_prefix_with_namespace(namespace);
        if candidates.is_empty() {
            return Self {
                namespace_prefix,
                entries: Vec::new(),
                legacy_start: 0,
                ephemeral_start: 0,
                durable_uniform_weight: true,
                legacy_uniform_weight: true,
                ephemeral_uniform_weight: true,
            };
        }

        let mut entries = Vec::with_capacity(candidates.len());
        let first_lifetime = route_authority_lifetime(&candidates[0]);
        let first_weight_bits = route_weight(&candidates[0]).to_bits();
        let mut all_same_lifetime = true;
        let mut all_same_weight = true;

        for lease in candidates {
            let lifetime = route_authority_lifetime(lease);
            let weight = route_weight(lease);
            all_same_lifetime &= lifetime == first_lifetime;
            all_same_weight &= weight.to_bits() == first_weight_bits;
            entries.push(PreparedCandidate {
                lease,
                stable_id: lease.runtime.stable_id.0.as_str(),
                weight,
            });
        }

        let (legacy_start, ephemeral_start) = if all_same_lifetime {
            match first_lifetime {
                RouteAuthorityLifetime::Durable => (entries.len(), entries.len()),
                RouteAuthorityLifetime::Legacy => (0, entries.len()),
                RouteAuthorityLifetime::Ephemeral => (0, 0),
            }
        } else {
            let mut durable = Vec::new();
            let mut legacy = Vec::new();
            let mut ephemeral = Vec::new();
            for entry in entries.drain(..) {
                match route_authority_lifetime(entry.lease) {
                    RouteAuthorityLifetime::Durable => durable.push(entry),
                    RouteAuthorityLifetime::Legacy => legacy.push(entry),
                    RouteAuthorityLifetime::Ephemeral => ephemeral.push(entry),
                }
            }
            let legacy_start = durable.len();
            let ephemeral_start = legacy_start + legacy.len();
            entries.reserve(ephemeral_start + ephemeral.len());
            entries.extend(durable);
            entries.extend(legacy);
            entries.extend(ephemeral);
            (legacy_start, ephemeral_start)
        };

        let all_uniform = all_same_lifetime && all_same_weight;
        let durable_uniform_weight =
            all_uniform || tier_has_uniform_weight(&entries[..legacy_start]);
        let legacy_uniform_weight =
            all_uniform || tier_has_uniform_weight(&entries[legacy_start..ephemeral_start]);
        let ephemeral_uniform_weight =
            all_uniform || tier_has_uniform_weight(&entries[ephemeral_start..]);

        Self {
            namespace_prefix,
            entries,
            legacy_start,
            ephemeral_start,
            durable_uniform_weight,
            legacy_uniform_weight,
            ephemeral_uniform_weight,
        }
    }

    pub(crate) fn ranked_top(&self, key: &ObjectKey, limit: usize) -> Vec<ClientLease> {
        let target = limit.min(self.entries.len());
        if target == 0 {
            return Vec::new();
        }
        let key_prefix = fnv_key_hash(self.namespace_prefix, key.0.as_str());
        let mut out = Vec::with_capacity(target);

        let tiers = [
            (0..self.legacy_start, self.durable_uniform_weight),
            (
                self.legacy_start..self.ephemeral_start,
                self.legacy_uniform_weight,
            ),
            (
                self.ephemeral_start..self.entries.len(),
                self.ephemeral_uniform_weight,
            ),
        ];

        for (range, uniform_weight) in tiers {
            let remaining = target - out.len();
            if remaining == 0 {
                break;
            }
            if range.is_empty() {
                continue;
            }
            if uniform_weight {
                select_top_uniform_hash(&self.entries, range, key_prefix, remaining, &mut out);
            } else {
                select_top_weighted(&self.entries, range, key_prefix, remaining, &mut out);
            }
        }
        out
    }

    pub(crate) fn ranked_all(&self, key: &ObjectKey) -> Vec<ClientLease> {
        if self.entries.is_empty() {
            return Vec::new();
        }
        let key_prefix = fnv_key_hash(self.namespace_prefix, key.0.as_str());
        let mut out = Vec::with_capacity(self.entries.len());

        let tiers = [
            (0..self.legacy_start, self.durable_uniform_weight),
            (
                self.legacy_start..self.ephemeral_start,
                self.legacy_uniform_weight,
            ),
            (
                self.ephemeral_start..self.entries.len(),
                self.ephemeral_uniform_weight,
            ),
        ];

        for (range, uniform_weight) in tiers {
            if range.is_empty() {
                continue;
            }
            let tier = &self.entries[range];
            if uniform_weight {
                let mut scored: Vec<(u64, usize)> = Vec::with_capacity(tier.len());
                for (offset, c) in tier.iter().enumerate() {
                    let hash = fnv_finish_stable_id(key_prefix, c.stable_id);
                    scored.push((hash, offset));
                }
                scored.sort_unstable_by(|left, right| {
                    cmp_uniform_candidate(
                        left.0,
                        tier[left.1].stable_id,
                        right.0,
                        tier[right.1].stable_id,
                    )
                });
                for (_, offset) in scored {
                    out.push(tier[offset].lease.clone());
                }
            } else {
                let mut scored: Vec<(f64, usize)> = Vec::with_capacity(tier.len());
                for (offset, c) in tier.iter().enumerate() {
                    let hash = fnv_finish_stable_id(key_prefix, c.stable_id);
                    let score = weighted_rendezvous_score_from_hash(hash, c.weight);
                    scored.push((score, offset));
                }
                scored.sort_unstable_by(|left, right| {
                    cmp_weighted_candidate(
                        left.0,
                        tier[left.1].stable_id,
                        right.0,
                        tier[right.1].stable_id,
                    )
                });
                for (_, offset) in scored {
                    out.push(tier[offset].lease.clone());
                }
            }
        }
        out
    }

    pub(crate) fn select_for_requests(
        &self,
        requests: &[RouteCasRequest],
        route_topk: usize,
    ) -> Vec<RouteAuthoritySelection> {
        let mut selections = Vec::with_capacity(requests.len());
        for request in requests {
            selections.push(RouteAuthoritySelection {
                authorities: self.ranked_top(&request.key, route_topk),
            });
        }
        selections
    }
}

fn tier_has_uniform_weight(tier: &[PreparedCandidate<'_>]) -> bool {
    let Some(first) = tier.first() else {
        return true;
    };
    let bits = first.weight.to_bits();
    tier[1..].iter().all(|c| c.weight.to_bits() == bits)
}

#[inline]
fn cmp_uniform_candidate(
    left_hash: u64,
    left_id: &str,
    right_hash: u64,
    right_id: &str,
) -> Ordering {
    right_hash
        .cmp(&left_hash)
        .then_with(|| left_id.cmp(right_id))
}

#[inline]
fn cmp_weighted_candidate(
    left_score: f64,
    left_id: &str,
    right_score: f64,
    right_id: &str,
) -> Ordering {
    left_score
        .total_cmp(&right_score)
        .then_with(|| left_id.cmp(right_id))
}

fn select_top_uniform_hash(
    entries: &[PreparedCandidate<'_>],
    range: Range<usize>,
    key_prefix: u64,
    limit: usize,
    out: &mut Vec<ClientLease>,
) {
    let tier = &entries[range];
    if limit == 1 {
        let mut best: Option<(u64, usize)> = None;
        for (offset, c) in tier.iter().enumerate() {
            let hash = fnv_finish_stable_id(key_prefix, c.stable_id);
            let replace = match best {
                None => true,
                Some((best_hash, best_off)) => {
                    cmp_uniform_candidate(hash, c.stable_id, best_hash, tier[best_off].stable_id)
                        .is_lt()
                }
            };
            if replace {
                best = Some((hash, offset));
            }
        }
        if let Some((_, off)) = best {
            out.push(tier[off].lease.clone());
        }
        return;
    }

    if limit <= INLINE_TOPK_CAP {
        let mut buf = [(0u64, 0usize); INLINE_TOPK_CAP];
        let mut len = 0usize;
        for (offset, c) in tier.iter().enumerate() {
            let hash = fnv_finish_stable_id(key_prefix, c.stable_id);
            if len == limit
                && cmp_uniform_candidate(
                    hash,
                    c.stable_id,
                    buf[len - 1].0,
                    tier[buf[len - 1].1].stable_id,
                ) != Ordering::Less
            {
                continue;
            }
            let insert_at = buf[..len].partition_point(|(h, idx)| {
                cmp_uniform_candidate(*h, tier[*idx].stable_id, hash, c.stable_id).is_lt()
            });
            if insert_at < limit {
                if len < limit {
                    buf.copy_within(insert_at..len, insert_at + 1);
                    len += 1;
                } else {
                    buf.copy_within(insert_at..(limit - 1), insert_at + 1);
                }
                buf[insert_at] = (hash, offset);
            }
        }
        for &(_, off) in &buf[..len] {
            out.push(tier[off].lease.clone());
        }
        return;
    }

    let mut top: Vec<(u64, usize)> = Vec::with_capacity(limit);
    for (offset, c) in tier.iter().enumerate() {
        let hash = fnv_finish_stable_id(key_prefix, c.stable_id);
        let insert_at = top.partition_point(|(h, idx)| {
            cmp_uniform_candidate(*h, tier[*idx].stable_id, hash, c.stable_id).is_lt()
        });
        if insert_at < limit {
            top.insert(insert_at, (hash, offset));
            top.truncate(limit);
        }
    }
    for (_, off) in top {
        out.push(tier[off].lease.clone());
    }
}

fn select_top_weighted(
    entries: &[PreparedCandidate<'_>],
    range: Range<usize>,
    key_prefix: u64,
    limit: usize,
    out: &mut Vec<ClientLease>,
) {
    let tier = &entries[range];
    if limit == 1 {
        let mut best: Option<(f64, usize)> = None;
        for (offset, c) in tier.iter().enumerate() {
            let hash = fnv_finish_stable_id(key_prefix, c.stable_id);
            let score = weighted_rendezvous_score_from_hash(hash, c.weight);
            let replace = match best {
                None => true,
                Some((best_score, best_off)) => {
                    cmp_weighted_candidate(score, c.stable_id, best_score, tier[best_off].stable_id)
                        .is_lt()
                }
            };
            if replace {
                best = Some((score, offset));
            }
        }
        if let Some((_, off)) = best {
            out.push(tier[off].lease.clone());
        }
        return;
    }

    if limit <= INLINE_TOPK_CAP {
        let mut buf = [(0.0f64, 0usize); INLINE_TOPK_CAP];
        let mut len = 0usize;
        for (offset, c) in tier.iter().enumerate() {
            let hash = fnv_finish_stable_id(key_prefix, c.stable_id);
            let score = weighted_rendezvous_score_from_hash(hash, c.weight);
            if len == limit
                && cmp_weighted_candidate(
                    score,
                    c.stable_id,
                    buf[len - 1].0,
                    tier[buf[len - 1].1].stable_id,
                ) != Ordering::Less
            {
                continue;
            }
            let insert_at = buf[..len].partition_point(|(s, idx)| {
                cmp_weighted_candidate(*s, tier[*idx].stable_id, score, c.stable_id).is_lt()
            });
            if insert_at < limit {
                if len < limit {
                    buf.copy_within(insert_at..len, insert_at + 1);
                    len += 1;
                } else {
                    buf.copy_within(insert_at..(limit - 1), insert_at + 1);
                }
                buf[insert_at] = (score, offset);
            }
        }
        for &(_, off) in &buf[..len] {
            out.push(tier[off].lease.clone());
        }
        return;
    }

    let mut top: Vec<(f64, usize)> = Vec::with_capacity(limit);
    for (offset, c) in tier.iter().enumerate() {
        let hash = fnv_finish_stable_id(key_prefix, c.stable_id);
        let score = weighted_rendezvous_score_from_hash(hash, c.weight);
        let insert_at = top.partition_point(|(s, idx)| {
            cmp_weighted_candidate(*s, tier[*idx].stable_id, score, c.stable_id).is_lt()
        });
        if insert_at < limit {
            top.insert(insert_at, (score, offset));
            top.truncate(limit);
        }
    }
    for (_, off) in top {
        out.push(tier[off].lease.clone());
    }
}

pub(crate) fn active_route_leases(
    membership: &dyn RouteMembershipProvider,
    force_refresh: bool,
) -> Result<Vec<ClientLease>> {
    let operation = if force_refresh {
        "live_client_snapshot_force_refresh"
    } else {
        "live_client_snapshot"
    };
    let leases = membership.live_clients(force_refresh, operation)?;
    membership.reconcile_suspects(&leases);
    Ok(leases
        .into_iter()
        .filter(|lease| lease.state == ClientLifecycleState::Active && route_capable(lease))
        .filter(|lease| !membership.is_suspect(&lease.runtime))
        .collect())
}

pub(crate) fn authority_candidates(
    membership: &dyn RouteMembershipProvider,
    observer: &ClientLease,
    force_refresh: bool,
) -> Result<Vec<ClientLease>> {
    let route_scope = observer.endpoints.labels.get(ROUTE_SCOPE_LABEL).cloned();
    Ok(deduplicate_authority_candidates(
        active_route_leases(membership, force_refresh)?
            .into_iter()
            .filter(|lease| compatibility_matches(observer, lease))
            .filter(|lease| {
                route_scope.as_ref().is_none_or(|scope| {
                    lease
                        .endpoints
                        .labels
                        .get(ROUTE_SCOPE_LABEL)
                        .is_some_and(|candidate| candidate == scope)
                })
            }),
    ))
}

pub(crate) fn owner_scan_authority_candidates(
    membership: &dyn RouteMembershipProvider,
    observer: &ClientLease,
) -> Result<Vec<ClientLease>> {
    let route_scope = observer.endpoints.labels.get(ROUTE_SCOPE_LABEL).cloned();
    let leases = membership.live_clients(false, "owner_route_scan")?;
    membership.reconcile_suspects(&leases);
    Ok(deduplicate_authority_candidates(
        leases
            .into_iter()
            .filter(|lease| lease.state == ClientLifecycleState::Active && route_capable(lease))
            .filter(|lease| compatibility_matches(observer, lease))
            .filter(|lease| {
                route_scope.as_ref().is_none_or(|scope| {
                    lease
                        .endpoints
                        .labels
                        .get(ROUTE_SCOPE_LABEL)
                        .is_some_and(|candidate| candidate == scope)
                })
            }),
    ))
}

pub(crate) fn retained_authority_candidates(
    membership: &dyn RouteMembershipProvider,
    observer: &ClientLease,
) -> Result<Vec<ClientLease>> {
    let route_scope = observer.endpoints.labels.get(ROUTE_SCOPE_LABEL).cloned();
    Ok(deduplicate_authority_candidates(
        membership
            .retained_live_clients("retained_live_client_snapshot")?
            .into_iter()
            .filter(|lease| {
                lease.state == ClientLifecycleState::Active
                    && route_capable(lease)
                    && compatibility_matches(observer, lease)
            })
            .filter(|lease| {
                route_scope.as_ref().is_none_or(|scope| {
                    lease
                        .endpoints
                        .labels
                        .get(ROUTE_SCOPE_LABEL)
                        .is_some_and(|candidate| candidate == scope)
                })
            }),
    ))
}

fn deduplicate_authority_candidates(
    leases: impl IntoIterator<Item = ClientLease>,
) -> Vec<ClientLease> {
    let iter = leases.into_iter();
    let mut out = Vec::with_capacity(iter.size_hint().0);
    out.extend(iter);
    if out.len() <= 1 {
        return out;
    }
    if out
        .windows(2)
        .all(|w| w[0].runtime.stable_id.0 < w[1].runtime.stable_id.0)
    {
        return out;
    }
    out.sort_by(|left, right| {
        left.runtime
            .stable_id
            .0
            .cmp(&right.runtime.stable_id.0)
            .then_with(|| right.runtime.epoch.cmp(&left.runtime.epoch))
    });
    let mut write = 1usize;
    for read in 1..out.len() {
        if out[read].runtime.stable_id.0 != out[write - 1].runtime.stable_id.0 {
            if write != read {
                out.swap(write, read);
            }
            write += 1;
        }
    }
    out.truncate(write);
    out
}

pub(crate) fn merge_authority_candidates(
    current: &[ClientLease],
    retained: &[ClientLease],
) -> Vec<ClientLease> {
    if retained.is_empty() {
        return current.to_vec();
    }
    if current.is_empty() {
        return deduplicate_authority_candidates(retained.iter().cloned());
    }
    let mut merged = Vec::with_capacity(current.len() + retained.len());
    merged.extend(current.iter().cloned());
    merged.extend(retained.iter().cloned());
    deduplicate_authority_candidates(merged)
}

#[cfg(test)]
pub(crate) fn ranked_authorities(
    namespace: &str,
    candidates: &[ClientLease],
    key: &ObjectKey,
) -> Vec<ClientLease> {
    PreparedAuthoritySet::new(namespace, candidates).ranked_all(key)
}

pub(crate) fn ranked_top_authorities(
    namespace: &str,
    candidates: &[ClientLease],
    key: &ObjectKey,
    limit: usize,
) -> Vec<ClientLease> {
    PreparedAuthoritySet::new(namespace, candidates).ranked_top(key, limit)
}

pub(crate) fn ranked_merged_authorities(
    namespace: &str,
    current: &[ClientLease],
    retained: &[ClientLease],
    key: &ObjectKey,
    limit: usize,
) -> Vec<ClientLease> {
    ranked_top_authorities(
        namespace,
        &merge_authority_candidates(current, retained),
        key,
        limit,
    )
}

pub(crate) fn select_authorities_for_requests(
    namespace: &str,
    candidates: &[ClientLease],
    requests: &[RouteCasRequest],
    route_topk: usize,
) -> Vec<RouteAuthoritySelection> {
    PreparedAuthoritySet::new(namespace, candidates).select_for_requests(requests, route_topk)
}

#[cfg(test)]
mod tests {
    use super::*;
    use mooncake_store_core::{
        ClientEndpointSet, ClientEpoch, ClientRuntimeId, CompatibilityDescriptor,
    };
    use std::collections::BTreeMap;
    use std::time::Instant;

    struct TestMembership {
        leases: Vec<ClientLease>,
        suspects: Vec<ClientRuntimeId>,
    }

    impl RouteMembershipProvider for TestMembership {
        fn live_clients(
            &self,
            _force_refresh: bool,
            _operation: &'static str,
        ) -> Result<Vec<ClientLease>> {
            Ok(self.leases.clone())
        }

        fn reconcile_suspects(&self, _leases: &[ClientLease]) {}

        fn clear_suspect(&self, _runtime: &ClientRuntimeId) {}

        fn is_suspect(&self, runtime: &ClientRuntimeId) -> bool {
            self.suspects.contains(runtime)
        }

        fn mark_suspect(
            &self,
            _runtime: ClientRuntimeId,
            _quarantine_until: Instant,
            _observed: Option<&ClientLease>,
        ) {
        }
    }

    fn make_lease(id: &str) -> ClientLease {
        make_lease_with_labels(id, &[("route", "true")])
    }

    fn make_ephemeral_lease(id: &str) -> ClientLease {
        make_lease_with_labels(id, &[("route", "true"), ("route_ephemeral", "true")])
    }

    fn make_lease_with_labels(id: &str, labels: &[(&str, &str)]) -> ClientLease {
        let mut endpoint_labels = BTreeMap::new();
        for (k, v) in labels {
            endpoint_labels.insert(k.to_string(), v.to_string());
        }
        ClientLease {
            runtime: ClientRuntimeId::new(id, ClientEpoch(1)),
            state: ClientLifecycleState::Active,
            expires_at_ms: u64::MAX,
            compatibility: CompatibilityDescriptor::mooncake_v1(),
            endpoints: ClientEndpointSet {
                labels: endpoint_labels,
                ..ClientEndpointSet::default()
            },
        }
    }

    fn make_lease_epoch(id: &str, epoch: u64) -> ClientLease {
        let mut lease = make_lease(id);
        lease.runtime.epoch = ClientEpoch(epoch);
        lease
    }

    #[test]
    fn ranked_authorities_stable_ordering() {
        let candidates = vec![make_lease("a"), make_lease("b"), make_lease("c")];
        let key = ObjectKey::new("test-key".to_string());
        let first = ranked_authorities("ns", &candidates, &key);
        let second = ranked_authorities("ns", &candidates, &key);
        assert_eq!(
            first
                .iter()
                .map(|l| &l.runtime.stable_id)
                .collect::<Vec<_>>(),
            second
                .iter()
                .map(|l| &l.runtime.stable_id)
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn ranked_top_truncates_to_limit() {
        let candidates: Vec<_> = (0..5).map(|i| make_lease(&format!("node-{i}"))).collect();
        let key = ObjectKey::new("key".to_string());
        let top = ranked_top_authorities("ns", &candidates, &key, 2);
        assert_eq!(top.len(), 2);
    }

    #[test]
    fn merged_candidates_keep_the_highest_epoch_per_stable_id() {
        let current = vec![make_lease_epoch("shared", 1), make_lease("current")];
        let retained = vec![make_lease_epoch("shared", 3), make_lease("retained")];

        let merged = merge_authority_candidates(&current, &retained);

        assert_eq!(merged.len(), 3);
        assert_eq!(
            merged
                .iter()
                .find(|lease| lease.runtime.stable_id.0 == "shared")
                .expect("shared authority should remain")
                .runtime
                .epoch,
            ClientEpoch(3)
        );
    }

    #[test]
    fn merged_authorities_are_ranked_once_before_truncation() {
        let current = vec![make_lease("current-a"), make_lease("current-b")];
        let retained = vec![make_lease("retained-a"), make_lease("retained-b")];
        let key = ObjectKey::new("merged-ranking-key".to_string());

        let actual = ranked_merged_authorities("ns", &current, &retained, &key, 2);
        let expected = ranked_top_authorities(
            "ns",
            &merge_authority_candidates(&current, &retained),
            &key,
            2,
        );

        assert_eq!(actual, expected);
        assert_eq!(actual.len(), 2);
    }

    #[test]
    fn candidates_filter_inactive_leases() {
        let mut inactive = make_lease("inactive");
        inactive.state = ClientLifecycleState::Draining;
        let active = make_lease("active");
        let membership = TestMembership {
            leases: vec![inactive, active.clone()],
            suspects: Vec::new(),
        };
        let observer = make_lease("observer");
        let result = authority_candidates(&membership, &observer, false).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].runtime.stable_id.0, "active");
    }

    #[test]
    fn candidates_filter_suspect_authorities() {
        let suspect = make_lease("suspect-node");
        let healthy = make_lease("healthy-node");
        let membership = TestMembership {
            leases: vec![suspect.clone(), healthy.clone()],
            suspects: vec![suspect.runtime.clone()],
        };
        let observer = make_lease("observer");
        let result = authority_candidates(&membership, &observer, false).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].runtime.stable_id.0, "healthy-node");
    }

    #[test]
    fn owner_scan_candidates_keep_active_suspect_authorities() {
        let suspect = make_lease("suspect-node");
        let healthy = make_lease("healthy-node");
        let membership = TestMembership {
            leases: vec![suspect.clone(), healthy.clone()],
            suspects: vec![suspect.runtime.clone()],
        };
        let observer = make_lease("observer");
        let result = owner_scan_authority_candidates(&membership, &observer).unwrap();
        assert_eq!(
            result
                .iter()
                .map(|lease| lease.runtime.stable_id.0.as_str())
                .collect::<Vec<_>>(),
            vec!["healthy-node", "suspect-node"]
        );
    }

    #[test]
    fn candidates_filter_non_route_capable() {
        let no_route = make_lease_with_labels("no-route", &[]);
        let with_route = make_lease("with-route");
        let membership = TestMembership {
            leases: vec![no_route, with_route],
            suspects: Vec::new(),
        };
        let observer = make_lease("observer");
        let result = authority_candidates(&membership, &observer, false).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].runtime.stable_id.0, "with-route");
    }

    #[test]
    fn candidates_filter_route_scope_mismatch() {
        let scope_a =
            make_lease_with_labels("scope-a", &[("route", "true"), ("route_scope", "gpu")]);
        let scope_b =
            make_lease_with_labels("scope-b", &[("route", "true"), ("route_scope", "cpu")]);
        let no_scope = make_lease("no-scope");
        let membership = TestMembership {
            leases: vec![scope_a, scope_b, no_scope],
            suspects: Vec::new(),
        };
        let observer =
            make_lease_with_labels("observer", &[("route", "true"), ("route_scope", "gpu")]);
        let result = authority_candidates(&membership, &observer, false).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].runtime.stable_id.0, "scope-a");
    }

    #[test]
    fn candidates_deduplicate_by_stable_id_keeps_highest_epoch() {
        let old = make_lease_epoch("node-x", 1);
        let new = make_lease_epoch("node-x", 5);
        let membership = TestMembership {
            leases: vec![old, new],
            suspects: Vec::new(),
        };
        let observer = make_lease("observer");
        let result = authority_candidates(&membership, &observer, false).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].runtime.epoch, ClientEpoch(5));
    }

    #[test]
    fn weight_affects_ranking() {
        let heavy = make_lease_with_labels("heavy", &[("route", "true"), ("route_weight", "10.0")]);
        let light = make_lease_with_labels("light", &[("route", "true"), ("route_weight", "0.1")]);
        let key = ObjectKey::new("test-key".to_string());
        let ranked = ranked_authorities("ns", &[heavy.clone(), light.clone()], &key);
        assert_eq!(ranked[0].runtime.stable_id.0, "heavy");
    }

    #[test]
    fn durable_authorities_rank_before_ephemeral_authorities() {
        let durable = make_lease_with_labels(
            "durable",
            &[
                ("route", "true"),
                ("route_ephemeral", "false"),
                ("route_weight", "0.001"),
            ],
        );
        let ephemeral = make_lease_with_labels(
            "ephemeral",
            &[
                ("route", "true"),
                ("route_ephemeral", "true"),
                ("route_weight", "1000"),
            ],
        );
        let key = ObjectKey::new("test-key".to_string());

        let ranked = ranked_authorities("ns", &[ephemeral, durable], &key);

        assert_eq!(ranked[0].runtime.stable_id.0, "durable");
    }

    #[test]
    fn explicit_durable_then_legacy_then_ephemeral_for_rolling_upgrade() {
        let durable = make_lease_with_labels(
            "durable",
            &[("route", "true"), ("route_ephemeral", "false")],
        );
        let legacy = make_lease("legacy");
        let ephemeral = make_ephemeral_lease("ephemeral");
        let key = ObjectKey::new("test-key".to_string());

        let ranked = ranked_authorities("ns", &[ephemeral, legacy, durable], &key);

        assert_eq!(
            ranked
                .iter()
                .map(|lease| lease.runtime.stable_id.0.as_str())
                .collect::<Vec<_>>(),
            vec!["durable", "legacy", "ephemeral"]
        );
    }

    #[test]
    fn ephemeral_authorities_fill_topk_after_durable_authorities() {
        let durable = make_lease_with_labels(
            "durable",
            &[("route", "true"), ("route_ephemeral", "false")],
        );
        let ephemeral_a = make_ephemeral_lease("ephemeral-a");
        let ephemeral_b = make_ephemeral_lease("ephemeral-b");
        let key = ObjectKey::new("test-key".to_string());

        let top = ranked_top_authorities("ns", &[ephemeral_a, durable, ephemeral_b], &key, 2);

        assert_eq!(top.len(), 2);
        assert_eq!(top[0].runtime.stable_id.0, "durable");
        assert!(top[1]
            .endpoints
            .labels
            .get("route_ephemeral")
            .is_some_and(|value| value == "true"));
    }

    #[test]
    fn ephemeral_authorities_remain_eligible_without_durable_authorities() {
        let ephemeral_a = make_ephemeral_lease("ephemeral-a");
        let ephemeral_b = make_ephemeral_lease("ephemeral-b");
        let key = ObjectKey::new("test-key".to_string());

        let top = ranked_top_authorities("ns", &[ephemeral_a, ephemeral_b], &key, 2);

        assert_eq!(top.len(), 2);
        assert!(top
            .iter()
            .all(|lease| route_authority_lifetime(lease) == RouteAuthorityLifetime::Ephemeral));
    }

    #[test]
    fn select_authorities_for_requests_matches_topk() {
        let candidates: Vec<_> = (0..5).map(|i| make_lease(&format!("n-{i}"))).collect();
        let requests = vec![
            RouteCasRequest {
                key: ObjectKey::new("key-a".to_string()),
                expected: None,
                next: None,
            },
            RouteCasRequest {
                key: ObjectKey::new("key-b".to_string()),
                expected: None,
                next: None,
            },
        ];
        let selections = select_authorities_for_requests("ns", &candidates, &requests, 3);
        assert_eq!(selections.len(), 2);
        assert_eq!(selections[0].authorities.len(), 3);
        assert_eq!(selections[1].authorities.len(), 3);
    }

    #[test]
    fn prepared_authority_set_matches_weighted_rendezvous_across_tiers_and_limits() {
        let mut candidates = Vec::new();
        for i in 0..16usize {
            let mut labels = vec![("route", "true")];
            match i % 3 {
                0 => labels.push(("route_ephemeral", "false")),
                1 => {}
                _ => labels.push(("route_ephemeral", "true")),
            }
            if i.is_multiple_of(4) {
                labels.push(("route_weight", "2.5"));
            } else if i.is_multiple_of(5) {
                labels.push(("route_weight", "0.5"));
            }
            candidates.push(make_lease_with_labels(&format!("auth-{i:02}"), &labels));
        }

        let prepared = PreparedAuthoritySet::new("ns-prod", &candidates);
        for k in 0..32 {
            let key = ObjectKey::new(format!("obj-{k:03}"));
            let mut expected: Vec<(RouteAuthorityLifetime, f64, &ClientLease)> = candidates
                .iter()
                .map(|lease| {
                    (
                        route_authority_lifetime(lease),
                        crate::util::weighted_rendezvous_score(
                            "ns-prod",
                            &key.0,
                            &lease.runtime.stable_id.0,
                            route_weight(lease),
                        ),
                        lease,
                    )
                })
                .collect();
            expected.sort_by(|left, right| {
                left.0.cmp(&right.0).then_with(|| {
                    left.1
                        .total_cmp(&right.1)
                        .then_with(|| left.2.runtime.stable_id.cmp(&right.2.runtime.stable_id))
                })
            });
            let expected_all: Vec<ClientLease> = expected
                .iter()
                .map(|(_, _, lease)| (*lease).clone())
                .collect();
            assert_eq!(prepared.ranked_all(&key), expected_all);
            for limit in [0, 1, 3, 8, 12, 32] {
                let expected_top: Vec<ClientLease> = expected_all
                    .iter()
                    .take(limit.min(candidates.len()))
                    .cloned()
                    .collect();
                assert_eq!(prepared.ranked_top(&key, limit), expected_top);
            }
        }

        // Homogeneous fast-path must match exact weighted rendezvous scores.
        let homogeneous: Vec<_> = (0..24)
            .map(|i| make_lease(&format!("uniform-{i:02}")))
            .collect();
        let prepared_uniform = PreparedAuthoritySet::new("ns-uniform", &homogeneous);
        for k in 0..16 {
            let key = ObjectKey::new(format!("uniform-key-{k:02}"));
            let actual = prepared_uniform.ranked_all(&key);
            let mut expected: Vec<(f64, &ClientLease)> = homogeneous
                .iter()
                .map(|lease| {
                    (
                        crate::util::weighted_rendezvous_score(
                            "ns-uniform",
                            &key.0,
                            &lease.runtime.stable_id.0,
                            route_weight(lease),
                        ),
                        lease,
                    )
                })
                .collect();
            expected.sort_by(|left, right| {
                left.0
                    .total_cmp(&right.0)
                    .then_with(|| left.1.runtime.stable_id.cmp(&right.1.runtime.stable_id))
            });
            let expected_ids: Vec<_> = expected
                .iter()
                .map(|(_, lease)| lease.runtime.stable_id.clone())
                .collect();
            let actual_ids: Vec<_> = actual
                .iter()
                .map(|lease| lease.runtime.stable_id.clone())
                .collect();
            assert_eq!(actual_ids, expected_ids);
            assert_eq!(
                prepared_uniform.ranked_top(&key, 3),
                actual.into_iter().take(3).collect::<Vec<_>>()
            );
        }
    }

    #[test]
    fn deduplicate_and_merge_preserve_sorted_order_and_highest_epoch() {
        let mut unsorted = vec![
            make_lease_epoch("node-c", 2),
            make_lease_epoch("node-a", 1),
            make_lease_epoch("node-b", 4),
            make_lease_epoch("node-a", 5),
            make_lease_epoch("node-c", 2),
            make_lease_epoch("node-b", 3),
        ];
        let mut expected = BTreeMap::<String, ClientLease>::new();
        for lease in unsorted.clone() {
            let id = lease.runtime.stable_id.0.clone();
            match expected.get(&id) {
                Some(cur) if cur.runtime.epoch >= lease.runtime.epoch => {}
                _ => {
                    expected.insert(id, lease);
                }
            }
        }
        let expected_vec: Vec<ClientLease> = expected.into_values().collect();
        let deduped = deduplicate_authority_candidates(unsorted.drain(..));
        assert_eq!(deduped, expected_vec);

        // Already-sorted input takes the O(N) fast-path without dropping entries.
        let sorted = vec![make_lease("a"), make_lease("b"), make_lease("c")];
        assert_eq!(merge_authority_candidates(&sorted, &[]), sorted);
        assert_eq!(
            merge_authority_candidates(&[], &sorted),
            deduplicate_authority_candidates(sorted.iter().cloned())
        );
    }
}
