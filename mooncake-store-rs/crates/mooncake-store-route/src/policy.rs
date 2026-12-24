//! Tenant and route policy resolution shared by the route control plane.

use std::time::{SystemTime, UNIX_EPOCH};

use mooncake_store_core::{
    ClientLease, MetadataBackend, Result, RouteControlMode, RoutePolicy, RoutePolicyDomain,
    StoreError, TenantPolicyScope, TenantPolicySpec,
};

/// Resolve a tenant policy by applying the most specific scope last.
pub fn resolve_effective_tenant_policy(
    metadata: &dyn MetadataBackend,
    scope: &mooncake_store_core::NamespaceScope,
) -> Result<TenantPolicySpec> {
    let mut resolved = TenantPolicySpec::default();
    for policy_scope in TenantPolicyScope::ancestors(scope) {
        if let Some(policy) = metadata.get_tenant_policy(&policy_scope)? {
            resolved = resolved.merged_with(&policy.spec);
        }
    }
    Ok(resolved)
}

/// Return the route fanout configured in a tenant policy.
pub fn route_topk_from_tenant_spec(spec: &TenantPolicySpec) -> Option<usize> {
    spec.routing
        .as_ref()?
        .route_topk
        .map(|value| value as usize)
}

/// Bootstrap and validate the namespace-wide route policy.
pub fn bootstrap_route_policy(
    metadata: &dyn MetadataBackend,
    lease: &ClientLease,
    default_tenant: &str,
    route_control: RouteControlMode,
    route_topk: usize,
) -> Result<()> {
    let local = RoutePolicy {
        route_topk: route_topk as u32,
        route_control,
        created_by: lease.runtime.clone(),
        created_at_ms: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64,
    };
    bootstrap_default_route_policy(metadata, &local)?;
    match effective_route_policy(metadata, default_tenant)? {
        Some(effective) => validate_route_policy(&local, &effective),
        None => Err(StoreError::InvalidState(
            "default route policy is missing".to_string(),
        )),
    }
}

/// Read a tenant override and fall back to the default route policy.
pub fn effective_route_policy(
    metadata: &dyn MetadataBackend,
    default_tenant: &str,
) -> Result<Option<RoutePolicy>> {
    if let Some(tenant_policy) =
        metadata.get_route_policy(&RoutePolicyDomain::Tenant(default_tenant.to_string()))?
    {
        return Ok(Some(tenant_policy));
    }
    metadata.get_route_policy(&RoutePolicyDomain::Default)
}

fn bootstrap_default_route_policy(
    metadata: &dyn MetadataBackend,
    local: &RoutePolicy,
) -> Result<()> {
    let domain = RoutePolicyDomain::Default;
    match metadata.get_route_policy(&domain)? {
        Some(_) => Ok(()),
        None => {
            if metadata.put_route_policy_if_absent(&domain, local)? {
                return Ok(());
            }
            metadata
                .get_route_policy(&domain)?
                .ok_or_else(|| {
                    StoreError::InvalidState(
                        "route policy bootstrap raced but no policy was readable afterward"
                            .to_string(),
                    )
                })
                .map(|_| ())
        }
    }
}

fn validate_route_policy(local: &RoutePolicy, existing: &RoutePolicy) -> Result<()> {
    if local.semantically_matches(existing) {
        return Ok(());
    }
    Err(StoreError::InvalidState(format!(
        "route policy mismatch: local(route_control={:?}, route_topk={}) metadata(route_control={:?}, route_topk={})",
        local.route_control,
        local.route_topk,
        existing.route_control,
        existing.route_topk,
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use mooncake_store_core::{NamespaceScope, TenantPolicy};
    use mooncake_store_rs_metadata::InMemoryMetadataBackend;

    #[test]
    fn resolves_ancestor_policies_from_general_to_specific() {
        let metadata = InMemoryMetadataBackend::new();
        let policies = [
            (
                TenantPolicyScope::new("tenant", None::<String>, None::<String>),
                TenantPolicySpec {
                    routing: Some(mooncake_store_core::TenantRoutePolicy {
                        route_topk: Some(2),
                    }),
                    ..TenantPolicySpec::default()
                },
            ),
            (
                TenantPolicyScope::new("tenant", Some("domain"), None::<String>),
                TenantPolicySpec {
                    quota: Some(mooncake_store_core::TenantQuotaPolicy {
                        max_bytes: Some(100),
                        max_objects: None,
                    }),
                    ..TenantPolicySpec::default()
                },
            ),
            (
                TenantPolicyScope::new("tenant", Some("domain"), Some("objects")),
                TenantPolicySpec {
                    routing: Some(mooncake_store_core::TenantRoutePolicy {
                        route_topk: Some(4),
                    }),
                    placement: Some(mooncake_store_core::TenantPlacementPolicy {
                        default_replica_count: Some(3),
                        ..Default::default()
                    }),
                    ..TenantPolicySpec::default()
                },
            ),
        ];
        for (version, (scope, spec)) in policies.into_iter().enumerate() {
            metadata
                .put_tenant_policy(
                    &TenantPolicy {
                        scope,
                        spec,
                        version: (version + 1) as u64,
                        updated_at_ms: (version + 1) as u64,
                        updated_by: "policy-test".to_string(),
                    },
                    None,
                )
                .unwrap();
        }

        let scope = NamespaceScope::new("tenant", "domain", "objects");
        let policy = resolve_effective_tenant_policy(&metadata, &scope).unwrap();
        assert_eq!(route_topk_from_tenant_spec(&policy), Some(4));
        assert_eq!(policy.quota.unwrap().max_bytes, Some(100));
        assert_eq!(policy.placement.unwrap().default_replica_count, Some(3));
    }
}
