use mooncake_store_core::ClientLease;

const PER_KEY_DEBUG_SAMPLE_MODULUS: u64 = 128;

pub(crate) fn compatibility_matches(left: &ClientLease, right: &ClientLease) -> bool {
    left.compatibility.is_compatible_with(&right.compatibility)
}

pub(crate) fn route_capable(lease: &ClientLease) -> bool {
    lease
        .endpoints
        .labels
        .get("route")
        .is_some_and(|value| value == "true")
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum RouteAuthorityLifetime {
    Durable,
    Legacy,
    Ephemeral,
}

pub(crate) fn route_authority_lifetime(lease: &ClientLease) -> RouteAuthorityLifetime {
    match lease
        .endpoints
        .labels
        .get("route_ephemeral")
        .map(String::as_str)
    {
        Some("false") => RouteAuthorityLifetime::Durable,
        Some("true") => RouteAuthorityLifetime::Ephemeral,
        _ => RouteAuthorityLifetime::Legacy,
    }
}

pub(crate) fn route_weight(lease: &ClientLease) -> f64 {
    lease
        .endpoints
        .labels
        .get("route_weight")
        .and_then(|value| value.parse::<f64>().ok())
        .filter(|weight| *weight > 0.0)
        .unwrap_or(1.0)
}

pub(crate) fn route_read_source(rank: usize, route_topk: usize) -> &'static str {
    if rank == 0 {
        "primary"
    } else if rank < route_topk {
        "mirror"
    } else {
        "fallback"
    }
}

pub(crate) fn weighted_rendezvous_score(
    namespace: &str,
    key: &str,
    stable_id: &str,
    weight: f64,
) -> f64 {
    let hash = stable_hash(&[namespace, key, stable_id]);
    let unit = ((hash as f64) + 1.0) / ((u64::MAX as f64) + 2.0);
    -unit.ln() / weight.max(f64::MIN_POSITIVE)
}

fn stable_hash(parts: &[&str]) -> u64 {
    const FNV_OFFSET: u64 = 0xcbf29ce484222325;
    const FNV_PRIME: u64 = 0x100000001b3;
    let mut hash = FNV_OFFSET;
    for part in parts {
        for byte in part.as_bytes() {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(FNV_PRIME);
        }
        hash ^= u64::from(b'|');
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}

pub(crate) fn sampled_per_key_debug_log(parts: &[&str]) -> bool {
    is_per_key_debug_sample(stable_hash(parts), PER_KEY_DEBUG_SAMPLE_MODULUS)
}

fn is_per_key_debug_sample(hash: u64, modulus: u64) -> bool {
    matches!(hash.checked_rem(modulus), Some(0))
}
