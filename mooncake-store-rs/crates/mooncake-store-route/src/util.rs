use mooncake_store_core::ClientLease;

const PER_KEY_DEBUG_SAMPLE_MODULUS: u64 = 128;
const FNV_OFFSET: u64 = 0xcbf29ce484222325;
const FNV_PRIME: u64 = 0x100000001b3;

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
    Durable = 0,
    Legacy = 1,
    Ephemeral = 2,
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

#[inline]
fn fnv_feed_bytes(mut hash: u64, bytes: &[u8]) -> u64 {
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}

#[inline]
fn fnv_feed_part_bytes(hash: u64, bytes: &[u8]) -> u64 {
    let h = fnv_feed_bytes(hash, bytes);
    fnv_feed_bytes(h, b"|")
}

#[inline]
pub(crate) fn fnv_prefix_with_namespace(namespace: &str) -> u64 {
    fnv_feed_part_bytes(FNV_OFFSET, namespace.as_bytes())
}

#[inline]
pub(crate) fn fnv_key_hash(namespace_prefix: u64, key: &str) -> u64 {
    fnv_feed_part_bytes(namespace_prefix, key.as_bytes())
}

#[inline]
pub(crate) fn fnv_finish_stable_id(key_prefix: u64, stable_id: &str) -> u64 {
    fnv_feed_part_bytes(key_prefix, stable_id.as_bytes())
}

#[inline]
pub(crate) fn weighted_rendezvous_score_from_hash(hash: u64, weight: f64) -> f64 {
    let unit = ((hash as f64) + 1.0) / ((u64::MAX as f64) + 2.0);
    -unit.ln() / weight.max(f64::MIN_POSITIVE)
}

#[cfg(test)]
pub(crate) fn weighted_rendezvous_score(
    namespace: &str,
    key: &str,
    stable_id: &str,
    weight: f64,
) -> f64 {
    let hash = fnv_finish_stable_id(
        fnv_key_hash(fnv_prefix_with_namespace(namespace), key),
        stable_id,
    );
    weighted_rendezvous_score_from_hash(hash, weight)
}

fn stable_hash(parts: &[&str]) -> u64 {
    let mut hash = FNV_OFFSET;
    for part in parts {
        hash = fnv_feed_part_bytes(hash, part.as_bytes());
    }
    hash
}

pub(crate) fn sampled_per_key_debug_log(parts: &[&str]) -> bool {
    is_per_key_debug_sample(stable_hash(parts), PER_KEY_DEBUG_SAMPLE_MODULUS)
}

fn is_per_key_debug_sample(hash: u64, modulus: u64) -> bool {
    matches!(hash.checked_rem(modulus), Some(0))
}
