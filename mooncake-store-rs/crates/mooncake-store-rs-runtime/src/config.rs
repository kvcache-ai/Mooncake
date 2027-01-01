use mooncake_store_core::MetadataBackend;
use mooncake_store_core::RouteStore;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mooncake_store_client::{AllocationLifecycleConfig, ColdTierTargetConfig, ColdTierTargetSpec};
#[cfg(test)]
use mooncake_store_client::{ColdTierKind, ColdTierSsdEngine};
use mooncake_store_core::{Result, StoreError};
use mooncake_store_rs_metadata::{build_store_backends, resolve_redis_auth, MetadataKeyspace};
use mooncake_store_rs_transport::{
    ClassicEngineConfig, ClassicTransportProtocol, TentEngineConfig,
};
use url::Url;

pub const DEFAULT_COMPAT_LEASE_TTL_MS: u64 = 30_000;
const P2P_HANDSHAKE_METADATA: &str = "P2PHANDSHAKE";
const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(65);
const DEFAULT_HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(15);
const DEFAULT_TRANSFER_STALL_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_DUMMY_RPC_TIMEOUT: Duration = Duration::from_secs(65);
const DEFAULT_REGISTRATION_TIMEOUT_FLOOR: Duration = Duration::from_secs(20);
const STARTUP_TIMEOUT_BYTES_PER_SECOND: u64 = 1024 * 1024 * 1024;
const REQUEST_TIMEOUT_ENV: &str = "MC_STORE_RS_REQUEST_TIMEOUT_MS";
const STARTUP_TIMEOUT_ENV: &str = "MC_STORE_RS_STARTUP_TIMEOUT_MS";
const HEARTBEAT_TIMEOUT_ENV: &str = "MC_STORE_RS_HEARTBEAT_TIMEOUT_MS";
const TRANSFER_STALL_TIMEOUT_ENV: &str = "MC_STORE_RS_TRANSFER_STALL_TIMEOUT_MS";
const LEGACY_TRANSFER_TIMEOUT_ENV: &str = "MC_STORE_RS_TRANSFER_TIMEOUT_MS";
const DUMMY_RPC_TIMEOUT_ENV: &str = "MC_STORE_RS_DUMMY_RPC_TIMEOUT_MS";
const EVICTION_HIGH_WATERMARK_ENV: &str = "MC_STORE_RS_EVICTION_HIGH_WATERMARK_PERCENT";
const EVICTION_LOW_WATERMARK_ENV: &str = "MC_STORE_RS_EVICTION_LOW_WATERMARK_PERCENT";
const MAX_PENDING_PUBLICATIONS_ENV: &str = "MC_STORE_RS_MAX_PENDING_PUBLICATIONS";
const MAX_PENDING_PUBLICATION_BYTES_ENV: &str = "MC_STORE_RS_MAX_PENDING_PUBLICATION_BYTES";
const CLASSIC_GID_INDEX_ENV: &str = "MC_STORE_RS_GID_INDEX";
const COLD_TIER_TARGETS_ENV: &str = "MC_STORE_RS_COLD_TIER_TARGETS";

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct CompatTimeoutCliOverrides {
    pub request_timeout_ms: Option<u64>,
    pub startup_timeout_ms: Option<u64>,
    pub heartbeat_timeout_ms: Option<u64>,
    pub transfer_stall_timeout_ms: Option<u64>,
    pub dummy_rpc_timeout_ms: Option<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CompatTimeoutConfig {
    pub request_timeout: Duration,
    pub startup_timeout_override: Option<Duration>,
    pub heartbeat_timeout: Duration,
    pub transfer_stall_timeout: Duration,
    pub dummy_rpc_timeout: Duration,
}

impl CompatTimeoutConfig {
    pub fn default_registration_timeout_for_bytes(registration_bytes: u64) -> Duration {
        adaptive_registration_timeout(registration_bytes)
    }

    pub fn from_env() -> Self {
        let request_timeout =
            duration_from_env_ms(&[REQUEST_TIMEOUT_ENV]).unwrap_or(DEFAULT_REQUEST_TIMEOUT);
        let startup_timeout_override = duration_from_env_ms(&[STARTUP_TIMEOUT_ENV]);
        let heartbeat_timeout =
            duration_from_env_ms(&[HEARTBEAT_TIMEOUT_ENV]).unwrap_or(DEFAULT_HEARTBEAT_TIMEOUT);
        let transfer_stall_timeout =
            duration_from_env_ms(&[TRANSFER_STALL_TIMEOUT_ENV, LEGACY_TRANSFER_TIMEOUT_ENV])
                .unwrap_or(DEFAULT_TRANSFER_STALL_TIMEOUT);
        let dummy_rpc_timeout = duration_from_env_ms(&[DUMMY_RPC_TIMEOUT_ENV])
            .or_else(|| duration_from_env_ms(&[REQUEST_TIMEOUT_ENV]))
            .unwrap_or(DEFAULT_DUMMY_RPC_TIMEOUT);
        Self {
            request_timeout,
            startup_timeout_override,
            heartbeat_timeout,
            transfer_stall_timeout,
            dummy_rpc_timeout,
        }
    }

    pub fn from_env_and_overrides(overrides: CompatTimeoutCliOverrides) -> Result<Self> {
        Self::from_env().apply_overrides(overrides)
    }

    pub fn apply_overrides(mut self, overrides: CompatTimeoutCliOverrides) -> Result<Self> {
        if let Some(timeout_ms) = overrides.request_timeout_ms {
            self.request_timeout = parse_timeout_override("--request-timeout-ms", timeout_ms)?;
            if overrides.dummy_rpc_timeout_ms.is_none() {
                self.dummy_rpc_timeout = self.request_timeout;
            }
        }
        if let Some(timeout_ms) = overrides.startup_timeout_ms {
            self.startup_timeout_override =
                Some(parse_timeout_override("--startup-timeout-ms", timeout_ms)?);
        }
        if let Some(timeout_ms) = overrides.heartbeat_timeout_ms {
            self.heartbeat_timeout = parse_timeout_override("--heartbeat-timeout-ms", timeout_ms)?;
        }
        if let Some(timeout_ms) = overrides.transfer_stall_timeout_ms {
            self.transfer_stall_timeout =
                parse_timeout_override("--transfer-stall-timeout-ms", timeout_ms)?;
        }
        if let Some(timeout_ms) = overrides.dummy_rpc_timeout_ms {
            self.dummy_rpc_timeout = parse_timeout_override("--dummy-rpc-timeout-ms", timeout_ms)?;
        }
        Ok(self)
    }

    pub fn with_request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout.max(Duration::from_millis(1));
        self
    }

    pub fn with_startup_timeout(mut self, timeout: Duration) -> Self {
        self.startup_timeout_override = Some(timeout.max(Duration::from_millis(1)));
        self
    }

    pub fn with_heartbeat_timeout(mut self, timeout: Duration) -> Self {
        self.heartbeat_timeout = timeout.max(Duration::from_millis(1));
        self
    }

    pub fn registration_timeout_for_bytes(&self, registration_bytes: u64) -> Duration {
        self.startup_timeout_override
            .unwrap_or_else(|| Self::default_registration_timeout_for_bytes(registration_bytes))
    }
}

fn adaptive_registration_timeout(registration_bytes: u64) -> Duration {
    let units = registration_bytes
        .max(1)
        .div_ceil(STARTUP_TIMEOUT_BYTES_PER_SECOND);
    Duration::from_secs(units).max(DEFAULT_REGISTRATION_TIMEOUT_FLOOR)
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum TransportBackend {
    Tent,
    ClassicTe,
    Http,
}

#[derive(Clone, Debug)]
pub enum CompatTransportConfig {
    Tent(TentEngineConfig),
    ClassicTe(ClassicEngineConfig),
    Http,
}

/// Compatibility-layer build output for Python and standalone client entrypoints.
///
/// Tenant-scoped policy should be authored through admin-managed metadata. Fields such as
/// `route_topk` remain here as compatibility fallbacks so existing integrations continue to work.
pub struct CompatBuildPlan {
    pub metadata: Arc<dyn MetadataBackend>,
    pub routes: Arc<dyn RouteStore>,
    pub transport_backend: TransportBackend,
    pub transport_config: CompatTransportConfig,
    pub timeouts: CompatTimeoutConfig,
    pub stable_id: String,
    pub tenant: String,
    pub domain: Option<String>,
    pub object_set: Option<String>,
    pub labels: BTreeMap<String, String>,
    pub routed_writes: bool,
    pub replica_count: usize,
    pub route_topk: usize,
    pub storage_bytes: usize,
    pub scratch_bytes: usize,
    pub eviction_high_watermark_percent: Option<u8>,
    pub eviction_low_watermark_percent: Option<u8>,
    pub allocation_lifecycle: AllocationLifecycleConfig,
    pub expires_at_ms: u64,
    pub lease_ttl_ms: u64,
    pub use_hugepage: Option<bool>,
    pub hugepage_size_bytes: Option<usize>,
    pub madv_hugepage: Option<bool>,
    pub cold_tier_targets: Vec<ColdTierTargetConfig>,
}

#[derive(Clone, Debug)]
/// Compatibility setup inputs accepted by the Python wrapper and standalone client.
///
/// `transport_metadata_url` carries the Transfer Engine metadata input and `metadata_url`
/// carries the Store-RS metadata URL. Admin-managed tenant policy in metadata is the
/// preferred authoring surface for tenant-scoped routing and resource policy; the
/// remaining inputs are kept as bootstrap/fallback knobs.
pub struct CompatSetupArgs {
    pub local_hostname: String,
    /// Transfer Engine metadata input. Accepts `redis://...` or `P2PHANDSHAKE`.
    /// Empty resolves to `P2PHANDSHAKE`.
    pub transport_metadata_url: String,
    /// Store-RS metadata URL. Must be `redis://...` or `etcd://...`. Empty is
    /// rejected.
    pub metadata_url: String,
    pub global_segment_size: usize,
    pub local_buffer_size: usize,
    pub eviction_high_watermark_percent: Option<u8>,
    pub eviction_low_watermark_percent: Option<u8>,
    pub max_pending_publications: Option<usize>,
    pub max_pending_publication_bytes: Option<u64>,
    pub protocol: String,
    pub _rdma_devices: String,
    pub transport_rpc_port: Option<u16>,
    pub transport_backend: Option<String>,
    pub stable_id: Option<String>,
    pub tenant: String,
    pub domain: Option<String>,
    pub object_set: Option<String>,
    pub labels: BTreeMap<String, String>,
    pub routed_writes: bool,
    pub replica_count: usize,
    pub route_topk: usize,
    pub keyspace: Option<String>,
    pub expires_at_ms: Option<u64>,
    pub use_hugepage: Option<bool>,
    pub hugepage_size_bytes: Option<usize>,
    pub madv_hugepage: Option<bool>,
    pub timeouts: Option<CompatTimeoutConfig>,
    pub cold_tier_targets: Option<Vec<ColdTierTargetSpec>>,
}

impl CompatSetupArgs {
    pub fn build(self) -> Result<CompatBuildPlan> {
        let Self {
            local_hostname,
            transport_metadata_url,
            metadata_url,
            global_segment_size,
            local_buffer_size,
            eviction_high_watermark_percent,
            eviction_low_watermark_percent,
            max_pending_publications,
            max_pending_publication_bytes,
            protocol,
            _rdma_devices: _,
            transport_rpc_port,
            transport_backend,
            stable_id,
            tenant,
            domain,
            object_set,
            labels,
            routed_writes,
            replica_count,
            route_topk,
            keyspace,
            expires_at_ms,
            use_hugepage,
            hugepage_size_bytes,
            madv_hugepage,
            timeouts,
            cold_tier_targets,
        } = self;

        let keyspace = keyspace.map(MetadataKeyspace::new).unwrap_or_default();
        // The default identity must separate clients: a bare timestamp
        // collides when several clients (e.g. inference-server ranks or
        // multiprocess benchmarks) initialize together, and the lease
        // allocator then treats the later startups as restarts of one client —
        // each new process takes over the previous lease (higher epoch) and
        // the earlier clients silently lose their placement identity
        // (observed as "not enough writable placement targets: reserved=1
        // need=2" for every put). Combine the timestamp in nanoseconds
        // (readable in logs), the pid (process-local, so distinct processes
        // on one host differ) and 64 bits from the OS CSPRNG (so ids stay
        // distinct across hosts too, e.g. several containers that all run as
        // pid 1 and start within the same millisecond). The id must not
        // contain ':', which ClientRuntimeId::storage_key() uses as its epoch
        // separator. Restart-takeover semantics remain available by passing
        // an explicit stable_id (or MC_STORE_RS_STABLE_ID).
        let stable_id = stable_id.unwrap_or_else(|| {
            format!(
                "py-store-{}-{}-{:016x}",
                now_nanos(),
                std::process::id(),
                random_u64()
            )
        });
        let transport_backend = resolve_transport_backend(transport_backend.as_deref())?;
        let timeouts = timeouts.unwrap_or_else(CompatTimeoutConfig::from_env);
        let cold_tier_targets = resolve_cold_tier_target_config(
            cold_tier_targets,
            std::env::var(COLD_TIER_TARGETS_ENV).ok(),
        )?;
        if metadata_url.trim().is_empty() {
            return Err(StoreError::Metadata(
                "metadata_url (setup arg7) is required: pass a redis:// or etcd:// URL for the Store-RS metadata backend".to_string(),
            ));
        }
        let mooncake_store_rs_metadata::StoreBackends { metadata, routes } =
            build_store_backends(&metadata_url, keyspace)?;
        let transport_metadata_uri = resolve_transport_metadata_uri(&transport_metadata_url)?;
        let transport_config = build_transport_config(
            transport_backend,
            &local_hostname,
            &transport_metadata_uri,
            &protocol,
            transport_rpc_port,
            timeouts,
            &tenant,
        )?;
        let mut labels = labels;
        if route_topk < 2 {
            return Err(StoreError::InvalidState(
                "route_topk must be greater than or equal to 2".to_string(),
            ));
        }
        match labels.get("storage").map(String::as_str) {
            Some("true") if global_segment_size == 0 => {
                return Err(StoreError::InvalidState(
                    "label storage=true requires storage_bytes > 0".to_string(),
                ));
            }
            None => {
                labels.insert(
                    "storage".to_string(),
                    (global_segment_size != 0).to_string(),
                );
            }
            _ => {}
        }
        labels.entry("route".to_string()).or_insert_with(|| {
            if global_segment_size == 0 {
                "false".to_string()
            } else {
                "true".to_string()
            }
        });
        let now_ms = now_ms();
        let (expires_at_ms, lease_ttl_ms) = match expires_at_ms {
            Some(expires_at_ms) => (expires_at_ms, expires_at_ms.saturating_sub(now_ms).max(1)),
            None => (
                now_ms.saturating_add(DEFAULT_COMPAT_LEASE_TTL_MS),
                DEFAULT_COMPAT_LEASE_TTL_MS,
            ),
        };

        let eviction_high_watermark_percent = resolve_optional_u8_env_override(
            eviction_high_watermark_percent,
            EVICTION_HIGH_WATERMARK_ENV,
        )?;
        let eviction_low_watermark_percent = resolve_optional_u8_env_override(
            eviction_low_watermark_percent,
            EVICTION_LOW_WATERMARK_ENV,
        )?;

        let mut allocation_lifecycle = AllocationLifecycleConfig::default();
        if let Some(value) = resolve_optional_integer_env_override(
            max_pending_publications,
            MAX_PENDING_PUBLICATIONS_ENV,
        )? {
            allocation_lifecycle = allocation_lifecycle.max_pending_publications(value);
        }
        if let Some(value) = resolve_optional_integer_env_override(
            max_pending_publication_bytes,
            MAX_PENDING_PUBLICATION_BYTES_ENV,
        )? {
            allocation_lifecycle = allocation_lifecycle.max_pending_publication_bytes(value);
        }
        Ok(CompatBuildPlan {
            metadata,
            routes,
            transport_backend,
            transport_config,
            timeouts,
            stable_id,
            tenant,
            domain,
            object_set,
            labels,
            routed_writes,
            replica_count: replica_count.max(1),
            route_topk,
            storage_bytes: global_segment_size,
            scratch_bytes: local_buffer_size,
            eviction_high_watermark_percent,
            eviction_low_watermark_percent,
            allocation_lifecycle,
            expires_at_ms,
            lease_ttl_ms,
            use_hugepage,
            hugepage_size_bytes,
            madv_hugepage,
            cold_tier_targets,
        })
    }
}

fn resolve_cold_tier_target_config(
    explicit: Option<Vec<ColdTierTargetSpec>>,
    env_json: Option<String>,
) -> Result<Vec<ColdTierTargetConfig>> {
    let specs = match (explicit, env_json) {
        (Some(specs), _) => specs,
        (None, Some(env_json)) => serde_json::from_str::<Vec<ColdTierTargetSpec>>(&env_json)
            .map_err(|error| {
                StoreError::InvalidState(format!(
                    "failed to parse {COLD_TIER_TARGETS_ENV}: {error}"
                ))
            })?,
        (None, None) => return Ok(Vec::new()),
    };
    specs
        .into_iter()
        .map(ColdTierTargetConfig::try_from)
        .collect()
}

fn resolve_optional_u8_env_override(explicit: Option<u8>, env_name: &str) -> Result<Option<u8>> {
    if explicit.is_some() {
        return Ok(explicit);
    }
    let value = match std::env::var(env_name) {
        Ok(value) => value,
        Err(std::env::VarError::NotPresent) => return Ok(None),
        Err(error) => {
            return Err(StoreError::InvalidState(format!(
                "{env_name} is not valid UTF-8: {error}"
            )));
        }
    };
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    trimmed.parse::<u8>().map(Some).map_err(|error| {
        StoreError::InvalidState(format!("{env_name} must be an integer in 0..=255: {error}"))
    })
}

fn resolve_optional_integer_env_override<T>(
    explicit: Option<T>,
    env_name: &str,
) -> Result<Option<T>>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    if explicit.is_some() {
        return Ok(explicit);
    }
    let value = match std::env::var(env_name) {
        Ok(value) => value,
        Err(std::env::VarError::NotPresent) => return Ok(None),
        Err(error) => {
            return Err(StoreError::InvalidState(format!(
                "{env_name} is not valid UTF-8: {error}"
            )));
        }
    };
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    trimmed.parse::<T>().map(Some).map_err(|error| {
        StoreError::InvalidState(format!(
            "{env_name} must be a non-negative integer within the supported range: {error}"
        ))
    })
}

fn resolve_transport_backend(explicit: Option<&str>) -> Result<TransportBackend> {
    let value = explicit
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .or_else(|| std::env::var("MC_STORE_RS_TRANSPORT_BACKEND").ok())
        .unwrap_or_else(|| "classic_te".to_string());
    match value.to_ascii_lowercase().as_str() {
        "tent" => Ok(TransportBackend::Tent),
        "classic" | "classic_te" | "classic-te" | "te" => Ok(TransportBackend::ClassicTe),
        "http" => Ok(TransportBackend::Http),
        other => Err(StoreError::Unsupported(format!(
            "unsupported transport backend: {other}"
        ))),
    }
}

fn build_transport_config(
    backend: TransportBackend,
    local_hostname: &str,
    transport_metadata_uri: &str,
    protocol: &str,
    transport_rpc_port: Option<u16>,
    timeouts: CompatTimeoutConfig,
    tenant: &str,
) -> Result<CompatTransportConfig> {
    match backend {
        TransportBackend::Tent if is_p2p_handshake_metadata(transport_metadata_uri) => {
            Err(StoreError::Unsupported(
                "P2PHANDSHAKE transport metadata is supported only with classic_te".to_string(),
            ))
        }
        TransportBackend::Tent => Ok(CompatTransportConfig::Tent(build_tent_config(
            local_hostname,
            transport_metadata_uri,
            protocol,
            transport_rpc_port,
            timeouts,
        )?)),
        TransportBackend::ClassicTe => Ok(CompatTransportConfig::ClassicTe(build_classic_config(
            local_hostname,
            transport_metadata_uri,
            protocol,
            transport_rpc_port,
            timeouts,
            tenant,
        )?)),
        TransportBackend::Http => match protocol.to_ascii_lowercase().as_str() {
            "http" | "tcp" | "" | "auto" => Ok(CompatTransportConfig::Http),
            other => Err(StoreError::Unsupported(format!(
                "unsupported transport protocol for http backend: {other}"
            ))),
        },
    }
}

/// Picks the Transfer Engine metadata URI from arg2 (`transport_metadata_url`).
///
/// Empty input resolves to `P2PHANDSHAKE` (classic_te peer handshake), which
/// is the only TE metadata scheme that works without an external service.
/// `tent` callers must supply a `redis://...` value explicitly.
fn resolve_transport_metadata_uri(transport_metadata_url: &str) -> Result<String> {
    let trimmed = transport_metadata_url.trim();
    let uri = if trimmed.is_empty() || is_p2p_handshake_metadata(trimmed) {
        P2P_HANDSHAKE_METADATA.to_string()
    } else {
        trimmed.to_string()
    };
    validate_transport_metadata_uri(&uri)?;
    Ok(uri)
}

fn validate_transport_metadata_uri(value: &str) -> Result<()> {
    if is_redis_metadata_uri(value) || is_p2p_handshake_metadata(value) {
        return Ok(());
    }

    Err(StoreError::Metadata(
        "transport metadata url must be redis:// or P2PHANDSHAKE".to_string(),
    ))
}

fn is_p2p_handshake_metadata(value: &str) -> bool {
    value.trim().eq_ignore_ascii_case(P2P_HANDSHAKE_METADATA)
}

fn is_redis_metadata_uri(value: &str) -> bool {
    value.starts_with("redis://")
}

const ASCEND_DEVICE_ENV: &str = "MC_STORE_RS_ASCEND_DEVICE";

fn ascend_device_id() -> i32 {
    std::env::var(ASCEND_DEVICE_ENV)
        .ok()
        .and_then(|value| value.trim().parse::<i32>().ok())
        .unwrap_or(0)
}

fn build_tent_config(
    local_hostname: &str,
    transport_metadata_uri: &str,
    protocol: &str,
    transport_rpc_port: Option<u16>,
    timeouts: CompatTimeoutConfig,
) -> Result<TentEngineConfig> {
    let (local_hostname, transport_rpc_port) =
        normalize_transport_listen_endpoint(local_hostname, transport_rpc_port)?;
    let redis = Url::parse(transport_metadata_uri)
        .map_err(|error| StoreError::Metadata(format!("invalid redis url: {error}")))?;
    let host = redis
        .host_str()
        .ok_or_else(|| StoreError::Metadata("redis url is missing host".to_string()))?;
    let port = redis.port().unwrap_or(6379);
    let db_index = redis
        .path_segments()
        .and_then(|mut segments| segments.next())
        .filter(|segment| !segment.is_empty())
        .unwrap_or("0");
    let auth = resolve_redis_auth(transport_metadata_uri)?;

    let ascend = match protocol.to_ascii_lowercase().as_str() {
        "tcp" | "" => false,
        "rdma" => false,
        "auto" => false,
        "ascend" | "ascend_direct" => true,
        other => {
            return Err(StoreError::Unsupported(format!(
                "unsupported transport protocol: {other}"
            )))
        }
    };
    let (tcp_enable, rdma_enable) = match protocol.to_ascii_lowercase().as_str() {
        "tcp" | "" | "auto" => ("true", "false"),
        "rdma" => ("false", "true"),
        "ascend" | "ascend_direct" => ("false", "false"),
        _ => unreachable!("protocol validated above"),
    };

    let mut config = TentEngineConfig::new()
        .set("metadata_type", "redis")
        .set("metadata_servers", format!("{host}:{port}"))
        .set("redis_db_index", db_index)
        .set("rpc_server_hostname", local_hostname)
        .set(
            "rpc_server_port",
            transport_rpc_port.unwrap_or_default().to_string(),
        )
        .set("log_level", "warning")
        .set("transports/tcp/enable", tcp_enable)
        .set("transports/shm/enable", "false")
        .set("transports/rdma/enable", rdma_enable)
        .set(
            "transports/rdma/max_timeout_ns",
            timeouts.transfer_stall_timeout.as_nanos().to_string(),
        )
        .set("transports/io_uring/enable", "false")
        .redis_db_index(db_index);
    if ascend {
        // TENT selects transports via transports/*/enable, not via a protocol
        // enum. Keep only ascend_direct for the data path and tell it this TE
        // has the Store role (mirrors Client::InitTransferEngine).
        config = config
            .set("transports/ascend_direct/enable", "true")
            .set("transports/ascend_direct/store_te_init", "true")
            .set("transports/ascend_direct/agent_mode", "false")
            .set(
                "transports/ascend_direct/transfer_timeout_ms",
                timeouts.transfer_stall_timeout.as_millis().to_string(),
            )
            .ascend_device(ascend_device_id());
        if std::env::var_os("ASCEND_ENABLE_USE_FABRIC_MEM").is_some() {
            config = config.set("transports/ascend_direct/fabric_mem", "true");
        }
    }
    if let Some(username) = auth.username {
        config = config.redis_username(username);
    }
    if let Some(password) = auth.password {
        config = config.redis_password(password);
    }
    Ok(config)
}

fn build_classic_config(
    local_hostname: &str,
    transport_metadata_uri: &str,
    protocol: &str,
    transport_rpc_port: Option<u16>,
    timeouts: CompatTimeoutConfig,
    tenant: &str,
) -> Result<ClassicEngineConfig> {
    let (rpc_bind_host, rpc_port) =
        normalize_transport_listen_endpoint(local_hostname, transport_rpc_port)?;
    let protocol = match protocol.to_ascii_lowercase().as_str() {
        "tcp" | "" | "auto" => ClassicTransportProtocol::Tcp,
        "rdma" => ClassicTransportProtocol::Rdma,
        other => {
            return Err(StoreError::Unsupported(format!(
                "unsupported transport protocol: {other}"
            )))
        }
    };

    if is_p2p_handshake_metadata(transport_metadata_uri) {
        let mut config = ClassicEngineConfig::new(P2P_HANDSHAKE_METADATA, rpc_bind_host)
            .protocol(protocol)
            .slice_timeout(timeouts.transfer_stall_timeout)
            .metadata_cluster_id(classic_metadata_cluster_id(tenant));
        if let Some(rpc_port) = rpc_port {
            config = config.rpc_port(rpc_port);
        }
        return Ok(apply_classic_gid_index(config));
    }

    let redis = Url::parse(transport_metadata_uri)
        .map_err(|error| StoreError::Metadata(format!("invalid redis url: {error}")))?;
    let host = redis
        .host_str()
        .ok_or_else(|| StoreError::Metadata("redis url is missing host".to_string()))?;
    let port = redis.port().unwrap_or(6379);
    let db_index = redis
        .path_segments()
        .and_then(|mut segments| segments.next())
        .filter(|segment| !segment.is_empty())
        .unwrap_or("0");
    let auth = resolve_redis_auth(transport_metadata_uri)?;
    let metadata_uri = format!("redis://{}:{port}", format_redis_host(host));
    let mut config = ClassicEngineConfig::new(metadata_uri, rpc_bind_host)
        .protocol(protocol)
        .slice_timeout(timeouts.transfer_stall_timeout)
        .metadata_cluster_id(classic_metadata_cluster_id(tenant));
    if let Some(rpc_port) = rpc_port {
        config = config.rpc_port(rpc_port);
    }
    config = config.redis_db_index(db_index);
    if let Some(username) = auth.username {
        config = config.redis_username(username);
    }
    if let Some(password) = auth.password {
        config = config.redis_password(password);
    }
    Ok(apply_classic_gid_index(config))
}

fn apply_classic_gid_index(mut config: ClassicEngineConfig) -> ClassicEngineConfig {
    if let Ok(gid_index) = std::env::var(CLASSIC_GID_INDEX_ENV) {
        if !gid_index.trim().is_empty() {
            config = config.gid_index(gid_index);
        }
    }
    config
}

fn classic_metadata_cluster_id(tenant: &str) -> String {
    format!("tenants/{tenant}")
}

fn duration_from_env_ms(keys: &[&str]) -> Option<Duration> {
    keys.iter()
        .find_map(|key| std::env::var(key).ok())
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|millis| *millis > 0)
        .map(Duration::from_millis)
}

fn parse_timeout_override(flag: &str, timeout_ms: u64) -> Result<Duration> {
    if timeout_ms == 0 {
        return Err(StoreError::InvalidState(format!(
            "{flag} must be greater than zero"
        )));
    }
    Ok(Duration::from_millis(timeout_ms))
}

fn normalize_transport_listen_endpoint(
    local_hostname: &str,
    transport_rpc_port: Option<u16>,
) -> Result<(String, Option<u16>)> {
    let hostname = local_hostname.trim();
    let (embedded_host, embedded_port) = parse_embedded_transport_port(hostname);
    if let (Some(embedded), Some(explicit)) = (embedded_port, transport_rpc_port) {
        if embedded != explicit {
            return Err(StoreError::InvalidState(format!(
                "local_hostname embedded transport port {embedded} conflicts with transport_rpc_port {explicit}"
            )));
        }
    }
    Ok((
        embedded_host.to_string(),
        transport_rpc_port.or(embedded_port),
    ))
}

fn parse_embedded_transport_port(local_hostname: &str) -> (&str, Option<u16>) {
    if let Some(inner) = local_hostname.strip_prefix('[') {
        if let Some((host, suffix)) = inner.split_once(']') {
            if let Some(port_text) = suffix.strip_prefix(':') {
                if let Ok(port) = port_text.parse::<u16>() {
                    return (host, Some(port));
                }
            }
        }
        return (local_hostname, None);
    }

    if local_hostname.matches(':').count() == 1 {
        if let Some((host, port_text)) = local_hostname.rsplit_once(':') {
            if !host.is_empty() {
                if let Ok(port) = port_text.parse::<u16>() {
                    return (host, Some(port));
                }
            }
        }
    }

    (local_hostname, None)
}

fn format_redis_host(host: &str) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]")
    } else {
        host.to_string()
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("time should be monotonic")
        .as_millis() as u64
}

fn now_nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("time should be monotonic")
        .as_nanos()
}

/// 64 bits of OS entropy for the default client id. Read from `/dev/urandom`
/// rather than adding an RNG crate: this runs once per `setup()`, so the file
/// open is not on any hot path. The fallback only applies if `/dev/urandom`
/// cannot be read, and it still mixes the clock and pid.
fn random_u64() -> u64 {
    use std::io::Read;

    let mut buf = [0u8; 8];
    if let Ok(mut urandom) = std::fs::File::open("/dev/urandom") {
        if urandom.read_exact(&mut buf).is_ok() {
            return u64::from_ne_bytes(buf);
        }
    }
    (now_nanos() as u64) ^ ((std::process::id() as u64) << 32)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::test_support::env_test_lock;

    fn sample_timeouts() -> CompatTimeoutConfig {
        CompatTimeoutConfig {
            request_timeout: Duration::from_millis(65_000),
            startup_timeout_override: None,
            heartbeat_timeout: Duration::from_millis(15_000),
            transfer_stall_timeout: Duration::from_millis(10_000),
            dummy_rpc_timeout: Duration::from_millis(65_000),
        }
    }

    fn sample_compat_setup_args() -> CompatSetupArgs {
        CompatSetupArgs {
            local_hostname: "127.0.0.1".to_string(),
            transport_metadata_url: "P2PHANDSHAKE".to_string(),
            metadata_url: "redis://127.0.0.1:6379/0".to_string(),
            global_segment_size: 4096,
            local_buffer_size: 1024,
            eviction_high_watermark_percent: None,
            eviction_low_watermark_percent: None,
            max_pending_publications: None,
            max_pending_publication_bytes: None,
            protocol: "tcp".to_string(),
            _rdma_devices: String::new(),
            transport_rpc_port: None,
            transport_backend: None,
            stable_id: Some("sample".to_string()),
            tenant: "default".to_string(),
            domain: None,
            object_set: None,
            labels: BTreeMap::new(),
            routed_writes: false,
            replica_count: 1,
            route_topk: 2,
            keyspace: None,
            expires_at_ms: Some(1),
            use_hugepage: None,
            hugepage_size_bytes: None,
            madv_hugepage: None,
            timeouts: None,
            cold_tier_targets: None,
        }
    }

    fn build_compat_setup_args(args: CompatSetupArgs) -> Result<CompatBuildPlan> {
        let _guard = env_test_lock().lock();
        args.build()
    }

    #[test]
    fn compat_setup_pending_publication_limits() {
        let _guard = env_test_lock().lock();
        std::env::remove_var(MAX_PENDING_PUBLICATIONS_ENV);
        std::env::remove_var(MAX_PENDING_PUBLICATION_BYTES_ENV);
        let plan = sample_compat_setup_args().build().unwrap();
        assert_eq!(plan.allocation_lifecycle.max_pending_publications, 8192);
        assert_eq!(
            plan.allocation_lifecycle.max_pending_publication_bytes,
            1024 * 1024 * 1024
        );
        std::env::set_var(MAX_PENDING_PUBLICATIONS_ENV, "17");
        std::env::set_var(MAX_PENDING_PUBLICATION_BYTES_ENV, "4096");
        let plan = sample_compat_setup_args().build().unwrap();
        assert_eq!(plan.allocation_lifecycle.max_pending_publications, 17);
        assert_eq!(
            plan.allocation_lifecycle.max_pending_publication_bytes,
            4096
        );
        let mut args = sample_compat_setup_args();
        args.max_pending_publications = Some(3);
        args.max_pending_publication_bytes = Some(512);
        std::env::set_var(MAX_PENDING_PUBLICATIONS_ENV, "invalid");
        std::env::set_var(MAX_PENDING_PUBLICATION_BYTES_ENV, "invalid");
        let plan = args.build().unwrap();
        assert_eq!(plan.allocation_lifecycle.max_pending_publications, 3);
        assert_eq!(plan.allocation_lifecycle.max_pending_publication_bytes, 512);
        assert!(sample_compat_setup_args().build().is_err());
        std::env::remove_var(MAX_PENDING_PUBLICATIONS_ENV);
        assert!(sample_compat_setup_args().build().is_err());
        std::env::remove_var(MAX_PENDING_PUBLICATION_BYTES_ENV);
        let mut args = sample_compat_setup_args();
        args.max_pending_publications = Some(0);
        args.max_pending_publication_bytes = Some(0);
        let plan = args.build().unwrap();
        assert_eq!(plan.allocation_lifecycle.max_pending_publications, 1);
        assert_eq!(plan.allocation_lifecycle.max_pending_publication_bytes, 1);
    }

    #[test]
    fn build_tent_config_uses_redis_url_parts() {
        let config = build_tent_config(
            "127.0.0.1",
            "redis://cache.local:6381/3",
            "tcp",
            Some(17111),
            sample_timeouts(),
        )
        .expect("tent config should build");
        let debug = format!("{config:?}");
        assert!(debug.contains("cache.local:6381"));
        assert!(debug.contains("3"));
        assert!(debug.contains("17111"));
    }

    #[test]
    fn build_classic_config_normalizes_metadata_uri_and_auth() {
        let _guard = env_test_lock().lock();
        let config = build_classic_config(
            "node-a:17112",
            "redis://user:pass@cache.local:6381/4",
            "tcp",
            None,
            sample_timeouts(),
            "tenant-a",
        )
        .expect("classic config should build");
        assert_eq!(config.metadata_uri(), "redis://cache.local:6381");
        assert_eq!(config.rpc_bind_host(), "node-a");
        assert_eq!(config.rpc_port_value(), Some(17112));
        assert_eq!(config.transport_protocol(), ClassicTransportProtocol::Tcp);
        assert_eq!(config.redis_username_value(), Some("user"));
        assert_eq!(config.redis_password_value(), Some("pass"));
        assert_eq!(config.redis_db_index_value(), Some("4"));
        assert_eq!(config.metadata_cluster_id_value(), Some("tenants/tenant-a"));
    }

    #[test]
    fn resolve_transport_metadata_uri_accepts_p2phandshake() {
        let transport_metadata_uri =
            resolve_transport_metadata_uri("P2PHANDSHAKE").expect("p2phandshake should resolve");
        assert_eq!(transport_metadata_uri, P2P_HANDSHAKE_METADATA);
    }

    #[test]
    fn resolve_transport_metadata_uri_normalizes_p2phandshake_case() {
        let transport_metadata_uri =
            resolve_transport_metadata_uri("p2phandshake").expect("lowercase should resolve");
        assert_eq!(transport_metadata_uri, P2P_HANDSHAKE_METADATA);
    }

    #[test]
    fn resolve_transport_metadata_uri_accepts_redis() {
        let transport_metadata_uri = resolve_transport_metadata_uri("redis://cache.local:6381/2")
            .expect("redis should resolve");
        assert_eq!(transport_metadata_uri, "redis://cache.local:6381/2");
    }

    #[test]
    fn resolve_transport_metadata_uri_rejects_unknown_scheme() {
        let error = match resolve_transport_metadata_uri("http://bad-transport") {
            Ok(_) => panic!("transport metadata requires redis or p2p metadata"),
            Err(error) => error,
        };
        assert!(matches!(error, StoreError::Metadata(_)));
    }

    #[test]
    fn build_classic_config_accepts_p2p_handshake_metadata() {
        let config = build_classic_config(
            "node-a:17112",
            "p2phandshake",
            "tcp",
            None,
            sample_timeouts(),
            "tenant-a",
        )
        .expect("classic config should accept p2p handshake metadata");
        assert_eq!(config.metadata_uri(), P2P_HANDSHAKE_METADATA);
        assert_eq!(config.rpc_bind_host(), "node-a");
        assert_eq!(config.rpc_port_value(), Some(17112));
        assert_eq!(config.transport_protocol(), ClassicTransportProtocol::Tcp);
        assert_eq!(config.redis_username_value(), None);
        assert_eq!(config.redis_password_value(), None);
        assert_eq!(config.redis_db_index_value(), None);
        assert_eq!(config.metadata_cluster_id_value(), Some("tenants/tenant-a"));
    }

    #[test]
    fn build_classic_config_applies_gid_index_for_p2p_handshake_metadata() {
        let _guard = env_test_lock().lock();
        let previous_gid_index = std::env::var_os(CLASSIC_GID_INDEX_ENV);
        std::env::set_var(CLASSIC_GID_INDEX_ENV, "3");
        let config = build_classic_config(
            "node-a:17112",
            "p2phandshake",
            "rdma",
            None,
            sample_timeouts(),
            "tenant-a",
        )
        .expect("classic config should accept p2p handshake metadata");
        match previous_gid_index {
            Some(value) => std::env::set_var(CLASSIC_GID_INDEX_ENV, value),
            None => std::env::remove_var(CLASSIC_GID_INDEX_ENV),
        }

        assert_eq!(config.metadata_uri(), P2P_HANDSHAKE_METADATA);
        assert_eq!(config.transport_protocol(), ClassicTransportProtocol::Rdma);
        assert_eq!(config.gid_index_value(), Some("3"));
    }

    #[test]
    fn compat_setup_rejects_p2p_handshake_metadata_for_tent() {
        let result = CompatSetupArgs {
            local_hostname: "node-a:17112".to_string(),
            transport_metadata_url: "P2PHANDSHAKE".to_string(),
            metadata_url: "redis://127.0.0.1:6379/0".to_string(),
            global_segment_size: 4096,
            local_buffer_size: 1024,
            eviction_high_watermark_percent: None,
            eviction_low_watermark_percent: None,
            max_pending_publications: None,
            max_pending_publication_bytes: None,
            protocol: "tcp".to_string(),
            _rdma_devices: String::new(),
            transport_rpc_port: None,
            transport_backend: Some("tent".to_string()),
            stable_id: Some("tent-p2p".to_string()),
            tenant: "tenant-a".to_string(),
            domain: None,
            object_set: None,
            labels: BTreeMap::new(),
            routed_writes: false,
            replica_count: 1,
            route_topk: 2,
            keyspace: None,
            expires_at_ms: Some(10_000),
            use_hugepage: None,
            hugepage_size_bytes: None,
            madv_hugepage: None,
            timeouts: None,
            cold_tier_targets: None,
        }
        .build();
        let error = match result {
            Ok(_) => panic!("tent backend should reject P2PHANDSHAKE transport metadata"),
            Err(error) => error,
        };
        assert!(matches!(error, StoreError::Unsupported(_)));
    }

    #[test]
    fn resolve_transport_backend_prefers_explicit_value() {
        let _guard = env_test_lock().lock();
        std::env::set_var("MC_STORE_RS_TRANSPORT_BACKEND", "tent");
        let backend =
            resolve_transport_backend(Some("classic_te")).expect("explicit backend should parse");
        assert_eq!(backend, TransportBackend::ClassicTe);
        std::env::remove_var("MC_STORE_RS_TRANSPORT_BACKEND");
    }

    #[test]
    fn resolve_transport_backend_reads_env_when_unspecified() {
        let _guard = env_test_lock().lock();
        std::env::set_var("MC_STORE_RS_TRANSPORT_BACKEND", "te");
        let backend = resolve_transport_backend(None).expect("env backend should parse");
        assert_eq!(backend, TransportBackend::ClassicTe);
        std::env::remove_var("MC_STORE_RS_TRANSPORT_BACKEND");
    }

    #[test]
    fn resolve_transport_backend_rejects_unknown_values() {
        let error =
            resolve_transport_backend(Some("mystery")).expect_err("unknown backend should fail");
        assert!(matches!(error, StoreError::Unsupported(_)));
    }

    #[test]
    fn resolve_transport_redis_auth_prefers_url_credentials() {
        let _guard = env_test_lock().lock();
        std::env::set_var("MC_REDIS_USERNAME", "env-user");
        std::env::set_var("MC_REDIS_PASSWORD", "env-pass");
        let auth = resolve_redis_auth("redis://url-user:url-pass@cache.local:6381/3")
            .expect("redis auth should resolve");
        assert_eq!(auth.username.as_deref(), Some("url-user"));
        assert_eq!(auth.password.as_deref(), Some("url-pass"));
        std::env::remove_var("MC_REDIS_USERNAME");
        std::env::remove_var("MC_REDIS_PASSWORD");
    }

    #[test]
    fn resolve_transport_redis_auth_falls_back_to_env_password() {
        let _guard = env_test_lock().lock();
        std::env::set_var("MC_REDIS_USERNAME", "env-user");
        std::env::set_var("MC_REDIS_PASSWORD", "env-pass");
        let auth =
            resolve_redis_auth("redis://cache.local:6381/3").expect("redis auth should resolve");
        assert_eq!(auth.username.as_deref(), Some("env-user"));
        assert_eq!(auth.password.as_deref(), Some("env-pass"));
        std::env::remove_var("MC_REDIS_USERNAME");
        std::env::remove_var("MC_REDIS_PASSWORD");
    }

    #[test]
    fn compat_setup_reads_eviction_watermarks_from_env() {
        let _guard = env_test_lock().lock();
        std::env::set_var(EVICTION_HIGH_WATERMARK_ENV, "95");
        std::env::set_var(EVICTION_LOW_WATERMARK_ENV, "90");
        let plan = sample_compat_setup_args()
            .build()
            .expect("build plan should read eviction env");
        std::env::remove_var(EVICTION_HIGH_WATERMARK_ENV);
        std::env::remove_var(EVICTION_LOW_WATERMARK_ENV);

        assert_eq!(plan.eviction_high_watermark_percent, Some(95));
        assert_eq!(plan.eviction_low_watermark_percent, Some(90));
    }

    #[test]
    fn compat_setup_prefers_explicit_eviction_watermarks_over_env() {
        let _guard = env_test_lock().lock();
        std::env::set_var(EVICTION_HIGH_WATERMARK_ENV, "95");
        std::env::set_var(EVICTION_LOW_WATERMARK_ENV, "90");
        let mut args = sample_compat_setup_args();
        args.eviction_high_watermark_percent = Some(88);
        args.eviction_low_watermark_percent = Some(77);
        let plan = args
            .build()
            .expect("explicit eviction watermarks should override env");
        std::env::remove_var(EVICTION_HIGH_WATERMARK_ENV);
        std::env::remove_var(EVICTION_LOW_WATERMARK_ENV);

        assert_eq!(plan.eviction_high_watermark_percent, Some(88));
        assert_eq!(plan.eviction_low_watermark_percent, Some(77));
    }

    #[test]
    fn compat_setup_rejects_invalid_eviction_watermark_env() {
        let _guard = env_test_lock().lock();
        std::env::set_var(EVICTION_HIGH_WATERMARK_ENV, "not-a-number");
        let result = sample_compat_setup_args().build();
        std::env::remove_var(EVICTION_HIGH_WATERMARK_ENV);

        let error = match result {
            Ok(_) => panic!("invalid eviction watermark env should fail"),
            Err(error) => error,
        };
        assert!(matches!(error, StoreError::InvalidState(_)));
    }

    #[test]
    fn build_plan_defaults_storage_false_when_storage_bytes_is_zero() {
        let plan = build_compat_setup_args(CompatSetupArgs {
            local_hostname: "127.0.0.1".to_string(),
            transport_metadata_url: "P2PHANDSHAKE".to_string(),
            metadata_url: "redis://127.0.0.1:6379/0".to_string(),
            global_segment_size: 0,
            local_buffer_size: 1024,
            eviction_high_watermark_percent: None,
            eviction_low_watermark_percent: None,
            max_pending_publications: None,
            max_pending_publication_bytes: None,
            protocol: "tcp".to_string(),
            _rdma_devices: String::new(),
            transport_rpc_port: None,
            transport_backend: None,
            stable_id: Some("sample".to_string()),
            tenant: "default".to_string(),
            domain: None,
            object_set: None,
            labels: BTreeMap::new(),
            routed_writes: false,
            replica_count: 1,
            route_topk: 2,
            keyspace: None,
            expires_at_ms: Some(1),
            use_hugepage: None,
            hugepage_size_bytes: None,
            madv_hugepage: None,
            timeouts: None,
            cold_tier_targets: None,
        })
        .expect("build plan should succeed");
        assert_eq!(
            plan.labels.get("storage").map(String::as_str),
            Some("false")
        );
        assert_eq!(plan.labels.get("route").map(String::as_str), Some("false"));
        assert_eq!(plan.transport_backend, TransportBackend::ClassicTe);
    }

    #[test]
    fn build_plan_rejects_storage_true_without_storage_bytes() {
        let result = build_compat_setup_args(CompatSetupArgs {
            local_hostname: "127.0.0.1".to_string(),
            transport_metadata_url: "P2PHANDSHAKE".to_string(),
            metadata_url: "redis://127.0.0.1:6379/0".to_string(),
            global_segment_size: 0,
            local_buffer_size: 1024,
            eviction_high_watermark_percent: None,
            eviction_low_watermark_percent: None,
            max_pending_publications: None,
            max_pending_publication_bytes: None,
            protocol: "tcp".to_string(),
            _rdma_devices: String::new(),
            transport_rpc_port: None,
            transport_backend: None,
            stable_id: Some("sample".to_string()),
            tenant: "default".to_string(),
            domain: None,
            object_set: None,
            labels: BTreeMap::from([("storage".to_string(), "true".to_string())]),
            routed_writes: false,
            replica_count: 1,
            route_topk: 2,
            keyspace: None,
            expires_at_ms: Some(1),
            use_hugepage: None,
            hugepage_size_bytes: None,
            madv_hugepage: None,
            timeouts: None,
            cold_tier_targets: None,
        });
        let error = match result {
            Ok(_) => panic!("build plan should reject storage=true without storage bytes"),
            Err(error) => error,
        };
        assert!(matches!(error, StoreError::InvalidState(_)));
    }

    #[test]
    fn build_plan_rejects_route_topk_below_two() {
        let result = build_compat_setup_args(CompatSetupArgs {
            local_hostname: "127.0.0.1".to_string(),
            transport_metadata_url: "P2PHANDSHAKE".to_string(),
            metadata_url: "redis://127.0.0.1:6379/0".to_string(),
            global_segment_size: 4096,
            local_buffer_size: 1024,
            eviction_high_watermark_percent: None,
            eviction_low_watermark_percent: None,
            max_pending_publications: None,
            max_pending_publication_bytes: None,
            protocol: "tcp".to_string(),
            _rdma_devices: String::new(),
            transport_rpc_port: None,
            transport_backend: None,
            stable_id: Some("sample".to_string()),
            tenant: "default".to_string(),
            domain: None,
            object_set: None,
            labels: BTreeMap::new(),
            routed_writes: false,
            replica_count: 1,
            route_topk: 1,
            keyspace: None,
            expires_at_ms: Some(1),
            use_hugepage: None,
            hugepage_size_bytes: None,
            madv_hugepage: None,
            timeouts: None,
            cold_tier_targets: None,
        });
        let error = match result {
            Ok(_) => panic!("build plan should reject route_topk < 2"),
            Err(error) => error,
        };
        assert!(matches!(error, StoreError::InvalidState(_)));
    }

    #[test]
    fn compat_setup_build_supports_etcd_metadata_and_defaults() {
        let plan = build_compat_setup_args(CompatSetupArgs {
            local_hostname: "node-a".to_string(),
            transport_metadata_url: "redis://cache.local:6381/4".to_string(),
            metadata_url: "etcd://127.0.0.1:2379,https://etcd.example:32379".to_string(),
            global_segment_size: 4096,
            local_buffer_size: 1024,
            eviction_high_watermark_percent: None,
            eviction_low_watermark_percent: None,
            max_pending_publications: None,
            max_pending_publication_bytes: None,
            protocol: "rdma".to_string(),
            _rdma_devices: String::new(),
            transport_rpc_port: Some(17112),
            transport_backend: None,
            stable_id: None,
            tenant: "tenant-a".to_string(),
            domain: Some("domain-a".to_string()),
            object_set: Some("set-a".to_string()),
            labels: BTreeMap::from([("pool".to_string(), "pool-a".to_string())]),
            routed_writes: true,
            replica_count: 0,
            route_topk: 3,
            keyspace: Some("py/test".to_string()),
            expires_at_ms: None,
            use_hugepage: Some(true),
            hugepage_size_bytes: Some(2 * 1024 * 1024),
            madv_hugepage: Some(true),
            timeouts: None,
            cold_tier_targets: None,
        })
        .expect("compat build plan should succeed");

        assert!(plan.stable_id.starts_with("py-store-"));
        assert_eq!(plan.tenant, "tenant-a");
        assert_eq!(plan.domain.as_deref(), Some("domain-a"));
        assert_eq!(plan.object_set.as_deref(), Some("set-a"));
        assert_eq!(plan.replica_count, 1);
        assert_eq!(plan.route_topk, 3);
        assert_eq!(plan.storage_bytes, 4096);
        assert_eq!(plan.scratch_bytes, 1024);
        assert_eq!(plan.use_hugepage, Some(true));
        assert_eq!(plan.hugepage_size_bytes, Some(2 * 1024 * 1024));
        assert_eq!(plan.madv_hugepage, Some(true));
        assert_eq!(plan.labels.get("pool").map(String::as_str), Some("pool-a"));
        assert_eq!(plan.labels.get("storage").map(String::as_str), Some("true"));
        assert!(plan.expires_at_ms > 0);

        match plan.transport_config {
            CompatTransportConfig::Tent(config) => {
                let debug = format!("{config:?}");
                assert!(debug.contains("cache.local:6381"));
                assert!(debug.contains("4"));
                assert!(debug.contains("17112"));
                assert!(debug.contains("transports/rdma/enable"));
            }
            CompatTransportConfig::ClassicTe(_) | CompatTransportConfig::Http => {}
        }
    }

    #[test]
    fn compat_setup_can_build_classic_te_plan() {
        let plan = build_compat_setup_args(CompatSetupArgs {
            local_hostname: "node-a:17112".to_string(),
            transport_metadata_url: "P2PHANDSHAKE".to_string(),
            metadata_url: "redis://127.0.0.1:6379/0".to_string(),
            global_segment_size: 4096,
            local_buffer_size: 1024,
            eviction_high_watermark_percent: None,
            eviction_low_watermark_percent: None,
            max_pending_publications: None,
            max_pending_publication_bytes: None,
            protocol: "tcp".to_string(),
            _rdma_devices: String::new(),
            transport_rpc_port: None,
            transport_backend: Some("classic_te".to_string()),
            stable_id: Some("classic".to_string()),
            tenant: "tenant-a".to_string(),
            domain: None,
            object_set: None,
            labels: BTreeMap::new(),
            routed_writes: false,
            replica_count: 1,
            route_topk: 2,
            keyspace: None,
            expires_at_ms: Some(10_000),
            use_hugepage: None,
            hugepage_size_bytes: None,
            madv_hugepage: None,
            timeouts: None,
            cold_tier_targets: None,
        })
        .expect("classic plan should build");

        assert_eq!(plan.transport_backend, TransportBackend::ClassicTe);
        match plan.transport_config {
            CompatTransportConfig::ClassicTe(config) => {
                // arg2 defaulted to P2PHANDSHAKE flows through to the TE.
                assert_eq!(config.metadata_uri(), P2P_HANDSHAKE_METADATA);
                assert_eq!(config.rpc_bind_host(), "node-a");
                assert_eq!(config.rpc_port_value(), Some(17112));
                assert_eq!(config.transport_protocol(), ClassicTransportProtocol::Tcp);
            }
            CompatTransportConfig::Tent(_) => panic!("classic backend should build classic config"),
            CompatTransportConfig::Http => panic!("classic backend should not build http config"),
        }
    }

    #[test]
    fn compat_setup_defaults_storage_label_to_false_for_rw_only_clients() {
        let plan = build_compat_setup_args(CompatSetupArgs {
            local_hostname: "node-a".to_string(),
            transport_metadata_url: "P2PHANDSHAKE".to_string(),
            metadata_url: "redis://127.0.0.1:6379/0".to_string(),
            global_segment_size: 0,
            local_buffer_size: 1024,
            eviction_high_watermark_percent: None,
            eviction_low_watermark_percent: None,
            max_pending_publications: None,
            max_pending_publication_bytes: None,
            protocol: "tcp".to_string(),
            _rdma_devices: String::new(),
            transport_rpc_port: None,
            transport_backend: None,
            stable_id: Some("rw-only".to_string()),
            tenant: "tenant-a".to_string(),
            domain: None,
            object_set: None,
            labels: BTreeMap::new(),
            routed_writes: true,
            replica_count: 1,
            route_topk: 2,
            keyspace: None,
            expires_at_ms: Some(10_000),
            use_hugepage: None,
            hugepage_size_bytes: None,
            madv_hugepage: None,
            timeouts: None,
            cold_tier_targets: None,
        })
        .expect("rw-only plan should build");

        assert_eq!(plan.storage_bytes, 0);
        assert_eq!(
            plan.labels.get("storage").map(String::as_str),
            Some("false")
        );
        assert_eq!(plan.labels.get("route").map(String::as_str), Some("false"));
    }

    #[test]
    fn compat_setup_keeps_explicit_route_true_for_rw_only_clients() {
        let plan = build_compat_setup_args(CompatSetupArgs {
            local_hostname: "node-a".to_string(),
            transport_metadata_url: "P2PHANDSHAKE".to_string(),
            metadata_url: "redis://127.0.0.1:6379/0".to_string(),
            global_segment_size: 0,
            local_buffer_size: 1024,
            eviction_high_watermark_percent: None,
            eviction_low_watermark_percent: None,
            max_pending_publications: None,
            max_pending_publication_bytes: None,
            protocol: "tcp".to_string(),
            _rdma_devices: String::new(),
            transport_rpc_port: None,
            transport_backend: None,
            stable_id: Some("rw-only-explicit-route".to_string()),
            tenant: "tenant-a".to_string(),
            domain: None,
            object_set: None,
            labels: BTreeMap::from([("route".to_string(), "true".to_string())]),
            routed_writes: true,
            replica_count: 1,
            route_topk: 2,
            keyspace: None,
            expires_at_ms: Some(10_000),
            use_hugepage: None,
            hugepage_size_bytes: None,
            madv_hugepage: None,
            timeouts: None,
            cold_tier_targets: None,
        })
        .expect("rw-only explicit-route plan should build");

        assert_eq!(
            plan.labels.get("storage").map(String::as_str),
            Some("false")
        );
        assert_eq!(plan.labels.get("route").map(String::as_str), Some("true"));
    }

    #[test]
    fn normalize_transport_listen_endpoint_extracts_embedded_port() {
        let (host, port) = normalize_transport_listen_endpoint("node-a:17112", None)
            .expect("embedded port should normalize");
        assert_eq!(host, "node-a");
        assert_eq!(port, Some(17112));

        let (ipv6_host, ipv6_port) = normalize_transport_listen_endpoint("[::1]:17113", None)
            .expect("ipv6 embedded port should normalize");
        assert_eq!(ipv6_host, "::1");
        assert_eq!(ipv6_port, Some(17113));
    }

    #[test]
    fn normalize_transport_listen_endpoint_rejects_conflicting_ports() {
        let error = match normalize_transport_listen_endpoint("node-a:17112", Some(17113)) {
            Ok(_) => panic!("conflicting embedded port should fail"),
            Err(error) => error,
        };
        assert!(matches!(error, StoreError::InvalidState(_)));
    }

    #[test]
    fn resolve_transport_metadata_uri_empty_falls_back_to_p2phandshake() {
        let transport_metadata_uri =
            resolve_transport_metadata_uri("").expect("empty should resolve to P2PHANDSHAKE");
        assert_eq!(transport_metadata_uri, P2P_HANDSHAKE_METADATA);
    }

    #[test]
    fn compat_setup_rejects_missing_metadata_url() {
        let result = build_compat_setup_args(CompatSetupArgs {
            local_hostname: "127.0.0.1".to_string(),
            transport_metadata_url: "P2PHANDSHAKE".to_string(),
            metadata_url: String::new(),
            global_segment_size: 4096,
            local_buffer_size: 1024,
            eviction_high_watermark_percent: None,
            eviction_low_watermark_percent: None,
            max_pending_publications: None,
            max_pending_publication_bytes: None,
            protocol: "tcp".to_string(),
            _rdma_devices: String::new(),
            transport_rpc_port: None,
            transport_backend: None,
            stable_id: Some("no-metadata-url".to_string()),
            tenant: "default".to_string(),
            domain: None,
            object_set: None,
            labels: BTreeMap::new(),
            routed_writes: false,
            replica_count: 1,
            route_topk: 2,
            keyspace: None,
            expires_at_ms: Some(10_000),
            use_hugepage: None,
            hugepage_size_bytes: None,
            madv_hugepage: None,
            timeouts: None,
            cold_tier_targets: None,
        });
        let error = match result {
            Ok(_) => panic!("missing metadata_url must fail"),
            Err(error) => error,
        };
        assert!(matches!(error, StoreError::Metadata(_)));
    }

    #[test]
    fn build_tent_config_rejects_invalid_redis_inputs() {
        let invalid_url = build_tent_config(
            "127.0.0.1",
            "not-a-redis-url",
            "tcp",
            None,
            sample_timeouts(),
        )
        .expect_err("bad url must fail");
        assert!(matches!(invalid_url, StoreError::Metadata(_)));

        let missing_host =
            build_tent_config("127.0.0.1", "redis:///0", "auto", None, sample_timeouts())
                .expect_err("host is required");
        assert!(matches!(missing_host, StoreError::Metadata(_)));

        let auto = build_tent_config(
            "127.0.0.1",
            "redis://cache.local",
            "auto",
            None,
            sample_timeouts(),
        )
        .expect("auto config should succeed");
        let debug = format!("{auto:?}");
        assert!(debug.contains("cache.local:6379"));
        assert!(debug.contains("transports/tcp/enable"));
    }

    #[test]
    fn timeout_config_uses_request_timeout_for_dummy_by_default() {
        let _guard = env_test_lock().lock();
        std::env::set_var(REQUEST_TIMEOUT_ENV, "42000");
        std::env::remove_var(DUMMY_RPC_TIMEOUT_ENV);
        let timeouts = CompatTimeoutConfig::from_env();
        assert_eq!(timeouts.request_timeout, Duration::from_millis(42_000));
        assert_eq!(timeouts.startup_timeout_override, None);
        assert_eq!(timeouts.dummy_rpc_timeout, Duration::from_millis(42_000));
        std::env::remove_var(REQUEST_TIMEOUT_ENV);
    }

    #[test]
    fn timeout_config_reads_startup_timeout_from_env() {
        let _guard = env_test_lock().lock();
        std::env::set_var(STARTUP_TIMEOUT_ENV, "91000");
        let timeouts = CompatTimeoutConfig::from_env();
        assert_eq!(
            timeouts.startup_timeout_override,
            Some(Duration::from_millis(91_000))
        );
        std::env::remove_var(STARTUP_TIMEOUT_ENV);
    }

    #[test]
    fn timeout_config_cli_overrides_update_request_and_dummy_together() {
        let timeouts = CompatTimeoutConfig::from_env()
            .apply_overrides(CompatTimeoutCliOverrides {
                request_timeout_ms: Some(9_000),
                startup_timeout_ms: Some(120_000),
                heartbeat_timeout_ms: Some(11_000),
                transfer_stall_timeout_ms: Some(7_000),
                dummy_rpc_timeout_ms: None,
            })
            .expect("cli overrides should apply");
        assert_eq!(timeouts.request_timeout, Duration::from_millis(9_000));
        assert_eq!(
            timeouts.startup_timeout_override,
            Some(Duration::from_millis(120_000))
        );
        assert_eq!(timeouts.heartbeat_timeout, Duration::from_millis(11_000));
        assert_eq!(
            timeouts.transfer_stall_timeout,
            Duration::from_millis(7_000)
        );
        assert_eq!(timeouts.dummy_rpc_timeout, Duration::from_millis(9_000));
    }

    #[test]
    fn adaptive_registration_timeout_scales_with_registration_bytes() {
        assert_eq!(
            sample_timeouts().registration_timeout_for_bytes(1),
            Duration::from_secs(20)
        );
        assert_eq!(
            sample_timeouts().registration_timeout_for_bytes(1024 * 1024 * 1024),
            Duration::from_secs(20)
        );
        assert_eq!(
            sample_timeouts().registration_timeout_for_bytes(500 * 1024 * 1024 * 1024_u64),
            Duration::from_secs(500)
        );
        assert_eq!(
            sample_timeouts()
                .with_startup_timeout(Duration::from_secs(7))
                .registration_timeout_for_bytes(500 * 1024 * 1024 * 1024_u64),
            Duration::from_secs(7)
        );
    }

    #[test]
    fn resolve_cold_tier_target_config_prefers_explicit_specs() {
        let config = resolve_cold_tier_target_config(
            Some(vec![ColdTierTargetSpec {
                cold_tier_id: "ssd-a".to_string(),
                kind: ColdTierKind::Ssd,
                directory: Some(std::path::PathBuf::from("/tmp/ssd-a")),
                uuid: None,
                ssd_engine: None,
                capacity_override_bytes: Some(4096),
                tags: vec!["fast".to_string()],
            }]),
            Some(
                r#"[{"cold_tier_id":"ignored","kind":"ssd","directory":"/tmp/ignored"}]"#
                    .to_string(),
            ),
        )
        .expect("explicit specs should resolve");
        assert_eq!(config.len(), 1);
        assert_eq!(config[0].cold_tier_id, "ssd-a");
        assert_eq!(config[0].kind, ColdTierKind::Ssd);
        assert_eq!(config[0].ssd_engine, ColdTierSsdEngine::LocalDir);
        assert_eq!(config[0].capacity_override_bytes, Some(4096));
        assert_eq!(config[0].tags, vec!["fast".to_string()]);
    }

    #[test]
    fn resolve_cold_tier_target_config_reads_env_json() {
        let config = resolve_cold_tier_target_config(
            None,
            Some(r#"[{"cold_tier_id":"ssd-a","kind":"ssd","directory":"/tmp/ssd-a"}]"#.to_string()),
        )
        .expect("env json should parse");
        assert_eq!(config.len(), 1);
        assert_eq!(config[0].cold_tier_id, "ssd-a");
        assert_eq!(config[0].kind, ColdTierKind::Ssd);
        assert_eq!(config[0].ssd_engine, ColdTierSsdEngine::LocalDir);
    }

    #[test]
    fn resolve_cold_tier_target_config_reads_ssd_engine() {
        let config = resolve_cold_tier_target_config(
            None,
            Some(
                r#"[{"cold_tier_id":"ssd-a","kind":"ssd","directory":"/tmp/ssd-a","ssd_engine":"extent_store"}]"#
                    .to_string(),
            ),
        )
        .expect("env json should parse ssd engine");
        assert_eq!(config[0].kind, ColdTierKind::Ssd);
        assert_eq!(config[0].ssd_engine, ColdTierSsdEngine::ExtentStore);
    }

    #[test]
    fn resolve_cold_tier_target_config_accepts_multiple_specs() {
        let config = resolve_cold_tier_target_config(
            None,
            Some(
                r#"[
                    {"cold_tier_id":"a","kind":"ssd","directory":"/tmp/a"},
                    {"cold_tier_id":"b","kind":"ssd","directory":"/tmp/b"}
                ]"#
                .to_string(),
            ),
        )
        .expect("multiple targets should resolve");
        assert_eq!(config.len(), 2);
        assert_eq!(config[0].cold_tier_id, "a");
        assert_eq!(config[1].cold_tier_id, "b");
    }

    #[test]
    fn resolve_cold_tier_target_config_returns_empty_when_both_none() {
        let config =
            resolve_cold_tier_target_config(None, None).expect("no input should return empty vec");
        assert!(config.is_empty());
    }

    #[test]
    fn resolve_cold_tier_target_config_rejects_invalid_json() {
        let result = resolve_cold_tier_target_config(None, Some("not json".to_string()));
        assert!(result.is_err());
    }

    #[test]
    fn default_stable_id_separates_clients_created_back_to_back() {
        let build = |host: &str| {
            CompatSetupArgs {
                local_hostname: host.to_string(),
                transport_metadata_url: "redis://cache.local:6381/0".to_string(),
                metadata_url: "redis://127.0.0.1:6379/0".to_string(),
                global_segment_size: 4096,
                local_buffer_size: 1024,
                eviction_high_watermark_percent: None,
                eviction_low_watermark_percent: None,
                max_pending_publications: None,
                max_pending_publication_bytes: None,
                protocol: "tcp".to_string(),
                _rdma_devices: String::new(),
                transport_rpc_port: None,
                transport_backend: None,
                stable_id: None,
                tenant: "default".to_string(),
                domain: None,
                object_set: None,
                labels: BTreeMap::new(),
                routed_writes: false,
                replica_count: 0,
                route_topk: 2,
                keyspace: None,
                expires_at_ms: None,
                use_hugepage: None,
                hugepage_size_bytes: None,
                madv_hugepage: None,
                timeouts: None,
                cold_tier_targets: None,
            }
            .build()
            .expect("compat build plan should succeed")
        };

        // Several ranks (or multiprocess benchmarks) build back to back. A
        // timestamp-only default collapses them into one client identity, and
        // the lease allocator then treats every later startup as a restart of
        // the first client. The test does not pin the clock: distinctness
        // comes from the 64 bits of OS entropy, which is what makes it
        // deterministic against the old default.
        let ids: Vec<String> = (0..3)
            .map(|index| build(&format!("127.0.0.1:{}", 20000 + index)).stable_id)
            .collect();
        assert_ne!(
            ids[0], ids[1],
            "distinct clients must not share a stable_id"
        );
        assert_ne!(
            ids[1], ids[2],
            "distinct clients must not share a stable_id"
        );
        assert_ne!(
            ids[0], ids[2],
            "distinct clients must not share a stable_id"
        );
        for id in &ids {
            // `<prefix>-<ns>-<pid>-<16 hex digits>`; ':' is reserved as the
            // epoch separator of ClientRuntimeId::storage_key().
            assert!(
                id.starts_with("py-store-"),
                "unexpected default stable_id: {id}"
            );
            assert!(
                !id.contains(':'),
                "default stable_id must not contain ':': {id}"
            );
            let segments: Vec<&str> = id.split('-').collect();
            assert_eq!(
                segments.len(),
                5,
                "default stable_id should be py-store-<ns>-<pid>-<hex>: {id}"
            );
            assert!(segments[2].parse::<u128>().is_ok(), "bad ns: {id}");
            assert!(segments[3].parse::<u32>().is_ok(), "bad pid: {id}");
            assert_eq!(segments[4].len(), 16, "bad entropy suffix: {id}");
            assert!(
                segments[4].chars().all(|c| c.is_ascii_hexdigit()),
                "entropy suffix must be hex: {id}"
            );
        }
    }

    #[test]
    fn explicit_stable_id_is_preserved_verbatim() {
        let plan = CompatSetupArgs {
            local_hostname: "127.0.0.1:20010".to_string(),
            transport_metadata_url: "redis://cache.local:6381/0".to_string(),
            metadata_url: "redis://127.0.0.1:6379/0".to_string(),
            global_segment_size: 4096,
            local_buffer_size: 1024,
            eviction_high_watermark_percent: None,
            eviction_low_watermark_percent: None,
            max_pending_publications: None,
            max_pending_publication_bytes: None,
            protocol: "tcp".to_string(),
            _rdma_devices: String::new(),
            transport_rpc_port: None,
            transport_backend: None,
            stable_id: Some("restart-takeover-client".to_string()),
            tenant: "default".to_string(),
            domain: None,
            object_set: None,
            labels: BTreeMap::new(),
            routed_writes: false,
            replica_count: 0,
            route_topk: 2,
            keyspace: None,
            expires_at_ms: None,
            use_hugepage: None,
            hugepage_size_bytes: None,
            madv_hugepage: None,
            timeouts: None,
            cold_tier_targets: None,
        }
        .build()
        .expect("compat build plan should succeed");
        assert_eq!(plan.stable_id, "restart-takeover-client");
    }
}
