//! 3FS vnext KVCache provider for the DFS cold tier.
//!
//! The provider owns layout, placement, and replication. Mooncake passes one logical object as one
//! raw blob key and does not run owner election, allocation, or recovery for this target.

use std::sync::Arc;

use mooncake_store_core::{Result, StoreError};
use serde::{Deserialize, Serialize};

use crate::client::cold_tier::nof::{NofBackend, NofTargetConfig};

mod executor;
pub use executor::Hf3fsKvCacheExecutor;

#[cfg(feature = "hf3fs-kvcache")]
mod native;

const ALIGN: u64 = 4096;
const LAUNCHER_ENV: &str = "MOONCAKE_HF3FS_KVCACHE_LAUNCHER";
const TABLE_ENV: &str = "MOONCAKE_HF3FS_KVCACHE_TABLE";
const TIMEOUT_ENV: &str = "MOONCAKE_HF3FS_KVCACHE_TIMEOUT_US";
const BUFFER_BYTES_ENV: &str = "MOONCAKE_HF3FS_KVCACHE_BUFFER_BYTES";
const BUFFERS_ENV: &str = "MOONCAKE_HF3FS_KVCACHE_BUFFERS";
const EC_DATA_ENV: &str = "MOONCAKE_HF3FS_KVCACHE_EC_DATA";
const EC_PARITY_ENV: &str = "MOONCAKE_HF3FS_KVCACHE_EC_PARITY";
const MAX_KEY_ENV: &str = "MOONCAKE_HF3FS_KVCACHE_MAX_KEY_SIZE";
const MAX_VALUE_ENV: &str = "MOONCAKE_HF3FS_KVCACHE_MAX_VALUE_SIZE";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Hf3fsKvCacheConfig {
    pub launcher_path: String,
    pub table: String,
    #[serde(default = "default_timeout_us")]
    pub timeout_us: u64,
    #[serde(default = "default_buffer_bytes")]
    pub buffer_bytes: u64,
    #[serde(default = "default_buffers")]
    pub buffers: u32,
    #[serde(default = "default_ec_data")]
    pub ec_data: u32,
    #[serde(default = "default_ec_parity")]
    pub ec_parity: u32,
    #[serde(default = "default_max_key_size")]
    pub max_key_size: u64,
    #[serde(default = "default_max_value_size")]
    pub max_value_size: u64,
}

fn default_timeout_us() -> u64 {
    30_000_000
}

fn default_buffer_bytes() -> u64 {
    64 * 1024 * 1024
}

fn default_buffers() -> u32 {
    4
}

fn default_ec_data() -> u32 {
    2
}

fn default_ec_parity() -> u32 {
    1
}

fn default_max_key_size() -> u64 {
    4096
}

fn default_max_value_size() -> u64 {
    16 * 1024 * 1024
}

impl Hf3fsKvCacheConfig {
    pub fn validate(&self) -> Result<()> {
        if self.launcher_path.is_empty()
            || self.launcher_path.contains('\0')
            || self.launcher_path != self.launcher_path.trim()
        {
            return Err(StoreError::InvalidState(
                "3FS KVCache launcher path must be non-empty and must not contain NUL or surrounding whitespace"
                    .to_string(),
            ));
        }
        if self.table.is_empty()
            || self.table.len() > 16
            || self.table.contains(':')
            || self.table.contains('\0')
            || self.table != self.table.trim()
        {
            return Err(StoreError::InvalidState(
                "3FS KVCache table name must be 1 to 16 bytes and must not contain a colon".to_string(),
            ));
        }
        if self.timeout_us == 0
            || self.buffer_bytes == 0
            || self.buffer_bytes % ALIGN != 0
            || self.buffers == 0
            || self.ec_data == 0
            || self.max_key_size == 0
            || self.max_value_size == 0
        {
            return Err(StoreError::InvalidState(
                "3FS KVCache timeout, buffer count, EC data count, and key/value limits must be positive, and buffer size must be 4096-byte aligned"
                    .to_string(),
            ));
        }
        let stride = padded_stride(self.max_value_size, self.ec_data, self.ec_parity).ok_or_else(|| {
            StoreError::InvalidState(
                "3FS KVCache value limit does not fit the configured EC buffer".to_string(),
            )
        })?;
        if stride > self.buffer_bytes {
            return Err(StoreError::InvalidState(
                "3FS KVCache registered buffer is smaller than one maximum EC value".to_string(),
            ));
        }
        Ok(())
    }

    pub(in crate::client) fn target_id(&self) -> String {
        format!("hf3fs:{}", self.table)
    }
}

/// An unset launcher returns no targets, leaving the cold tier configuration unchanged.
pub(in crate::client) fn configurations_from_env() -> Result<Vec<Hf3fsKvCacheConfig>> {
    let Some(launcher_path) = env_string(LAUNCHER_ENV)? else {
        return Ok(Vec::new());
    };
    if launcher_path.trim().is_empty() {
        return Err(StoreError::InvalidState(format!(
            "{LAUNCHER_ENV} must not be empty"
        )));
    }
    let Some(table) = env_string(TABLE_ENV)? else {
        return Err(StoreError::InvalidState(format!(
            "{TABLE_ENV} is required when {LAUNCHER_ENV} is set"
        )));
    };
    let config = Hf3fsKvCacheConfig {
        launcher_path,
        table,
        timeout_us: parse_u64(TIMEOUT_ENV, default_timeout_us())?,
        buffer_bytes: parse_u64(BUFFER_BYTES_ENV, default_buffer_bytes())?,
        buffers: parse_u32(BUFFERS_ENV, default_buffers())?,
        ec_data: parse_u32(EC_DATA_ENV, default_ec_data())?,
        ec_parity: parse_u32(EC_PARITY_ENV, default_ec_parity())?,
        max_key_size: parse_u64(MAX_KEY_ENV, default_max_key_size())?,
        max_value_size: parse_u64(MAX_VALUE_ENV, default_max_value_size())?,
    };
    config.validate()?;
    Ok(vec![config])
}

pub(in crate::client) fn build_targets(configs: &[Hf3fsKvCacheConfig]) -> Result<Vec<NofTargetConfig>> {
    if configs.is_empty() {
        return Ok(Vec::new());
    }
    if configs.len() != 1 {
        return Err(StoreError::InvalidState(
            "3FS KVCache integration accepts one table per client".to_string(),
        ));
    }
    let config = &configs[0];
    config.validate()?;
    let executor = Hf3fsKvCacheExecutor::connect(config)?;
    let backend = NofBackend::new(Arc::new(executor))?;
    Ok(vec![NofTargetConfig::new(config.target_id(), backend)?])
}

fn env_string(name: &str) -> Result<Option<String>> {
    match std::env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => Err(StoreError::InvalidState(format!(
            "{name} is not valid UTF-8"
        ))),
    }
}

fn parse_u64(name: &str, default: u64) -> Result<u64> {
    parse_number(name, default)
}

fn parse_u32(name: &str, default: u32) -> Result<u32> {
    parse_number(name, default)
}

fn parse_number<T>(name: &str, default: T) -> Result<T>
where
    T: std::str::FromStr + Copy,
{
    match env_string(name)? {
        Some(value) if !value.trim().is_empty() => value.trim().parse().map_err(|_| {
            StoreError::InvalidState(format!("{name} must be a positive integer"))
        }),
        Some(_) => Err(StoreError::InvalidState(format!(
            "{name} must not be empty"
        ))),
        None => Ok(default),
    }
}

pub(super) fn blob_key(key: &str, max_key_size: u64) -> Result<String> {
    if key.is_empty() || key.contains('\0') || key.len() as u64 > max_key_size {
        return Err(StoreError::InvalidState(
            "3FS KVCache object key is empty, contains NUL, or exceeds the configured limit".to_string(),
        ));
    }
    Ok(key.to_string())
}

pub(super) fn padded_stride(logical: u64, ec_data: u32, ec_parity: u32) -> Option<u64> {
    if ec_data == 0 || logical == 0 {
        return None;
    }
    let factor = u64::from(ec_data).checked_add(u64::from(ec_parity))?;
    let product = logical.checked_mul(factor)?;
    let padded = product.div_ceil(u64::from(ec_data));
    padded.checked_add(ALIGN - 1).map(|value| value / ALIGN * ALIGN)
}

pub(super) fn map_status(code: i32) -> Result<()> {
    match code {
        0 => Ok(()),
        7007 | 7033 => Err(StoreError::NotFound(format!(
            "3FS KVCache object is absent ({code})"
        ))),
        3 | 7002 => Err(StoreError::InvalidState(format!(
            "3FS KVCache rejected the request ({code})"
        ))),
        7030 | 7034 => Err(StoreError::Conflict(format!(
            "3FS KVCache object already exists ({code})"
        ))),
        7004 | 7029 => Err(StoreError::Transport(format!(
            "3FS KVCache service is unavailable ({code})"
        ))),
        _ => Err(StoreError::Transport(format!(
            "3FS KVCache request failed ({code})"
        ))),
    }
}

fn is_definite_miss(code: i32) -> bool {
    code == 7007 || code == 7033
}

/// Length from one check or read.
///
/// Only 7007 and 7033 are misses. A cleared `present` flag does not hide a
/// transport status such as 7029.
pub(super) fn object_length(
    call: i32,
    code: i32,
    present: i32,
    data_length: u64,
) -> Result<Option<u64>> {
    if call != 0 {
        return Err(StoreError::Transport(format!(
            "3FS KVCache metadata call failed ({call})"
        )));
    }
    if is_definite_miss(code) {
        return Ok(None);
    }
    map_status(code)?;
    if present == 0 || data_length == 0 {
        return Err(StoreError::InvalidState(
            "3FS KVCache reported success without an object length".to_string(),
        ));
    }
    Ok(Some(data_length))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(feature = "hf3fs-kvcache")]
    use crate::client::cold_tier::nof::{
        NofObjectDelete, NofObjectQuery, NofObjectRead, NofObjectShardWrite, NofObjectState,
        NofObjectWrite,
    };
    #[cfg(feature = "hf3fs-kvcache")]
    use mooncake_store_core::NamespaceScope;

    fn config() -> Hf3fsKvCacheConfig {
        Hf3fsKvCacheConfig {
            launcher_path: "/etc/3fs/launcher.toml".to_string(),
            table: "kvcache".to_string(),
            timeout_us: default_timeout_us(),
            buffer_bytes: default_buffer_bytes(),
            buffers: default_buffers(),
            ec_data: default_ec_data(),
            ec_parity: default_ec_parity(),
            max_key_size: default_max_key_size(),
            max_value_size: default_max_value_size(),
        }
    }

    #[test]
    fn default_config_is_valid_and_names_one_table() {
        let config = config();
        config.validate().unwrap();
        assert_eq!(config.target_id(), "hf3fs:kvcache");
    }

    #[test]
    fn table_name_rejects_colon_and_empty_values() {
        let mut config = config();
        config.table = "a:b".to_string();
        assert!(config.validate().is_err());
        config.table.clear();
        assert!(config.validate().is_err());
    }

    #[test]
    fn ec_stride_matches_the_cpp_padding_rule() {
        assert_eq!(padded_stride(2, 2, 1), Some(4096));
        assert_eq!(padded_stride(4096, 2, 1), Some(8192));
        assert!(padded_stride(0, 2, 1).is_none());
    }

    #[test]
    fn status_mapping_keeps_miss_conflict_and_transport_apart() {
        assert!(map_status(0).is_ok());
        assert!(matches!(map_status(7007), Err(StoreError::NotFound(_))));
        assert!(matches!(map_status(7033), Err(StoreError::NotFound(_))));
        assert!(matches!(map_status(7030), Err(StoreError::Conflict(_))));
        assert!(matches!(map_status(7004), Err(StoreError::Transport(_))));
        assert!(matches!(map_status(3), Err(StoreError::InvalidState(_))));
    }

    #[test]
    fn read_status_keeps_transport_failure_distinct_from_a_miss() {
        // call success, present cleared, code 7029: the failed-read shim shape.
        let transport = object_length(0, 7029, 0, 0);
        assert!(
            matches!(transport, Err(StoreError::Transport(_))),
            "{transport:?}"
        );
        assert!(matches!(object_length(0, 7007, 0, 0), Ok(None)));
        assert!(matches!(object_length(0, 7033, 1, 0), Ok(None)));
        assert!(matches!(object_length(0, 0, 1, 4096), Ok(Some(4096))));
        assert!(matches!(
            object_length(0, 0, 0, 0),
            Err(StoreError::InvalidState(_))
        ));
    }

    #[test]
    fn scoped_object_keys_remain_distinct_blob_keys() {
        use mooncake_store_core::{NamespaceScope, ObjectKey};
        let left = ObjectKey::from_scope(&NamespaceScope::new("tenant", "domain-a", "set"), "block");
        let right =
            ObjectKey::from_scope(&NamespaceScope::new("tenant", "domain-b", "set"), "block");
        assert_ne!(left.0, right.0);
        assert_eq!(blob_key(&left.0, 4096).unwrap(), left.0);
        assert_eq!(blob_key(&right.0, 4096).unwrap(), right.0);
    }

    #[test]
    fn blob_key_rejects_an_empty_key() {
        assert!(blob_key("", 4096).is_err());
    }

    #[test]
    fn missing_launcher_leaves_the_cold_tier_unchanged() {
        let _guard = crate::observability::test_process_lock().lock();
        let previous = std::env::var_os(LAUNCHER_ENV);
        std::env::remove_var(LAUNCHER_ENV);
        assert!(configurations_from_env().unwrap().is_empty());
        match previous {
            Some(value) => std::env::set_var(LAUNCHER_ENV, value),
            None => std::env::remove_var(LAUNCHER_ENV),
        }
    }

    #[cfg(feature = "hf3fs-kvcache")]
    #[test]
    #[ignore = "requires a reachable 3FS vnext table"]
    fn live_roundtrip_writes_and_reads_one_object() {
        let configs = configurations_from_env().expect("3FS KVCache env");
        let executor = Hf3fsKvCacheExecutor::connect(&configs[0]).expect("connect");
        let namespace = NamespaceScope::new("mooncake", "hf3fs", "live");
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        for (label, size) in [("small", 4096usize), ("ec", 65536usize)] {
            let key = format!("store-rs-{label}-{stamp}");
            let value = vec![0x5a; size];
            let request = [NofObjectShardWrite {
                namespace: &namespace,
                key: &key,
                value: &value,
                shard_id: 0,
                total_shards: 1,
            }];
            NofObjectWrite::put_shards(&executor, &request)
                .pop()
                .expect("put result")
                .expect("put");
            match NofObjectQuery::query_object(&executor, &namespace, &key).expect("query") {
                NofObjectState::Found(length) => assert_eq!(length, size as u64),
                state => panic!("query returned {state:?}"),
            }
            match NofObjectRead::get_object(&executor, &namespace, &key, Some(size as u64))
                .expect("get")
            {
                NofObjectState::Found(got) => assert_eq!(got, value),
                state => panic!("get returned {state:?}"),
            }
            match NofObjectDelete::delete_object(&executor, &namespace, &key).expect("delete") {
                NofObjectState::Found(()) => {}
                state => panic!("delete returned {state:?}"),
            }
            match NofObjectQuery::query_object(&executor, &namespace, &key).expect("query after delete")
            {
                NofObjectState::Missing => {}
                state => panic!("object remained {state:?}"),
            }
        }
    }
}
