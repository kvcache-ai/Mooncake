//! Logical-object executor for one 3FS vnext KVCache table.
//!
//! With the SDK feature every call goes through the registered-buffer client. Without it the
//! executor reports that the build has no 3FS client.

use mooncake_store_core::{NamespaceScope, Result, StoreError};

use crate::client::cold_tier::nof::{
    repeated_error, NofBacking, NofObjectDelete, NofObjectLimits, NofObjectQuery,
    NofObjectRead, NofObjectShardWrite, NofObjectState, NofObjectWrite,
};

#[cfg(feature = "hf3fs-kvcache")]
use super::{map_status, padded_stride};
use super::{blob_key, Hf3fsKvCacheConfig};

#[cfg(feature = "hf3fs-kvcache")]
use super::native::NativeClient;

pub struct Hf3fsKvCacheExecutor {
    config: Hf3fsKvCacheConfig,
    #[cfg(feature = "hf3fs-kvcache")]
    native: NativeClient,
}

impl Hf3fsKvCacheExecutor {
    pub fn connect(config: &Hf3fsKvCacheConfig) -> Result<Self> {
        config.validate()?;
        #[cfg(not(feature = "hf3fs-kvcache"))]
        {
            let _ = config;
            return Err(missing_sdk());
        }
        #[cfg(feature = "hf3fs-kvcache")]
        Ok(Self {
            config: config.clone(),
            #[cfg(feature = "hf3fs-kvcache")]
            native: NativeClient::connect(config)?,
        })
    }

    fn object_key(&self, key: &str) -> Result<String> {
        blob_key(key, self.config.max_key_size)
    }

    fn limits(&self) -> NofObjectLimits {
        NofObjectLimits {
            max_value_size: self.config.max_value_size,
            max_key_size: self.config.max_key_size,
        }
    }
}

impl NofBacking for Hf3fsKvCacheExecutor {
    fn object_limits(&self) -> Option<NofObjectLimits> {
        Some(self.limits())
    }

    fn object_write(&self) -> Option<&dyn NofObjectWrite> {
        Some(self)
    }

    fn object_read(&self) -> Option<&dyn NofObjectRead> {
        Some(self)
    }

    fn object_query(&self) -> Option<&dyn NofObjectQuery> {
        Some(self)
    }

    fn object_delete(&self) -> Option<&dyn NofObjectDelete> {
        Some(self)
    }

    fn preserves_object_key(&self) -> bool {
        true
    }
}

impl NofObjectWrite for Hf3fsKvCacheExecutor {
    fn init_namespace(&self, _namespace: &NamespaceScope) -> Result<()> {
        Ok(())
    }

    fn put_shards(&self, requests: &[NofObjectShardWrite<'_>]) -> Vec<Result<()>> {
        if requests.is_empty() {
            return Vec::new();
        }
        let mut prepared = Vec::with_capacity(requests.len());
        let mut results = Vec::with_capacity(requests.len());
        for request in requests {
            match self.object_key(request.key) {
                Ok(blob) if request.total_shards == 1
                    && request.shard_id == 0
                    && request.value.len() as u64 <= self.config.max_value_size
                    && !request.value.is_empty() =>
                {
                    prepared.push((results.len(), blob, request.value));
                    results.push(Ok(()));
                }
                Ok(_) => results.push(Err(StoreError::InvalidState(
                    "3FS KVCache stores one object as one blob; shard must be 0/1 and within the value limit".to_string(),
                ))),
                Err(error) => results.push(Err(error)),
            }
        }
        if prepared.is_empty() {
            return results;
        }
        #[cfg(feature = "hf3fs-kvcache")]
        {
            match self.native.put(&prepared) {
                Ok(statuses) => {
                    for (slot, status) in statuses {
                        results[slot] = map_status(status);
                    }
                }
                Err(error) => return repeated_error(requests.len(), error),
            }
            return results;
        }
        #[cfg(not(feature = "hf3fs-kvcache"))]
        {
            let _ = (prepared, results);
            repeated_error(requests.len(), missing_sdk())
        }
    }
}

impl NofObjectQuery for Hf3fsKvCacheExecutor {
    fn query_object(&self, _namespace: &NamespaceScope, key: &str) -> Result<NofObjectState<u64>> {
        let blob = self.object_key(key)?;
        #[cfg(feature = "hf3fs-kvcache")]
        {
            return match self.native.check(&blob)? {
                None => Ok(NofObjectState::Missing),
                Some(length) => Ok(NofObjectState::Found(length)),
            };
        }
        #[cfg(not(feature = "hf3fs-kvcache"))]
        {
            let _ = blob;
            Err(missing_sdk())
        }
    }
}

impl NofObjectRead for Hf3fsKvCacheExecutor {
    fn get_object(
        &self,
        _namespace: &NamespaceScope,
        key: &str,
        known_length: Option<u64>,
    ) -> Result<NofObjectState<Vec<u8>>> {
        let blob = self.object_key(key)?;
        let length = match known_length {
            Some(length) if length > 0 && length <= self.config.max_value_size => length,
            Some(_) => {
                return Err(StoreError::InvalidState(
                    "3FS KVCache known length is outside the configured value limit".to_string(),
                ))
            }
            None => match self.query_object(_namespace, key)? {
                NofObjectState::Found(length) => length,
                NofObjectState::Missing => return Ok(NofObjectState::Missing),
                NofObjectState::Incomplete => return Ok(NofObjectState::Incomplete),
            },
        };
        #[cfg(feature = "hf3fs-kvcache")]
        {
            let value = self.native.get(&blob, length)?;
            return Ok(match value {
                Some(value) if value.len() as u64 == length => NofObjectState::Found(value),
                Some(_) => Err(StoreError::InvalidState(
                    "3FS KVCache returned a length that does not match the object".to_string(),
                ))?,
                None => NofObjectState::Missing,
            });
        }
        #[cfg(not(feature = "hf3fs-kvcache"))]
        {
            let _ = (blob, length);
            Err(missing_sdk())
        }
    }
}

impl NofObjectDelete for Hf3fsKvCacheExecutor {
    fn delete_object(&self, _namespace: &NamespaceScope, key: &str) -> Result<NofObjectState<()>> {
        let blob = self.object_key(key)?;
        #[cfg(feature = "hf3fs-kvcache")]
        {
            return match self.native.remove(&blob)? {
                true => Ok(NofObjectState::Found(())),
                false => Ok(NofObjectState::Missing),
            };
        }
        #[cfg(not(feature = "hf3fs-kvcache"))]
        {
            let _ = blob;
            Err(missing_sdk())
        }
    }
}

#[cfg(feature = "hf3fs-kvcache")]
pub(super) fn buffer_stride(config: &Hf3fsKvCacheConfig, logical: u64) -> Result<u64> {
    padded_stride(logical, config.ec_data, config.ec_parity).filter(|stride| *stride <= config.buffer_bytes).ok_or_else(|| {
        StoreError::InvalidState("3FS KVCache value does not fit one registered buffer".to_string())
    })
}

fn missing_sdk() -> StoreError {
    StoreError::Unsupported("Store-RS was built without the hf3fs-kvcache feature".to_string())
}
