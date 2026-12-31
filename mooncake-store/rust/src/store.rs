// Copyright 2024 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Safe Rust wrapper around the Mooncake Store C API (`store_c.h`).

use std::collections::HashMap;
use std::ffi::{c_void, CStr, CString};

use crate::error::StoreError;
use crate::master::{self, Decode, Encode, RpcResult};

// Raw FFI layer. Exactly one backend is active and both expose the same items
// (`mooncake_store_t`, `mooncake_replicate_config_t`, `mooncake_store_*`), so
// the safe wrapper below is backend-agnostic.
//
// `link`: bindgen bindings, statically linked (build.rs). `dlopen`: runtime
// libloading bindings (ffi_dlopen.rs).
#[cfg(feature = "link")]
#[allow(dead_code)]
mod ffi {
    #![allow(non_snake_case)]
    #![allow(non_camel_case_types)]
    #![allow(non_upper_case_globals)]
    #![allow(clippy::useless_transmute)]
    include!(concat!(env!("OUT_DIR"), "/bindings.rs"));
}

#[cfg(all(feature = "dlopen", not(feature = "link")))]
use crate::ffi_dlopen as ffi;

// ---------------------------------------------------------------------------
// ReplicateConfig
// ---------------------------------------------------------------------------

/// Soft-pin intent of a put operation.
///
/// A soft pin guards an object from eviction until a deadline fixed at write
/// time; reads never extend it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SoftPinAction {
    /// Keep an existing unexpired soft-pin deadline. The default, so plain
    /// puts commit ordinary cache.
    #[default]
    Preserve = 0,
    /// Commit a new soft-pin lifetime when the write becomes readable.
    Enable = 1,
    /// Remove an existing soft pin when the write becomes readable.
    Disable = 2,
}

/// Replication settings for a put operation.
///
/// This is the Rust counterpart of `mooncake_replicate_config_t` from
/// `store_c.h`.
#[derive(Debug, Clone, Default)]
pub struct ReplicateConfig {
    /// Number of replicas to create (0 means use the server default).
    pub replica_num: usize,
    /// Soft-pin intent for this write.
    pub soft_pin_action: SoftPinAction,
    /// Soft-pin TTL override in milliseconds. Only valid with
    /// [`SoftPinAction::Enable`]; `None` uses the master's default TTL.
    pub soft_pin_ttl_ms: Option<u64>,
    /// Declare whether the object will never be evicted.
    pub with_hard_pin: bool,
    /// Whitelist of segment names that should host a replica.
    pub preferred_segments: Vec<String>,
}

impl ReplicateConfig {
    /// Converts this config into the C representation together with the
    /// owning `CString` objects that back the segment-name pointers.
    ///
    /// The returned `_strings` must stay alive for as long as
    /// `ffi::mooncake_replicate_config_t` is in use.
    fn to_ffi(
        &self,
    ) -> Result<
        (
            ffi::mooncake_replicate_config_t,
            Vec<CString>,
            Vec<*const libc::c_char>,
        ),
        StoreError,
    > {
        if self.soft_pin_ttl_ms.is_some() && self.soft_pin_action != SoftPinAction::Enable {
            return Err(StoreError::InvalidArgument(
                "soft_pin_ttl_ms is only valid with SoftPinAction::Enable".to_string(),
            ));
        }

        let strings: Vec<CString> = self
            .preferred_segments
            .iter()
            .map(|s| CString::new(s.as_str()).map_err(StoreError::from))
            .collect::<Result<_, _>>()?;

        let ptrs: Vec<*const libc::c_char> = strings.iter().map(|s| s.as_ptr()).collect();

        let c_config = ffi::mooncake_replicate_config_t {
            replica_num: self.replica_num,
            soft_pin_action: self.soft_pin_action as i32,
            has_soft_pin_ttl: i32::from(self.soft_pin_ttl_ms.is_some()),
            soft_pin_ttl_ms: self.soft_pin_ttl_ms.unwrap_or(0),
            with_hard_pin: i32::from(self.with_hard_pin),
            preferred_segments: if ptrs.is_empty() {
                std::ptr::null_mut()
            } else {
                ptrs.as_ptr() as *mut *const libc::c_char
            },
            preferred_segments_count: ptrs.len(),
        };

        Ok((c_config, strings, ptrs))
    }
}

// ---------------------------------------------------------------------------
// MooncakeStore
// ---------------------------------------------------------------------------

/// A handle to a Mooncake distributed KV-cache store.
///
/// # Lifecycle
///
/// ```ignore
/// let store = MooncakeStore::new()?;
/// store.setup("localhost", "http://127.0.0.1:8080/metadata",
///             512 << 20, 128 << 20, "tcp", "", "127.0.0.1:50051")?;
/// store.put("my-key", b"hello world", None)?;
/// let mut buf = vec![0u8; 11];
/// store.get_into("my-key", buf.as_mut_ptr() as *mut c_void, buf.len())?;
/// ```
///
/// The store is automatically destroyed when dropped.
pub struct MooncakeStore {
    handle: ffi::mooncake_store_t,
}

// The underlying C object is internally synchronised; sharing the handle
// across threads is safe.
unsafe impl Send for MooncakeStore {}
unsafe impl Sync for MooncakeStore {}

impl MooncakeStore {
    // -----------------------------------------------------------------------
    // Lifecycle
    // -----------------------------------------------------------------------

    /// Allocate a new (uninitialised) store handle.
    ///
    /// Call [`MooncakeStore::setup`] before performing any data operations.
    pub fn new() -> Result<Self, StoreError> {
        // dlopen backend: resolve libmooncake_store.so before the first C call.
        #[cfg(all(feature = "dlopen", not(feature = "link")))]
        ffi::ensure_loaded()?;

        let handle = unsafe { ffi::mooncake_store_create() };
        if handle.is_null() {
            return Err(StoreError::NullHandle);
        }
        Ok(Self { handle })
    }

    /// Create a read-only metadata client with the C++ Store's leader discovery.
    /// Accepts a direct RPC endpoint or `k8s://namespace/lease` with a
    /// Lease-enabled SDK. The call blocks until native setup completes.
    /// No transfer engine or storage segment is registered.
    pub fn connect_rpc_only(address: &str, tenant: &str) -> RpcResult<RpcOnlyStore> {
        let address = CString::new(address)?;
        let tenant = CString::new(tenant)?;
        #[cfg(feature = "link")]
        let connect = ffi::mooncake_store_rpc_only_connect_v1;
        #[cfg(all(feature = "dlopen", not(feature = "link")))]
        let connect = ffi::rpc_only_connect()?.ok_or(StoreError::NullHandle)?;
        let mut out = std::mem::MaybeUninit::uninit();
        // SAFETY: both strings live through setup. Success initializes the
        // complete handle and transfers its ownership to RpcOnlyStore.
        let rc = unsafe { connect(address.as_ptr(), tenant.as_ptr(), out.as_mut_ptr()) };
        if rc != 0 {
            return Err(StoreError::OperationFailed(rc));
        }
        Ok(RpcOnlyStore {
            client: unsafe { out.assume_init() },
        })
    }

    /// Initialise the store client.
    ///
    /// # Parameters
    /// - `local_hostname` – IP or hostname of *this* node.
    /// - `metadata_server` – URL of the metadata server
    ///   (e.g. `"http://127.0.0.1:8080/metadata"` or `"etcd://127.0.0.1:2379"`).
    /// - `global_segment_size` – size of each RDMA memory segment in bytes.
    /// - `local_buffer_size` – size of the local transfer buffer in bytes.
    /// - `protocol` – transport protocol (`"tcp"`, `"rdma"`, …).
    /// - `device_name` – network device name (empty string = auto-select).
    /// - `master_server_addr` – address of the Mooncake master service
    ///   (e.g. `"127.0.0.1:50051"`).
    pub fn setup(
        &self,
        local_hostname: &str,
        metadata_server: &str,
        global_segment_size: u64,
        local_buffer_size: u64,
        protocol: &str,
        device_name: &str,
        master_server_addr: &str,
    ) -> Result<(), StoreError> {
        let local_hostname_c = CString::new(local_hostname)?;
        let metadata_server_c = CString::new(metadata_server)?;
        let protocol_c = CString::new(protocol)?;
        let device_name_c = CString::new(device_name)?;
        let master_server_addr_c = CString::new(master_server_addr)?;

        let rc = unsafe {
            ffi::mooncake_store_setup(
                self.handle,
                local_hostname_c.as_ptr(),
                metadata_server_c.as_ptr(),
                global_segment_size,
                local_buffer_size,
                protocol_c.as_ptr(),
                device_name_c.as_ptr(),
                master_server_addr_c.as_ptr(),
            )
        };
        if rc != 0 {
            return Err(StoreError::OperationFailed(rc));
        }
        Ok(())
    }

    /// Perform a connectivity health-check.
    ///
    /// Returns `Ok(())` when the store is reachable, or an error otherwise.
    pub fn health_check(&self) -> Result<(), StoreError> {
        let rc = unsafe { ffi::mooncake_store_health_check(self.handle) };
        if rc != 0 {
            return Err(StoreError::OperationFailed(rc));
        }
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Put operations
    // -----------------------------------------------------------------------

    /// Store `value` under `key`.
    ///
    /// The data is copied from `value` into the store's internal buffers, so
    /// `value` does not need to be pinned or registered.
    pub fn put(
        &self,
        key: &str,
        value: &[u8],
        config: Option<&ReplicateConfig>,
    ) -> Result<(), StoreError> {
        let key_c = CString::new(key)?;
        let (_c_config, _strings, _ptrs) = Self::prepare_config(config)?;
        let cfg_ptr = _c_config
            .as_ref()
            .map_or(std::ptr::null(), |c| c as *const _);

        let rc = unsafe {
            ffi::mooncake_store_put(
                self.handle,
                key_c.as_ptr(),
                value.as_ptr() as *const c_void,
                value.len(),
                cfg_ptr,
            )
        };
        if rc != 0 {
            return Err(StoreError::OperationFailed(rc));
        }
        Ok(())
    }

    /// Store data from a pre-registered, zero-copy buffer under `key`.
    ///
    /// # Safety
    ///
    /// `buffer` must be a pointer to at least `size` bytes of valid memory
    /// that has been registered with the store via
    /// [`MooncakeStore::register_buffer`].
    pub unsafe fn put_from(
        &self,
        key: &str,
        buffer: *mut c_void,
        size: usize,
        config: Option<&ReplicateConfig>,
    ) -> Result<(), StoreError> {
        let key_c = CString::new(key)?;
        let (_c_config, _strings, _ptrs) = Self::prepare_config(config)?;
        let cfg_ptr = _c_config
            .as_ref()
            .map_or(std::ptr::null(), |c| c as *const _);

        let rc = ffi::mooncake_store_put_from(self.handle, key_c.as_ptr(), buffer, size, cfg_ptr);
        if rc != 0 {
            return Err(StoreError::OperationFailed(rc));
        }
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Get operations
    // -----------------------------------------------------------------------

    /// Retrieve the value for `key` into a pre-allocated `buffer`.
    ///
    /// Returns the number of bytes written on success.
    ///
    /// # Safety
    ///
    /// `buffer` must point to at least `size` bytes of writable, valid memory.
    pub unsafe fn get_into(
        &self,
        key: &str,
        buffer: *mut c_void,
        size: usize,
    ) -> Result<i64, StoreError> {
        let key_c = CString::new(key)?;
        let bytes = ffi::mooncake_store_get_into(self.handle, key_c.as_ptr(), buffer, size);
        if bytes < 0 {
            return Err(StoreError::OperationFailed(bytes as i32));
        }
        Ok(bytes)
    }

    /// Retrieve the value for `key` into a Rust-owned `Vec<u8>`.
    ///
    /// The buffer is allocated to the exact size of the stored value.
    pub fn get(&self, key: &str) -> Result<Vec<u8>, StoreError> {
        let size = self.get_size(key)?;
        let mut buf = vec![0u8; size as usize];
        let written = unsafe { self.get_into(key, buf.as_mut_ptr() as *mut c_void, buf.len())? };
        buf.truncate(written as usize);
        Ok(buf)
    }

    // -----------------------------------------------------------------------
    // Existence / size / hostname
    // -----------------------------------------------------------------------

    /// Returns `true` when `key` exists in the store.
    pub fn is_exist(&self, key: &str) -> Result<bool, StoreError> {
        let key_c = CString::new(key)?;
        let rc = unsafe { ffi::mooncake_store_is_exist(self.handle, key_c.as_ptr()) };
        match rc {
            1 => Ok(true),
            0 => Ok(false),
            _ => Err(StoreError::OperationFailed(rc)),
        }
    }

    /// Returns the size in bytes of the value stored under `key`, or an error
    /// if the key does not exist or the query fails.
    ///
    /// The underlying C API returns a single negative value (`-1`) for all
    /// error conditions (null handle, missing key, internal failure), so we
    /// report `OperationFailed` with the raw code rather than attempting to
    /// distinguish `NotFound` from other failures.
    pub fn get_size(&self, key: &str) -> Result<i64, StoreError> {
        let key_c = CString::new(key)?;
        let sz = unsafe { ffi::mooncake_store_get_size(self.handle, key_c.as_ptr()) };
        if sz < 0 {
            return Err(StoreError::OperationFailed(sz as i32));
        }
        Ok(sz)
    }

    /// Returns the hostname that the store client is registered under.
    ///
    /// Uses a 1024-byte buffer, which is well above the POSIX hostname limit
    /// of 253 characters. Returns `OperationFailed` if the hostname exceeds
    /// the buffer or the call fails for another reason.
    pub fn get_hostname(&self) -> Result<String, StoreError> {
        let mut buf = vec![0u8; 1024];
        let rc = unsafe {
            ffi::mooncake_store_get_hostname(
                self.handle,
                buf.as_mut_ptr() as *mut libc::c_char,
                buf.len(),
            )
        };
        if rc != 0 {
            return Err(StoreError::OperationFailed(rc));
        }
        let cstr = unsafe { std::ffi::CStr::from_ptr(buf.as_ptr() as *const libc::c_char) };
        Ok(cstr.to_string_lossy().into_owned())
    }

    // -----------------------------------------------------------------------
    // Remove operations
    // -----------------------------------------------------------------------

    /// Remove the entry for `key`.
    ///
    /// When `force` is `true` the key is removed even if it is currently being
    /// read by another client.
    pub fn remove(&self, key: &str, force: bool) -> Result<(), StoreError> {
        let key_c = CString::new(key)?;
        let rc =
            unsafe { ffi::mooncake_store_remove(self.handle, key_c.as_ptr(), i32::from(force)) };
        if rc != 0 {
            return Err(StoreError::OperationFailed(rc));
        }
        Ok(())
    }

    /// Remove all keys matching `pattern` (a regular expression).
    ///
    /// Returns the number of keys removed.
    pub fn remove_by_regex(&self, pattern: &str, force: bool) -> Result<i64, StoreError> {
        let pattern_c = CString::new(pattern)?;
        let n = unsafe {
            ffi::mooncake_store_remove_by_regex(self.handle, pattern_c.as_ptr(), i32::from(force))
        };
        if n < 0 {
            return Err(StoreError::OperationFailed(n as i32));
        }
        Ok(n)
    }

    /// Remove **all** keys from the store.
    ///
    /// Returns the number of keys removed.
    pub fn remove_all(&self, force: bool) -> Result<i64, StoreError> {
        let n = unsafe { ffi::mooncake_store_remove_all(self.handle, i32::from(force)) };
        if n < 0 {
            return Err(StoreError::OperationFailed(n as i32));
        }
        Ok(n)
    }

    // -----------------------------------------------------------------------
    // Buffer registration (zero-copy operations)
    // -----------------------------------------------------------------------

    /// Register a memory region with the RDMA transport so that it can be used
    /// for zero-copy [`put_from`](MooncakeStore::put_from) /
    /// [`get_into`](MooncakeStore::get_into) operations.
    ///
    /// # Safety
    ///
    /// `buffer` must point to at least `size` bytes of valid, pinned memory
    /// that will remain valid until [`unregister_buffer`](MooncakeStore::unregister_buffer)
    /// is called.
    pub unsafe fn register_buffer(
        &self,
        buffer: *mut c_void,
        size: usize,
    ) -> Result<(), StoreError> {
        let rc = ffi::mooncake_store_register_buffer(self.handle, buffer, size);
        if rc != 0 {
            return Err(StoreError::OperationFailed(rc));
        }
        Ok(())
    }

    /// Deregister a memory region previously registered with
    /// [`register_buffer`](MooncakeStore::register_buffer).
    ///
    /// # Safety
    ///
    /// `buffer` must be the same pointer passed to `register_buffer`.
    pub unsafe fn unregister_buffer(&self, buffer: *mut c_void) -> Result<(), StoreError> {
        let rc = ffi::mooncake_store_unregister_buffer(self.handle, buffer);
        if rc != 0 {
            return Err(StoreError::OperationFailed(rc));
        }
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Batch operations
    // -----------------------------------------------------------------------

    /// Batch version of [`put_from`](MooncakeStore::put_from).
    ///
    /// Returns a `Vec<i32>` where each element is the result code for the
    /// corresponding key (0 = success, non-zero = error).
    ///
    /// # Safety
    ///
    /// Same safety requirements as `put_from`: each buffer must be registered.
    pub unsafe fn batch_put_from(
        &self,
        keys: &[&str],
        buffers: &[*mut c_void],
        sizes: &[usize],
        config: Option<&ReplicateConfig>,
    ) -> Result<Vec<i32>, StoreError> {
        let count = keys.len();
        if count == 0 {
            return Ok(Vec::new());
        }
        if buffers.len() != count || sizes.len() != count {
            return Err(StoreError::InvalidArgument(
                "keys, buffers, and sizes must have the same length".to_string(),
            ));
        }

        let key_strings: Vec<CString> = keys
            .iter()
            .map(|k| CString::new(*k))
            .collect::<Result<_, _>>()?;
        let key_ptrs: Vec<*const libc::c_char> = key_strings.iter().map(|s| s.as_ptr()).collect();

        let (_c_config, _strings, _ptrs) = Self::prepare_config(config)?;
        let cfg_ptr = _c_config
            .as_ref()
            .map_or(std::ptr::null(), |c| c as *const _);

        let mut results = vec![0i32; count];

        let rc = ffi::mooncake_store_batch_put_from(
            self.handle,
            key_ptrs.as_ptr() as *mut *const libc::c_char,
            buffers.as_ptr() as *mut *mut c_void,
            sizes.as_ptr(),
            count,
            cfg_ptr,
            results.as_mut_ptr(),
        );

        if rc != 0 {
            return Err(StoreError::OperationFailed(rc));
        }

        Ok(results)
    }

    /// Batch version of [`get_into`](MooncakeStore::get_into).
    ///
    /// Returns a `Vec<i64>` where each element is the number of bytes written
    /// (≥ 0) or an error code (< 0).
    ///
    /// # Safety
    ///
    /// Same safety requirements as `get_into`: each buffer must be writable.
    pub unsafe fn batch_get_into(
        &self,
        keys: &[&str],
        buffers: &[*mut c_void],
        sizes: &[usize],
    ) -> Result<Vec<i64>, StoreError> {
        let count = keys.len();
        if count == 0 {
            return Ok(Vec::new());
        }
        if buffers.len() != count || sizes.len() != count {
            return Err(StoreError::InvalidArgument(
                "keys, buffers, and sizes must have the same length".to_string(),
            ));
        }

        let key_strings: Vec<CString> = keys
            .iter()
            .map(|k| CString::new(*k))
            .collect::<Result<_, _>>()?;
        let key_ptrs: Vec<*const libc::c_char> = key_strings.iter().map(|s| s.as_ptr()).collect();

        let mut results = vec![0i64; count];

        let rc = ffi::mooncake_store_batch_get_into(
            self.handle,
            key_ptrs.as_ptr() as *mut *const libc::c_char,
            buffers.as_ptr() as *mut *mut c_void,
            sizes.as_ptr(),
            count,
            results.as_mut_ptr(),
        );

        if rc != 0 {
            return Err(StoreError::OperationFailed(rc));
        }

        Ok(results)
    }

    // -----------------------------------------------------------------------
    // Multi-buffer batch operations
    // -----------------------------------------------------------------------

    /// Store one object per key from several registered buffers each: the
    /// value of `keys[i]` is the bytes of `buffers[i]`'s `(pointer, size)`
    /// pairs in order (a KV block's per-layer slices, say).
    ///
    /// Returns a `Vec<i32>` where each element is the result code for the
    /// corresponding key (0 = success, non-zero = error).
    ///
    /// # Safety
    ///
    /// Same safety requirements as `put_from`: each buffer must be registered.
    pub unsafe fn batch_put_from_multi_buffers(
        &self,
        keys: &[&str],
        buffers: &[&[(*mut c_void, usize)]],
        config: Option<&ReplicateConfig>,
    ) -> Result<Vec<i32>, StoreError> {
        let count = keys.len();
        if count == 0 {
            return Ok(Vec::new());
        }
        let (_key_strings, key_ptrs, flat, sizes, counts) = Self::flatten(keys, buffers)?;

        let (_c_config, _strings, _ptrs) = Self::prepare_config(config)?;
        let cfg_ptr = _c_config
            .as_ref()
            .map_or(std::ptr::null(), |c| c as *const _);

        let mut results = vec![0i32; count];

        let rc = ffi::mooncake_store_batch_put_from_multi_buffers(
            self.handle,
            key_ptrs.as_ptr() as *mut *const libc::c_char,
            flat.as_ptr() as *mut *mut c_void,
            sizes.as_ptr(),
            counts.as_ptr(),
            count,
            cfg_ptr,
            results.as_mut_ptr(),
        );

        if rc != 0 {
            return Err(StoreError::OperationFailed(rc));
        }

        Ok(results)
    }

    /// Retrieve one object per key into several registered buffers each,
    /// filled in order; `prefer_alloc_in_same_node` sends the buffers of a
    /// key that live in one segment as one transfer.
    ///
    /// Returns a `Vec<i64>` where each element is the number of bytes written
    /// for the key (≥ 0, the sum of its buffers' sizes) or an error code
    /// (< 0).
    ///
    /// # Safety
    ///
    /// Same safety requirements as `get_into`: each buffer must be registered
    /// and writable for its size.
    pub unsafe fn batch_get_into_multi_buffers(
        &self,
        keys: &[&str],
        buffers: &[&[(*mut c_void, usize)]],
        prefer_alloc_in_same_node: bool,
    ) -> Result<Vec<i64>, StoreError> {
        let count = keys.len();
        if count == 0 {
            return Ok(Vec::new());
        }
        let (_key_strings, key_ptrs, flat, sizes, counts) = Self::flatten(keys, buffers)?;

        let mut results = vec![0i64; count];

        let rc = ffi::mooncake_store_batch_get_into_multi_buffers(
            self.handle,
            key_ptrs.as_ptr() as *mut *const libc::c_char,
            flat.as_ptr() as *mut *mut c_void,
            sizes.as_ptr(),
            counts.as_ptr(),
            count,
            prefer_alloc_in_same_node as libc::c_int,
            results.as_mut_ptr(),
        );

        if rc != 0 {
            return Err(StoreError::OperationFailed(rc));
        }

        Ok(results)
    }

    /// The flat arrays the multi-buffer C functions take: the keys as C
    /// strings (kept alive by the first element), every key's buffers and
    /// sizes back to back, and how many each key owns.
    #[allow(clippy::type_complexity)]
    fn flatten(
        keys: &[&str],
        buffers: &[&[(*mut c_void, usize)]],
    ) -> Result<
        (
            Vec<CString>,
            Vec<*const libc::c_char>,
            Vec<*mut c_void>,
            Vec<usize>,
            Vec<usize>,
        ),
        StoreError,
    > {
        if buffers.len() != keys.len() {
            return Err(StoreError::InvalidArgument(
                "keys and buffers must have the same length".to_string(),
            ));
        }
        let key_strings: Vec<CString> = keys
            .iter()
            .map(|k| CString::new(*k))
            .collect::<Result<_, _>>()?;
        let key_ptrs: Vec<*const libc::c_char> = key_strings.iter().map(|s| s.as_ptr()).collect();
        let flat: Vec<*mut c_void> = buffers
            .iter()
            .flat_map(|b| b.iter().map(|&(p, _)| p))
            .collect();
        let sizes: Vec<usize> = buffers
            .iter()
            .flat_map(|b| b.iter().map(|&(_, n)| n))
            .collect();
        let counts: Vec<usize> = buffers.iter().map(|b| b.len()).collect();
        Ok((key_strings, key_ptrs, flat, sizes, counts))
    }

    /// Batch check existence of multiple keys.
    pub fn batch_is_exist(&self, keys: &[&str]) -> Result<Vec<bool>, StoreError> {
        let count = keys.len();
        if count == 0 {
            return Ok(Vec::new());
        }
        let key_strings: Vec<CString> = keys
            .iter()
            .map(|k| CString::new(*k))
            .collect::<Result<_, _>>()?;
        let key_ptrs: Vec<*const libc::c_char> = key_strings.iter().map(|s| s.as_ptr()).collect();

        let mut results = vec![0i32; count];

        let rc = unsafe {
            ffi::mooncake_store_batch_is_exist(
                self.handle,
                key_ptrs.as_ptr() as *mut *const libc::c_char,
                count,
                results.as_mut_ptr(),
            )
        };

        if rc != 0 {
            return Err(StoreError::OperationFailed(rc));
        }

        results
            .into_iter()
            .map(|r| match r {
                1 => Ok(true),
                0 => Ok(false),
                _ => Err(StoreError::OperationFailed(r)),
            })
            .collect()
    }

    /// Convert an `Option<&ReplicateConfig>` into a C-compatible value,
    /// returning the owning objects that keep the data alive.
    ///
    /// The caller must bind the returned tuple to a named variable in its own
    /// stack frame *before* taking a raw pointer to the
    /// `Option<mooncake_replicate_config_t>`, so that the pointer is valid for
    /// the duration of the C call.
    #[allow(clippy::type_complexity)]
    fn prepare_config(
        config: Option<&ReplicateConfig>,
    ) -> Result<
        (
            Option<ffi::mooncake_replicate_config_t>,
            Vec<CString>,
            Vec<*const libc::c_char>,
        ),
        StoreError,
    > {
        match config {
            None => Ok((None, Vec::new(), Vec::new())),
            Some(cfg) => {
                let (c_config, strings, ptrs) = cfg.to_ffi()?;
                Ok((Some(c_config), strings, ptrs))
            }
        }
    }
}

impl Drop for MooncakeStore {
    fn drop(&mut self) {
        unsafe {
            ffi::mooncake_store_destroy(self.handle);
        }
    }
}

unsafe extern "C" fn reserve_master_result(context: *mut c_void, size: usize) -> *mut u8 {
    // SAFETY: the synchronous call below exclusively borrows this Vec.
    let out = unsafe { &mut *context.cast::<Vec<u8>>() };
    if out.try_reserve_exact(size).is_err() {
        return std::ptr::null_mut();
    }
    out.resize(size, 0);
    out.as_mut_ptr()
}

fn decode_result<T: Decode>(name: &'static str, rc: i32, out: &[u8]) -> RpcResult<T> {
    if rc != 0 {
        return Err(StoreError::OperationFailed(rc));
    }
    let mut bytes = out;
    T::decode(&mut bytes)
        .filter(|_| bytes.is_empty())
        .ok_or(StoreError::InvalidRpcResponse(name))
}

/// Read-only C++ Store client returned by [`MooncakeStore::connect_rpc_only`].
/// This handle cannot be reconfigured, mount segments or mutate metadata.
pub struct RpcOnlyStore {
    client: ffi::mooncake_rpc_only_store_t,
}

// SAFETY: C++ Client supports concurrent queries and manages leader changes.
// Each synchronous query borrows the owner and uses independent buffers.
unsafe impl Send for RpcOnlyStore {}
unsafe impl Sync for RpcOnlyStore {}

impl RpcOnlyStore {
    /// Look up replicas without acquiring leases. Each result corresponds
    /// to one input key, including missing keys and duplicates.
    pub fn batch_query_read_only(
        &self,
        keys: &[&str],
    ) -> RpcResult<Vec<RpcResult<master::ReadOnlyQueryResult>>> {
        self.query(keys, None)
    }

    /// As [`Self::batch_query_read_only`], with a per-query tenant override.
    pub fn batch_query_read_only_for_tenant(
        &self,
        keys: &[&str],
        tenant: &str,
    ) -> RpcResult<Vec<RpcResult<master::ReadOnlyQueryResult>>> {
        self.query(keys, Some(CString::new(tenant)?))
    }

    fn query(
        &self,
        keys: &[&str],
        tenant: Option<CString>,
    ) -> RpcResult<Vec<RpcResult<master::ReadOnlyQueryResult>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let call = self
            .client
            .batch_query_read_only
            .ok_or(StoreError::NullHandle)?;
        let mut args = Vec::new();
        keys.encode(&mut args);
        let mut out = Vec::new();
        // SAFETY: the client, optional tenant, keys and callback context
        // remain live for the synchronous call. Null selects the bound tenant.
        let rc = unsafe {
            call(
                self.client.handle,
                tenant.as_ref().map_or(std::ptr::null(), |t| t.as_ptr()),
                args.as_ptr(),
                args.len(),
                Some(reserve_master_result),
                std::ptr::from_mut(&mut out).cast(),
            )
        };
        decode_result("BatchQueryReadOnly", rc, &out)
    }
}

impl Drop for RpcOnlyStore {
    fn drop(&mut self) {
        // SAFETY: the non-cloneable owner releases the native client once.
        if let Some(destroy) = self.client.destroy {
            unsafe { destroy(self.client.handle) };
        }
    }
}

macro_rules! master_methods {
    ($($(#[$attr:meta])* $op:ident => $name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {
        $(
            #[doc = concat!("Call the C++ MasterClient operation `", stringify!($op), "`.")]
            $(#[$attr])*
            pub fn $name(&self, $($arg: $ty),*) -> RpcResult<$ret> {
                #[allow(unused_mut)]
                let mut args = Vec::new();
                $($arg.encode(&mut args);)*
                let method: &CStr = CStr::from_bytes_with_nul(
                    concat!(stringify!($op), "\0").as_bytes()
                ).unwrap();
                self.master_call(stringify!($op), method, &args)
            }
        )*
    }
}

/// Direct RPC connection to the Master, independent of [`MooncakeStore`].
///
/// The client owns its ID and has no transfer engine, local cache or task poller.
/// Raw removal only updates Master metadata. Coordinate other clients' caches
/// and backing storage explicitly, or use [`MooncakeStore::remove`] for managed I/O.
/// Weight RPCs and [`Self::list_tasks`] use the connected tenant even when
/// the request contains another tenant. A single-tenant Master maps these
/// operations to `default`.
///
/// Raw batch deletion is intentionally unavailable on a managed Store.
///
/// ```compile_fail,E0599
/// fn raw_delete(store: &mooncake_store::MooncakeStore) {
///     let _ = store.batch_remove(&["key"], true);
/// }
/// ```
pub struct MasterClient {
    client: ffi::mooncake_master_client_t,
}

// SAFETY: the connected C++ MasterClient uses shared thread-safe RPC pools.
// Its ID and tenant are immutable. Each call owns its buffers and borrows
// the client, so destruction cannot race an in-flight call.
unsafe impl Send for MasterClient {}
unsafe impl Sync for MasterClient {}

impl MasterClient {
    /// Connect to `host:port` with a fresh UUID. Use `"default"` for the default tenant.
    pub fn connect(address: &str, tenant: &str) -> RpcResult<Self> {
        Self::open(address, tenant, None)
    }

    /// Use an existing client identity. Coordinate [`Self::fetch_tasks`] with
    /// any worker or Store poller using this ID to avoid competing for work.
    pub fn connect_with_id(address: &str, tenant: &str, id: master::Uuid) -> RpcResult<Self> {
        Self::open(address, tenant, Some([id.0, id.1]))
    }

    fn open(address: &str, tenant: &str, id: Option<[u64; 2]>) -> RpcResult<Self> {
        let address = CString::new(address)?;
        let tenant = CString::new(tenant)?;
        #[cfg(feature = "link")]
        let connect = ffi::mooncake_store_master_connect_v1;
        #[cfg(all(feature = "dlopen", not(feature = "link")))]
        let connect = ffi::master_connect()?.ok_or(StoreError::NullHandle)?;
        let mut out = std::mem::MaybeUninit::uninit();
        // SAFETY: all inputs live through Connect. A zero return initializes
        // the entire output and transfers sole ownership of the native client.
        let rc = unsafe {
            connect(
                address.as_ptr(),
                tenant.as_ptr(),
                id.as_ref().map_or(std::ptr::null(), |id| id.as_ptr()),
                out.as_mut_ptr(),
            )
        };
        if rc != 0 {
            return Err(StoreError::OperationFailed(rc));
        }
        Ok(Self {
            client: unsafe { out.assume_init() },
        })
    }

    /// The UUID used for client-scoped RPCs, including task assignment.
    pub fn client_id(&self) -> master::Uuid {
        let [first, second] = self.client.client_id;
        (first, second)
    }

    master_methods! {
        PublishGatherEndpoint => publish_gather_endpoint(owner: &str, endpoint: &str, remove: bool) -> ();
        ResolveGatherEndpoint => resolve_gather_endpoint(owner: &str) -> String;
        EngramControl => engram_control(request: &master::EngramControlRequest) -> master::EngramControlResponse;

        ExistKey => exist_key(object_key: &str) -> bool;
        ProbeKey => probe_key(object_key: &str) -> bool;
        BatchExistKey => batch_exist_key(object_keys: &[&str]) -> Vec<RpcResult<bool>>;
        BatchProbeKey => batch_probe_key(object_keys: &[&str], policy: &master::GrantLeasePolicy) -> Vec<RpcResult<bool>>;
        CalcCacheStats => calc_cache_stats() -> HashMap<master::CacheHitStat, f64>;
        BatchQueryIp => batch_query_ip(client_ids: &[master::Uuid]) -> HashMap<master::Uuid, Vec<String>>;
        BatchReplicaClear => batch_replica_clear(object_keys: &[&str], client_id: master::Uuid, segment_name: &str) -> Vec<String>;

        GetReplicaList => get_replica_list(object_key: &str) -> master::GetReplicaListResponse;
        GetReplicaListForTenant => get_replica_list_for_tenant(object_key: &str, tenant_id: &str) -> master::GetReplicaListResponse;
        GetReplicaListByRegex => get_replica_list_by_regex(pattern: &str) -> HashMap<String, Vec<master::ReplicaDescriptor>>;
        BatchGetReplicaList => batch_get_replica_list(object_keys: &[&str]) -> Vec<RpcResult<master::GetReplicaListResponse>>;
        BatchGetReplicaListForTenant => batch_get_replica_list_for_tenant(object_keys: &[&str], tenant_id: &str) -> Vec<RpcResult<master::GetReplicaListResponse>>;
        GetReplicaListReadOnly => get_replica_list_read_only(object_key: &str) -> master::GetReplicaListResponse;
        GetReplicaListReadOnlyForTenant => get_replica_list_read_only_for_tenant(object_key: &str, tenant_id: &str) -> master::GetReplicaListResponse;
        BatchGetReplicaListReadOnly => batch_get_replica_list_read_only(object_keys: &[&str]) -> Vec<RpcResult<master::GetReplicaListResponse>>;
        BatchGetReplicaListReadOnlyForTenant => batch_get_replica_list_read_only_for_tenant(object_keys: &[&str], tenant_id: &str) -> Vec<RpcResult<master::GetReplicaListResponse>>;

        PutStart => put_start(key: &str, slice_lengths: &[u64], config: &master::ReplicateConfig) -> Vec<master::ReplicaDescriptor>;
        BatchPutStart => batch_put_start(keys: &[&str], slice_lengths: &[Vec<u64>], config: &master::ReplicateConfig) -> Vec<RpcResult<Vec<master::ReplicaDescriptor>>>;
        ValidateColdWrite => validate_cold_write(request: &master::ColdWriteRequest) -> String;
        FinishColdWrite => finish_cold_write(request: &master::ColdWriteRequest) -> ();
        ReattachColdWrite => reattach_cold_write(owner: master::Uuid, request: &master::ColdWriteRequest) -> ();
        PutEnd => put_end(object_meta: &master::ObjectMeta, replica_type: master::ReplicaType) -> ();
        BatchPutEnd => batch_put_end(object_metas: &[master::ObjectMeta], replica_type: master::ReplicaType) -> Vec<RpcResult<()>>;
        PutRevoke => put_revoke(key: &str, replica_type: master::ReplicaType, shared_allocation_id: u64) -> ();
        BatchPutRevoke => batch_put_revoke(keys: &[&str], replica_type: master::ReplicaType, shared_allocation_ids: &[u64]) -> Vec<RpcResult<()>>;

        UpsertStart => upsert_start(key: &str, slice_lengths: &[u64], config: &master::ReplicateConfig) -> Vec<master::ReplicaDescriptor>;
        BatchUpsertStart => batch_upsert_start(keys: &[&str], slice_lengths: &[Vec<u64>], config: &master::ReplicateConfig) -> Vec<RpcResult<Vec<master::ReplicaDescriptor>>>;
        UpsertEnd => upsert_end(object_meta: &master::ObjectMeta, replica_type: master::ReplicaType) -> ();
        BatchUpsertEnd => batch_upsert_end(object_metas: &[master::ObjectMeta]) -> Vec<RpcResult<()>>;
        UpsertRevoke => upsert_revoke(key: &str, replica_type: master::ReplicaType) -> ();
        BatchUpsertRevoke => batch_upsert_revoke(keys: &[&str]) -> Vec<RpcResult<()>>;

        /// Metadata only. Coordinate cache invalidation and backend cleanup with Store clients.
        Remove => remove(key: &str, force: bool) -> ();
        RemoveByPrefixes => remove_by_prefixes(prefixes: &[&str], force: bool) -> i64;
        RemoveByRegex => remove_by_regex(pattern: &str, force: bool) -> i64;
        RemoveAll => remove_all(force: bool) -> i64;
        BatchUpdateSoftPin => batch_update_soft_pin(keys: &[&str], ttl_ms: u64) -> Vec<RpcResult<()>>;
        /// Like [`Self::remove`], this bypasses Store cache and backend cleanup.
        BatchRemove => batch_remove(keys: &[&str], force: bool) -> Vec<RpcResult<()>>;

        MountSegment => mount_segment(segment: &master::Segment) -> ();
        MountNoFSegment => mount_nof_segment(segment: &master::NoFSegment) -> ();
        ReMountSegment => remount_segment(segments: &[master::Segment]) -> ();
        ReMountNoFSegment => remount_nof_segment(segments: &[master::NoFSegment]) -> ();
        UnmountSegment => unmount_segment(segment_id: master::Uuid) -> ();
        GracefulUnmountSegment => graceful_unmount_segment(segment_id: master::Uuid, grace_period_ms: u64) -> ();
        UnmountNoFSegment => unmount_nof_segment(segment_id: master::Uuid) -> ();
        GetAllNoFSegments => get_all_nof_segments() -> Vec<master::NoFSegment>;
        GetNoFSegmentsByName => get_nof_segments_by_name(segment_name: &str) -> Vec<master::NoFSegmentOwnerInfo>;
        GetFsdir => get_fsdir() -> String;
        QuerySegmentStatusById => query_segment_status_by_id(segment_id: master::Uuid) -> master::SegmentStatus;
        GetStorageConfig => get_storage_config() -> master::GetStorageConfigResponse;
        Ping => ping() -> master::PingResponse;
        MountLocalDiskSegment => mount_local_disk_segment(client_id: master::Uuid, enable_offloading: bool, write_endpoint: &str) -> ();
        UnmountLocalDiskSegment => unmount_local_disk_segment(client_id: master::Uuid) -> ();
        OffloadObjectHeartbeat => offload_object_heartbeat(client_id: master::Uuid, enable_offloading: bool) -> Vec<master::OffloadTaskItem>;
        PollRemoveAll => poll_remove_all() -> bool;

        BeginWeightImport => begin_weight_import(request: &master::BeginWeightImportRequest) -> Result<master::WeightRevisionMetadata, master::WeightManagementError>;
        CommitWeightImport => commit_weight_import(request: &master::CommitWeightImportRequest) -> Result<master::WeightRevisionMetadata, master::WeightManagementError>;
        AbortWeightImport => abort_weight_import(request: &master::AbortWeightImportRequest) -> Result<master::WeightRevisionMetadata, master::WeightManagementError>;
        GetWeightRevision => get_weight_revision(request: &master::GetWeightRevisionRequest) -> Result<master::WeightRevisionView, master::WeightManagementError>;
        ListWeightRevisions => list_weight_revisions(request: &master::ListWeightRevisionsRequest) -> Result<master::ListWeightRevisionsResponse, master::WeightManagementError>;
        UpdateWeightPolicy => update_weight_policy(request: &master::UpdateWeightPolicyRequest) -> Result<master::WeightRevisionMetadata, master::WeightManagementError>;
        AcquireWeightRevisionLease => acquire_weight_revision_lease(request: &master::AcquireWeightRevisionLeaseRequest) -> Result<master::WeightRevisionLease, master::WeightManagementError>;
        RenewWeightRevisionLease => renew_weight_revision_lease(request: &master::RenewWeightRevisionLeaseRequest) -> Result<master::WeightRevisionLease, master::WeightManagementError>;
        ReleaseWeightRevisionLease => release_weight_revision_lease(request: &master::ReleaseWeightRevisionLeaseRequest) -> Result<(), master::WeightManagementError>;
        StartWeightResidencyOperation => start_weight_residency_operation(request: &master::StartWeightResidencyOperationRequest) -> Result<master::WeightResidencyOperation, master::WeightManagementError>;
        QueryWeightOperation => query_weight_operation(request: &master::QueryWeightOperationRequest) -> Result<master::WeightResidencyOperation, master::WeightManagementError>;
        DeleteWeightRevision => delete_weight_revision(request: &master::DeleteWeightRevisionRequest) -> Result<master::WeightRevisionMetadata, master::WeightManagementError>;

        ReportSsdCapacity => report_ssd_capacity(client_id: master::Uuid, ssd_total_capacity_bytes: i64) -> ();
        NotifyOffloadSuccess => notify_offload_success(client_id: master::Uuid, keys: &[&str], metadatas: &[master::StorageObjectMetadata]) -> ();
        NotifyOffloadSuccessForTasks => notify_offload_success_for_tasks(client_id: master::Uuid, tasks: &[master::OffloadTaskItem], metadatas: &[master::StorageObjectMetadata]) -> ();
        PromotionObjectHeartbeat => promotion_object_heartbeat(client_id: master::Uuid) -> Vec<master::PromotionTaskItem>;
        RegisterPrefetchTask => register_prefetch_task(client_id: master::Uuid, key: &str, tenant_id: &str) -> ();
        PromotionAllocStart => promotion_alloc_start(client_id: master::Uuid, key: &str, size: u64, preferred_segments: &[&str]) -> master::PromotionAllocStartResponse;
        PromotionAllocStartForTenant => promotion_alloc_start_for_tenant(client_id: master::Uuid, key: &str, tenant_id: &str, size: u64, preferred_segments: &[&str]) -> master::PromotionAllocStartResponse;
        NotifyPromotionFailure => notify_promotion_failure(client_id: master::Uuid, key: &str) -> ();
        NotifyPromotionFailureForTenant => notify_promotion_failure_for_tenant(client_id: master::Uuid, key: &str, tenant_id: &str) -> ();
        NotifyPromotionSuccess => notify_promotion_success(client_id: master::Uuid, key: &str) -> ();
        NotifyPromotionSuccessForTenant => notify_promotion_success_for_tenant(client_id: master::Uuid, key: &str, tenant_id: &str) -> ();

        CopyStart => copy_start(key: &str, src_segment: &str, tgt_segments: &[&str]) -> master::CopyStartResponse;
        CopyStartForTenant => copy_start_for_tenant(key: &str, tenant_id: &str, src_segment: &str, tgt_segments: &[&str]) -> master::CopyStartResponse;
        DynamicReplicaCopyStart => dynamic_replica_copy_start(key: &str, tenant_id: &str, src_segment: &str, tgt_segments: &[&str], dynamic_replication_lease_id: master::Uuid, dynamic_replication_version_epoch: u64) -> master::CopyStartResponse;
        CopyEnd => copy_end(key: &str) -> ();
        CopyEndForTenant => copy_end_for_tenant(key: &str, tenant_id: &str) -> ();
        DynamicReplicaCopyEnd => dynamic_replica_copy_end(key: &str, tenant_id: &str, dynamic_replication_lease_id: master::Uuid, dynamic_replication_version_epoch: u64) -> ();
        CopyRevoke => copy_revoke(key: &str) -> ();
        CopyRevokeForTenant => copy_revoke_for_tenant(key: &str, tenant_id: &str) -> ();
        DynamicReplicaCopyRevoke => dynamic_replica_copy_revoke(key: &str, tenant_id: &str, dynamic_replication_lease_id: master::Uuid, dynamic_replication_version_epoch: u64) -> ();

        MoveStart => move_start(key: &str, src_segment: &str, tgt_segment: &str) -> master::MoveStartResponse;
        MoveStartForTenant => move_start_for_tenant(key: &str, tenant_id: &str, src_segment: &str, tgt_segment: &str) -> master::MoveStartResponse;
        MoveEnd => move_end(key: &str) -> ();
        MoveEndForTenant => move_end_for_tenant(key: &str, tenant_id: &str) -> ();
        MoveRevoke => move_revoke(key: &str) -> ();
        MoveRevokeForTenant => move_revoke_for_tenant(key: &str, tenant_id: &str) -> ();

        CreateCopyTask => create_copy_task(key: &str, targets: &[&str]) -> master::Uuid;
        CreateCopyTaskForTenant => create_copy_task_for_tenant(key: &str, tenant_id: &str, targets: &[&str]) -> master::Uuid;
        CreateMoveTask => create_move_task(key: &str, source: &str, target: &str) -> master::Uuid;
        CreateMoveTaskForTenant => create_move_task_for_tenant(key: &str, tenant_id: &str, source: &str, target: &str) -> master::Uuid;
        QueryTask => query_task(task_id: master::Uuid) -> master::QueryTaskResponse;
        CancelTask => cancel_task(task_id: master::Uuid) -> ();
        IsTaskCancellationRequested => is_task_cancellation_requested(task_id: master::Uuid) -> bool;
        /// Uses the connected tenant even if `request.tenant_id` differs.
        ListTasks => list_tasks(request: master::TaskListRequest) -> master::ListTasksResponse;

        CreateDrainJob => create_drain_job(request: &master::CreateDrainJobRequest) -> master::Uuid;
        CreateTimedDrainJob => create_timed_drain_job(request: &master::CreateDrainJobRequest, timeout_ms: u64) -> master::Uuid;
        QueryDrainJob => query_drain_job(job_id: master::Uuid) -> master::QueryJobResponse;
        ListDrainJobs => list_drain_jobs(request: &master::DrainJobListRequest) -> master::ListDrainJobsResponse;
        CancelDrainJob => cancel_drain_job(job_id: master::Uuid) -> ();

        /// Dequeues work for this client ID and marks it processing. Report the outcome
        /// of each assignment with [`Self::mark_task_to_complete`]. Coordinate consumers
        /// if another worker uses the same ID.
        FetchTasks => fetch_tasks(batch_size: u64) -> Vec<master::TaskAssignment>;
        MarkTaskToComplete => mark_task_to_complete(task_complete: &master::TaskCompleteRequest) -> ();

        InvalidateSharedKv => invalidate_shared_kv(key: &str, expected_allocation_id: u64) -> ();
        EvictDiskReplica => evict_disk_replica(key: &str, replica_type: master::ReplicaType) -> ();
        EvictDiskReplicaForTenant => evict_disk_replica_for_tenant(key: &str, tenant_id: &str, replica_type: master::ReplicaType) -> ();
        EvictDiskReplicaIfCurrent => evict_disk_replica_if_current(key: &str, tenant_id: &str, replica_type: master::ReplicaType, expected_replica_id: u64) -> bool;
        BatchEvictDiskReplica => batch_evict_disk_replica(keys: &[&str], replica_type: master::ReplicaType) -> Vec<RpcResult<()>>;
        BatchEvictDiskReplicaForTenant => batch_evict_disk_replica_for_tenant(keys: &[&str], tenant_id: &str, replica_type: master::ReplicaType) -> Vec<RpcResult<()>>;
    }

    // -----------------------------------------------------------------------
    // Internal helpers
    // -----------------------------------------------------------------------

    fn master_call<T: Decode>(
        &self,
        name: &'static str,
        method: &CStr,
        args: &[u8],
    ) -> RpcResult<T> {
        let call = self.client.call.ok_or(StoreError::NullHandle)?;
        let mut out = Vec::<u8>::new();
        // SAFETY: the handle is live and all borrowed arguments outlive the
        // synchronous native operation, including the result buffer callback.
        let rc = unsafe {
            call(
                self.client.handle,
                method.as_ptr(),
                args.as_ptr(),
                args.len(),
                Some(reserve_master_result),
                std::ptr::from_mut(&mut out).cast(),
            )
        };
        decode_result(name, rc, &out)
    }
}

impl Drop for MasterClient {
    fn drop(&mut self) {
        // SAFETY: only a successful connection creates this non-cloneable owner.
        if let Some(destroy) = self.client.destroy {
            unsafe { destroy(self.client.handle) };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::CStr;

    #[test]
    fn master_connect_rejects_embedded_nul() {
        assert!(matches!(
            MasterClient::connect("127.0.0.1:50051", "a\0b"),
            Err(StoreError::InvalidString(_))
        ));
    }

    #[test]
    fn replicate_config_to_ffi_empty_segments() {
        let config = ReplicateConfig {
            replica_num: 2,
            soft_pin_action: SoftPinAction::Enable,
            soft_pin_ttl_ms: Some(30000),
            with_hard_pin: false,
            preferred_segments: Vec::new(),
        };

        let (ffi_cfg, strings, ptrs) = config.to_ffi().expect("to_ffi should succeed");
        assert_eq!(ffi_cfg.replica_num, 2);
        assert_eq!(ffi_cfg.soft_pin_action, SoftPinAction::Enable as i32);
        assert_eq!(ffi_cfg.has_soft_pin_ttl, 1);
        assert_eq!(ffi_cfg.soft_pin_ttl_ms, 30000);
        assert_eq!(ffi_cfg.with_hard_pin, 0);
        assert!(ffi_cfg.preferred_segments.is_null());
        assert_eq!(ffi_cfg.preferred_segments_count, 0);
        assert!(strings.is_empty());
        assert!(ptrs.is_empty());
    }

    #[test]
    fn replicate_config_to_ffi_with_segments() {
        let config = ReplicateConfig {
            replica_num: 3,
            soft_pin_action: SoftPinAction::Preserve,
            soft_pin_ttl_ms: None,
            with_hard_pin: false,
            preferred_segments: vec!["seg-a".to_string(), "seg-b".to_string()],
        };

        let (ffi_cfg, strings, ptrs) = config.to_ffi().expect("to_ffi should succeed");
        assert_eq!(ffi_cfg.replica_num, 3);
        assert_eq!(ffi_cfg.soft_pin_action, SoftPinAction::Preserve as i32);
        assert_eq!(ffi_cfg.has_soft_pin_ttl, 0);
        assert_eq!(ffi_cfg.soft_pin_ttl_ms, 0);
        assert_eq!(ffi_cfg.with_hard_pin, 0);
        assert!(!ffi_cfg.preferred_segments.is_null());
        assert_eq!(ffi_cfg.preferred_segments_count, 2);
        assert_eq!(strings.len(), 2);
        assert_eq!(ptrs.len(), 2);

        let seg0 = unsafe { CStr::from_ptr(ptrs[0]) };
        let seg1 = unsafe { CStr::from_ptr(ptrs[1]) };
        assert_eq!(seg0.to_str().unwrap(), "seg-a");
        assert_eq!(seg1.to_str().unwrap(), "seg-b");
    }

    #[test]
    fn replicate_config_to_ffi_rejects_ttl_without_enable() {
        let config = ReplicateConfig {
            replica_num: 1,
            soft_pin_action: SoftPinAction::Disable,
            soft_pin_ttl_ms: Some(1000),
            with_hard_pin: false,
            preferred_segments: Vec::new(),
        };

        assert!(matches!(
            config.to_ffi(),
            Err(StoreError::InvalidArgument(_))
        ));
    }

    #[test]
    fn replicate_config_to_ffi_rejects_interior_nul() {
        let config = ReplicateConfig {
            replica_num: 1,
            soft_pin_action: SoftPinAction::Preserve,
            soft_pin_ttl_ms: None,
            with_hard_pin: false,
            preferred_segments: vec!["bad\0segment".to_string()],
        };

        assert!(matches!(config.to_ffi(), Err(StoreError::InvalidString(_))));
    }

    #[test]
    fn prepare_config_none_returns_null_config() {
        let (c_cfg, strings, ptrs) =
            MooncakeStore::prepare_config(None).expect("prepare should succeed");
        assert!(c_cfg.is_none());
        assert!(strings.is_empty());
        assert!(ptrs.is_empty());
    }

    #[test]
    fn prepare_config_some_preserves_storage_and_values() {
        let config = ReplicateConfig {
            replica_num: 4,
            soft_pin_action: SoftPinAction::Enable,
            soft_pin_ttl_ms: None,
            with_hard_pin: false,
            preferred_segments: vec!["x".to_string(), "y".to_string()],
        };

        let (c_cfg, strings, ptrs) =
            MooncakeStore::prepare_config(Some(&config)).expect("prepare should succeed");
        let cfg_ref = c_cfg.as_ref().expect("expected Some config");
        assert_eq!(cfg_ref.replica_num, 4);
        assert_eq!(cfg_ref.soft_pin_action, SoftPinAction::Enable as i32);
        assert_eq!(cfg_ref.has_soft_pin_ttl, 0);
        assert_eq!(cfg_ref.soft_pin_ttl_ms, 0);
        assert_eq!(cfg_ref.with_hard_pin, 0);
        assert_eq!(cfg_ref.preferred_segments_count, 2);
        assert_eq!(strings.len(), 2);
        assert_eq!(ptrs.len(), 2);
    }

    // -----------------------------------------------------------------------
    // Batch API tests
    // -----------------------------------------------------------------------

    // These construct a live store handle, so they need the library: statically
    // linked under `link`, or present at run time under `dlopen`.
    #[cfg(feature = "link")]
    #[test]
    fn batch_is_exist_empty() {
        let store = MooncakeStore::new().expect("new should succeed");
        let results = store
            .batch_is_exist(&[])
            .expect("empty batch should succeed");
        assert!(results.is_empty());
    }

    #[cfg(feature = "link")]
    #[test]
    fn batch_put_from_rejects_mismatched_lengths() {
        let store = MooncakeStore::new().expect("new should succeed");
        let keys = &["key1", "key2"];
        let buffers: Vec<*mut c_void> = vec![std::ptr::null_mut(); 3];
        let sizes = &[100usize, 200];

        let result = unsafe { store.batch_put_from(keys, &buffers, sizes, None) };
        assert!(matches!(result, Err(StoreError::InvalidArgument(_))));
    }

    #[cfg(feature = "link")]
    #[test]
    fn batch_get_into_rejects_mismatched_lengths() {
        let store = MooncakeStore::new().expect("new should succeed");
        let keys = &["key1"];
        let buffers: Vec<*mut c_void> = vec![std::ptr::null_mut(); 2];
        let sizes = &[100usize];

        let result = unsafe { store.batch_get_into(keys, &buffers, sizes) };
        assert!(matches!(result, Err(StoreError::InvalidArgument(_))));
    }
}
