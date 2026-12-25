//! Rust side of the narrow 3FS KVCache C shim.
//!
//! The SDK exports only C++ types. This module talks to the C functions emitted by build.rs and
//! keeps registered buffers on the Rust side so copies stay next to the object calls.

use std::ffi::{c_char, c_int, c_void, CString};
use std::os::raw::c_uint;
use std::ptr;

use mooncake_store_core::{Result, StoreError};

use super::executor::buffer_stride;
use super::Hf3fsKvCacheConfig;

#[repr(C)]
struct NativePut {
    key: *const c_char,
    key_len: usize,
    bytes: *const u8,
    len: u64,
}

#[repr(C)]
struct NativeStatus {
    code: i32,
    data_length: u64,
    present: c_int,
}

extern "C" {
    fn mooncake_hf3fs_kvcache_connect(
        launcher: *const c_char,
        table: *const c_char,
        buffer_bytes: u64,
        buffers: c_uint,
        ec_data: u32,
        ec_parity: u32,
        out: *mut *mut c_void,
    ) -> c_int;
    fn mooncake_hf3fs_kvcache_close(client: *mut c_void);
    fn mooncake_hf3fs_kvcache_put(
        client: *mut c_void,
        timeout_us: u64,
        items: *const NativePut,
        count: usize,
        statuses: *mut i32,
    ) -> c_int;
    fn mooncake_hf3fs_kvcache_check(
        client: *mut c_void,
        timeout_us: u64,
        key: *const c_char,
        key_len: usize,
        out: *mut NativeStatus,
    ) -> c_int;
    fn mooncake_hf3fs_kvcache_get(
        client: *mut c_void,
        timeout_us: u64,
        key: *const c_char,
        key_len: usize,
        logical: u64,
        dst: *mut u8,
        out: *mut NativeStatus,
    ) -> c_int;
    fn mooncake_hf3fs_kvcache_remove(
        client: *mut c_void,
        timeout_us: u64,
        key: *const c_char,
        key_len: usize,
        out: *mut NativeStatus,
    ) -> c_int;
}

pub(super) struct NativeClient {
    raw: *mut c_void,
    config: Hf3fsKvCacheConfig,
}

unsafe impl Send for NativeClient {}
unsafe impl Sync for NativeClient {}

impl NativeClient {
    pub(super) fn connect(config: &Hf3fsKvCacheConfig) -> Result<Self> {
        let launcher = c_string(&config.launcher_path, "launcher")?;
        let table = c_string(&config.table, "table")?;
        let mut raw = ptr::null_mut();
        let code = unsafe {
            mooncake_hf3fs_kvcache_connect(
                launcher.as_ptr(),
                table.as_ptr(),
                config.buffer_bytes,
                config.buffers,
                config.ec_data,
                config.ec_parity,
                &mut raw,
            )
        };
        if code != 0 || raw.is_null() {
            return Err(StoreError::Transport(format!(
                "3FS KVCache client connect failed ({code})"
            )));
        }
        Ok(Self {
            raw,
            config: config.clone(),
        })
    }

    pub(super) fn put(&self, items: &[(usize, String, &[u8])]) -> Result<Vec<(usize, i32)>> {
        let mut batch = Vec::new();
        let mut slots = Vec::new();
        let mut keys = Vec::new();
        for (slot, key, value) in items {
            let _stride = buffer_stride(&self.config, value.len() as u64)?;
            let key = c_string(key, "blob key")?;
            batch.push(NativePut {
                key: key.as_ptr(),
                key_len: key.as_bytes().len(),
                bytes: value.as_ptr(),
                len: value.len() as u64,
            });
            slots.push(*slot);
            keys.push(key);
        }
        let mut statuses = vec![0; batch.len()];
        let code = unsafe {
            mooncake_hf3fs_kvcache_put(
                self.raw,
                self.config.timeout_us,
                batch.as_ptr(),
                batch.len(),
                statuses.as_mut_ptr(),
            )
        };
        if code != 0 || statuses.len() != slots.len() {
            return Err(StoreError::Transport(format!(
                "3FS KVCache put batch failed ({code})"
            )));
        }
        Ok(slots.into_iter().zip(statuses).collect())
    }

    pub(super) fn check(&self, key: &str) -> Result<Option<u64>> {
        let key = c_string(key, "blob key")?;
        let mut out = NativeStatus {
            code: 0,
            data_length: 0,
            present: 0,
        };
        let code = unsafe {
            mooncake_hf3fs_kvcache_check(
                self.raw,
                self.config.timeout_us,
                key.as_ptr(),
                key.as_bytes().len(),
                &mut out,
            )
        };
        status_length(code, out)
    }

    pub(super) fn get(&self, key: &str, logical: u64) -> Result<Option<Vec<u8>>> {
        let key = c_string(key, "blob key")?;
        let _stride = buffer_stride(&self.config, logical)?;
        let mut value = vec![0; logical as usize];
        let mut out = NativeStatus {
            code: 0,
            data_length: 0,
            present: 0,
        };
        let code = unsafe {
            mooncake_hf3fs_kvcache_get(
                self.raw,
                self.config.timeout_us,
                key.as_ptr(),
                key.as_bytes().len(),
                logical,
                value.as_mut_ptr(),
                &mut out,
            )
        };
        match status_length(code, out)? {
            Some(length) if length == logical => Ok(Some(value)),
            Some(_) => Err(StoreError::InvalidState(
                "3FS KVCache read length does not match the requested object".to_string(),
            )),
            None => Ok(None),
        }
    }

    pub(super) fn remove(&self, key: &str) -> Result<bool> {
        let key = c_string(key, "blob key")?;
        let mut out = NativeStatus {
            code: 0,
            data_length: 0,
            present: 0,
        };
        let code = unsafe {
            mooncake_hf3fs_kvcache_remove(
                self.raw,
                self.config.timeout_us,
                key.as_ptr(),
                key.as_bytes().len(),
                &mut out,
            )
        };
        if code != 0 {
            return Err(StoreError::Transport(format!(
                "3FS KVCache remove failed ({code})"
            )));
        }
        if out.code == 0 || out.code == 7007 || out.code == 7033 {
            return Ok(out.present != 0);
        }
        super::map_status(out.code).map(|_| false)
    }
}

impl Drop for NativeClient {
    fn drop(&mut self) {
        if !self.raw.is_null() {
            unsafe { mooncake_hf3fs_kvcache_close(self.raw) };
            self.raw = ptr::null_mut();
        }
    }
}

fn c_string(value: &str, name: &str) -> Result<CString> {
    CString::new(value).map_err(|_| {
        StoreError::InvalidState(format!("3FS KVCache {name} contains an interior NUL"))
    })
}

fn status_length(call: c_int, status: NativeStatus) -> Result<Option<u64>> {
    if call != 0 {
        return Err(StoreError::Transport(format!(
            "3FS KVCache metadata call failed ({call})"
        )));
    }
    if status.code == 7007 || status.code == 7033 || status.present == 0 {
        return Ok(None);
    }
    super::map_status(status.code)?;
    if status.data_length == 0 {
        return Err(StoreError::InvalidState(
            "3FS KVCache check returned an empty object".to_string(),
        ));
    }
    Ok(Some(status.data_length))
}
