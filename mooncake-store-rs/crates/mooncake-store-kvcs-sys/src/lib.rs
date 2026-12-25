//! Raw low-level bindings from the KVCS SDK selected at build time.
#![cfg(feature = "sdk")]

#[allow(dead_code, non_camel_case_types)]
mod ffi {
    include!(concat!(env!("OUT_DIR"), "/kvcs_sdk_ffi.rs"));
}

pub use ffi::{
    kvcs_client_t, kvcs_ll_batch_delete, kvcs_ll_batch_get_into, kvcs_ll_batch_opts_t,
    kvcs_ll_batch_put, kvcs_ll_config_t, kvcs_ll_create, kvcs_ll_get_item_t, kvcs_ll_mp_stat,
    kvcs_ll_put_item_t, kvcs_mountpoint_stat_t, kvcs_put_result_t, kvcs_status_t,
    KVCS_MOUNTPOINT_MAX,
};

impl Default for kvcs_ll_config_t {
    fn default() -> Self {
        // The C configuration uses zero for unset fields and null for optional pointers.
        unsafe { std::mem::zeroed() }
    }
}

// SDK 0.6.0 declares the destructor in the C header only.
unsafe extern "C" {
    pub fn kvcs_ll_client_destroy(client: *mut kvcs_client_t);
}
