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

use std::ffi::c_void;
use std::time::{SystemTime, UNIX_EPOCH};

use mooncake_store::MooncakeStore;

fn env_or_default(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

fn should_run_integration() -> bool {
    matches!(
        std::env::var("MC_RUST_STORE_RUN_INTEGRATION").as_deref(),
        Ok("1") | Ok("true") | Ok("TRUE")
    )
}

fn unique_key() -> String {
    let timestamp_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or_default();
    format!("rust-smoke-{}-{timestamp_ns}", std::process::id())
}

#[test]
fn smoke_round_trip() -> Result<(), Box<dyn std::error::Error>> {
    if !should_run_integration() {
        eprintln!("skipping Mooncake Store Rust smoke test; set MC_RUST_STORE_RUN_INTEGRATION=1 to enable");
        return Ok(());
    }

    let metadata_server = env_or_default("MC_METADATA_SERVER", "http://127.0.0.1:8080/metadata");
    let master_server_addr = env_or_default("MC_RUST_STORE_MASTER_ADDR", "127.0.0.1:50051");
    let local_hostname = env_or_default("MC_RUST_STORE_LOCAL_HOSTNAME", "localhost");
    let protocol = env_or_default("MC_RUST_STORE_PROTOCOL", "tcp");
    let device_name = std::env::var("MC_RUST_STORE_DEVICE_NAME").unwrap_or_default();

    let store = MooncakeStore::new()?;
    store.setup(
        &local_hostname,
        &metadata_server,
        512 << 20,
        128 << 20,
        &protocol,
        &device_name,
        &master_server_addr,
    )?;
    store.health_check()?;

    let key = unique_key();
    let value = format!("mooncake-rust-smoke-value-{key}").into_bytes();

    store.put(&key, &value, None)?;
    assert!(store.is_exist(&key)?);
    assert_eq!(store.get_size(&key)? as usize, value.len());
    assert_eq!(store.get(&key)?, value);
    assert!(!store.get_hostname()?.is_empty());

    store.remove(&key, true)?;
    assert!(!store.is_exist(&key)?);

    Ok(())
}

/// A client over the environment's store, or `None` when the integration
/// run is not enabled.
fn client() -> Result<Option<MooncakeStore>, Box<dyn std::error::Error>> {
    if !should_run_integration() {
        eprintln!("skipping Mooncake Store Rust smoke test; set MC_RUST_STORE_RUN_INTEGRATION=1 to enable");
        return Ok(None);
    }
    let metadata_server = env_or_default("MC_METADATA_SERVER", "http://127.0.0.1:8080/metadata");
    let master_server_addr = env_or_default("MC_RUST_STORE_MASTER_ADDR", "127.0.0.1:50051");
    let local_hostname = env_or_default("MC_RUST_STORE_LOCAL_HOSTNAME", "localhost");
    let protocol = env_or_default("MC_RUST_STORE_PROTOCOL", "tcp");
    let device_name = std::env::var("MC_RUST_STORE_DEVICE_NAME").unwrap_or_default();

    let store = MooncakeStore::new()?;
    store.setup(
        &local_hostname,
        &metadata_server,
        512 << 20,
        128 << 20,
        &protocol,
        &device_name,
        &master_server_addr,
    )?;
    store.health_check()?;
    Ok(Some(store))
}

#[test]
fn multi_buffer_round_trip() -> Result<(), Box<dyn std::error::Error>> {
    let Some(store) = client()? else {
        return Ok(());
    };

    // Two objects, each written from two slices of one registered buffer and
    // read back into three slices of another: the value is the slices' bytes
    // in order, whatever the split.
    let value: Vec<u8> = (0..4096u32).map(|i| (i * 7 % 251) as u8).collect();
    let mut src = vec![0u8; 2 * value.len()];
    src[..value.len()].copy_from_slice(&value);
    src[value.len()..].copy_from_slice(&value);
    let mut dst = vec![0u8; src.len()];
    unsafe {
        store.register_buffer(src.as_mut_ptr() as *mut c_void, src.len())?;
        store.register_buffer(dst.as_mut_ptr() as *mut c_void, dst.len())?;
    }

    let key = unique_key();
    let keys = [format!("{key}-a"), format!("{key}-b")];
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    let at = |buf: &mut [u8], off: usize| buf[off..].as_mut_ptr() as *mut c_void;
    let n = value.len();
    let src_a = [(at(&mut src, 0), 1000), (at(&mut src, 1000), n - 1000)];
    let src_b = [(at(&mut src, n), 4000), (at(&mut src, n + 4000), n - 4000)];
    let put = unsafe { store.batch_put_from_multi_buffers(&keys, &[&src_a, &src_b], None)? };
    assert_eq!(put, vec![0, 0]);

    let dst_a = [
        (at(&mut dst, 0), 100),
        (at(&mut dst, 100), 2000),
        (at(&mut dst, 2100), n - 2100),
    ];
    let dst_b = [(at(&mut dst, n), n - 1), (at(&mut dst, 2 * n - 1), 1)];
    let got = unsafe { store.batch_get_into_multi_buffers(&keys, &[&dst_a, &dst_b], false)? };
    assert_eq!(got, vec![n as i64, n as i64]);
    assert_eq!(dst, src);

    for k in &keys {
        store.remove(k, true)?;
    }
    unsafe {
        store.unregister_buffer(src.as_mut_ptr() as *mut c_void)?;
        store.unregister_buffer(dst.as_mut_ptr() as *mut c_void)?;
    }
    Ok(())
}

/// Reuse the native RPC-only path without mounting memory or starting a
/// transfer engine. Keep setup in the test to exercise the public API.
fn rpc_client() -> Result<MooncakeStore, mooncake_store::StoreError> {
    let store = MooncakeStore::new()?;
    store.setup(
        &env_or_default("MC_RUST_STORE_LOCAL_HOSTNAME", "127.0.0.1"),
        "P2PHANDSHAKE",
        0,
        0,
        "rpc_only",
        "",
        &env_or_default("MC_RUST_STORE_MASTER_ADDR", "127.0.0.1:50051"),
    )?;
    Ok(store)
}

#[test]
fn master_replica_pin_and_remove() -> Result<(), Box<dyn std::error::Error>> {
    use mooncake_store::master::{GrantLeasePolicy, ReplicaLocation, ReplicaStatus};
    use mooncake_store::StoreError;

    let Some(writer) = client()? else {
        return Ok(());
    };
    let store = rpc_client()?;
    let key = unique_key();
    let absent = format!("{key}-absent");
    let keys = [key.as_str(), absent.as_str(), key.as_str()];
    writer.put(&key, b"master", None)?;
    assert!(store.exist_key(&key)?);
    assert!(!store.probe_key(&absent)?);
    for result in [
        store.batch_exist_key(&keys)?,
        store.batch_probe_key(&keys, &GrantLeasePolicy::default())?,
    ] {
        assert_eq!(
            result.into_iter().collect::<Result<Vec<_>, _>>()?,
            [true, false, true]
        );
    }

    let single = store.get_replica_list_read_only_for_tenant(&key, "default")?;
    assert_eq!(single, store.get_replica_list_read_only(&key)?);
    assert_eq!(single.replicas.len(), 1);
    assert_eq!(single.replicas[0].status, ReplicaStatus::Complete);
    let ReplicaLocation::Memory(memory) = &single.replicas[0].descriptor_variant else {
        panic!("expected a mounted memory replica");
    };
    assert!(!memory.buffer_descriptor.transport_endpoint.is_empty());
    assert!(memory.buffer_descriptor.size >= 6);

    assert!(store.batch_get_replica_list_read_only(&[])?.is_empty());
    for batch in [
        store.batch_get_replica_list_read_only(&keys)?,
        store.batch_get_replica_list_read_only_for_tenant(&keys, "default")?,
    ] {
        assert_eq!(batch.len(), keys.len());
        assert_eq!(batch[0].as_ref().unwrap(), &single);
        assert!(matches!(batch[1], Err(StoreError::OperationFailed(-704))));
        assert_eq!(batch[2].as_ref().unwrap(), &single);
    }
    // Cross the 16K boundary with alternating hits and misses. Check all
    // positions, including duplicate keys, rather than only the hit count.
    let many: Vec<&str> = keys[..2].iter().copied().cycle().take(16_392).collect();
    let results = store.batch_get_replica_list_read_only(&many)?;
    assert_eq!(results.len(), many.len());
    for (i, result) in results.into_iter().enumerate() {
        if i % 2 == 0 {
            assert_eq!(result?, single);
        } else {
            assert!(matches!(result, Err(StoreError::OperationFailed(-704))));
        }
    }

    let pin = store.batch_update_soft_pin(&keys[..2], 1000)?;
    assert_eq!(pin.len(), 2);
    assert!(pin[0].is_ok() && pin[1].is_err(), "{pin:?}");
    store.batch_update_soft_pin(&[&key], 0)?.pop().unwrap()?;
    assert_eq!(store.get_replica_list(&key)?.replicas, single.replicas);
    assert_eq!(store.batch_get_replica_list(&keys)?.len(), 3);
    let removed = store.batch_remove(&keys[..2], true)?;
    assert_eq!(removed.len(), 2);
    assert!(removed[0].is_ok() && removed[1].is_err(), "{removed:?}");
    assert!(!writer.is_exist(&key)?);
    Ok(())
}

#[test]
fn master_control_and_write_lifecycle() -> Result<(), Box<dyn std::error::Error>> {
    use mooncake_store::master::*;
    if !should_run_integration() {
        return Ok(());
    }
    let uninitialized = MooncakeStore::new()?;
    assert!(matches!(
        uninitialized.ping(),
        Err(mooncake_store::StoreError::OperationFailed(-600))
    ));
    let store = rpc_client()?;
    store.ping()?;
    store.get_storage_config()?;
    store.list_tasks(TaskListRequest::default())?;
    store.list_drain_jobs(&DrainJobListRequest::default())?;
    // RegisterRpcService intentionally leaves CalcCacheStats unregistered.
    // Preserve RPC_NOT_SUPPORTED for these servers, including the error code.
    match store.calc_cache_stats() {
        Ok(_) | Err(mooncake_store::StoreError::OperationFailed(-902)) => {}
        Err(err) => return Err(err.into()),
    }
    assert!(store
        .get_weight_revision(&GetWeightRevisionRequest::default())?
        .is_err());
    let key = unique_key();
    store.publish_gather_endpoint(&key, "127.0.0.1:54321", false)?;
    assert_eq!(store.resolve_gather_endpoint(&key)?, "127.0.0.1:54321");
    store.publish_gather_endpoint(&key, "127.0.0.1:54321", true)?;

    let Some(writer) = client()? else {
        unreachable!()
    };
    let config = ReplicateConfig {
        kv_cache_kinds: Some(vec![KVCacheKind::Swa]),
        ..Default::default()
    };
    let descriptors = writer.put_start(&key, &[8, 16], &config)?;
    assert!(!descriptors.is_empty());
    writer.put_revoke(&key, ReplicaType::All, 0)?;
    assert!(!store.exist_key(&key)?);
    let mut started = writer.batch_upsert_start(&[&key], &[vec![16]], &config)?;
    assert!(!started.pop().unwrap()?.is_empty());
    writer.batch_upsert_revoke(&[&key])?.pop().unwrap()?;
    assert!(!store.exist_key(&key)?);
    writer.put(&key, b"prefix", None)?;
    assert_eq!(store.remove_by_prefixes(&[&key], true)?, 1);
    Ok(())
}
