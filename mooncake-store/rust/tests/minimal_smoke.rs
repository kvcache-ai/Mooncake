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

use mooncake_store::{MasterClient, MooncakeStore};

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

fn master_addr() -> String {
    env_or_default("MC_RUST_STORE_MASTER_ADDR", "127.0.0.1:50051")
}

#[test]
fn master_client_identity_and_tenant() -> Result<(), Box<dyn std::error::Error>> {
    use mooncake_store::master::*;
    if !should_run_integration() {
        return Ok(());
    }
    let addr = master_addr();
    let tenant = env_or_default("MC_RUST_STORE_TEST_TENANT", "default");
    let client = MasterClient::connect(&addr, &tenant)?;
    let other = MasterClient::connect(&addr, "default")?;
    assert_ne!(client.client_id(), other.client_id());
    let id = other.client_id();
    drop(other);
    let other = MasterClient::connect_with_id(&addr, "default", id)?;
    assert_eq!(other.client_id(), id);
    assert!(client.fetch_tasks(1)?.is_empty());
    client.list_tasks(TaskListRequest::default())?;

    // C++ binds the tenant even when the request explicitly names a different one.
    let identity = WeightRevisionIdentity {
        tenant_id: "other-tenant".into(),
        name_space: "rust-smoke".into(),
        resource_id: unique_key(),
        revision: "step-1".into(),
        weight_generation: 1,
    };
    let revision = client
        .begin_weight_import(&BeginWeightImportRequest {
            identity: identity.clone(),
            expected_payload_count: 1,
            expected_logical_bytes: 1024,
            policy: Some(WeightStoragePolicy {
                preferred_residency: WeightResidencyState::Hot,
                ..Default::default()
            }),
            affinity_summary: WeightAffinitySummary {
                affinity_count: 1,
                affinity_digest: "c".repeat(64),
            },
            ..Default::default()
        })?
        .expect("begin weight import");
    assert_eq!(revision.identity.tenant_id, tenant);
    let request = GetWeightRevisionRequest {
        identity: identity.clone(),
    };
    assert_eq!(
        client.get_weight_revision(&request)?.unwrap().metadata,
        revision
    );
    if tenant != "default" {
        assert_eq!(
            other.get_weight_revision(&request)?,
            Err(WeightManagementError::NotFound)
        );
    }
    let aborted = client
        .abort_weight_import(&AbortWeightImportRequest {
            identity,
            expected_metadata_generation: revision.metadata_generation,
        })?
        .expect("abort weight import");
    assert_eq!(aborted.identity.tenant_id, tenant);
    Ok(())
}

#[test]
fn rpc_only_batch_lookup() -> Result<(), Box<dyn std::error::Error>> {
    use mooncake_store::StoreError;

    let Some(writer) = client()? else {
        return Ok(());
    };
    let tenant = env_or_default("MC_RUST_STORE_TEST_TENANT", "default");
    let store = MooncakeStore::connect_rpc_only(&master_addr(), &tenant)?;
    let key = unique_key();
    let missing = format!("{key}-missing");
    writer.put(&key, b"metadata", None)?;
    let keys = [key.as_str(), missing.as_str(), key.as_str()];
    assert!(store.batch_query_read_only(&[])?.is_empty());
    let bound = store.batch_query_read_only(&keys)?;
    let hits = store.batch_query_read_only_for_tenant(&keys, "default")?;
    assert_eq!(hits.len(), keys.len());
    let first = hits[0].as_ref().unwrap();
    assert!(!first.replicas.is_empty());
    assert!(matches!(hits[1], Err(StoreError::OperationFailed(-704))));
    assert_eq!(hits[2].as_ref().unwrap(), first);
    if tenant == "default" {
        assert_eq!(bound[0].as_ref().unwrap(), first);
    } else {
        assert!(matches!(bound[0], Err(StoreError::OperationFailed(-704))));
    }
    let raw = MasterClient::connect(&master_addr(), "default")?.get_replica_list_read_only(&key)?;
    assert_eq!(first.replicas, raw.replicas);
    assert_eq!(first.object_checksum, raw.object_checksum);
    writer.remove(&key, true)?;
    assert!(matches!(
        store.batch_query_read_only_for_tenant(&[&key], "default")?[0],
        Err(StoreError::OperationFailed(-704))
    ));
    Ok(())
}

#[test]
fn master_replica_pin_and_remove() -> Result<(), Box<dyn std::error::Error>> {
    use mooncake_store::master::{GrantLeasePolicy, ReplicaLocation, ReplicaStatus};
    use mooncake_store::StoreError;

    let Some(writer) = client()? else {
        return Ok(());
    };
    let master = MasterClient::connect(&master_addr(), "default")?;
    let key = unique_key();
    let absent = format!("{key}-absent");
    let keys = [key.as_str(), absent.as_str(), key.as_str()];
    writer.put(&key, b"master", None)?;
    assert!(master.exist_key(&key)?);
    assert!(!master.probe_key(&absent)?);
    for result in [
        master.batch_exist_key(&keys)?,
        master.batch_probe_key(&keys, &GrantLeasePolicy::default())?,
    ] {
        assert_eq!(
            result.into_iter().collect::<Result<Vec<_>, _>>()?,
            [true, false, true]
        );
    }

    let single = master.get_replica_list_read_only_for_tenant(&key, "default")?;
    assert_eq!(single, master.get_replica_list_read_only(&key)?);
    assert_eq!(single.replicas.len(), 1);
    assert_eq!(single.replicas[0].status, ReplicaStatus::Complete);
    let ReplicaLocation::Memory(memory) = &single.replicas[0].descriptor_variant else {
        panic!("expected a mounted memory replica");
    };
    assert!(!memory.buffer_descriptor.transport_endpoint.is_empty());
    assert!(memory.buffer_descriptor.size >= 6);

    assert!(master.batch_get_replica_list_read_only(&[])?.is_empty());
    for batch in [
        master.batch_get_replica_list_read_only(&keys)?,
        master.batch_get_replica_list_read_only_for_tenant(&keys, "default")?,
    ] {
        assert_eq!(batch.len(), keys.len());
        assert_eq!(batch[0].as_ref().unwrap(), &single);
        assert!(matches!(batch[1], Err(StoreError::OperationFailed(-704))));
        assert_eq!(batch[2].as_ref().unwrap(), &single);
    }
    // Cross the 16K boundary with alternating hits and misses. Check all
    // positions, including duplicate keys, rather than only the hit count.
    let many: Vec<&str> = keys[..2].iter().copied().cycle().take(16_392).collect();
    let results = master.batch_get_replica_list_read_only(&many)?;
    assert_eq!(results.len(), many.len());
    for (i, result) in results.into_iter().enumerate() {
        if i % 2 == 0 {
            assert_eq!(result?, single);
        } else {
            assert!(matches!(result, Err(StoreError::OperationFailed(-704))));
        }
    }

    let pin = master.batch_update_soft_pin(&keys[..2], 1000)?;
    assert_eq!(pin.len(), 2);
    assert!(pin[0].is_ok() && pin[1].is_err(), "{pin:?}");
    master.batch_update_soft_pin(&[&key], 0)?.pop().unwrap()?;
    assert_eq!(master.get_replica_list(&key)?.replicas, single.replicas);
    assert_eq!(master.batch_get_replica_list(&keys)?.len(), 3);
    let removed = master.batch_remove(&keys[..2], true)?;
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
    let master = MasterClient::connect(&master_addr(), "default")?;
    master.ping()?;
    master.get_storage_config()?;
    master.list_tasks(TaskListRequest::default())?;
    master.list_drain_jobs(&DrainJobListRequest::default())?;
    // RegisterRpcService intentionally leaves CalcCacheStats unregistered.
    // Preserve RPC_NOT_SUPPORTED for these servers, including the error code.
    match master.calc_cache_stats() {
        Ok(_) | Err(mooncake_store::StoreError::OperationFailed(-902)) => {}
        Err(err) => return Err(err.into()),
    }
    assert!(master
        .get_weight_revision(&GetWeightRevisionRequest::default())?
        .is_err());
    let key = unique_key();
    master.publish_gather_endpoint(&key, "127.0.0.1:54321", false)?;
    assert_eq!(master.resolve_gather_endpoint(&key)?, "127.0.0.1:54321");
    master.publish_gather_endpoint(&key, "127.0.0.1:54321", true)?;

    let Some(writer) = client()? else {
        unreachable!()
    };
    let config = ReplicateConfig {
        kv_cache_kinds: Some(vec![KVCacheKind::Swa]),
        ..Default::default()
    };
    let descriptors = master.put_start(&key, &[8, 16], &config)?;
    assert!(!descriptors.is_empty());
    master.put_revoke(&key, ReplicaType::All, 0)?;
    assert!(!master.exist_key(&key)?);
    let mut started = master.batch_upsert_start(&[&key], &[vec![16]], &config)?;
    assert!(!started.pop().unwrap()?.is_empty());
    master.batch_upsert_revoke(&[&key])?.pop().unwrap()?;
    assert!(!master.exist_key(&key)?);
    writer.put(&key, b"prefix", None)?;
    assert_eq!(master.remove_by_prefixes(&[&key], true)?, 1);
    Ok(())
}
