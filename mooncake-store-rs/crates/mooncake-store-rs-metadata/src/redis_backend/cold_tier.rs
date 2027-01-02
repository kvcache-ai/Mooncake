use mooncake_store_core::{
    ColdTierDeviceFilter, ColdTierDeviceRecord, ColdTierDeviceUpdate, ColdTierPutDeviceResult,
    ColdTierUsageDelta, Result, StoreError,
};
use redis::{Commands, Script};

use crate::cold_tier::cold_tier_device_matches_filter;

use super::{json_error, metadata_error, scan_keys, RedisMetadataBackend};

const COLD_DEVICE_REPLICA_INDEX_EPOCH: &str = "1";

const PUT_COLD_TIER_DEVICE_IF_ABSENT_SCRIPT: &str = r#"
local key = KEYS[1]
local index_key = KEYS[2]
local replica_epoch_key = KEYS[3]
local payload = ARGV[1]
local replica_epoch = ARGV[2]

local existing = redis.call('GET', key)
if existing then
    redis.call('SADD', index_key, key)
    return {0, existing}
end

redis.call('SET', key, payload)
redis.call('SADD', index_key, key)
redis.call('SET', replica_epoch_key, replica_epoch)
return {1, payload}
"#;

const UPDATE_COLD_TIER_DEVICE_SCRIPT: &str = r#"
local key = KEYS[1]
local index_key = KEYS[2]
local expected_payload = ARGV[1]
local next_payload = ARGV[2]

local current_payload = redis.call('GET', key)
if not current_payload then
    return {0, ''}
end
if next_payload == '' then
    return {2, current_payload}
end
if current_payload ~= expected_payload then
    return {2, current_payload}
end

redis.call('SET', key, next_payload)
redis.call('SADD', index_key, key)
return {1, next_payload}
"#;

const APPLY_COLD_TIER_USAGE_DELTA_SCRIPT: &str = r#"
local key = KEYS[1]
local used_delta = tonumber(ARGV[1])
local reserved_delta = tonumber(ARGV[2])
local updated_at_ms = tonumber(ARGV[3])

local payload = redis.call('GET', key)
if not payload then
    return {0, ''}
end
local device = cjson.decode(payload)
local tags = device['tags']
local used = tonumber(device['used_bytes'] or 0) + used_delta
local reserved = tonumber(device['reserved_bytes'] or 0) + reserved_delta
if not used or not reserved or used < 0 or reserved < 0 then
    return {1, payload}
end
device['used_bytes'] = used
device['reserved_bytes'] = reserved
device['updated_at_ms'] = updated_at_ms
if tags and next(tags) == nil then
    device['tags'] = cjson.empty_array
end
local next_payload = cjson.encode(device)
redis.call('SET', key, next_payload)
return {2, next_payload}
"#;

fn decode_put_cold_tier_device_result(
    device: &ColdTierDeviceRecord,
    status: u8,
    payload: &str,
) -> Result<ColdTierPutDeviceResult> {
    match status {
        1 => Ok(ColdTierPutDeviceResult::Created(device.clone())),
        0 => {
            if payload.is_empty() {
                return Err(StoreError::Conflict(
                    "cold tier device create raced with delete".to_string(),
                ));
            }
            Ok(ColdTierPutDeviceResult::Existing(
                serde_json::from_str(payload).map_err(json_error)?,
            ))
        }
        unexpected => Err(StoreError::Transport(format!(
            "unexpected redis cold tier device put status {unexpected}"
        ))),
    }
}

impl RedisMetadataBackend {
    pub(super) fn redis_put_cold_tier_device_if_absent(
        &self,
        device: &ColdTierDeviceRecord,
    ) -> Result<ColdTierPutDeviceResult> {
        let key = self.keyspace.cold_tier_device(&device.device_id);
        let index_key = self.keyspace.cold_tier_device_index();
        let replica_epoch_key = self
            .keyspace
            .object_cold_tier_device_replica_epoch(&device.device_id);
        let payload = serde_json::to_string(device).map_err(json_error)?;
        let response: (u8, String) =
            self.query_idempotent_write("redis create cold tier device", |connection| {
                Script::new(PUT_COLD_TIER_DEVICE_IF_ABSENT_SCRIPT)
                    .key(&key)
                    .key(&index_key)
                    .key(&replica_epoch_key)
                    .arg(payload.as_str())
                    .arg(COLD_DEVICE_REPLICA_INDEX_EPOCH)
                    .invoke(connection)
            })?;
        decode_put_cold_tier_device_result(device, response.0, &response.1)
    }

    pub(super) fn redis_get_cold_tier_device(
        &self,
        device_id: &str,
    ) -> Result<Option<ColdTierDeviceRecord>> {
        let key = self.keyspace.cold_tier_device(device_id);
        let payload: Option<String> =
            self.query_readonly("redis get cold tier device", |conn| conn.get(&key))?;
        payload
            .map(|payload| serde_json::from_str(&payload).map_err(json_error))
            .transpose()
    }

    pub(super) fn redis_list_cold_tier_devices(
        &self,
        filter: &ColdTierDeviceFilter,
    ) -> Result<Vec<ColdTierDeviceRecord>> {
        let index = self.keyspace.cold_tier_device_index();
        let prefix = self.keyspace.cold_tier_device_prefix();
        let mut connection = self.connection("redis list cold tier devices")?;
        let mut keys: Vec<String> = connection
            .smembers(&index)
            .map_err(|error| metadata_error("redis smembers cold tier device index", error))?;
        if keys.is_empty() {
            keys = scan_keys(&mut connection, &format!("{}*", prefix))?;
            if !keys.is_empty() {
                connection
                    .sadd::<_, _, ()>(&index, keys.clone())
                    .map_err(|error| metadata_error("redis sadd cold tier device index", error))?;
            }
        }
        let mut stale = Vec::new();
        let mut devices = Vec::new();
        for key in keys {
            let payload: Option<String> = connection
                .get(&key)
                .map_err(|error| metadata_error("redis get cold tier device list entry", error))?;
            let Some(payload) = payload else {
                stale.push(key);
                continue;
            };
            let device: ColdTierDeviceRecord =
                serde_json::from_str(&payload).map_err(json_error)?;
            if cold_tier_device_matches_filter(&device, filter) {
                devices.push(device);
            }
        }
        if !stale.is_empty() {
            connection
                .srem::<_, _, ()>(&index, stale)
                .map_err(|error| {
                    metadata_error("redis srem stale cold tier device index", error)
                })?;
        }
        devices.sort_by(|left, right| left.device_id.cmp(&right.device_id));
        Ok(devices)
    }

    pub(super) fn redis_update_cold_tier_device(
        &self,
        device_id: &str,
        update: ColdTierDeviceUpdate,
    ) -> Result<ColdTierDeviceRecord> {
        let key = self.keyspace.cold_tier_device(device_id);
        let index_key = self.keyspace.cold_tier_device_index();
        let script = Script::new(UPDATE_COLD_TIER_DEVICE_SCRIPT);
        let mut connection = self.connection("redis update cold tier device")?;
        let mut expected_payload = String::new();
        let mut pending_next_payload: Option<(String, ColdTierDeviceRecord)> = None;
        loop {
            let next_payload_arg = pending_next_payload
                .as_ref()
                .map(|(payload, _)| payload.as_str())
                .unwrap_or("");
            let response: (u8, String) = script
                .key(&key)
                .key(&index_key)
                .arg(expected_payload.as_str())
                .arg(next_payload_arg)
                .invoke(&mut connection)
                .map_err(|error| metadata_error("redis update cold tier device", error))?;
            match response.0 {
                0 => {
                    return Err(StoreError::NotFound(format!(
                        "cold tier device {device_id} not found"
                    )));
                }
                1 => {
                    let (_, updated) = pending_next_payload.ok_or_else(|| {
                        StoreError::Metadata(
                            "redis cold tier device update committed without prepared record"
                                .to_string(),
                        )
                    })?;
                    return Ok(updated);
                }
                2 => {
                    let mut device: ColdTierDeviceRecord =
                        serde_json::from_str(&response.1).map_err(json_error)?;
                    if let Some(expected) = update.expected_updated_at_ms {
                        if device.updated_at_ms != expected {
                            return Err(StoreError::Conflict(format!(
                                "cold tier device {device_id} changed concurrently"
                            )));
                        }
                    }
                    update.clone().apply(&mut device);
                    let candidate_payload = serde_json::to_string(&device).map_err(json_error)?;
                    expected_payload = response.1;
                    pending_next_payload = Some((candidate_payload, device));
                }
                status => {
                    return Err(StoreError::Transport(format!(
                        "unexpected redis cold tier device update status {status}"
                    )));
                }
            }
        }
    }

    pub(super) fn redis_apply_cold_tier_usage_delta(
        &self,
        device_id: &str,
        delta: ColdTierUsageDelta,
        updated_at_ms: u64,
    ) -> Result<ColdTierDeviceRecord> {
        let key = self.keyspace.cold_tier_device(device_id);
        let script = Script::new(APPLY_COLD_TIER_USAGE_DELTA_SCRIPT);
        let mut connection = self.connection("redis apply cold tier usage delta")?;
        let response: (u8, String) = script
            .key(key)
            .arg(delta.used_bytes)
            .arg(delta.reserved_bytes)
            .arg(updated_at_ms)
            .invoke(&mut connection)
            .map_err(|error| metadata_error("redis apply cold tier usage delta", error))?;
        match response.0 {
            0 => Err(StoreError::NotFound(format!(
                "cold tier device {device_id} not found"
            ))),
            1 => Err(StoreError::InvalidState(format!(
                "cold tier device {device_id} usage delta would make accounting negative"
            ))),
            2 => serde_json::from_str(&response.1).map_err(json_error),
            status => Err(StoreError::Transport(format!(
                "unexpected redis cold tier usage delta status {status}"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::io::{BufRead, BufReader, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::thread::{self, JoinHandle};
    use std::time::Duration;

    use mooncake_store_core::{
        ClientEpoch, ClientRuntimeId, ColdTierDeviceRecord, ColdTierDeviceState,
        ColdTierDeviceUpdate, ColdTierPutDeviceResult, ColdTierTargetSpec, MetadataBackend,
        StoreError,
    };

    use super::*;
    use crate::{MetadataKeyspace, RedisMetadataConfig};

    type MutateColdTierHook = Box<dyn FnOnce(&mut MockColdTierState) + Send>;

    #[derive(Default)]
    struct MockColdTierState {
        strings: BTreeMap<String, String>,
        sets: BTreeMap<String, BTreeSet<String>>,
        scripts: BTreeMap<String, String>,
        pending_sha: Option<String>,
        commands: Vec<String>,
        drop_after_next_script: bool,
        mutate_before_next_update_cas: Option<MutateColdTierHook>,
        delete_before_next_update_cas: bool,
    }

    struct MockColdTierRedisServer {
        url: String,
        port: u16,
        state: Arc<Mutex<MockColdTierState>>,
        shutdown: Arc<AtomicBool>,
        handle: Option<JoinHandle<()>>,
    }

    impl MockColdTierRedisServer {
        fn start(keyspace: MetadataKeyspace, device_id: &str) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").expect("mock redis bind");
            let port = listener.local_addr().expect("mock redis addr").port();
            listener
                .set_nonblocking(true)
                .expect("mock redis nonblocking");
            let state = Arc::new(Mutex::new(MockColdTierState::default()));
            let shutdown = Arc::new(AtomicBool::new(false));
            let thread_state = Arc::clone(&state);
            let thread_shutdown = Arc::clone(&shutdown);
            let keyspace_for_thread = keyspace.clone();
            let device_id_for_thread = device_id.to_string();
            let handle = thread::spawn(move || {
                while !thread_shutdown.load(Ordering::SeqCst) {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            let _ = stream.set_nonblocking(false);
                            let conn_state = Arc::clone(&thread_state);
                            let conn_shutdown = Arc::clone(&thread_shutdown);
                            let conn_keyspace = keyspace_for_thread.clone();
                            let conn_device = device_id_for_thread.clone();
                            thread::spawn(move || {
                                Self::serve_connection(
                                    stream,
                                    conn_state,
                                    conn_shutdown,
                                    conn_keyspace,
                                    conn_device,
                                );
                            });
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(2));
                        }
                        Err(_) => break,
                    }
                }
            });
            Self {
                url: format!("redis://127.0.0.1:{port}/0"),
                port,
                state,
                shutdown,
                handle: Some(handle),
            }
        }

        fn url(&self) -> &str {
            &self.url
        }

        fn read_resp_command(reader: &mut impl BufRead) -> std::io::Result<Option<Vec<String>>> {
            let mut line = String::new();
            let bytes_read = reader.read_line(&mut line)?;
            if bytes_read == 0 {
                return Ok(None);
            }
            let trimmed = line.trim_end_matches(&['\r', '\n'][..]);
            let Some(count_str) = trimmed.strip_prefix('*') else {
                return Ok(None);
            };
            let count: usize = count_str.parse().unwrap_or(0);
            let mut parts = Vec::with_capacity(count);
            for _ in 0..count {
                let mut len_line = String::new();
                if reader.read_line(&mut len_line)? == 0 {
                    return Ok(None);
                }
                let len: usize = len_line
                    .trim_end_matches(&['\r', '\n'][..])
                    .strip_prefix('$')
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0);
                let mut buf = vec![0u8; len];
                reader.read_exact(&mut buf)?;
                let mut line_ending = [0u8; 2];
                reader.read_exact(&mut line_ending)?;
                parts.push(String::from_utf8_lossy(&buf).into_owned());
            }
            Ok(Some(parts))
        }

        fn write_simple(writer: &mut impl Write, value: &str) -> std::io::Result<()> {
            write!(writer, "+{value}\r\n")?;
            writer.flush()
        }

        fn write_error(writer: &mut impl Write, value: &str) -> std::io::Result<()> {
            write!(writer, "-{value}\r\n")?;
            writer.flush()
        }

        fn write_bulk(writer: &mut impl Write, value: Option<&str>) -> std::io::Result<()> {
            match value {
                Some(v) => write!(writer, "${}\r\n{}\r\n", v.len(), v)?,
                None => writer.write_all(b"$-1\r\n")?,
            }
            writer.flush()
        }

        fn write_array(writer: &mut impl Write, items: &[Option<&str>]) -> std::io::Result<()> {
            write!(writer, "*{}\r\n", items.len())?;
            for item in items {
                match item {
                    Some(v) => write!(writer, "${}\r\n{}\r\n", v.len(), v)?,
                    None => writer.write_all(b"$-1\r\n")?,
                }
            }
            writer.flush()
        }

        fn serve_connection(
            stream: TcpStream,
            state: Arc<Mutex<MockColdTierState>>,
            shutdown: Arc<AtomicBool>,
            keyspace: MetadataKeyspace,
            device_id: String,
        ) {
            let _ = stream.set_read_timeout(Some(Duration::from_millis(50)));
            let mut reader = BufReader::new(stream.try_clone().expect("clone stream"));
            let mut writer = stream;
            while !shutdown.load(Ordering::SeqCst) {
                let parts = match Self::read_resp_command(&mut reader) {
                    Ok(Some(parts)) => parts,
                    Ok(None) => break,
                    Err(error)
                        if matches!(
                            error.kind(),
                            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                        ) =>
                    {
                        continue;
                    }
                    Err(_) => break,
                };
                if parts.is_empty() {
                    continue;
                }
                let cmd = parts[0].to_ascii_uppercase();
                let mut store = state.lock().expect("mock redis lock");
                store.commands.push(cmd.clone());
                let io_result = match cmd.as_str() {
                    "PING" => Self::write_simple(&mut writer, "PONG"),
                    "AUTH" | "SELECT" => Self::write_simple(&mut writer, "OK"),
                    "HELLO" | "CLIENT" => Self::write_error(&mut writer, "ERR unknown command"),
                    "GET" => {
                        let key = parts.get(1).map(String::as_str).unwrap_or("");
                        Self::write_bulk(&mut writer, store.strings.get(key).map(String::as_str))
                    }
                    "SETNX" => {
                        let key = parts.get(1).cloned().unwrap_or_default();
                        let value = parts.get(2).cloned().unwrap_or_default();
                        match store.strings.entry(key) {
                            std::collections::btree_map::Entry::Vacant(slot) => {
                                slot.insert(value);
                                Self::write_simple(&mut writer, "1")
                            }
                            std::collections::btree_map::Entry::Occupied(_) => {
                                Self::write_simple(&mut writer, "0")
                            }
                        }
                    }
                    "SET" => {
                        let key = parts.get(1).cloned().unwrap_or_default();
                        let value = parts.get(2).cloned().unwrap_or_default();
                        let nx = parts
                            .iter()
                            .skip(3)
                            .any(|arg| arg.eq_ignore_ascii_case("NX"));
                        if nx && store.strings.contains_key(&key) {
                            Self::write_bulk(&mut writer, None)
                        } else {
                            store.strings.insert(key, value);
                            Self::write_simple(&mut writer, "OK")
                        }
                    }
                    "SADD" => {
                        let key = parts.get(1).cloned().unwrap_or_default();
                        let entry = store.sets.entry(key).or_default();
                        for member in parts.iter().skip(2) {
                            entry.insert(member.clone());
                        }
                        Self::write_simple(&mut writer, "OK")
                    }
                    "SCRIPT" => {
                        let script = parts.get(2).map(String::as_str).unwrap_or("");
                        let tag = format!("{:040x}", store.scripts.len() + 1);
                        store.scripts.insert(tag.clone(), script.to_string());
                        if let Some(sha) = store.pending_sha.take() {
                            store.scripts.insert(sha, script.to_string());
                        }
                        Self::write_bulk(&mut writer, Some(&tag))
                    }
                    "EVALSHA" => {
                        let sha = parts.get(1).map(String::as_str).unwrap_or("");
                        let numkeys: usize = parts.get(2).and_then(|v| v.parse().ok()).unwrap_or(0);
                        let keys = parts
                            .iter()
                            .skip(3)
                            .take(numkeys)
                            .cloned()
                            .collect::<Vec<_>>();
                        let args = parts.iter().skip(3 + numkeys).cloned().collect::<Vec<_>>();
                        if let Some(script) = store.scripts.get(sha).cloned() {
                            let drop_after = store.drop_after_next_script;
                            store.drop_after_next_script = false;
                            if drop_after {
                                // Execute the script atomically on the server, then drop the
                                // socket before flushing any reply to simulate a mid-flight drop.
                                let mut sink = std::io::sink();
                                let _ = Self::exec_script(
                                    &mut store, &keyspace, &device_id, &script, &keys, &args,
                                    &mut sink,
                                );
                                break;
                            }
                            Self::exec_script(
                                &mut store,
                                &keyspace,
                                &device_id,
                                &script,
                                &keys,
                                &args,
                                &mut writer,
                            )
                        } else {
                            store.pending_sha = Some(sha.to_string());
                            Self::write_error(
                                &mut writer,
                                "NOSCRIPT No matching script. Please use EVAL.",
                            )
                        }
                    }
                    _ => Self::write_error(&mut writer, "ERR unsupported command in mock"),
                };
                if io_result.is_err() {
                    break;
                }
            }
        }

        fn exec_script(
            store: &mut MockColdTierState,
            keyspace: &MetadataKeyspace,
            device_id: &str,
            script: &str,
            keys: &[String],
            args: &[String],
            writer: &mut impl Write,
        ) -> std::io::Result<()> {
            if script == APPLY_COLD_TIER_USAGE_DELTA_SCRIPT {
                let key = &keys[0];
                let used_delta: i64 = args[0].parse().unwrap_or(0);
                let reserved_delta: i64 = args[1].parse().unwrap_or(0);
                let updated_at_ms: u64 = args[2].parse().unwrap_or(0);
                let Some(payload) = store.strings.get(key).cloned() else {
                    return Self::write_array(writer, &[Some("0"), Some("")]);
                };
                let mut record: ColdTierDeviceRecord =
                    serde_json::from_str(&payload).expect("decode device");
                let next_used = record.used_bytes as i64 + used_delta;
                let next_reserved = record.reserved_bytes as i64 + reserved_delta;
                if next_used < 0 || next_reserved < 0 {
                    return Self::write_array(writer, &[Some("1"), Some(&payload)]);
                }
                record.used_bytes = next_used as u64;
                record.reserved_bytes = next_reserved as u64;
                record.updated_at_ms = updated_at_ms;
                let next_payload = serde_json::to_string(&record).expect("encode device");
                store.strings.insert(key.clone(), next_payload.clone());
                return Self::write_array(writer, &[Some("2"), Some(&next_payload)]);
            }

            if script.contains("replica_epoch_key") && keys.len() == 3 {
                let key = &keys[0];
                let index_key = &keys[1];
                let replica_epoch_key = &keys[2];
                let payload = &args[0];
                let replica_epoch = &args[1];
                if let Some(existing) = store.strings.get(key).cloned() {
                    store
                        .sets
                        .entry(index_key.clone())
                        .or_default()
                        .insert(key.clone());
                    return Self::write_array(writer, &[Some("0"), Some(&existing)]);
                }
                store.strings.insert(key.clone(), payload.clone());
                store
                    .sets
                    .entry(index_key.clone())
                    .or_default()
                    .insert(key.clone());
                store
                    .strings
                    .insert(replica_epoch_key.clone(), replica_epoch.clone());
                return Self::write_array(writer, &[Some("1"), Some(payload)]);
            }

            if script.contains("expected_payload") && keys.len() == 2 {
                let key = &keys[0];
                let index_key = &keys[1];
                let expected_payload = &args[0];
                let next_payload = &args[1];
                if !next_payload.is_empty() {
                    if store.delete_before_next_update_cas {
                        store.delete_before_next_update_cas = false;
                        store.strings.remove(key);
                    } else if let Some(hook) = store.mutate_before_next_update_cas.take() {
                        hook(store);
                    }
                }
                let Some(current_payload) = store.strings.get(key).cloned() else {
                    return Self::write_array(writer, &[Some("0"), Some("")]);
                };
                if next_payload.is_empty() || current_payload != *expected_payload {
                    return Self::write_array(writer, &[Some("2"), Some(&current_payload)]);
                }
                store.strings.insert(key.clone(), next_payload.clone());
                store
                    .sets
                    .entry(index_key.clone())
                    .or_default()
                    .insert(key.clone());
                return Self::write_array(writer, &[Some("1"), Some(next_payload)]);
            }

            let _ = (keyspace, device_id);
            Self::write_error(writer, "ERR unsupported cold-tier script in mock")
        }
    }

    impl Drop for MockColdTierRedisServer {
        fn drop(&mut self) {
            self.shutdown.store(true, Ordering::SeqCst);
            let _ = TcpStream::connect(("127.0.0.1", self.port));
            if let Some(handle) = self.handle.take() {
                let _ = handle.join();
            }
        }
    }

    fn sample_device(device_id: &str, updated_at_ms: u64) -> ColdTierDeviceRecord {
        ColdTierDeviceRecord {
            device_id: device_id.to_string(),
            stable_id: ClientRuntimeId::new("storage-node", ClientEpoch(1))
                .stable_id
                .0,
            epoch: Some(1),
            cold_tier_id: device_id.to_string(),
            kind: "ssd".to_string(),
            target: ColdTierTargetSpec::Directory {
                path: "/var/lib/mooncake/cold".to_string(),
            },
            root_dir: Some("/var/lib/mooncake/cold".to_string()),
            state: ColdTierDeviceState::Healthy,
            capacity_bytes: Some(1_000_000),
            used_bytes: 100,
            reserved_bytes: 50,
            failure_count: 0,
            last_error: None,
            tags: vec!["nvme".to_string()],
            updated_at_ms,
        }
    }

    #[test]
    fn redis_cold_tier_put_if_absent_is_atomic_lua_and_heals_orphan_index() {
        let keyspace = MetadataKeyspace::new("test/redis-cold-put-atomic");
        let server = MockColdTierRedisServer::start(keyspace.clone(), "ssd-atomic");
        let backend = RedisMetadataBackend::new(
            RedisMetadataConfig::new(server.url()).keyspace(keyspace.clone()),
        )
        .expect("redis backend should initialize");

        let device = sample_device("ssd-atomic", 100);
        let created = backend
            .put_cold_tier_device_if_absent(&device)
            .expect("first put should create device atomically");
        assert_eq!(created, ColdTierPutDeviceResult::Created(device.clone()));

        {
            let store = server.state.lock().expect("mock lock");
            let device_key = keyspace.cold_tier_device("ssd-atomic");
            let index_key = keyspace.cold_tier_device_index();
            let replica_epoch_key = keyspace.object_cold_tier_device_replica_epoch("ssd-atomic");
            assert!(
                !store.commands.iter().any(|cmd| cmd == "SET"),
                "put_cold_tier_device_if_absent must not use separate non-atomic SET NX, saw {:?}",
                store.commands
            );
            assert_eq!(
                store.strings.get(&device_key),
                Some(&serde_json::to_string(&device).unwrap())
            );
            assert!(store
                .sets
                .get(&index_key)
                .is_some_and(|members| members.contains(&device_key)));
            assert_eq!(
                store.strings.get(&replica_epoch_key).map(String::as_str),
                Some("1")
            );
        }

        // Simulate a legacy orphan device key missing from both index and replica_epoch.
        let orphan = sample_device("ssd-orphan", 200);
        {
            let mut store = server.state.lock().expect("mock lock");
            let orphan_key = keyspace.cold_tier_device("ssd-orphan");
            store
                .strings
                .insert(orphan_key, serde_json::to_string(&orphan).unwrap());
        }
        let existing = backend
            .put_cold_tier_device_if_absent(&orphan)
            .expect("existing orphan put should return Existing and heal index");
        assert_eq!(existing, ColdTierPutDeviceResult::Existing(orphan));
        {
            let store = server.state.lock().expect("mock lock");
            let orphan_key = keyspace.cold_tier_device("ssd-orphan");
            let index_key = keyspace.cold_tier_device_index();
            let replica_epoch_key = keyspace.object_cold_tier_device_replica_epoch("ssd-orphan");
            assert!(store
                .sets
                .get(&index_key)
                .is_some_and(|members| members.contains(&orphan_key)));
            assert!(
                !store.strings.contains_key(&replica_epoch_key),
                "existing orphan healing must not falsely mark legacy replica_epoch"
            );
        }
    }

    #[test]
    fn redis_cold_tier_update_cas_preserves_concurrent_usage_delta_and_checks_conflicts() {
        let keyspace = MetadataKeyspace::new("test/redis-cold-update-cas");
        let server = MockColdTierRedisServer::start(keyspace.clone(), "ssd-cas");
        let backend = RedisMetadataBackend::new(
            RedisMetadataConfig::new(server.url()).keyspace(keyspace.clone()),
        )
        .expect("redis backend should initialize");

        let device = sample_device("ssd-cas", 100);
        backend
            .put_cold_tier_device_if_absent(&device)
            .expect("device create should succeed");

        // Inject a concurrent usage delta right before the first update CAS runs.
        let delta_keyspace = keyspace.clone();
        {
            let mut store = server.state.lock().expect("mock lock");
            store.mutate_before_next_update_cas = Some(Box::new(move |state| {
                let key = delta_keyspace.cold_tier_device("ssd-cas");
                let raw = state.strings.get(&key).cloned().expect("device exists");
                let mut current: ColdTierDeviceRecord = serde_json::from_str(&raw).unwrap();
                current.used_bytes += 4096;
                current.reserved_bytes += 1024;
                current.updated_at_ms = 150;
                state
                    .strings
                    .insert(key, serde_json::to_string(&current).unwrap());
            }));
        }

        let mut partial_update = ColdTierDeviceUpdate::new(200);
        partial_update.state = Some(ColdTierDeviceState::Draining);
        let updated = backend
            .update_cold_tier_device("ssd-cas", partial_update)
            .expect("CAS retry should merge partial update without losing concurrent usage delta");
        assert_eq!(updated.state, ColdTierDeviceState::Draining);
        assert_eq!(updated.used_bytes, 4196);
        assert_eq!(updated.reserved_bytes, 1074);
        assert_eq!(updated.updated_at_ms, 200);

        // Concurrent modification after expected_updated_at_ms must return Conflict.
        let conflict_keyspace = keyspace.clone();
        {
            let mut store = server.state.lock().expect("mock lock");
            store.mutate_before_next_update_cas = Some(Box::new(move |state| {
                let key = conflict_keyspace.cold_tier_device("ssd-cas");
                let raw = state.strings.get(&key).cloned().expect("device exists");
                let mut current: ColdTierDeviceRecord = serde_json::from_str(&raw).unwrap();
                current.updated_at_ms = 300;
                state
                    .strings
                    .insert(key, serde_json::to_string(&current).unwrap());
            }));
        }
        let mut guarded_update = ColdTierDeviceUpdate::new(250);
        guarded_update.expected_updated_at_ms = Some(200);
        guarded_update.state = Some(ColdTierDeviceState::DisabledByAdmin);
        let err = backend
            .update_cold_tier_device("ssd-cas", guarded_update)
            .expect_err("stale expected_updated_at_ms must return Conflict");
        assert!(matches!(err, StoreError::Conflict(_)));

        // Concurrent deletion between read and CAS must return NotFound.
        {
            let mut store = server.state.lock().expect("mock lock");
            store.delete_before_next_update_cas = true;
        }
        let err = backend
            .update_cold_tier_device("ssd-cas", ColdTierDeviceUpdate::new(400))
            .expect_err("concurrent delete before CAS must return NotFound");
        assert!(matches!(err, StoreError::NotFound(_)));

        // Missing device must return NotFound.
        let err = backend
            .update_cold_tier_device("ssd-missing", ColdTierDeviceUpdate::new(400))
            .expect_err("missing device update must return NotFound");
        assert!(matches!(err, StoreError::NotFound(_)));
    }

    #[test]
    fn redis_cold_tier_put_retries_idempotently_after_dropped_reply() {
        let keyspace = MetadataKeyspace::new("test/redis-cold-put-retry");
        let server = MockColdTierRedisServer::start(keyspace.clone(), "ssd-retry");
        let backend = RedisMetadataBackend::new(
            RedisMetadataConfig::new(server.url()).keyspace(keyspace.clone()),
        )
        .expect("redis backend should initialize");

        let device = sample_device("ssd-retry", 100);
        {
            let mut store = server.state.lock().expect("mock lock");
            store.drop_after_next_script = true;
        }

        // First Lua execution commits atomically, then the mock drops the TCP socket before
        // replying; query_idempotent_write retries and observes Existing with index intact.
        let outcome = backend
            .put_cold_tier_device_if_absent(&device)
            .expect("idempotent retry after dropped reply should succeed");
        assert_eq!(outcome, ColdTierPutDeviceResult::Existing(device));

        let store = server.state.lock().expect("mock lock");
        let device_key = keyspace.cold_tier_device("ssd-retry");
        let index_key = keyspace.cold_tier_device_index();
        let replica_epoch_key = keyspace.object_cold_tier_device_replica_epoch("ssd-retry");
        assert!(store.strings.contains_key(&device_key));
        assert!(store
            .sets
            .get(&index_key)
            .is_some_and(|members| members.contains(&device_key)));
        assert_eq!(
            store.strings.get(&replica_epoch_key).map(String::as_str),
            Some("1")
        );
    }

    #[test]
    fn redis_cold_tier_lua_scripts_wire_contract_and_decode_coverage() {
        let sample = sample_device("ssd-decode", 42);
        let sample_json = serde_json::to_string(&sample).expect("serialize sample");

        assert_eq!(
            decode_put_cold_tier_device_result(&sample, 1, &sample_json)
                .expect("status 1 should decode as Created"),
            ColdTierPutDeviceResult::Created(sample.clone())
        );
        assert_eq!(
            decode_put_cold_tier_device_result(&sample, 0, &sample_json)
                .expect("status 0 with payload should decode as Existing"),
            ColdTierPutDeviceResult::Existing(sample)
        );
        assert!(matches!(
            decode_put_cold_tier_device_result(&sample_device("ssd-decode", 42), 0, ""),
            Err(StoreError::Conflict(_))
        ));
        assert!(matches!(
            decode_put_cold_tier_device_result(&sample_device("ssd-decode", 42), 9, ""),
            Err(StoreError::Transport(_))
        ));

        for (name, script, expected_returns) in [
            (
                "PUT_COLD_TIER_DEVICE_IF_ABSENT_SCRIPT",
                PUT_COLD_TIER_DEVICE_IF_ABSENT_SCRIPT,
                2usize,
            ),
            (
                "UPDATE_COLD_TIER_DEVICE_SCRIPT",
                UPDATE_COLD_TIER_DEVICE_SCRIPT,
                4usize,
            ),
            (
                "APPLY_COLD_TIER_USAGE_DELTA_SCRIPT",
                APPLY_COLD_TIER_USAGE_DELTA_SCRIPT,
                3usize,
            ),
        ] {
            let returns: Vec<&str> = script
                .lines()
                .map(str::trim)
                .filter(|line| line.starts_with("return {") && line.ends_with('}'))
                .collect();
            assert_eq!(
                returns.len(),
                expected_returns,
                "{name} return count mismatch: {returns:?}"
            );
            for (index, statement) in returns.iter().enumerate() {
                assert!(
                    statement.contains(','),
                    "{name} return #{index} must be a 2-element Lua table: {statement}"
                );
            }
        }
    }
}
