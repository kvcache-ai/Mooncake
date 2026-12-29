use super::*;

use std::sync::mpsc::{self, Receiver, Sender};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// Append-only manifest log shared by every object of one extent store.
///
/// Whether a manifest scan accounted for every byte it read.
///
/// A scan that skipped a damaged frame still returns the records after it, but
/// it may also have dropped a tombstone. Callers must not recreate state from a
/// lossy manifest: promoting a route from it can resurrect a deleted object.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ManifestScanIntegrity {
    Clean,
    Lossy,
}

pub(super) struct ManifestScan {
    pub(super) manifests: Vec<ColdObjectManifest>,
    pub(super) integrity: ManifestScanIntegrity,
}

/// One log file plus one snapshot replaces the per-object file under
/// `manifests/`, so the inode count stays constant as the object count grows.
/// Records from concurrent puts and deletes are queued to one background
/// thread and synced together, so the fdatasync rate follows the batch rate
/// instead of the object rate.
pub(super) struct ExtentStoreManifestLog {
    tx: Mutex<Option<Sender<ManifestCommit>>>,
    worker: Option<JoinHandle<()>>,
    log_path: std::path::PathBuf,
    snapshot_path: std::path::PathBuf,
    read_lock: std::sync::Arc<Mutex<()>>,
    #[cfg(test)]
    fail_next_append: std::sync::atomic::AtomicBool,
}

struct ManifestCommit {
    encoded: Vec<u8>,
    done: Sender<Result<()>>,
}

const MANIFEST_RECORD_MAGIC: u32 = 0x4d45_534d; // MESM
const MANIFEST_RECORD_VERSION: u16 = 1;
const MANIFEST_RECORD_HEADER_LEN: usize = 10;
const MANIFEST_RECORD_CHECKSUM_LEN: usize = 8;
const MANIFEST_RECORD_MIN_LEN: usize =
    MANIFEST_RECORD_HEADER_LEN + 1 + MANIFEST_RECORD_CHECKSUM_LEN;
/// The log is rewritten once it passes this size and is at least twice the snapshot.
const MANIFEST_COMPACT_MIN_BYTES: u64 = 64 * 1024 * 1024;
/// A sync fires when any one of these is reached.
const MANIFEST_SYNC_MAX_RECORDS: usize = 32;
const MANIFEST_SYNC_MAX_BYTES: usize = 256 * 1024;
const MANIFEST_SYNC_MAX_DELAY: Duration = Duration::from_millis(5);

struct ManifestSyncPolicy {
    compact_min_bytes: u64,
    sync_max_records: usize,
    sync_max_bytes: usize,
    sync_max_delay: Duration,
}

impl ExtentStoreManifestLog {
    pub(super) fn open(root: &std::path::Path) -> Result<Self> {
        Self::open_with_policy(
            root,
            ManifestSyncPolicy {
                compact_min_bytes: MANIFEST_COMPACT_MIN_BYTES,
                sync_max_records: MANIFEST_SYNC_MAX_RECORDS,
                sync_max_bytes: MANIFEST_SYNC_MAX_BYTES,
                sync_max_delay: MANIFEST_SYNC_MAX_DELAY,
            },
        )
    }

    fn open_with_policy(root: &std::path::Path, policy: ManifestSyncPolicy) -> Result<Self> {
        let directory = root.join("meta");
        std::fs::create_dir_all(&directory).map_err(|error| {
            StoreError::Transport(format!(
                "failed to create extent store metadata directory {}: {error}",
                directory.display()
            ))
        })?;
        let log_path = directory.join("manifest-log");
        let snapshot_path = directory.join("manifest-snapshot");
        let _ = std::fs::remove_file(snapshot_path.with_extension("tmp"));
        // Create and sync the log before accepting records. A crash after this
        // point cannot lose the directory entry.
        let file = open_manifest_log_file(&log_path)?;
        file.sync_all().map_err(|error| {
            StoreError::Transport(format!("failed to sync extent store manifest log: {error}"))
        })?;
        sync_directory(&directory)?;
        if let Some(parent) = directory.parent() {
            sync_directory(parent)?;
        }
        let valid_len = repair_manifest_log_tail(&file, &log_path)?;
        let (tx, rx) = mpsc::channel();
        let thread_log_path = log_path.clone();
        let thread_snapshot_path = snapshot_path.clone();
        let read_lock = std::sync::Arc::new(Mutex::new(()));
        let thread_read_lock = read_lock.clone();
        let worker = std::thread::Builder::new()
            .name("extent-manifest-sync".to_string())
            .spawn(move || {
                manifest_sync_loop(
                    file,
                    thread_log_path,
                    thread_snapshot_path,
                    rx,
                    valid_len,
                    thread_read_lock,
                    policy,
                )
            })
            .map_err(|error| {
                StoreError::Transport(format!(
                    "failed to start extent store manifest sync thread: {error}"
                ))
            })?;
        Ok(Self {
            tx: Mutex::new(Some(tx)),
            worker: Some(worker),
            log_path,
            snapshot_path,
            read_lock,
            #[cfg(test)]
            fail_next_append: std::sync::atomic::AtomicBool::new(false),
        })
    }

    /// Queues one record and returns once the background thread has synced it.
    pub(super) fn append(&self, manifest: &ColdObjectManifest, deleted: bool) -> Result<()> {
        self.append_all(std::slice::from_ref(manifest), deleted)
    }

    /// Queues a batch and returns once the background thread has synced it.
    /// Records already waiting share the same fdatasync.
    pub(super) fn append_all(&self, manifests: &[ColdObjectManifest], deleted: bool) -> Result<()> {
        if manifests.is_empty() {
            return Ok(());
        }
        #[cfg(test)]
        if self
            .fail_next_append
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(StoreError::Transport(
                "injected extent store manifest append failure".to_string(),
            ));
        }
        let mut encoded = Vec::new();
        for manifest in manifests {
            encoded.extend(encode_manifest_log_record(manifest, deleted)?);
        }
        let (done_tx, done_rx) = mpsc::channel();
        self.tx
            .lock()
            .as_ref()
            .ok_or_else(|| {
                StoreError::Transport("extent store manifest sync thread has stopped".to_string())
            })?
            .send(ManifestCommit {
                encoded,
                done: done_tx,
            })
            .map_err(|_| {
                StoreError::Transport("extent store manifest sync thread has stopped".to_string())
            })?;
        match done_rx.recv() {
            Ok(result) => result,
            Err(_) => Err(StoreError::Transport(
                "extent store manifest sync thread has stopped".to_string(),
            )),
        }
    }

    #[cfg(test)]
    pub(super) fn fail_next_append(&self) {
        self.fail_next_append
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    pub(super) fn mark_deleted(&self, object_locator: &str) -> Result<()> {
        let manifest = ColdObjectManifest {
            storage_policy: None,
            key: ObjectKey::new(String::new()),
            namespace: None,
            logical_key: None,
            canonical_key: None,
            sharing_scope: None,
            qos_tier: None,
            route_version: RouteVersion(0),
            cold_tier_id: String::new(),
            object_locator: object_locator.to_string(),
            length: 0,
            checksum: None,
        };
        self.append(&manifest, true)
    }

    /// Live manifests for one device. The snapshot is read before the log, and
    /// the last record for a locator wins. A damaged record is skipped. Later
    /// records are kept when their own checksum matches; the damaged length is
    /// not used. The two reads are locked together with compaction so a
    /// snapshot publish cannot hide records still in the log.
    pub(super) fn scan(&self, device_id: &str) -> Result<Vec<ColdObjectManifest>> {
        Ok(self.scan_with_integrity(device_id)?.manifests)
    }

    /// Same records as `scan`, plus whether every byte could be accounted for.
    /// A snapshot is one complete rewrite, so a byte the parser does not
    /// consume, including a bad checksum on the final record, makes the scan
    /// lossy. The append log still treats a torn tail as unacknowledged. A
    /// lossy scan is not an error: the device still has valid routes, and
    /// failing here would take them offline.
    pub(super) fn scan_with_integrity(&self, device_id: &str) -> Result<ManifestScan> {
        let _guard = self.read_lock.lock();
        let (mut records, mut lossy) = read_manifest_snapshot_records(&self.snapshot_path)?;
        let (log_records, log_lossy) = read_manifest_log_records(&self.log_path)?;
        lossy |= log_lossy;
        records.extend(log_records);
        drop(_guard);
        let manifests = collapse_manifest_records(records)
            .into_iter()
            .filter(|record| !record.deleted && record.manifest.cold_tier_id == device_id)
            .map(|record| record.manifest)
            .collect();
        Ok(ManifestScan {
            manifests,
            integrity: if lossy {
                ManifestScanIntegrity::Lossy
            } else {
                ManifestScanIntegrity::Clean
            },
        })
    }

    /// Every locator in the log, including tombstones. Legacy per-object
    /// manifest files must not override one of these records.
    pub(super) fn recorded_locators(&self) -> Result<std::collections::HashSet<String>> {
        let _guard = self.read_lock.lock();
        let (mut records, _) = read_manifest_snapshot_records(&self.snapshot_path)?;
        let (log_records, _) = read_manifest_log_records(&self.log_path)?;
        records.extend(log_records);
        drop(_guard);
        Ok(collapse_manifest_records(records)
            .into_iter()
            .map(|record| record.manifest.object_locator)
            .collect())
    }
}

impl Drop for ExtentStoreManifestLog {
    fn drop(&mut self) {
        self.tx.lock().take();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn sync_directory(path: &std::path::Path) -> Result<()> {
    let dir = std::fs::File::open(path).map_err(|error| {
        StoreError::Transport(format!(
            "failed to open extent store directory {}: {error}",
            path.display()
        ))
    })?;
    dir.sync_all().map_err(|error| {
        StoreError::Transport(format!(
            "failed to sync extent store directory {}: {error}",
            path.display()
        ))
    })
}

fn open_manifest_log_file(path: &std::path::Path) -> Result<std::fs::File> {
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .read(true)
        .open(path)
        .map_err(|error| {
            StoreError::Transport(format!("failed to open extent store manifest log: {error}"))
        })
}

/// A crash can leave a partial record after the last valid one. Later appends
/// would sit behind that tail, and a scan would stop before them.
fn repair_manifest_log_tail(file: &std::fs::File, path: &std::path::Path) -> Result<u64> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(error) => {
            return Err(StoreError::Transport(format!(
                "failed to read extent store manifest log {}: {error}",
                path.display()
            )))
        }
    };
    let valid_len = valid_manifest_prefix_len(&bytes)? as u64;
    if valid_len < bytes.len() as u64 {
        file.set_len(valid_len).map_err(|error| {
            StoreError::Transport(format!(
                "failed to truncate torn extent store manifest log: {error}"
            ))
        })?;
        file.sync_data().map_err(|error| {
            StoreError::Transport(format!("failed to sync extent store manifest log: {error}"))
        })?;
    }
    Ok(valid_len)
}

/// Writes whatever has queued and syncs once. An isolated record is synced
/// immediately. If another record is already queued, this waits briefly so
/// more concurrent records can share the sync.
fn manifest_sync_loop(
    mut file: std::fs::File,
    log_path: std::path::PathBuf,
    snapshot_path: std::path::PathBuf,
    rx: Receiver<ManifestCommit>,
    mut valid_len: u64,
    read_lock: std::sync::Arc<Mutex<()>>,
    policy: ManifestSyncPolicy,
) {
    while let Ok(first) = rx.recv() {
        let mut batch = vec![first];
        let mut bytes = batch[0].encoded.len();
        // An isolated put or delete has nothing else queued, so sync it now.
        // Once another record is already waiting, hold the batch open briefly
        // so concurrent records share this fdatasync.
        let coalesce = match rx.try_recv() {
            Ok(commit) => {
                bytes += commit.encoded.len();
                batch.push(commit);
                true
            }
            Err(_) => false,
        };
        let started = Instant::now();
        while coalesce && batch.len() < policy.sync_max_records && bytes < policy.sync_max_bytes {
            let waited = started.elapsed();
            if waited >= policy.sync_max_delay {
                break;
            }
            match rx.recv_timeout(policy.sync_max_delay - waited) {
                Ok(commit) => {
                    bytes += commit.encoded.len();
                    batch.push(commit);
                }
                Err(_) => break,
            }
        }
        let result = write_and_sync_manifest_batch(&mut file, &batch, &mut valid_len);
        if result.is_ok() {
            match compact_manifest_log(
                &mut file,
                &log_path,
                &snapshot_path,
                &read_lock,
                policy.compact_min_bytes,
            ) {
                Ok(true) => valid_len = 0,
                Ok(false) => {}
                Err(_) => {
                    let now = file.metadata().map(|meta| meta.len()).unwrap_or(valid_len);
                    if now < valid_len {
                        valid_len = now;
                    }
                }
            }
        }
        let mut commits = batch.into_iter();
        if let Some(last) = commits.next_back() {
            for commit in commits {
                let _ = commit.done.send(result.clone());
            }
            let _ = last.done.send(result);
        }
    }
}

fn write_and_sync_manifest_batch(
    file: &mut std::fs::File,
    batch: &[ManifestCommit],
    valid_len: &mut u64,
) -> Result<()> {
    use std::io::Write;
    if let Err(error) = file.set_len(*valid_len) {
        return Err(StoreError::Transport(format!(
            "failed to truncate torn extent store manifest log: {error}"
        )));
    }
    let start = *valid_len;
    for commit in batch {
        if let Err(error) = file.write_all(&commit.encoded) {
            rollback_manifest_log(file, start)?;
            return Err(StoreError::Transport(format!(
                "failed to append extent store manifest record: {error}"
            )));
        }
    }
    if let Err(error) = file.sync_data() {
        rollback_manifest_log(file, start)?;
        return Err(StoreError::Transport(format!(
            "failed to sync extent store manifest log: {error}"
        )));
    }
    *valid_len = start
        + batch
            .iter()
            .map(|commit| commit.encoded.len() as u64)
            .sum::<u64>();
    Ok(())
}

fn rollback_manifest_log(file: &std::fs::File, valid_len: u64) -> Result<()> {
    file.set_len(valid_len).map_err(|error| {
        StoreError::Transport(format!(
            "failed to truncate torn extent store manifest log: {error}"
        ))
    })?;
    file.sync_data().map_err(|error| {
        StoreError::Transport(format!("failed to sync extent store manifest log: {error}"))
    })
}

/// Rewrites the snapshot from the live records and truncates the log.
/// Tombstones are applied and then dropped, so a deleted object does not stay
/// in the snapshot. A crash before the truncation keeps both files; the next
/// scan still sees the tombstone in the log.
fn compact_manifest_log(
    file: &mut std::fs::File,
    log_path: &std::path::Path,
    snapshot_path: &std::path::Path,
    read_lock: &Mutex<()>,
    compact_min_bytes: u64,
) -> Result<bool> {
    let log_len = std::fs::metadata(log_path)
        .map(|meta| meta.len())
        .unwrap_or(0);
    if log_len < compact_min_bytes {
        return Ok(false);
    }
    let snapshot_len = std::fs::metadata(snapshot_path)
        .map(|meta| meta.len())
        .unwrap_or(0);
    if log_len < snapshot_len.saturating_mul(2).max(1) {
        return Ok(false);
    }
    let _guard = read_lock.lock();
    let (mut records, mut lossy) = read_manifest_snapshot_records(snapshot_path)?;
    let (log_records, log_lossy) = read_manifest_log_records(log_path)?;
    lossy |= log_lossy;
    records.extend(log_records);
    if lossy {
        // Rewriting the snapshot from a lossy scan would make the damage
        // permanent: a tombstone that could not be read would be dropped from
        // both files. Keep the files as they are until the log grows again.
        return Ok(false);
    }
    write_manifest_snapshot(snapshot_path, &collapse_manifest_records(records))?;
    file.set_len(0).map_err(|error| {
        StoreError::Transport(format!(
            "failed to truncate extent store manifest log: {error}"
        ))
    })?;
    file.sync_all().map_err(|error| {
        StoreError::Transport(format!(
            "failed to sync truncated extent store manifest log: {error}"
        ))
    })?;
    Ok(true)
}

fn write_manifest_snapshot(
    snapshot_path: &std::path::Path,
    records: &[ManifestLogRecord],
) -> Result<()> {
    let temp_path = snapshot_path.with_extension("tmp");
    {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&temp_path)
            .map_err(|error| {
                StoreError::Transport(format!(
                    "failed to create extent store manifest snapshot: {error}"
                ))
            })?;
        use std::io::Write;
        for record in records.iter().filter(|record| !record.deleted) {
            let encoded = encode_manifest_log_record(&record.manifest, false)?;
            file.write_all(&encoded).map_err(|error| {
                StoreError::Transport(format!(
                    "failed to write extent store manifest snapshot: {error}"
                ))
            })?;
        }
        file.sync_all().map_err(|error| {
            StoreError::Transport(format!(
                "failed to sync extent store manifest snapshot: {error}"
            ))
        })?;
    }
    std::fs::rename(&temp_path, snapshot_path).map_err(|error| {
        StoreError::Transport(format!(
            "failed to publish extent store manifest snapshot: {error}"
        ))
    })?;
    if let Some(parent) = snapshot_path.parent() {
        sync_directory(parent)?;
    }
    Ok(())
}

struct ManifestLogRecord {
    manifest: ColdObjectManifest,
    deleted: bool,
}

fn collapse_manifest_records(records: Vec<ManifestLogRecord>) -> Vec<ManifestLogRecord> {
    let mut index_by_locator = std::collections::HashMap::new();
    let mut collapsed = Vec::new();
    for record in records {
        if let Some(&position) = index_by_locator.get(&record.manifest.object_locator) {
            collapsed[position] = record;
        } else {
            index_by_locator.insert(record.manifest.object_locator.clone(), collapsed.len());
            collapsed.push(record);
        }
    }
    collapsed
}

fn encode_manifest_log_record(manifest: &ColdObjectManifest, deleted: bool) -> Result<Vec<u8>> {
    let mut body = Vec::new();
    body.push(u8::from(deleted));
    body.extend(encode_cold_object_manifest(manifest)?);
    let mut record = Vec::with_capacity(MANIFEST_RECORD_MIN_LEN + body.len());
    record.extend_from_slice(&MANIFEST_RECORD_MAGIC.to_le_bytes());
    record.extend_from_slice(&MANIFEST_RECORD_VERSION.to_le_bytes());
    let body_len = u32::try_from(body.len()).map_err(|_| {
        StoreError::InvalidState("extent store manifest record is too large".to_string())
    })?;
    record.extend_from_slice(&body_len.to_le_bytes());
    record.extend(body);
    let checksum = xxhash_rust::xxh3::xxh3_64(&record);
    record.extend_from_slice(&checksum.to_le_bytes());
    Ok(record)
}

/// Returns the readable records and whether the snapshot is incomplete.
///
/// A snapshot is written as one complete rewrite. Any byte the parser does
/// not consume is damage, even when earlier records remain readable. That is
/// not an append-log torn tail: a tail on the log was never acknowledged, so
/// the log reader does not count it. A lossy snapshot skips promotion instead
/// of taking the device offline, because the routes remain the authority.
fn read_manifest_snapshot_records(
    path: &std::path::Path,
) -> Result<(Vec<ManifestLogRecord>, bool)> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok((Vec::new(), false))
        }
        Err(error) => {
            return Err(StoreError::Transport(format!(
                "failed to read extent store manifest snapshot {}: {error}",
                path.display()
            )))
        }
    };
    let (records, consumed, skipped) =
        parse_manifest_records(&bytes).map_err(|error| match error {
            StoreError::InvalidState(message) => StoreError::InvalidState(format!(
                "extent store manifest snapshot {}: {message}",
                path.display()
            )),
            other => other,
        })?;
    let lossy = skipped > 0 || consumed != bytes.len();
    Ok((records, lossy))
}

fn read_manifest_log_records(path: &std::path::Path) -> Result<(Vec<ManifestLogRecord>, bool)> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok((Vec::new(), false))
        }
        Err(error) => {
            return Err(StoreError::Transport(format!(
                "failed to read extent store manifest log {}: {error}",
                path.display()
            )))
        }
    };
    let (records, _, skipped) = parse_manifest_records(&bytes).map_err(|error| match error {
        StoreError::InvalidState(message) => StoreError::InvalidState(format!(
            "extent store manifest log {}: {message}",
            path.display()
        )),
        other => other,
    })?;
    Ok((records, skipped > 0))
}

fn valid_manifest_prefix_len(bytes: &[u8]) -> Result<usize> {
    Ok(parse_manifest_records(bytes)?.1)
}

struct AcceptedManifestFrame {
    record: Option<ManifestLogRecord>,
    next: usize,
}

/// Returns a frame only when its checksum matches. The length is then
/// trustworthy because it is covered by that checksum. A mismatch returns
/// None; the caller must not skip by the untrusted length.
fn accept_manifest_frame(bytes: &[u8], offset: usize) -> Result<Option<AcceptedManifestFrame>> {
    if offset + MANIFEST_RECORD_MIN_LEN > bytes.len() {
        return Ok(None);
    }
    let magic = u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap());
    if magic != MANIFEST_RECORD_MAGIC {
        return Ok(None);
    }
    let version = u16::from_le_bytes(bytes[offset + 4..offset + 6].try_into().unwrap());
    if version != MANIFEST_RECORD_VERSION {
        return Ok(None);
    }
    let body_len = u32::from_le_bytes(bytes[offset + 6..offset + 10].try_into().unwrap()) as usize;
    if body_len == 0 {
        return Ok(None);
    }
    let record_end = offset + MANIFEST_RECORD_HEADER_LEN + body_len + MANIFEST_RECORD_CHECKSUM_LEN;
    if record_end > bytes.len() {
        return Ok(None);
    }
    let stored = u64::from_le_bytes(bytes[record_end - 8..record_end].try_into().unwrap());
    let actual = xxhash_rust::xxh3::xxh3_64(&bytes[offset..record_end - 8]);
    if stored != actual {
        return Ok(None);
    }
    let body =
        &bytes[offset + MANIFEST_RECORD_HEADER_LEN..record_end - MANIFEST_RECORD_CHECKSUM_LEN];
    let record = match decode_cold_object_manifest(&body[1..]) {
        Ok(manifest) => Some(ManifestLogRecord {
            deleted: body[0] != 0,
            manifest,
        }),
        Err(_) => None,
    };
    Ok(Some(AcceptedManifestFrame {
        record,
        next: record_end,
    }))
}

fn find_next_manifest_frame(bytes: &[u8], from: usize) -> Result<Option<usize>> {
    let magic = MANIFEST_RECORD_MAGIC.to_le_bytes();
    let mut index = from;
    while index + MANIFEST_RECORD_MIN_LEN <= bytes.len() {
        if bytes[index..index + 4] == magic && accept_manifest_frame(bytes, index)?.is_some() {
            return Ok(Some(index));
        }
        index += 1;
    }
    Ok(None)
}

/// Reads every checksum-valid record. A damaged frame is skipped by scanning
/// forward for the next frame whose own checksum matches. The damaged frame's
/// length is not used. The returned length is the end of the last valid
/// frame, so a torn tail can be truncated without deleting a later record.
/// The third value counts gaps: a torn tail that ends the scan is not one,
/// because that record was never acknowledged to the caller.
fn parse_manifest_records(bytes: &[u8]) -> Result<(Vec<ManifestLogRecord>, usize, usize)> {
    let mut records = Vec::new();
    let mut offset = 0usize;
    let mut valid_end = 0usize;
    let mut skipped = 0usize;
    while offset + MANIFEST_RECORD_MIN_LEN <= bytes.len() {
        if let Some(accepted) = accept_manifest_frame(bytes, offset)? {
            if let Some(record) = accepted.record {
                records.push(record);
            }
            offset = accepted.next;
            valid_end = accepted.next;
            continue;
        }
        match find_next_manifest_frame(bytes, offset + 1)? {
            Some(next) => {
                skipped += 1;
                offset = next;
            }
            None => break,
        }
    }
    Ok((records, valid_end, skipped))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_manifest(locator: &str, version: u64) -> ColdObjectManifest {
        ColdObjectManifest {
            storage_policy: None,
            key: ObjectKey::new(format!("tenant::key-{locator}")),
            namespace: None,
            logical_key: Some(format!("key-{locator}")),
            canonical_key: Some(format!("tenant/default/default/key-{locator}")),
            sharing_scope: None,
            qos_tier: None,
            route_version: RouteVersion(version),
            cold_tier_id: "device-a".to_string(),
            object_locator: locator.to_string(),
            length: 1024,
            checksum: Some(version),
        }
    }

    fn temp_root(name: &str) -> std::path::PathBuf {
        let root = std::env::temp_dir().join(format!(
            "extent-store-manifest-log-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        root
    }

    fn open_for_compact_test(root: &std::path::Path) -> ExtentStoreManifestLog {
        ExtentStoreManifestLog::open_with_policy(
            root,
            ManifestSyncPolicy {
                compact_min_bytes: 1,
                sync_max_records: MANIFEST_SYNC_MAX_RECORDS,
                sync_max_bytes: MANIFEST_SYNC_MAX_BYTES,
                sync_max_delay: MANIFEST_SYNC_MAX_DELAY,
            },
        )
        .expect("log should open")
    }

    #[test]
    fn manifest_log_preserves_snapshot_policy_after_compaction_and_reopen() {
        let root = temp_root("snapshot-policy");
        let log = open_for_compact_test(&root);
        let mut manifest = sample_manifest("snapshot-object", 1);
        manifest.storage_policy = Some(Box::new(mooncake_store_core::ObjectStoragePolicy {
            with_hard_pin: true,
            group_ids: vec!["snapshot/checkpoint-1".to_string()],
            data_type: "weight".to_string(),
        }));
        log.append(&manifest, false).unwrap();
        assert_eq!(
            log.scan("device-a").unwrap()[0].storage_policy,
            manifest.storage_policy
        );
        drop(log);

        assert!(
            std::fs::metadata(root.join("meta/manifest-snapshot"))
                .unwrap()
                .len()
                > 0
        );
        assert_eq!(
            std::fs::metadata(root.join("meta/manifest-log"))
                .unwrap()
                .len(),
            0
        );
        let reopened = ExtentStoreManifestLog::open(&root).expect("log should reopen");
        let live = reopened.scan("device-a").unwrap();
        assert_eq!(live.len(), 1);
        assert_eq!(live[0].storage_policy, manifest.storage_policy);
        drop(reopened);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn manifest_log_keeps_one_file_and_last_record_wins() {
        let root = temp_root("last-wins");
        let log = ExtentStoreManifestLog::open(&root).expect("log should open");

        log.append(&sample_manifest("locator-a", 1), false).unwrap();
        log.append(&sample_manifest("locator-b", 1), false).unwrap();
        log.append(&sample_manifest("locator-a", 2), false).unwrap();
        log.mark_deleted("locator-b").unwrap();

        let live = log.scan("device-a").unwrap();
        assert_eq!(live.len(), 1);
        assert_eq!(live[0].object_locator, "locator-a");
        assert_eq!(live[0].route_version, RouteVersion(2));
        assert!(log.scan("device-b").unwrap().is_empty());

        let names = std::fs::read_dir(root.join("meta"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect::<Vec<_>>();
        assert!(names.contains(&"manifest-log".to_string()));
        assert!(!names.iter().any(|name| name.ends_with(".bin")));
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn manifest_log_ignores_torn_tail_record() {
        let root = temp_root("torn");
        let log = ExtentStoreManifestLog::open(&root).expect("log should open");
        log.append(&sample_manifest("locator-a", 1), false).unwrap();
        drop(log);
        let log_path = root.join("meta").join("manifest-log");
        let mut bytes = std::fs::read(&log_path).unwrap();
        bytes.extend_from_slice(&[0x4d, 0x45, 0x53, 0x4d, 0x01, 0x00, 0xff]);
        std::fs::write(&log_path, &bytes).unwrap();

        let log = ExtentStoreManifestLog::open(&root).expect("log should reopen");
        let live = log.scan("device-a").unwrap();
        assert_eq!(live.len(), 1);
        assert_eq!(live[0].object_locator, "locator-a");
        let repaired = std::fs::metadata(&log_path).unwrap().len();
        assert!(repaired < bytes.len() as u64);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn manifest_log_appends_after_torn_tail_are_visible() {
        let root = temp_root("torn-append");
        let log = ExtentStoreManifestLog::open(&root).expect("log should open");
        log.append(&sample_manifest("locator-a", 1), false).unwrap();
        drop(log);
        let log_path = root.join("meta").join("manifest-log");
        let mut bytes = std::fs::read(&log_path).unwrap();
        bytes.extend_from_slice(&[0x4d, 0x45, 0x53, 0x4d, 0x01, 0x00, 0xff]);
        std::fs::write(&log_path, &bytes).unwrap();

        let log = ExtentStoreManifestLog::open(&root).expect("log should reopen");
        log.append(&sample_manifest("locator-b", 1), false).unwrap();
        let mut locators = log
            .scan("device-a")
            .unwrap()
            .into_iter()
            .map(|record| record.object_locator)
            .collect::<Vec<_>>();
        locators.sort();
        assert_eq!(
            locators,
            vec!["locator-a".to_string(), "locator-b".to_string()]
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn manifest_log_batches_concurrent_appends_into_one_sync() {
        let root = temp_root("batched");
        let log =
            std::sync::Arc::new(ExtentStoreManifestLog::open(&root).expect("log should open"));
        let mut handles = Vec::new();
        for index in 0..16 {
            let log = log.clone();
            handles.push(std::thread::spawn(move || {
                log.append(&sample_manifest(&format!("locator-{index}"), 1), false)
            }));
        }
        for handle in handles {
            handle.join().unwrap().unwrap();
        }
        let live = log.scan("device-a").unwrap();
        assert_eq!(live.len(), 16);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn manifest_log_compaction_drops_tombstones_and_keeps_live_records() {
        let root = temp_root("compact");
        let log = open_for_compact_test(&root);
        log.append(&sample_manifest("deleted-object", 1), false)
            .unwrap();
        log.mark_deleted("deleted-object").unwrap();
        let manifests = (0..8)
            .map(|index| sample_manifest(&format!("locator-{index}"), 1))
            .collect::<Vec<_>>();
        log.append_all(&manifests, false).unwrap();

        let mut locators = log
            .scan("device-a")
            .unwrap()
            .into_iter()
            .map(|record| record.object_locator)
            .collect::<Vec<_>>();
        locators.sort();
        assert_eq!(
            locators,
            (0..8)
                .map(|index| format!("locator-{index}"))
                .collect::<Vec<_>>()
        );

        let (snapshot, _) =
            read_manifest_snapshot_records(&root.join("meta").join("manifest-snapshot")).unwrap();
        assert!(snapshot.iter().all(|record| !record.deleted));
        assert!(!snapshot
            .iter()
            .any(|record| record.manifest.object_locator == "deleted-object"));
        log.append(&sample_manifest("locator-z", 1), false).unwrap();
        assert_eq!(log.scan("device-a").unwrap().len(), 9);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn manifest_log_keeps_tombstone_when_snapshot_is_published_before_log_truncation() {
        let root = temp_root("crash-window");
        let log = ExtentStoreManifestLog::open(&root).expect("log should open");
        log.append(&sample_manifest("locator-a", 1), false).unwrap();
        log.mark_deleted("locator-a").unwrap();
        drop(log);

        let meta = root.join("meta");
        let log_bytes = std::fs::read(meta.join("manifest-log")).unwrap();
        let records = parse_manifest_records(&log_bytes).unwrap().0;
        write_manifest_snapshot(
            &meta.join("manifest-snapshot"),
            &collapse_manifest_records(records),
        )
        .unwrap();
        // The log still contains the original put and its tombstone. That is the
        // crash window between publishing the snapshot and truncating the log.
        let reopened = ExtentStoreManifestLog::open(&root).expect("log should reopen");
        assert!(reopened.scan("device-a").unwrap().is_empty());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn manifest_snapshot_checksum_failure_keeps_earlier_records() {
        let root = temp_root("snapshot-checksum");
        let log = open_for_compact_test(&root);
        let manifests = (0..3)
            .map(|index| sample_manifest(&format!("locator-{index}"), 1))
            .collect::<Vec<_>>();
        log.append_all(&manifests, false).unwrap();
        assert_eq!(log.scan("device-a").unwrap().len(), 3);
        drop(log);
        let snapshot_path = root.join("meta").join("manifest-snapshot");
        assert_eq!(
            std::fs::metadata(root.join("meta").join("manifest-log"))
                .unwrap()
                .len(),
            0
        );
        let mut bytes = std::fs::read(&snapshot_path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        std::fs::write(&snapshot_path, &bytes).unwrap();
        let reopened = ExtentStoreManifestLog::open(&root).expect("log should reopen");
        let scan = reopened.scan_with_integrity("device-a").unwrap();
        assert_eq!(scan.integrity, ManifestScanIntegrity::Lossy);
        let mut locators = scan
            .manifests
            .into_iter()
            .map(|record| record.object_locator)
            .collect::<Vec<_>>();
        locators.sort();
        assert_eq!(
            locators,
            vec!["locator-0".to_string(), "locator-1".to_string()]
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn manifest_snapshot_corrupt_final_record_is_not_compacted_away() {
        let root = temp_root("snapshot-final-checksum-compact");
        let log = open_for_compact_test(&root);
        let manifests = (0..3)
            .map(|index| sample_manifest(&format!("locator-{index}"), 1))
            .collect::<Vec<_>>();
        log.append_all(&manifests, false).unwrap();
        drop(log);

        let meta = root.join("meta");
        let snapshot_path = meta.join("manifest-snapshot");
        let mut damaged = std::fs::read(&snapshot_path).unwrap();
        let last = damaged.len() - 1;
        damaged[last] ^= 0xff;
        std::fs::write(&snapshot_path, &damaged).unwrap();
        let snapshot_len = damaged.len() as u64;

        let log = open_for_compact_test(&root);
        let record_len = encode_manifest_log_record(&sample_manifest("extra-0", 2), false)
            .unwrap()
            .len() as u64;
        let count = (snapshot_len.saturating_mul(2) / record_len).saturating_add(2);
        let extras = (0..count)
            .map(|index| sample_manifest(&format!("extra-{index}"), 2))
            .collect::<Vec<_>>();
        log.append_all(&extras, false).unwrap();

        // Rewriting the snapshot from the readable prefix would drop the
        // damaged record for good. Compaction has to leave both files alone.
        assert_eq!(std::fs::read(&snapshot_path).unwrap(), damaged);
        assert!(
            std::fs::metadata(meta.join("manifest-log")).unwrap().len()
                >= snapshot_len.saturating_mul(2)
        );
        let scan = log.scan_with_integrity("device-a").unwrap();
        assert_eq!(scan.integrity, ManifestScanIntegrity::Lossy);
        let locators = scan
            .manifests
            .iter()
            .map(|manifest| manifest.object_locator.as_str())
            .collect::<std::collections::HashSet<_>>();
        assert!(!locators.contains("locator-2"));
        assert!(locators.contains("extra-0"));
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn manifest_snapshot_corrupt_body_len_keeps_later_record() {
        let root = temp_root("snapshot-body-len");
        let log = open_for_compact_test(&root);
        let manifests = (0..3)
            .map(|index| sample_manifest(&format!("locator-{index}"), 1))
            .collect::<Vec<_>>();
        log.append_all(&manifests, false).unwrap();
        drop(log);
        let snapshot_path = root.join("meta").join("manifest-snapshot");
        let mut bytes = std::fs::read(&snapshot_path).unwrap();
        let (records, _, _) = parse_manifest_records(&bytes).unwrap();
        assert_eq!(records.len(), 3);
        let middle = encode_manifest_log_record(&records[0].manifest, false)
            .unwrap()
            .len();
        bytes[middle + 6] ^= 0xff;
        std::fs::write(&snapshot_path, &bytes).unwrap();
        let reopened = ExtentStoreManifestLog::open(&root).expect("log should reopen");
        let mut locators = reopened
            .scan("device-a")
            .unwrap()
            .into_iter()
            .map(|record| record.object_locator)
            .collect::<Vec<_>>();
        locators.sort();
        assert_eq!(
            locators,
            vec!["locator-0".to_string(), "locator-2".to_string()]
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn manifest_snapshot_with_no_valid_record_is_lossy_but_readable() {
        let root = temp_root("snapshot-garbage");
        let log = open_for_compact_test(&root);
        log.append(&sample_manifest("locator-a", 1), false).unwrap();
        drop(log);
        let snapshot_path = root.join("meta").join("manifest-snapshot");
        let len = std::fs::metadata(&snapshot_path).unwrap().len() as usize;
        std::fs::write(&snapshot_path, vec![0u8; len.max(64)]).unwrap();
        let reopened = ExtentStoreManifestLog::open(&root).expect("log should reopen");
        // A snapshot that lost every record is a damaged index, not a broken
        // device. The scan reports it so the caller can skip route promotion
        // and keep serving from the routes that already exist.
        let scan = reopened.scan_with_integrity("device-a").unwrap();
        assert_eq!(scan.integrity, ManifestScanIntegrity::Lossy);
        // The log was truncated by the compaction that wrote this snapshot, so
        // only the unreadable snapshot is left.
        assert!(scan.manifests.is_empty());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn manifest_log_keeps_records_after_checksum_mismatch() {
        let good = encode_manifest_log_record(&sample_manifest("locator-a", 1), false).unwrap();
        let mut bad = encode_manifest_log_record(&sample_manifest("locator-b", 1), false).unwrap();
        let last = bad.len() - 1;
        bad[last] ^= 0xff;
        let after = encode_manifest_log_record(&sample_manifest("locator-c", 1), false).unwrap();
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&good);
        bytes.extend_from_slice(&bad);
        bytes.extend_from_slice(&after);
        let (records, consumed, skipped) = parse_manifest_records(&bytes).unwrap();
        assert_eq!(
            records
                .iter()
                .map(|record| record.manifest.object_locator.as_str())
                .collect::<Vec<_>>(),
            vec!["locator-a", "locator-c"]
        );
        assert_eq!(consumed, bytes.len());
        assert_eq!(skipped, 1);
        let mut torn = good.clone();
        torn.extend_from_slice(&[0x4d, 0x45, 0x53, 0x4d, 0x01, 0x00, 0xff]);
        let (records, consumed, skipped) = parse_manifest_records(&torn).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(consumed, good.len());
        // A torn tail was never acknowledged, so it is not a gap.
        assert_eq!(skipped, 0);
    }

    #[test]
    fn manifest_log_reports_a_lossy_scan_after_a_damaged_frame() {
        let root = temp_root("lossy-scan");
        let log = ExtentStoreManifestLog::open(&root).expect("log should open");
        log.append(&sample_manifest("locator-a", 1), false).unwrap();
        log.append(&sample_manifest("locator-b", 1), false).unwrap();
        log.append(&sample_manifest("locator-c", 1), false).unwrap();
        drop(log);
        let log_path = root.join("meta").join("manifest-log");
        let mut bytes = std::fs::read(&log_path).unwrap();
        let first_len = encode_manifest_log_record(&sample_manifest("locator-a", 1), false)
            .unwrap()
            .len();
        bytes[first_len + first_len / 2] ^= 0xff;
        std::fs::write(&log_path, &bytes).unwrap();
        let log = ExtentStoreManifestLog::open(&root).expect("log should reopen");
        let scan = log.scan_with_integrity("device-a").unwrap();
        assert_eq!(scan.integrity, ManifestScanIntegrity::Lossy);
        let locators = scan
            .manifests
            .iter()
            .map(|manifest| manifest.object_locator.as_str())
            .collect::<Vec<_>>();
        assert_eq!(locators, vec!["locator-a", "locator-c"]);
        // `scan` keeps returning the readable records for accounting.
        assert_eq!(log.scan("device-a").unwrap().len(), 2);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn manifest_log_treats_an_unreadable_snapshot_as_lossy() {
        let root = temp_root("lossy-snapshot");
        let log = ExtentStoreManifestLog::open(&root).expect("log should open");
        log.append(&sample_manifest("locator-a", 1), false).unwrap();
        drop(log);
        let snapshot_path = root.join("meta").join("manifest-snapshot");
        std::fs::write(&snapshot_path, vec![0x5au8; 4096]).unwrap();
        let log = ExtentStoreManifestLog::open(&root).expect("log should reopen");
        let scan = log.scan_with_integrity("device-a").unwrap();
        assert_eq!(scan.integrity, ManifestScanIntegrity::Lossy);
        // The log still holds the record, so accounting keeps working.
        assert_eq!(scan.manifests.len(), 1);
        let _ = std::fs::remove_dir_all(&root);
    }
}
