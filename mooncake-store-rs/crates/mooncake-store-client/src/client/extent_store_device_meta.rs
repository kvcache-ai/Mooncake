const EXTENT_STORE_DEVICE_META_VERSION: u32 = 1;

#[derive(Clone, Debug, Deserialize, Serialize)]
struct ExtentStoreDeviceMeta {
    version: u32,
    epoch: u64,
    segments: Vec<ExtentStoreDeviceSegmentMeta>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct ExtentStoreDeviceSegmentMeta {
    segment_id: u64,
    state: ExtentStoreDeviceSegmentState,
    epoch: u64,
    live_bytes: u64,
    dead_bytes: u64,
    #[serde(default)]
    sealed_at_ms: Option<u64>,
    #[serde(default)]
    last_verified_at_ms: Option<u64>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum ExtentStoreDeviceSegmentState {
    Active,
    Sealed,
}

enum ExtentStoreDeviceMetaLoad {
    Missing,
    Corrupt(String),
}

fn extent_store_device_meta_path(root: &ExtentStorePath) -> ExtentStorePathBuf {
    root.join("meta").join("device.json")
}

fn extent_store_segment_epoch_dir(root: &ExtentStorePath) -> ExtentStorePathBuf {
    root.join("meta").join("segment-epoch")
}

fn extent_store_segment_epoch_path(root: &ExtentStorePath, segment_id: u64) -> ExtentStorePathBuf {
    extent_store_segment_epoch_dir(root).join(format!("{segment_id:016x}"))
}

fn extent_store_unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

/// Loads the inventory and stamps seal times. A missing or damaged file is rebuilt
/// from the segments already opened by recovery. Epoch comes from the file and the
/// per-segment sidecars, and is never incremented here.
fn install_extent_store_device_meta(root: &ExtentStorePath, inner: &mut ExtentStoreEngineInner) {
    let loaded = match read_extent_store_device_meta(root) {
        Ok(meta) => Some(meta),
        Err(ExtentStoreDeviceMetaLoad::Missing) => None,
        Err(ExtentStoreDeviceMetaLoad::Corrupt(error)) => {
            warn!(
                %error,
                "extent store device metadata is unreadable, rebuilding it from segments"
            );
            None
        }
    };
    let sidecar_epoch = max_extent_store_segment_epoch(root);
    let file_epoch = loaded.as_ref().map(|meta| meta.epoch).unwrap_or(0);
    inner.device_epoch = file_epoch.max(sidecar_epoch);
    let now = extent_store_unix_time_ms();
    let active_segment_id = inner.active_segment_id;
    for (segment_id, segment) in &mut inner.segments {
        if *segment_id == active_segment_id {
            segment.sealed_at_ms = None;
            continue;
        }
        let previous = loaded.as_ref().and_then(|meta| {
            meta.segments
                .iter()
                .find(|record| record.segment_id == *segment_id)
        });
        segment.sealed_at_ms = match previous {
            Some(record)
                if record.state == ExtentStoreDeviceSegmentState::Sealed
                    && record.sealed_at_ms.is_some() =>
            {
                record.sealed_at_ms
            }
            _ => Some(now),
        };
    }
    persist_extent_store_device_meta_best_effort(root, inner);
}

fn persist_extent_store_device_meta_best_effort(
    root: &ExtentStorePath,
    inner: &ExtentStoreEngineInner,
) {
    if let Err(error) = persist_extent_store_device_meta(root, inner) {
        warn!(
            %error,
            "extent store device metadata was not persisted"
        );
    }
}

fn persist_extent_store_device_meta(
    root: &ExtentStorePath,
    inner: &ExtentStoreEngineInner,
) -> Result<()> {
    let meta_dir = root.join("meta");
    std::fs::create_dir_all(&meta_dir).map_err(|error| {
        StoreError::Transport(format!(
            "failed to create extent store metadata directory {}: {error}",
            meta_dir.display()
        ))
    })?;
    for (segment_id, _) in &inner.segments {
        ensure_extent_store_segment_epoch(root, *segment_id, inner.device_epoch)?;
    }
    let segments = inner
        .segments
        .iter()
        .map(|(segment_id, segment)| {
            let state = if *segment_id == inner.active_segment_id {
                ExtentStoreDeviceSegmentState::Active
            } else {
                ExtentStoreDeviceSegmentState::Sealed
            };
            ExtentStoreDeviceSegmentMeta {
                segment_id: *segment_id,
                state,
                epoch: read_extent_store_segment_epoch(root, *segment_id)
                    .unwrap_or(inner.device_epoch),
                live_bytes: segment.live_bytes,
                dead_bytes: segment.dead_bytes,
                sealed_at_ms: segment.sealed_at_ms,
                // No reconciliation pass exists yet, so a segment cannot be marked covered.
                last_verified_at_ms: None,
            }
        })
        .collect::<Vec<_>>();
    let meta = ExtentStoreDeviceMeta {
        version: EXTENT_STORE_DEVICE_META_VERSION,
        epoch: inner.device_epoch,
        segments,
    };
    let bytes = serde_json::to_vec_pretty(&meta).map_err(|error| {
        StoreError::Transport(format!("failed to encode extent store device metadata: {error}"))
    })?;
    let path = extent_store_device_meta_path(root);
    let temp_path = path.with_extension("json.tmp");
    {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&temp_path)
            .map_err(|error| {
                StoreError::Transport(format!(
                    "failed to create extent store device metadata {}: {error}",
                    temp_path.display()
                ))
            })?;
        use std::io::Write;
        file.write_all(&bytes).map_err(|error| {
            StoreError::Transport(format!(
                "failed to write extent store device metadata {}: {error}",
                temp_path.display()
            ))
        })?;
        file.write_all(b"\n").map_err(|error| {
            StoreError::Transport(format!(
                "failed to write extent store device metadata {}: {error}",
                temp_path.display()
            ))
        })?;
        file.sync_all().map_err(|error| {
            StoreError::Transport(format!(
                "failed to sync extent store device metadata {}: {error}",
                temp_path.display()
            ))
        })?;
    }
    std::fs::rename(&temp_path, &path).map_err(|error| {
        StoreError::Transport(format!(
            "failed to publish extent store device metadata {}: {error}",
            path.display()
        ))
    })?;
    sync_extent_store_directory(&meta_dir)?;
    Ok(())
}

fn read_extent_store_device_meta(
    root: &ExtentStorePath,
) -> std::result::Result<ExtentStoreDeviceMeta, ExtentStoreDeviceMetaLoad> {
    let path = extent_store_device_meta_path(root);
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Err(ExtentStoreDeviceMetaLoad::Missing);
        }
        Err(error) => {
            return Err(ExtentStoreDeviceMetaLoad::Corrupt(format!(
                "failed to read {}: {error}",
                path.display()
            )));
        }
    };
    let meta = serde_json::from_slice::<ExtentStoreDeviceMeta>(&bytes).map_err(|error| {
        ExtentStoreDeviceMetaLoad::Corrupt(format!("failed to parse {}: {error}", path.display()))
    })?;
    if meta.version != EXTENT_STORE_DEVICE_META_VERSION {
        return Err(ExtentStoreDeviceMetaLoad::Corrupt(format!(
            "extent store device metadata {} has version {}, expected {EXTENT_STORE_DEVICE_META_VERSION}",
            path.display(),
            meta.version
        )));
    }
    Ok(meta)
}

fn max_extent_store_segment_epoch(root: &ExtentStorePath) -> u64 {
    let directory = extent_store_segment_epoch_dir(root);
    let entries = match std::fs::read_dir(&directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return 0,
        Err(error) => {
            warn!(
                path = %directory.display(),
                %error,
                "extent store segment epoch directory is unreadable"
            );
            return 0;
        }
    };
    let mut max_epoch = 0u64;
    for entry in entries {
        let Ok(entry) = entry else {
            continue;
        };
        let path = entry.path();
        let Some(stem) = path.file_stem().and_then(|stem| stem.to_str()) else {
            continue;
        };
        let Ok(segment_id) = u64::from_str_radix(stem, 16) else {
            continue;
        };
        if let Some(epoch) = read_extent_store_segment_epoch(root, segment_id) {
            max_epoch = max_epoch.max(epoch);
        }
    }
    max_epoch
}

fn read_extent_store_segment_epoch(root: &ExtentStorePath, segment_id: u64) -> Option<u64> {
    let path = extent_store_segment_epoch_path(root, segment_id);
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return None,
        Err(error) => {
            warn!(
                path = %path.display(),
                %error,
                "extent store segment epoch is unreadable"
            );
            return None;
        }
    };
    match std::str::from_utf8(&bytes).ok()?.trim().parse::<u64>() {
        Ok(epoch) => Some(epoch),
        Err(error) => {
            warn!(
                path = %path.display(),
                %error,
                "extent store segment epoch is unreadable"
            );
            None
        }
    }
}

fn ensure_extent_store_segment_epoch(
    root: &ExtentStorePath,
    segment_id: u64,
    epoch: u64,
) -> Result<()> {
    if read_extent_store_segment_epoch(root, segment_id).is_some() {
        return Ok(());
    }
    let directory = extent_store_segment_epoch_dir(root);
    std::fs::create_dir_all(&directory).map_err(|error| {
        StoreError::Transport(format!(
            "failed to create extent store segment epoch directory {}: {error}",
            directory.display()
        ))
    })?;
    let path = extent_store_segment_epoch_path(root, segment_id);
    let temp_path = path.with_extension("tmp");
    {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&temp_path)
            .map_err(|error| {
                StoreError::Transport(format!(
                    "failed to create extent store segment epoch {}: {error}",
                    temp_path.display()
                ))
            })?;
        use std::io::Write;
        writeln!(file, "{epoch}").map_err(|error| {
            StoreError::Transport(format!(
                "failed to write extent store segment epoch {}: {error}",
                temp_path.display()
            ))
        })?;
        file.sync_all().map_err(|error| {
            StoreError::Transport(format!(
                "failed to sync extent store segment epoch {}: {error}",
                temp_path.display()
            ))
        })?;
    }
    std::fs::rename(&temp_path, &path).map_err(|error| {
        StoreError::Transport(format!(
            "failed to publish extent store segment epoch {}: {error}",
            path.display()
        ))
    })?;
    sync_extent_store_directory(&directory)?;
    Ok(())
}

fn sync_extent_store_directory(path: &ExtentStorePath) -> Result<()> {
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

fn note_extent_store_segment_sealed(inner: &mut ExtentStoreEngineInner, segment_id: u64) {
    let Some(segment) = inner.segments.get_mut(&segment_id) else {
        return;
    };
    if segment.sealed_at_ms.is_none() {
        segment.sealed_at_ms = Some(extent_store_unix_time_ms());
    }
}
