//! Immutable private tool result storage for the JSONL backend (`PROTO-API-16`, `STR-API-02`).
//!
//! Layout under the leased session directory:
//!
//! ```text
//! <session_dir>/
//! └── private-results/
//!     ├── manifest.json          # atomic insertion-order manifest with integrity metadata
//!     └── objects/
//!         └── <sha256(id)>.json  # immutable PrivateToolResult object
//! ```
//!
//! Objects are written before the manifest that references them, so readers only observe
//! committed entries. The manifest carries each object's digest, byte size and owner metadata;
//! lookups read the manifest plus only the targeted object. Orphaned object files are removed
//! during insertion under the same exclusive session lease. Corruption and symlinked paths are
//! rejected as errors and never repaired.

use super::{sync_append_transaction_parent_directory_sync, temporary_path};
use crate::common::data_error;
use crate::id;
use rcode_core::{CoreError, CoreResult};
use rcode_protocol::{
    AgentId, PrivateToolResult, PRIVATE_RESULTS_MAX_BYTES, PRIVATE_RESULT_MAX_BYTES,
};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU8, Ordering};

const PRIVATE_RESULTS_DIR: &str = "private-results";
const PRIVATE_RESULTS_OBJECTS_DIR: &str = "objects";
const PRIVATE_RESULTS_MANIFEST: &str = "manifest.json";
const MANIFEST_VERSION: u32 = 1;
const OBJECT_VERSION: u32 = 1;
const MAX_MANIFEST_BYTES: usize = 16 * 1024 * 1024;
const MAX_SAFE_ID_BYTES: usize = 256;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct PrivateResultManifestV1 {
    version: u32,
    entries: Vec<PrivateResultManifestEntry>,
}

impl Default for PrivateResultManifestV1 {
    fn default() -> Self {
        Self { version: MANIFEST_VERSION, entries: Vec::new() }
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct PrivateResultManifestEntry {
    id: String,
    agent_id: AgentId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    execution_id: Option<String>,
    sha256: [u8; 32],
    object_bytes: u64,
    text_bytes: u64,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct PrivateResultObjectV1 {
    version: u32,
    result: PrivateToolResult,
}

#[derive(serde::Serialize)]
struct PrivateResultObjectRef<'a> {
    version: u32,
    result: &'a PrivateToolResult,
}

pub(super) fn validate_put_result(result: &PrivateToolResult) -> CoreResult<()> {
    result.validate()?;
    if !is_safe_private_result_id(&result.id) {
        return Err(data_error("invalid private result id"));
    }
    id::validate_agent_id(&result.agent_id)?;
    if result.text.len() > PRIVATE_RESULT_MAX_BYTES {
        return Err(limit_error("private result text bytes", PRIVATE_RESULT_MAX_BYTES));
    }
    Ok(())
}

pub(super) fn validate_lookup_id(id: &str) -> CoreResult<()> {
    if is_safe_private_result_id(id) {
        Ok(())
    } else {
        Err(data_error("invalid private result id"))
    }
}

fn is_safe_private_result_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= MAX_SAFE_ID_BYTES
        && id != "."
        && id != ".."
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

fn limit_error(resource: &str, limit: usize) -> CoreError {
    CoreError::LimitExceeded {
        resource: resource.to_string(),
        limit,
    }
}

fn max_object_bytes() -> usize {
    PRIVATE_RESULT_MAX_BYTES
        .saturating_mul(6)
        .saturating_add(1024 * 1024)
}

fn private_results_dir(session_dir: &Path) -> PathBuf {
    session_dir.join(PRIVATE_RESULTS_DIR)
}

fn objects_dir(private_dir: &Path) -> PathBuf {
    private_dir.join(PRIVATE_RESULTS_OBJECTS_DIR)
}

fn manifest_path(private_dir: &Path) -> PathBuf {
    private_dir.join(PRIVATE_RESULTS_MANIFEST)
}

fn object_path(objects_dir: &Path, id: &str) -> PathBuf {
    objects_dir.join(object_file_name(id))
}

fn object_file_name(id: &str) -> String {
    let digest = Sha256::digest(id.as_bytes());
    format!("{}.json", hex(digest.as_slice()))
}

fn hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        encoded.push(HEX[(byte >> 4) as usize] as char);
        encoded.push(HEX[(byte & 0x0f) as usize] as char);
    }
    encoded
}

/// Returns `Ok(true)` for an existing real directory, `Ok(false)` when absent, and an error
/// for symlinks or other file types so private paths can never escape the session tree.
fn require_real_dir(path: &Path, label: &str) -> CoreResult<bool> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_dir() => Ok(true),
        Ok(_) => Err(data_error(format!("{label} is not a real directory"))),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn require_existing_real_dir(path: &Path, label: &str) -> CoreResult<()> {
    if require_real_dir(path, label)? {
        Ok(())
    } else {
        Err(data_error(format!("{label} is missing")))
    }
}

fn create_real_dir(path: &Path, label: &str) -> CoreResult<()> {
    match std::fs::create_dir(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {
            require_existing_real_dir(path, label)
        }
        Err(error) => Err(error.into()),
    }
}

/// Reads a regular file without following a final symlink and without allocating past `limit`.
fn read_regular_file_limited_sync(
    path: &Path,
    limit: usize,
    label: &str,
) -> CoreResult<Option<Vec<u8>>> {
    let metadata = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if !metadata.file_type().is_file() {
        return Err(data_error(format!("{label} is not a regular file")));
    }
    let limit_u64 = u64::try_from(limit).unwrap_or(u64::MAX);
    if metadata.len() > limit_u64 {
        return Err(data_error(format!("{label} exceeds its size limit")));
    }
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let size = file.metadata()?.len();
    if size > limit_u64 {
        return Err(data_error(format!("{label} exceeds its size limit")));
    }
    let capacity = usize::try_from(size).unwrap_or(limit);
    let mut encoded = Vec::with_capacity(capacity.min(limit));
    let mut reader = file.take(limit_u64.saturating_add(1));
    reader.read_to_end(&mut encoded)?;
    if encoded.len() > limit {
        return Err(data_error(format!("{label} exceeds its size limit")));
    }
    Ok(Some(encoded))
}

fn decode_manifest(encoded: &[u8]) -> CoreResult<PrivateResultManifestV1> {
    let manifest: PrivateResultManifestV1 = serde_json::from_slice(encoded)
        .map_err(|_| data_error("private results manifest is corrupt"))?;
    if manifest.version != MANIFEST_VERSION {
        return Err(data_error("private results manifest version is unsupported"));
    }
    let mut seen = HashSet::new();
    let mut total = 0u64;
    for entry in &manifest.entries {
        if !is_safe_private_result_id(&entry.id)
            || id::validate_agent_id(&entry.agent_id).is_err()
        {
            return Err(data_error("private results manifest contains an invalid entry"));
        }
        if !seen.insert(entry.id.as_str()) {
            return Err(data_error("private results manifest contains a duplicate id"));
        }
        if entry
            .execution_id
            .as_deref()
            .is_some_and(|execution_id| execution_id.trim().is_empty())
        {
            return Err(data_error(
                "private results manifest contains an invalid execution id",
            ));
        }
        if entry.object_bytes == 0 || entry.object_bytes > max_object_bytes() as u64 {
            return Err(data_error("private results manifest object size is invalid"));
        }
        if entry.text_bytes > PRIVATE_RESULT_MAX_BYTES as u64 {
            return Err(data_error("private results manifest text size is invalid"));
        }
        total = total
            .checked_add(entry.text_bytes)
            .ok_or_else(|| data_error("private results manifest size overflow"))?;
        if total > PRIVATE_RESULTS_MAX_BYTES as u64 {
            return Err(data_error(
                "private results manifest exceeds the session byte limit",
            ));
        }
    }
    Ok(manifest)
}

fn validate_session_paths_sync(session_root: &Path, session_dir: &Path) -> CoreResult<()> {
    require_existing_real_dir(session_root, "session root")?;
    if session_dir != session_root {
        require_existing_real_dir(session_dir, "session directory")?;
    }
    Ok(())
}

fn load_manifest_sync(
    session_dir: &Path,
) -> CoreResult<(PathBuf, Option<PrivateResultManifestV1>)> {
    require_existing_real_dir(session_dir, "session directory")?;
    let private_dir = private_results_dir(session_dir);
    if !require_real_dir(&private_dir, "private results directory")? {
        return Ok((private_dir, None));
    }
    let manifest = match read_regular_file_limited_sync(
        &manifest_path(&private_dir),
        MAX_MANIFEST_BYTES,
        "private results manifest",
    )? {
        Some(encoded) => Some(decode_manifest(&encoded)?),
        None => None,
    };
    Ok((private_dir, manifest))
}

fn verify_object(
    encoded: &[u8],
    entry: &PrivateResultManifestEntry,
) -> CoreResult<PrivateToolResult> {
    if u64::try_from(encoded.len()).ok() != Some(entry.object_bytes) {
        return Err(data_error("private results object size mismatch"));
    }
    let digest: [u8; 32] = Sha256::digest(encoded).into();
    if digest != entry.sha256 {
        return Err(data_error("private results object integrity check failed"));
    }
    let object: PrivateResultObjectV1 = serde_json::from_slice(encoded)
        .map_err(|_| data_error("private results object is corrupt"))?;
    if object.version != OBJECT_VERSION {
        return Err(data_error("private results object version is unsupported"));
    }
    object.result.validate()?;
    if object.result.id != entry.id
        || object.result.agent_id != entry.agent_id
        || object.result.execution_id != entry.execution_id
        || u64::try_from(object.result.text.len()).ok() != Some(entry.text_bytes)
    {
        return Err(data_error("private results object metadata mismatch"));
    }
    Ok(object.result)
}

pub(super) fn get_private_result_sync(
    session_root: &Path,
    session_dir: &Path,
    id: &str,
) -> CoreResult<Option<PrivateToolResult>> {
    validate_session_paths_sync(session_root, session_dir)?;
    let (private_dir, manifest) = load_manifest_sync(session_dir)?;
    let Some(manifest) = manifest else {
        return Ok(None);
    };
    let Some(entry) = manifest
        .entries
        .iter()
        .find(|entry| entry.id.as_str() == id)
    else {
        return Ok(None);
    };
    let objects = objects_dir(&private_dir);
    require_existing_real_dir(&objects, "private results objects directory")?;
    let path = object_path(&objects, &entry.id);
    let encoded = match read_regular_file_limited_sync(
        &path,
        max_object_bytes(),
        "private results object",
    )? {
        Some(encoded) => encoded,
        None => return Err(data_error("private results object is missing")),
    };
    verify_object(&encoded, entry).map(Some)
}

fn collect_object_orphans_sync(
    objects: &Path,
    referenced: &HashSet<String>,
) -> CoreResult<Vec<PathBuf>> {
    let entries = std::fs::read_dir(objects)?;
    let mut orphans = Vec::new();
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            return Err(data_error("private results object path is invalid"));
        };
        if referenced.contains(name) {
            continue;
        }
        let path = entry.path();
        let metadata = std::fs::symlink_metadata(&path)?;
        if !metadata.file_type().is_file() {
            return Err(data_error("private results object path is invalid"));
        }
        orphans.push(path);
    }
    Ok(orphans)
}

fn collect_private_dir_orphans_sync(private_dir: &Path) -> CoreResult<Vec<PathBuf>> {
    let entries = std::fs::read_dir(private_dir)?;
    let mut orphans = Vec::new();
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            return Err(data_error("private results path is invalid"));
        };
        if name == PRIVATE_RESULTS_MANIFEST || name == PRIVATE_RESULTS_OBJECTS_DIR {
            continue;
        }
        let path = entry.path();
        let metadata = std::fs::symlink_metadata(&path)?;
        if !metadata.file_type().is_file() {
            return Err(data_error("private results path is invalid"));
        }
        orphans.push(path);
    }
    Ok(orphans)
}

type DirectorySync<'a> = &'a dyn Fn(&Path) -> std::io::Result<()>;

enum ManifestWriteOutcome {
    Durable,
    CommittedDurabilityFailure(std::io::Error),
}

/// Establishes durability of the currently visible manifest and object directory before any
/// orphan cleanup can delete payloads that a previously uncertain rename might still reference.
fn sync_existing_collection_sync(
    private_dir: &Path,
    objects: &Path,
    sync_parent_directory: DirectorySync<'_>,
) -> CoreResult<()> {
    if require_real_dir(objects, "private results objects directory")? {
        sync_parent_directory(&object_path(objects, "probe")).map_err(|error| {
            data_error(format!("private results objects directory sync failed: {error}"))
        })?;
    }
    if require_real_dir(private_dir, "private results directory")? {
        sync_parent_directory(&manifest_path(private_dir)).map_err(|error| {
            data_error(format!("private results directory sync failed: {error}"))
        })?;
        // Persist the private-results directory entry inside the owning session directory.
        sync_parent_directory(private_dir).map_err(|error| {
            data_error(format!("private results parent directory sync failed: {error}"))
        })?;
    }
    Ok(())
}

fn create_unique_temp_file(target: &Path) -> CoreResult<(PathBuf, std::fs::File)> {
    loop {
        let temporary = temporary_path(target);
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)
        {
            Ok(file) => return Ok((temporary, file)),
            Err(error) if error.kind() == ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error.into()),
        }
    }
}

fn write_object_sync(
    objects: &Path,
    id: &str,
    encoded: &[u8],
    fsync: bool,
    state: &AtomicU8,
    sync_parent_directory: DirectorySync<'_>,
) -> CoreResult<PathBuf> {
    if state.load(Ordering::Acquire) == 2 {
        return Err(CoreError::Cancelled);
    }
    let target = object_path(objects, id);
    let (temporary, mut file) = create_unique_temp_file(&target)?;
    let staged = (|| -> CoreResult<()> {
        file.write_all(encoded)?;
        file.flush()?;
        if fsync {
            file.sync_all()?;
        }
        Ok(())
    })();
    drop(file);
    if let Err(error) = staged {
        let _ = std::fs::remove_file(&temporary);
        return Err(error);
    }
    if state.load(Ordering::Acquire) == 2 {
        let _ = std::fs::remove_file(&temporary);
        return Err(CoreError::Cancelled);
    }
    if let Err(error) = std::fs::rename(&temporary, &target) {
        let _ = std::fs::remove_file(&temporary);
        return Err(error.into());
    }
    if fsync && sync_parent_directory(&target).is_err() {
        let _ = std::fs::remove_file(&target);
        return Err(data_error("private results object directory sync failed"));
    }
    Ok(target)
}

fn write_manifest_sync(
    private_dir: &Path,
    encoded: &[u8],
    fsync: bool,
    state: &AtomicU8,
    sync_parent_directory: DirectorySync<'_>,
) -> CoreResult<ManifestWriteOutcome> {
    if state.load(Ordering::Acquire) == 2 {
        return Err(CoreError::Cancelled);
    }
    let target = manifest_path(private_dir);
    let (temporary, mut file) = create_unique_temp_file(&target)?;
    let staged = (|| -> CoreResult<()> {
        file.write_all(encoded)?;
        file.flush()?;
        if fsync {
            file.sync_all()?;
        }
        Ok(())
    })();
    drop(file);
    if let Err(error) = staged {
        let _ = std::fs::remove_file(&temporary);
        return Err(error);
    }
    if state
        .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        let _ = std::fs::remove_file(&temporary);
        return Err(CoreError::Cancelled);
    }
    if let Err(error) = std::fs::rename(&temporary, &target) {
        let _ = std::fs::remove_file(&temporary);
        return Err(error.into());
    }
    if fsync {
        if let Err(error) = sync_parent_directory(&target) {
            return Ok(ManifestWriteOutcome::CommittedDurabilityFailure(error));
        }
    }
    Ok(ManifestWriteOutcome::Durable)
}

pub(super) fn put_private_result_sync(
    session_root: &Path,
    session_dir: &Path,
    result: &PrivateToolResult,
    fsync: bool,
    state: &AtomicU8,
) -> CoreResult<bool> {
    let sync_parent_directory: fn(&Path) -> std::io::Result<()> =
        sync_append_transaction_parent_directory_sync;
    put_private_result_inner(
        session_root,
        session_dir,
        result,
        fsync,
        state,
        &sync_parent_directory,
    )
}

fn put_private_result_inner(
    session_root: &Path,
    session_dir: &Path,
    result: &PrivateToolResult,
    fsync: bool,
    state: &AtomicU8,
    sync_parent_directory: DirectorySync<'_>,
) -> CoreResult<bool> {
    if state.load(Ordering::Acquire) == 2 {
        return Err(CoreError::Cancelled);
    }
    validate_session_paths_sync(session_root, session_dir)?;
    let (private_dir, manifest) = load_manifest_sync(session_dir)?;
    let mut manifest = manifest.unwrap_or_default();
    if manifest.entries.iter().any(|entry| entry.id == result.id) {
        return Ok(false);
    }
    let encoded = serde_json::to_vec(&PrivateResultObjectRef {
        version: OBJECT_VERSION,
        result,
    })
    .map_err(|_| data_error("failed to encode private results object"))?;
    if encoded.len() > max_object_bytes() {
        return Err(data_error("private results object exceeds its size limit"));
    }
    let text_bytes = u64::try_from(result.text.len())
        .map_err(|_| data_error("private results text size overflow"))?;
    if text_bytes > PRIVATE_RESULT_MAX_BYTES as u64 {
        return Err(limit_error(
            "private result text bytes",
            PRIVATE_RESULT_MAX_BYTES,
        ));
    }

    let objects = objects_dir(&private_dir);
    let mut private_orphans = Vec::new();
    if require_real_dir(&private_dir, "private results directory")? {
        private_orphans = collect_private_dir_orphans_sync(&private_dir)?;
    }
    let mut object_orphans = Vec::new();
    if require_real_dir(&objects, "private results objects directory")? {
        let referenced = manifest
            .entries
            .iter()
            .map(|entry| object_file_name(&entry.id))
            .collect::<HashSet<_>>();
        object_orphans = collect_object_orphans_sync(&objects, &referenced)?;
    }
    if !object_orphans.is_empty() {
        // Reclaiming payloads needs a successful durability barrier for the currently visible
        // manifest and objects, regardless of the current fsync setting: an earlier durable
        // opt-out must not outlive an uncertain fsync=true publication.
        sync_existing_collection_sync(&private_dir, &objects, sync_parent_directory)?;
    }
    create_real_dir(&private_dir, "private results directory")?;
    create_real_dir(&objects, "private results objects directory")?;
    for path in private_orphans.into_iter().chain(object_orphans) {
        std::fs::remove_file(&path)?;
    }

    let mut total = manifest
        .entries
        .iter()
        .try_fold(0u64, |total, entry| total.checked_add(entry.text_bytes))
        .ok_or_else(|| data_error("private results manifest size overflow"))?;
    total = total
        .checked_add(text_bytes)
        .ok_or_else(|| data_error("private results manifest size overflow"))?;
    let max_total = PRIVATE_RESULTS_MAX_BYTES as u64;
    let mut evicted = Vec::new();
    while total > max_total {
        if manifest.entries.is_empty() {
            return Err(limit_error(
                "private results session bytes",
                PRIVATE_RESULTS_MAX_BYTES,
            ));
        }
        let oldest = manifest.entries.remove(0);
        total -= oldest.text_bytes;
        evicted.push(oldest);
    }
    let durable_publication = fsync || !evicted.is_empty();

    let sha256: [u8; 32] = Sha256::digest(&encoded).into();
    let object_bytes = u64::try_from(encoded.len())
        .map_err(|_| data_error("private results object size overflow"))?;
    let written_object = write_object_sync(
        &objects,
        &result.id,
        &encoded,
        durable_publication,
        state,
        sync_parent_directory,
    )?;
    manifest.entries.push(PrivateResultManifestEntry {
        id: result.id.clone(),
        agent_id: result.agent_id.clone(),
        execution_id: result.execution_id.clone(),
        sha256,
        object_bytes,
        text_bytes,
    });
    let manifest_encoded = match serde_json::to_vec(&manifest) {
        Ok(encoded) => encoded,
        Err(_) => {
            let _ = std::fs::remove_file(&written_object);
            return Err(data_error("failed to encode private results manifest"));
        }
    };
    if manifest_encoded.len() > MAX_MANIFEST_BYTES {
        let _ = std::fs::remove_file(&written_object);
        return Err(data_error("private results manifest exceeds its size limit"));
    }
    match write_manifest_sync(
        &private_dir,
        &manifest_encoded,
        durable_publication,
        state,
        sync_parent_directory,
    ) {
        Ok(ManifestWriteOutcome::Durable) => {
            if durable_publication {
                // The private-results directory itself may be newly created, or left by an
                // earlier attempt whose parent sync failed or ran with fsync disabled.
                if let Err(error) = sync_parent_directory(&private_dir) {
                    return Err(data_error(format!(
                        "private results committed; parent directory sync failed: {error}"
                    )));
                }
            }
        }
        Ok(ManifestWriteOutcome::CommittedDurabilityFailure(error)) => {
            // The new manifest is visible but may not survive a crash. Keep both the new object
            // and the evicted objects so either manifest generation stays readable.
            return Err(data_error(format!(
                "private results committed; manifest directory sync failed: {error}"
            )));
        }
        Err(error) => {
            let _ = std::fs::remove_file(&written_object);
            return Err(error);
        }
    }
    for entry in evicted {
        let path = object_path(&objects, &entry.id);
        match std::fs::remove_file(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => {
                return Err(data_error(format!(
                    "private results committed; eviction cleanup failed: {error}"
                )))
            }
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::jsonl::JsonlSessionStore;
    use crate::runtime::StoreRuntime;
    use crate::{SessionStoreConfig, StoreBackend};
    use rcode_protocol::{DialogMessage, SessionId, SessionMeta};
    use std::collections::BTreeMap;
    use std::sync::Arc;

    const ID_ONE: &str = "amber-coral-finch";
    const ID_TWO: &str = "blue-otter-pine";
    const ID_MISSING: &str = "red-heron-lake";

    fn session_meta(session: &SessionId) -> SessionMeta {
        SessionMeta {
            session_id: session.clone(),
            title: None,
            created_at_ms: 0,
            directory: None,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: Default::default(),
        }
    }

    async fn open_store(temp: &Path) -> Arc<JsonlSessionStore> {
        let config = SessionStoreConfig {
            backend: StoreBackend::Jsonl,
            data_dir: Some(temp.to_path_buf()),
            fsync_on_append: false,
        };
        let runtime = Arc::new(
            StoreRuntime::new(
                &config,
                Arc::new(rcode_core::ConfigResolutionContext::new(None)),
                None,
            )
            .unwrap(),
        );
        Arc::new(JsonlSessionStore::open(runtime).await.unwrap())
    }

    async fn create_session(store: &Arc<JsonlSessionStore>, session: &SessionId) {
        store.create_session(session_meta(session)).await.unwrap();
    }

    fn result(id: &str, text: &str) -> PrivateToolResult {
        PrivateToolResult {
            id: id.to_string(),
            agent_id: AgentId::new("agent-1"),
            execution_id: Some("exec-1".to_string()),
            tool: "shell".to_string(),
            text: text.to_string(),
            complete: true,
        }
    }

    fn session_private_dir(store: &JsonlSessionStore, session: &SessionId) -> PathBuf {
        private_results_dir(&store.layout.session_dir(session))
    }

    fn seed_full_manifest(private: &Path) -> PathBuf {
        let objects = objects_dir(private);
        std::fs::create_dir_all(&objects).unwrap();
        let full_entries = PRIVATE_RESULTS_MAX_BYTES / PRIVATE_RESULT_MAX_BYTES;
        let entry_text_bytes = u64::try_from(PRIVATE_RESULT_MAX_BYTES).unwrap();
        let mut entries = Vec::new();
        for index in 0..full_entries {
            let id = format!("old-{index}");
            std::fs::write(object_path(&objects, &id), b"x").unwrap();
            entries.push(PrivateResultManifestEntry {
                id,
                agent_id: AgentId::new("agent-1"),
                execution_id: None,
                sha256: [0u8; 32],
                object_bytes: 1,
                text_bytes: entry_text_bytes,
            });
        }
        let manifest = PrivateResultManifestV1 { version: MANIFEST_VERSION, entries };
        std::fs::write(
            manifest_path(private),
            serde_json::to_vec(&manifest).unwrap(),
        )
        .unwrap();
        objects
    }

    #[tokio::test]
    async fn private_result_round_trips_across_reopen_and_rejects_collision() {
        let temp = tempfile::tempdir().unwrap();
        let session = SessionId::new("private-reopen");
        let store = open_store(temp.path()).await;
        create_session(&store, &session).await;

        let first = result(ID_ONE, "first payload");
        let mut second = result(ID_TWO, "second payload");
        second.execution_id = None;
        second.complete = false;
        let collision = result(ID_ONE, "replacement must not win");

        let lease = store.lease_session(&session).await.unwrap();
        assert!(lease.put_private_result(&first).await.unwrap());
        assert!(!lease.put_private_result(&collision).await.unwrap());
        assert_eq!(lease.get_private_result(ID_ONE).await.unwrap(), Some(first.clone()));
        assert!(lease.put_private_result(&second).await.unwrap());
        assert_eq!(lease.get_private_result(ID_MISSING).await.unwrap(), None);

        let manifest_before = std::fs::read(manifest_path(&session_private_dir(&store, &session)))
            .expect("manifest exists");
        let oversized = result("big-whale-song", &"x".repeat(PRIVATE_RESULT_MAX_BYTES + 1));
        assert!(lease.put_private_result(&oversized).await.is_err());
        assert_eq!(lease.get_private_result("big-whale-song").await.unwrap(), None);
        assert_eq!(
            std::fs::read(manifest_path(&session_private_dir(&store, &session))).unwrap(),
            manifest_before
        );
        lease.release().await.unwrap();
        drop(lease);
        drop(store);

        let reopened = open_store(temp.path()).await;
        let lease = reopened.lease_session(&session).await.unwrap();
        assert_eq!(lease.get_private_result(ID_ONE).await.unwrap(), Some(first));
        assert_eq!(lease.get_private_result(ID_TWO).await.unwrap(), Some(second));
        assert_eq!(lease.get_private_result(ID_MISSING).await.unwrap(), None);
        lease.release().await.unwrap();
    }

    #[tokio::test]
    async fn private_result_integrity_fails_closed_without_repair() {
        let temp = tempfile::tempdir().unwrap();
        let session = SessionId::new("private-integrity");
        let store = open_store(temp.path()).await;
        create_session(&store, &session).await;

        let lease = store.lease_session(&session).await.unwrap();
        let expected = result(ID_ONE, "integrity payload");
        assert!(lease.put_private_result(&expected).await.unwrap());

        let private = session_private_dir(&store, &session);
        let manifest_file = manifest_path(&private);
        let object_file = object_path(&objects_dir(&private), ID_ONE);
        let original_manifest = std::fs::read(&manifest_file).unwrap();
        let original_object = std::fs::read(&object_file).unwrap();

        let mut corrupt_object = original_object.clone();
        corrupt_object[0] ^= 0xff;
        std::fs::write(&object_file, &corrupt_object).unwrap();
        assert!(lease.get_private_result(ID_ONE).await.is_err());
        assert_eq!(std::fs::read(&object_file).unwrap(), corrupt_object);

        std::fs::write(&manifest_file, b"not a manifest").unwrap();
        assert!(lease.get_private_result(ID_ONE).await.is_err());
        assert!(lease.put_private_result(&result(ID_TWO, "new")).await.is_err());
        assert_eq!(std::fs::read(&manifest_file).unwrap(), b"not a manifest");
        assert!(!object_path(&objects_dir(&private), ID_TWO).exists());

        std::fs::write(&manifest_file, &original_manifest).unwrap();
        std::fs::remove_file(&object_file).unwrap();
        assert!(lease.get_private_result(ID_ONE).await.is_err());
        assert_eq!(std::fs::read(&manifest_file).unwrap(), original_manifest);

        assert!(lease.get_private_result("../escape").await.is_err());
        assert!(lease.get_private_result("bad/id").await.is_err());
        lease.release().await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn private_result_rejects_symlink_paths() {
        let temp = tempfile::tempdir().unwrap();
        let session = SessionId::new("private-symlink");
        let store = open_store(temp.path()).await;
        create_session(&store, &session).await;

        let lease = store.lease_session(&session).await.unwrap();
        let expected = result(ID_ONE, "symlink payload");
        assert!(lease.put_private_result(&expected).await.unwrap());

        let private = session_private_dir(&store, &session);
        let objects = objects_dir(&private);
        let manifest_file = manifest_path(&private);
        let object_file = object_path(&objects, ID_ONE);
        let manifest_bytes = std::fs::read(&manifest_file).unwrap();
        let object_bytes = std::fs::read(&object_file).unwrap();
        let object_name = object_file.file_name().unwrap().to_os_string();

        let outside = temp.path().join("outside");
        std::fs::create_dir_all(outside.join("objects")).unwrap();
        std::fs::write(outside.join("manifest.json"), &manifest_bytes).unwrap();
        std::fs::write(outside.join("objects").join(&object_name), &object_bytes).unwrap();

        std::fs::remove_file(&manifest_file).unwrap();
        std::os::unix::fs::symlink(outside.join("manifest.json"), &manifest_file).unwrap();
        assert!(lease.get_private_result(ID_ONE).await.is_err());
        std::fs::remove_file(&manifest_file).unwrap();
        std::fs::write(&manifest_file, &manifest_bytes).unwrap();

        std::fs::remove_file(&object_file).unwrap();
        std::os::unix::fs::symlink(outside.join("objects").join(&object_name), &object_file)
            .unwrap();
        assert!(lease.get_private_result(ID_ONE).await.is_err());
        std::fs::remove_file(&object_file).unwrap();
        std::fs::write(&object_file, &object_bytes).unwrap();

        std::fs::rename(&objects, private.join("objects-backup")).unwrap();
        std::os::unix::fs::symlink(outside.join("objects"), &objects).unwrap();
        assert!(lease.get_private_result(ID_ONE).await.is_err());
        std::fs::remove_file(&objects).unwrap();
        std::fs::rename(private.join("objects-backup"), &objects).unwrap();

        std::fs::rename(&private, temp.path().join("private-backup")).unwrap();
        std::os::unix::fs::symlink(&outside, &private).unwrap();
        assert!(lease.get_private_result(ID_ONE).await.is_err());
        std::fs::remove_file(&private).unwrap();
        std::fs::rename(temp.path().join("private-backup"), &private).unwrap();

        assert_eq!(lease.get_private_result(ID_ONE).await.unwrap(), Some(expected));
        lease.release().await.unwrap();
    }

    #[tokio::test]
    async fn private_result_evicts_oldest_and_cleans_orphans() {
        let temp = tempfile::tempdir().unwrap();
        let session = SessionId::new("private-evict");
        let store = open_store(temp.path()).await;
        create_session(&store, &session).await;

        let private = session_private_dir(&store, &session);
        let objects = seed_full_manifest(&private);
        let full_entries = PRIVATE_RESULTS_MAX_BYTES / PRIVATE_RESULT_MAX_BYTES;
        let stray = objects.join("stray-orphan.json");
        std::fs::write(&stray, b"orphan").unwrap();

        let lease = store.lease_session(&session).await.unwrap();
        let newest = result("new-vine-map", "new");
        assert!(lease.put_private_result(&newest).await.unwrap());

        let decoded = decode_manifest(&std::fs::read(manifest_path(&private)).unwrap()).unwrap();
        let ids = decoded
            .entries
            .iter()
            .map(|entry| entry.id.clone())
            .collect::<Vec<_>>();
        let mut expected = (1..full_entries).map(|index| format!("old-{index}")).collect::<Vec<_>>();
        expected.push("new-vine-map".to_string());
        assert_eq!(ids, expected);
        assert!(!object_path(&objects, "old-0").exists());
        assert!(object_path(&objects, "old-1").exists());
        assert!(!stray.exists());
        assert_eq!(lease.get_private_result("old-0").await.unwrap(), None);
        assert_eq!(
            lease.get_private_result("new-vine-map").await.unwrap(),
            Some(newest)
        );
        lease.release().await.unwrap();
    }

    #[tokio::test]
    async fn private_result_manifest_sync_failure_preserves_generations_and_gates_cleanup() {
        let temp = tempfile::tempdir().unwrap();
        let session = SessionId::new("private-durability");
        let store = open_store(temp.path()).await;
        create_session(&store, &session).await;

        let private = session_private_dir(&store, &session);
        let objects = seed_full_manifest(&private);
        let session_root = store.layout.session_root(&session);
        let session_dir = store.layout.session_dir(&session);

        let newest = result("new-vine-map", "new");
        let manifest_sync_calls = std::cell::Cell::new(0usize);
        let fail_postcommit = |path: &Path| -> std::io::Result<()> {
            if path == manifest_path(&private) {
                manifest_sync_calls.set(manifest_sync_calls.get() + 1);
                return Err(std::io::Error::other(
                    "injected manifest directory sync failure",
                ));
            }
            Ok(())
        };
        let error = put_private_result_inner(
            &session_root,
            &session_dir,
            &newest,
            true,
            &AtomicU8::new(0),
            &fail_postcommit,
        )
        .unwrap_err();
        let rendered = error.to_string();
        assert!(rendered.contains("committed"), "{rendered}");
        assert!(rendered.contains("manifest directory sync failed"), "{rendered}");
        assert_eq!(manifest_sync_calls.get(), 1);

        let decoded = decode_manifest(&std::fs::read(manifest_path(&private)).unwrap()).unwrap();
        assert!(decoded.entries.iter().any(|entry| entry.id == "new-vine-map"));
        assert!(decoded.entries.iter().all(|entry| entry.id != "old-0"));
        assert!(
            object_path(&objects, "old-0").exists(),
            "evicted old generation must survive uncertain manifest sync"
        );
        assert!(object_path(&objects, "new-vine-map").exists());
        assert_eq!(
            get_private_result_sync(&session_root, &session_dir, "new-vine-map").unwrap(),
            Some(newest.clone())
        );

        let another = result("calm-river-fern", "more");
        let manifest_before = std::fs::read(manifest_path(&private)).unwrap();
        let fail_presync = |path: &Path| -> std::io::Result<()> {
            if path == manifest_path(&private) {
                return Err(std::io::Error::other("injected barrier failure"));
            }
            Ok(())
        };
        assert!(put_private_result_inner(
            &session_root,
            &session_dir,
            &another,
            false,
            &AtomicU8::new(0),
            &fail_presync,
        )
        .is_err());
        assert!(
            object_path(&objects, "old-0").exists(),
            "fsync=false reclamation must wait for a successful durability barrier"
        );
        assert!(!object_path(&objects, "calm-river-fern").exists());
        assert_eq!(std::fs::read(manifest_path(&private)).unwrap(), manifest_before);

        let synced = |_path: &Path| -> std::io::Result<()> { Ok(()) };
        assert!(put_private_result_inner(
            &session_root,
            &session_dir,
            &another,
            false,
            &AtomicU8::new(0),
            &synced,
        )
        .unwrap());
        assert!(
            !object_path(&objects, "old-0").exists(),
            "successful barrier allows reclaiming the old generation"
        );
        assert_eq!(
            get_private_result_sync(&session_root, &session_dir, "calm-river-fern").unwrap(),
            Some(another)
        );

        let opt_out = result("soft-breeze-lane", "opt");
        let opt_out_syncs = std::cell::Cell::new(0usize);
        let record_syncs = |_path: &Path| -> std::io::Result<()> {
            opt_out_syncs.set(opt_out_syncs.get() + 1);
            Err(std::io::Error::other("fsync=false opt-out must not sync"))
        };
        assert!(put_private_result_inner(
            &session_root,
            &session_dir,
            &opt_out,
            false,
            &AtomicU8::new(0),
            &record_syncs,
        )
        .unwrap());
        assert_eq!(opt_out_syncs.get(), 0);
        assert_eq!(
            get_private_result_sync(&session_root, &session_dir, "soft-breeze-lane").unwrap(),
            Some(opt_out)
        );
    }

    #[tokio::test]
    async fn private_result_parent_sync_covers_first_capture_and_enabled_after_disabled() {
        let temp = tempfile::tempdir().unwrap();
        let session = SessionId::new("private-parent");
        let store = open_store(temp.path()).await;
        create_session(&store, &session).await;

        let private = session_private_dir(&store, &session);
        let objects = objects_dir(&private);
        let session_root = store.layout.session_root(&session);
        let session_dir = store.layout.session_dir(&session);
        let first = result(ID_ONE, "first");
        let fail_parent = |path: &Path| -> std::io::Result<()> {
            if path == private.as_path() {
                return Err(std::io::Error::other(
                    "injected parent directory sync failure",
                ));
            }
            Ok(())
        };
        let error = put_private_result_inner(
            &session_root,
            &session_dir,
            &first,
            true,
            &AtomicU8::new(0),
            &fail_parent,
        )
        .unwrap_err();
        let rendered = error.to_string();
        assert!(rendered.contains("committed"), "{rendered}");
        assert!(rendered.contains("parent directory sync failed"), "{rendered}");
        assert!(object_path(&objects, ID_ONE).exists());
        assert_eq!(
            get_private_result_sync(&session_root, &session_dir, ID_ONE).unwrap(),
            Some(first)
        );

        // An existing directory left by the uncertain attempt still needs a fresh parent sync.
        let second = result(ID_TWO, "second");
        let parent_calls = std::cell::Cell::new(0usize);
        let fail_parent_again = |path: &Path| -> std::io::Result<()> {
            if path == private.as_path() {
                parent_calls.set(parent_calls.get() + 1);
                return Err(std::io::Error::other(
                    "injected parent directory sync failure",
                ));
            }
            Ok(())
        };
        assert!(put_private_result_inner(
            &session_root,
            &session_dir,
            &second,
            true,
            &AtomicU8::new(0),
            &fail_parent_again,
        )
        .is_err());
        assert_eq!(parent_calls.get(), 1);
        assert_eq!(
            get_private_result_sync(&session_root, &session_dir, ID_TWO).unwrap(),
            Some(second)
        );

        let synced = |_path: &Path| -> std::io::Result<()> { Ok(()) };
        let third = result("green-owl-mist", "third");
        assert!(put_private_result_inner(
            &session_root,
            &session_dir,
            &third,
            true,
            &AtomicU8::new(0),
            &synced,
        )
        .unwrap());
        assert_eq!(
            get_private_result_sync(&session_root, &session_dir, "green-owl-mist").unwrap(),
            Some(third)
        );

        // A directory created while fsync was disabled must get a parent sync once enabled.
        let enabled = SessionId::new("private-parent-enabled");
        create_session(&store, &enabled).await;
        let enabled_private = session_private_dir(&store, &enabled);
        let enabled_root = store.layout.session_root(&enabled);
        let enabled_dir = store.layout.session_dir(&enabled);
        let weak = result(ID_ONE, "weak");
        let no_sync = |_path: &Path| -> std::io::Result<()> {
            panic!("fsync=false capture without reclamation must not sync")
        };
        assert!(put_private_result_inner(
            &enabled_root,
            &enabled_dir,
            &weak,
            false,
            &AtomicU8::new(0),
            &no_sync,
        )
        .unwrap());
        assert!(enabled_private.exists());

        let fail_enabled_parent = |path: &Path| -> std::io::Result<()> {
            if path == enabled_private.as_path() {
                return Err(std::io::Error::other(
                    "injected parent directory sync failure",
                ));
            }
            Ok(())
        };
        let strong = result(ID_TWO, "strong");
        assert!(put_private_result_inner(
            &enabled_root,
            &enabled_dir,
            &strong,
            true,
            &AtomicU8::new(0),
            &fail_enabled_parent,
        )
        .is_err());

        let fourth = result("warm-sun-moss", "fourth");
        assert!(put_private_result_inner(
            &enabled_root,
            &enabled_dir,
            &fourth,
            true,
            &AtomicU8::new(0),
            &synced,
        )
        .unwrap());
        assert_eq!(
            get_private_result_sync(&enabled_root, &enabled_dir, ID_ONE).unwrap(),
            Some(weak)
        );
        assert_eq!(
            get_private_result_sync(&enabled_root, &enabled_dir, ID_TWO).unwrap(),
            Some(strong)
        );
        assert_eq!(
            get_private_result_sync(&enabled_root, &enabled_dir, "warm-sun-moss").unwrap(),
            Some(fourth)
        );
    }

    #[tokio::test]
    async fn private_result_forks_do_not_copy_and_release_and_delete_remove() {
        let temp = tempfile::tempdir().unwrap();
        let session = SessionId::new("private-fork-delete");
        let store = open_store(temp.path()).await;
        create_session(&store, &session).await;

        let source = AgentId::new("agent-1");
        let target = AgentId::new("agent-2");
        let lease = store.lease_session(&session).await.unwrap();
        lease
            .append_message(&source, DialogMessage::user("source", 1))
            .await
            .unwrap();
        let stored_result = result(ID_ONE, "fork payload");
        assert!(lease.put_private_result(&stored_result).await.unwrap());
        let private = session_private_dir(&store, &session);
        let manifest_before = std::fs::read(manifest_path(&private)).unwrap();
        let object_count_before = std::fs::read_dir(objects_dir(&private)).unwrap().count();

        lease.fork_messages(&source, &target).await.unwrap();
        assert_eq!(lease.get_private_result(ID_ONE).await.unwrap(), Some(stored_result.clone()));
        assert_eq!(std::fs::read(manifest_path(&private)).unwrap(), manifest_before);
        assert_eq!(
            std::fs::read_dir(objects_dir(&private)).unwrap().count(),
            object_count_before
        );

        lease.release().await.unwrap();
        assert!(lease.put_private_result(&stored_result).await.is_err());
        assert!(lease.get_private_result(ID_ONE).await.is_err());
        drop(lease);

        assert_eq!(
            store.delete_session(&session).await.unwrap(),
            rcode_protocol::StoreDeleteOutcome::Deleted
        );
        assert!(!private.exists());
        create_session(&store, &session).await;
        let lease = store.lease_session(&session).await.unwrap();
        assert_eq!(lease.get_private_result(ID_ONE).await.unwrap(), None);
        assert!(lease.put_private_result(&stored_result).await.unwrap());
        assert_eq!(lease.get_private_result(ID_ONE).await.unwrap(), Some(stored_result));
        lease.release().await.unwrap();
    }
}
