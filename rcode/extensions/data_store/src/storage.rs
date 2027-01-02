//! Global namespace persistence: strict versioned snapshots, in-process per-namespace
//! serialization, atomic staged publication, durability barriers and cancellation boundaries
//! (`DST-API-02`, `DST-API-03`, `DST-INV-02`).

use rcode_protocol::{
    DataApplied, DataCommit, DataEntry, DataExpectation, DataMutationOutcome, DataNamespace,
    DataRoot, DataScope, DATA_KEY_MAX_BYTES, DATA_NAMESPACE_MAX_BYTES, DATA_NAMESPACE_MAX_KEYS,
    DATA_VALUE_MAX_BYTES,
};
use rcode_core::{CoreError, CoreResult};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, Weak};

const SNAPSHOT_VERSION: u32 = 1;
const EXTENSIONS_DIR: &str = "extensions";
const HANDOFF_OPEN: u8 = 0;
const HANDOFF_CANCELLED: u8 = 1;
const HANDOFF_COMMITTING: u8 = 2;

static STAGING_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredEntry {
    revision: u64,
    value: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NamespaceSnapshot {
    version: u32,
    entries: BTreeMap<String, StoredEntry>,
}

impl NamespaceSnapshot {
    pub(crate) fn empty() -> Self {
        Self {
            version: SNAPSHOT_VERSION,
            entries: BTreeMap::new(),
        }
    }

    pub(crate) fn get_entry(&self, key: &str) -> Option<DataEntry> {
        self.entries.get(key).map(stored_to_entry)
    }

    pub(crate) fn contains_key(&self, key: &str) -> bool {
        self.entries.contains_key(key)
    }

    pub(crate) fn sorted_keys(&self) -> Vec<String> {
        self.entries.keys().cloned().collect()
    }
}

#[derive(Debug, Clone)]
struct StoreLayout {
    root: PathBuf,
    data_store: PathBuf,
    namespaces: PathBuf,
    extensions: PathBuf,
}

impl StoreLayout {
    fn validate(&self) -> CoreResult<()> {
        validate_real_directory(&self.root)?;
        validate_real_directory(&self.data_store)?;
        if self.data_store.parent() != Some(self.root.as_path()) {
            return Err(data_error("data store directory escapes its root"));
        }
        validate_real_directory(&self.namespaces)?;
        if self.namespaces.parent() != Some(self.data_store.as_path()) {
            return Err(data_error("namespace directory escapes its data store directory"));
        }
        validate_real_directory(&self.extensions)?;
        if self.extensions.parent() != Some(self.root.as_path()) {
            return Err(data_error("extension directory escapes its root"));
        }
        Ok(())
    }

    fn owned_paths(&self) -> [&Path; 4] {
        [
            self.root.as_path(),
            self.data_store.as_path(),
            self.namespaces.as_path(),
            self.extensions.as_path(),
        ]
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ActiveDataStore {
    root_path: PathBuf,
    canonical_root: PathBuf,
    shared: StoreLayout,
    local: StoreLayout,
    workspace_gate: Arc<tokio::sync::Mutex<()>>,
}

impl ActiveDataStore {
    pub(crate) fn data_root(&self) -> CoreResult<DataRoot> {
        DataRoot::new(self.root_path.clone())
    }

    pub(crate) fn canonical_root(&self) -> &Path {
        &self.canonical_root
    }

    pub(crate) fn workspaces_root(&self) -> PathBuf {
        self.canonical_root.join("workspaces")
    }

    pub(crate) fn workspace_gate(&self) -> Arc<tokio::sync::Mutex<()>> {
        Arc::clone(&self.workspace_gate)
    }

    fn layout(&self, scope: DataScope) -> &StoreLayout {
        match scope {
            DataScope::Shared => &self.shared,
            DataScope::Local => &self.local,
        }
    }

    pub(crate) fn extension_dir(
        &self,
        scope: DataScope,
        extension: &str,
    ) -> CoreResult<PathBuf> {
        validate_extension_id(extension)?;
        let layout = self.layout(scope);
        layout.validate()?;
        let encoded = encode_component(extension);
        let path = ensure_real_child_directory(&layout.extensions, &encoded)?;
        if !path.starts_with(&layout.root) || path == layout.root {
            return Err(data_error("extension directory escapes its root"));
        }
        let shared_paths = self.shared.owned_paths();
        let local_paths = self.local.owned_paths();
        if path == self.root_path
            || shared_paths
                .iter()
                .chain(local_paths.iter())
                .any(|owned| *owned == path.as_path())
        {
            return Err(data_error("extension directory aliases a data store root"));
        }
        Ok(path)
    }

    pub(crate) async fn get(
        &self,
        scope: DataScope,
        namespace: &DataNamespace,
        key: &str,
    ) -> CoreResult<Option<DataEntry>> {
        validate_key(key)?;
        let snapshot = self.read_snapshot(scope, namespace).await?;
        Ok(snapshot.entries.get(key).map(stored_to_entry))
    }

    pub(crate) async fn contains(
        &self,
        scope: DataScope,
        namespace: &DataNamespace,
        key: &str,
    ) -> CoreResult<bool> {
        validate_key(key)?;
        let snapshot = self.read_snapshot(scope, namespace).await?;
        Ok(snapshot.entries.contains_key(key))
    }

    pub(crate) async fn keys(
        &self,
        scope: DataScope,
        namespace: &DataNamespace,
    ) -> CoreResult<Vec<String>> {
        let snapshot = self.read_snapshot(scope, namespace).await?;
        Ok(snapshot.entries.keys().cloned().collect())
    }

    pub(crate) async fn set(
        &self,
        scope: DataScope,
        namespace: &DataNamespace,
        key: &str,
        expectation: DataExpectation,
        value: Value,
        hooks: CommitHooks,
    ) -> CoreResult<DataMutationOutcome> {
        validate_key(key)?;
        validate_value_bytes(&value)?;
        self.mutate(
            scope,
            namespace,
            NamespaceOp::Set {
                key: key.to_string(),
                expectation,
                value,
            },
            hooks,
        )
        .await
    }

    pub(crate) async fn remove(
        &self,
        scope: DataScope,
        namespace: &DataNamespace,
        key: &str,
        expectation: DataExpectation,
        hooks: CommitHooks,
    ) -> CoreResult<DataMutationOutcome> {
        validate_key(key)?;
        self.mutate(
            scope,
            namespace,
            NamespaceOp::Remove {
                key: key.to_string(),
                expectation,
            },
            hooks,
        )
        .await
    }

    pub(crate) async fn clear(
        &self,
        scope: DataScope,
        namespace: &DataNamespace,
        hooks: CommitHooks,
    ) -> CoreResult<DataMutationOutcome> {
        self.mutate(scope, namespace, NamespaceOp::Clear, hooks)
            .await
    }

    async fn read_snapshot(
        &self,
        scope: DataScope,
        namespace: &DataNamespace,
    ) -> CoreResult<NamespaceSnapshot> {
        let layout = self.layout(scope).clone();
        let namespace = encode_component(namespace.as_str());
        tokio::task::spawn_blocking(move || {
            layout.validate()?;
            read_namespace_sync(&layout.namespaces, &namespace)
        })
        .await
        .map_err(|_| data_error("namespace read task failed"))?
    }

    async fn mutate(
        &self,
        scope: DataScope,
        namespace: &DataNamespace,
        operation: NamespaceOp,
        hooks: CommitHooks,
    ) -> CoreResult<DataMutationOutcome> {
        let layout = self.layout(scope).clone();
        let namespace = encode_component(namespace.as_str());
        layout.validate()?;
        let data_path = layout.namespaces.join(format!("{namespace}.json"));
        let gate = namespace_gate(data_path);
        let gate_guard = gate.lock_owned().await;
        let handoff = CommitHandoff::new();
        let cancel_guard = CancelOnDrop::new(Arc::clone(&handoff));
        let result = tokio::task::spawn_blocking(move || {
            let _gate_guard = gate_guard;
            layout.validate()?;
            mutate_and_commit_sync(
                &layout.namespaces,
                &namespace,
                operation,
                &handoff,
                &hooks,
            )
        })
        .await;
        drop(cancel_guard);
        match result {
            Ok(result) => result,
            Err(_) => Err(data_error("namespace mutation task failed")),
        }
    }
}

#[derive(Debug)]
pub(crate) struct CommitHandoff {
    state: AtomicU8,
}

impl CommitHandoff {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            state: AtomicU8::new(HANDOFF_OPEN),
        })
    }

    fn is_cancelled(&self) -> bool {
        self.state.load(Ordering::Acquire) == HANDOFF_CANCELLED
    }

    fn cancel(&self) -> bool {
        self.state
            .compare_exchange(
                HANDOFF_OPEN,
                HANDOFF_CANCELLED,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    fn begin_commit(&self) -> bool {
        self.state
            .compare_exchange(
                HANDOFF_OPEN,
                HANDOFF_COMMITTING,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }
}

pub(crate) struct CancelOnDrop {
    handoff: Arc<CommitHandoff>,
}

impl CancelOnDrop {
    pub(crate) fn new(handoff: Arc<CommitHandoff>) -> Self {
        Self { handoff }
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        let _ = self.handoff.cancel();
    }
}

pub(crate) enum NamespaceOp {
    Set {
        key: String,
        expectation: DataExpectation,
        value: Value,
    },
    Remove {
        key: String,
        expectation: DataExpectation,
    },
    Clear,
}

enum ApplyResult {
    Unchanged,
    Conflict(Option<DataEntry>),
    Mutated(DataApplied),
}

fn apply_operation(snapshot: &mut NamespaceSnapshot, operation: NamespaceOp) -> CoreResult<ApplyResult> {
    match operation {
        NamespaceOp::Set {
            key,
            expectation,
            value,
        } => {
            let current = snapshot.entries.get(&key).map(stored_to_entry);
            let matches = match expectation {
                DataExpectation::Any => true,
                DataExpectation::Absent => current.is_none(),
                DataExpectation::Revision(revision) => current
                    .as_ref()
                    .is_some_and(|entry| entry.revision == revision),
            };
            if !matches {
                return Ok(ApplyResult::Conflict(current));
            }
            let revision = match current.as_ref() {
                Some(entry) => entry
                    .revision
                    .checked_add(1)
                    .ok_or_else(|| data_error("data revision overflow"))?,
                None => 1,
            };
            let stored = StoredEntry {
                revision,
                value: value.clone(),
            };
            snapshot.entries.insert(key, stored);
            Ok(ApplyResult::Mutated(DataApplied::Set(DataEntry {
                value,
                revision,
            })))
        }
        NamespaceOp::Remove { key, expectation } => {
            let current = snapshot.entries.get(&key).map(stored_to_entry);
            match expectation {
                DataExpectation::Any => {
                    if current.is_none() {
                        return Ok(ApplyResult::Unchanged);
                    }
                    snapshot.entries.remove(&key);
                    Ok(ApplyResult::Mutated(DataApplied::Removed))
                }
                DataExpectation::Absent => {
                    if current.is_none() {
                        Ok(ApplyResult::Unchanged)
                    } else {
                        Ok(ApplyResult::Conflict(current))
                    }
                }
                DataExpectation::Revision(revision) => {
                    if current
                        .as_ref()
                        .is_some_and(|entry| entry.revision == revision)
                    {
                        snapshot.entries.remove(&key);
                        Ok(ApplyResult::Mutated(DataApplied::Removed))
                    } else {
                        Ok(ApplyResult::Conflict(current))
                    }
                }
            }
        }
        NamespaceOp::Clear => {
            if snapshot.entries.is_empty() {
                return Ok(ApplyResult::Unchanged);
            }
            let removed = snapshot.entries.len();
            snapshot.entries.clear();
            Ok(ApplyResult::Mutated(DataApplied::Cleared { removed }))
        }
    }
}

fn mutate_and_commit_sync(
    namespaces_dir: &Path,
    namespace: &str,
    operation: NamespaceOp,
    handoff: &CommitHandoff,
    hooks: &CommitHooks,
) -> CoreResult<DataMutationOutcome> {
    if handoff.is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    let mut snapshot = read_namespace_sync(namespaces_dir, namespace)?;
    let applied = match apply_operation(&mut snapshot, operation)? {
        ApplyResult::Unchanged => return Ok(DataMutationOutcome::Unchanged),
        ApplyResult::Conflict(current) => {
            return Ok(DataMutationOutcome::Conflict { current })
        }
        ApplyResult::Mutated(applied) => applied,
    };
    if handoff.is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    let encoded = encode_snapshot(&snapshot)?;
    let commit = DataCommit { applied };
    match commit_snapshot_sync(namespaces_dir, namespace, &encoded, handoff, hooks)? {
        CommitResult::Committed => Ok(DataMutationOutcome::Applied(commit)),
        CommitResult::DurabilityFailed(source) => {
            Ok(DataMutationOutcome::CommittedDurabilityFailure { commit, source })
        }
    }
}

fn existing_workspace_namespaces_dir_sync(
    workspace_root: &Path,
) -> CoreResult<Option<PathBuf>> {
    validate_real_directory(workspace_root)?;
    let Some(data_store) = validate_existing_child_directory(workspace_root, "data_store")? else {
        return Ok(None);
    };
    let Some(namespaces) = validate_existing_child_directory(&data_store, "namespaces")? else {
        return Ok(None);
    };
    Ok(Some(namespaces))
}

fn ensure_workspace_namespaces_dir_sync(workspace_root: &Path) -> CoreResult<PathBuf> {
    validate_real_directory(workspace_root)?;
    let data_store = ensure_real_child_directory(workspace_root, "data_store")?;
    ensure_real_child_directory(&data_store, "namespaces")
}

/// Reads a workspace-scoped namespace snapshot without creating any directory
/// (`DST-API-06`, `DST-INV-03`). A missing `data_store`/`namespaces` directory or namespace file
/// yields an empty snapshot.
pub(crate) fn read_workspace_namespace_sync(
    workspace_root: &Path,
    namespace: &str,
) -> CoreResult<NamespaceSnapshot> {
    match existing_workspace_namespaces_dir_sync(workspace_root)? {
        Some(namespaces_dir) => read_namespace_sync(&namespaces_dir, namespace),
        None => Ok(NamespaceSnapshot::empty()),
    }
}

/// Applies one conditional mutation under `<workspace_root>/data_store/namespaces`, lazily
/// creating `data_store`/`namespaces` only when the operation actually mutates state
/// (`DST-API-06`, `DST-INV-03`). Never recreates a missing workspace root.
pub(crate) fn mutate_workspace_namespace_sync(
    workspace_root: &Path,
    namespace: &str,
    operation: NamespaceOp,
    handoff: &CommitHandoff,
    hooks: &CommitHooks,
) -> CoreResult<DataMutationOutcome> {
    if handoff.is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    let existing_dir = existing_workspace_namespaces_dir_sync(workspace_root)?;
    let mut snapshot = match &existing_dir {
        Some(namespaces_dir) => read_namespace_sync(namespaces_dir, namespace)?,
        None => NamespaceSnapshot::empty(),
    };
    let applied = match apply_operation(&mut snapshot, operation)? {
        ApplyResult::Unchanged => return Ok(DataMutationOutcome::Unchanged),
        ApplyResult::Conflict(current) => {
            return Ok(DataMutationOutcome::Conflict { current })
        }
        ApplyResult::Mutated(applied) => applied,
    };
    if handoff.is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    let namespaces_dir = match existing_dir {
        Some(namespaces_dir) => namespaces_dir,
        None => ensure_workspace_namespaces_dir_sync(workspace_root)?,
    };
    let encoded = encode_snapshot(&snapshot)?;
    let commit = DataCommit { applied };
    match commit_snapshot_sync(&namespaces_dir, namespace, &encoded, handoff, hooks)? {
        CommitResult::Committed => Ok(DataMutationOutcome::Applied(commit)),
        CommitResult::DurabilityFailed(source) => {
            Ok(DataMutationOutcome::CommittedDurabilityFailure { commit, source })
        }
    }
}

fn stored_to_entry(entry: &StoredEntry) -> DataEntry {
    DataEntry {
        value: entry.value.clone(),
        revision: entry.revision,
    }
}

fn read_namespace_sync(namespaces_dir: &Path, namespace: &str) -> CoreResult<NamespaceSnapshot> {
    let path = namespaces_dir.join(format!("{namespace}.json"));
    match std::fs::symlink_metadata(&path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(NamespaceSnapshot::empty())
        }
        Err(_) => return Err(data_error("failed to inspect namespace data")),
        Ok(metadata) => {
            if is_link_like(&metadata) || !metadata.is_file() {
                return Err(data_error("namespace data path is not a regular file"));
            }
            if metadata.len() > DATA_NAMESPACE_MAX_BYTES as u64 {
                return Err(namespace_size_limit());
            }
        }
    }
    let file = std::fs::OpenOptions::new()
        .read(true)
        .open(&path)
        .map_err(|_| data_error("failed to open namespace data"))?;
    let file_metadata = file
        .metadata()
        .map_err(|_| data_error("failed to inspect namespace data"))?;
    if !file_metadata.is_file() {
        return Err(data_error("namespace data path is not a regular file"));
    }
    let mut bytes = Vec::new();
    let mut reader = file.take(DATA_NAMESPACE_MAX_BYTES as u64 + 1);
    reader
        .read_to_end(&mut bytes)
        .map_err(|_| data_error("failed to read namespace data"))?;
    if bytes.len() > DATA_NAMESPACE_MAX_BYTES {
        return Err(namespace_size_limit());
    }
    decode_snapshot(&bytes)
}

fn decode_snapshot(bytes: &[u8]) -> CoreResult<NamespaceSnapshot> {
    if bytes.len() > DATA_NAMESPACE_MAX_BYTES {
        return Err(namespace_size_limit());
    }
    let snapshot: NamespaceSnapshot = serde_json::from_slice(bytes)
        .map_err(|_| data_error("stored namespace data is invalid"))?;
    if snapshot.version != SNAPSHOT_VERSION {
        return Err(data_error("stored namespace data has an unsupported version"));
    }
    if snapshot.entries.len() > DATA_NAMESPACE_MAX_KEYS {
        return Err(CoreError::LimitExceeded {
            resource: "data_namespace_keys".to_string(),
            limit: DATA_NAMESPACE_MAX_KEYS,
        });
    }
    for (key, entry) in &snapshot.entries {
        if key.is_empty()
            || key.len() > DATA_KEY_MAX_BYTES
            || key.as_bytes().contains(&0)
            || entry.revision == 0
        {
            return Err(data_error("stored namespace data is invalid"));
        }
        if compact_value_len(&entry.value)? > DATA_VALUE_MAX_BYTES {
            return Err(data_error("stored namespace data contains an oversized value"));
        }
    }
    Ok(snapshot)
}

fn encode_snapshot(snapshot: &NamespaceSnapshot) -> CoreResult<Vec<u8>> {
    if snapshot.entries.len() > DATA_NAMESPACE_MAX_KEYS {
        return Err(CoreError::LimitExceeded {
            resource: "data_namespace_keys".to_string(),
            limit: DATA_NAMESPACE_MAX_KEYS,
        });
    }
    let bytes = serde_json::to_vec(snapshot)
        .map_err(|_| data_error("failed to encode namespace snapshot"))?;
    if bytes.len() > DATA_NAMESPACE_MAX_BYTES {
        return Err(namespace_size_limit());
    }
    Ok(bytes)
}

fn compact_value_len(value: &Value) -> CoreResult<usize> {
    serde_json::to_vec(value)
        .map(|bytes| bytes.len())
        .map_err(|_| data_error("failed to encode data value"))
}

pub(crate) fn validate_key(key: &str) -> CoreResult<()> {
    if key.is_empty() || key.as_bytes().contains(&0) {
        return Err(data_error("data key is invalid"));
    }
    if key.len() > DATA_KEY_MAX_BYTES {
        return Err(CoreError::LimitExceeded {
            resource: "data_key_bytes".to_string(),
            limit: DATA_KEY_MAX_BYTES,
        });
    }
    Ok(())
}

pub(crate) fn validate_value_bytes(value: &Value) -> CoreResult<()> {
    if compact_value_len(value)? > DATA_VALUE_MAX_BYTES {
        return Err(CoreError::LimitExceeded {
            resource: "data_value_bytes".to_string(),
            limit: DATA_VALUE_MAX_BYTES,
        });
    }
    Ok(())
}

fn validate_extension_id(extension: &str) -> CoreResult<()> {
    let bytes = extension.as_bytes();
    if bytes.is_empty() || bytes.len() > 64 {
        return Err(data_error("invalid extension id"));
    }
    let first = bytes[0];
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return Err(data_error("invalid extension id"));
    }
    if !bytes.iter().all(|byte| {
        byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'_' || *byte == b'-'
    }) {
        return Err(data_error("invalid extension id"));
    }
    Ok(())
}

/// Injective portable leaf-name encoding (`DST-API-02`). Valid identifiers begin with
/// `[a-z0-9]`, so prefixing `_` to a Windows reserved device name cannot collide with any
/// other validated identifier.
pub(crate) fn encode_component(identifier: &str) -> String {
    let first = identifier.split('.').next().unwrap_or("");
    if is_windows_reserved_device(first) {
        let mut encoded = String::with_capacity(identifier.len() + 1);
        encoded.push('_');
        encoded.push_str(identifier);
        encoded
    } else {
        identifier.to_string()
    }
}

fn is_windows_reserved_device(segment: &str) -> bool {
    if matches!(segment, "con" | "prn" | "aux" | "nul") {
        return true;
    }
    let Some(rest) = segment
        .strip_prefix("com")
        .or_else(|| segment.strip_prefix("lpt"))
    else {
        return false;
    };
    rest.len() == 1 && rest.as_bytes()[0].is_ascii_digit()
}

fn is_link_like(metadata: &std::fs::Metadata) -> bool {
    if metadata.file_type().is_symlink() {
        return true;
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
        if metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return true;
        }
    }
    false
}

fn namespace_size_limit() -> CoreError {
    CoreError::LimitExceeded {
        resource: "data_namespace_bytes".to_string(),
        limit: DATA_NAMESPACE_MAX_BYTES,
    }
}

pub(crate) fn data_error(message: &'static str) -> CoreError {
    CoreError::External {
        extension: "data_store".to_string(),
        message: message.to_string(),
    }
}

/// Creates and canonicalizes the single selected `DataRoot` and its fixed `shared`/`local`
/// subtrees, verifies every store-owned layout directory is contained, non-aliasing and real,
/// and creates the DataStore-owned subdirectories (`DST-API-02`).
pub(crate) fn activate_sync(root_path: PathBuf) -> CoreResult<ActiveDataStore> {
    let canonical_root = ensure_root_directory(root_path.clone())?;
    let shared_root = ensure_real_child_directory(&canonical_root, "shared")?;
    let local_root = ensure_real_child_directory(&canonical_root, "local")?;
    if shared_root == local_root {
        return Err(data_error("shared and local data roots must be distinct"));
    }
    let shared_layout = create_store_layout(shared_root)?;
    let local_layout = create_store_layout(local_root)?;
    validate_layout_pair(&shared_layout, &local_layout, &canonical_root)?;
    validate_existing_workspaces_root(&canonical_root)?;
    Ok(ActiveDataStore {
        root_path,
        canonical_root,
        shared: shared_layout,
        local: local_layout,
        workspace_gate: Arc::new(tokio::sync::Mutex::new(())),
    })
}

fn validate_existing_workspaces_root(canonical_root: &Path) -> CoreResult<()> {
    let path = canonical_root.join("workspaces");
    match std::fs::symlink_metadata(&path) {
        Ok(metadata) => {
            if is_link_like(&metadata) || !metadata.is_dir() {
                return Err(data_error("workspaces path is not a real directory"));
            }
            let canonical = std::fs::canonicalize(&path)
                .map_err(|_| data_error("failed to resolve workspaces directory"))?;
            if !canonical.is_absolute()
                || canonical != path
                || canonical.parent() != Some(canonical_root)
            {
                return Err(data_error("workspaces directory escapes the activated root"));
            }
            Ok(())
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(_) => Err(data_error("failed to inspect workspaces directory")),
    }
}

fn create_store_layout(root: PathBuf) -> CoreResult<StoreLayout> {
    let data_store = ensure_real_child_directory(&root, "data_store")?;
    let namespaces = ensure_real_child_directory(&data_store, "namespaces")?;
    let extensions = ensure_real_child_directory(&root, EXTENSIONS_DIR)?;
    let layout = StoreLayout {
        root,
        data_store,
        namespaces,
        extensions,
    };
    layout.validate()?;
    Ok(layout)
}

fn validate_layout_pair(
    shared: &StoreLayout,
    local: &StoreLayout,
    canonical_root: &Path,
) -> CoreResult<()> {
    let shared_paths = shared.owned_paths();
    let local_paths = local.owned_paths();
    for shared_path in &shared_paths {
        if *shared_path == canonical_root || !(*shared_path).starts_with(canonical_root) {
            return Err(data_error("data store directory escapes the activated root"));
        }
        if canonical_root.starts_with(*shared_path) {
            return Err(data_error("data root aliases another data store path"));
        }
        for local_path in &local_paths {
            if *shared_path == *local_path {
                return Err(data_error("shared and local data store paths must not alias"));
            }
            if (*shared_path).starts_with(*local_path) || (*local_path).starts_with(*shared_path) {
                return Err(data_error("data root aliases another data store path"));
            }
        }
    }
    for local_path in &local_paths {
        if *local_path == canonical_root || !(*local_path).starts_with(canonical_root) {
            return Err(data_error("data store directory escapes the activated root"));
        }
        if canonical_root.starts_with(*local_path) {
            return Err(data_error("data root aliases another data store path"));
        }
    }
    Ok(())
}

fn ensure_root_directory(path: PathBuf) -> CoreResult<PathBuf> {
    if !path.is_absolute() {
        return Err(data_error("data root must be an absolute directory"));
    }
    match std::fs::symlink_metadata(&path) {
        Ok(target) => {
            if is_link_like(&target) || !target.is_dir() {
                return Err(data_error("data root is not an absolute directory"));
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            std::fs::create_dir_all(&path)
                .map_err(|_| data_error("failed to create data root directory"))?;
            let target = std::fs::symlink_metadata(&path)
                .map_err(|_| data_error("failed to inspect data root directory"))?;
            if is_link_like(&target) || !target.is_dir() {
                return Err(data_error("data root is not an absolute directory"));
            }
        }
        Err(_) => return Err(data_error("failed to inspect data root directory")),
    }
    let canonical = std::fs::canonicalize(&path)
        .map_err(|_| data_error("failed to resolve data root directory"))?;
    let metadata = std::fs::metadata(&canonical)
        .map_err(|_| data_error("failed to inspect data root directory"))?;
    if !metadata.is_dir() || !canonical.is_absolute() {
        return Err(data_error("data root is not an absolute directory"));
    }
    validate_real_directory(&canonical)?;
    Ok(canonical)
}

fn validate_real_directory(path: &Path) -> CoreResult<()> {
    let metadata = std::fs::symlink_metadata(path)
        .map_err(|_| data_error("failed to inspect data store directory"))?;
    if is_link_like(&metadata) || !metadata.is_dir() {
        return Err(data_error("data store path is not a real directory"));
    }
    let canonical = std::fs::canonicalize(path)
        .map_err(|_| data_error("failed to resolve data store directory"))?;
    if !canonical.is_absolute() || canonical != path {
        return Err(data_error("data store directory is not canonical"));
    }
    Ok(())
}

fn validate_child_component(component: &str) -> CoreResult<()> {
    if component.is_empty()
        || component == "."
        || component == ".."
        || component.as_bytes().contains(&0)
        || component.as_bytes().contains(&b'/')
        || component.as_bytes().contains(&b'\\')
    {
        return Err(data_error("invalid data store child name"));
    }
    Ok(())
}

fn validate_existing_child_directory(
    parent: &Path,
    component: &str,
) -> CoreResult<Option<PathBuf>> {
    validate_child_component(component)?;
    let path = parent.join(component);
    match std::fs::symlink_metadata(&path) {
        Ok(metadata) => {
            if is_link_like(&metadata) || !metadata.is_dir() {
                return Err(data_error("data store path is not a real directory"));
            }
            let canonical = std::fs::canonicalize(&path)
                .map_err(|_| data_error("failed to resolve data store directory"))?;
            if !canonical.is_absolute()
                || canonical != path
                || canonical.parent() != Some(parent)
            {
                return Err(data_error("data store directory escapes its parent"));
            }
            Ok(Some(canonical))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(data_error("failed to inspect data store directory")),
    }
}

fn ensure_real_child_directory(parent: &Path, component: &str) -> CoreResult<PathBuf> {
    validate_child_component(component)?;
    validate_real_directory(parent)?;
    let path = parent.join(component);
    match std::fs::symlink_metadata(&path) {
        Ok(metadata) => {
            if is_link_like(&metadata) || !metadata.is_dir() {
                return Err(data_error("data store path is not a real directory"));
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            match std::fs::create_dir(&path) {
                Ok(()) => {}
                Err(create_error) if create_error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(_) => return Err(data_error("failed to create data store directory")),
            }
            let metadata = std::fs::symlink_metadata(&path)
                .map_err(|_| data_error("failed to inspect data store directory"))?;
            if is_link_like(&metadata) || !metadata.is_dir() {
                return Err(data_error("data store path is not a real directory"));
            }
        }
        Err(_) => return Err(data_error("failed to inspect data store directory")),
    }
    let canonical = std::fs::canonicalize(&path)
        .map_err(|_| data_error("failed to resolve data store directory"))?;
    if !canonical.is_absolute()
        || canonical != path
        || canonical.parent() != Some(parent)
    {
        return Err(data_error("data store directory escapes its parent"));
    }
    Ok(canonical)
}

fn ensure_regular_or_missing(path: &Path) -> CoreResult<()> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) => {
            if is_link_like(&metadata) || !metadata.is_file() {
                return Err(data_error("namespace data path is not a regular file"));
            }
            Ok(())
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(_) => Err(data_error("failed to inspect namespace data")),
    }
}

pub(crate) fn namespace_gate(data_path: PathBuf) -> Arc<tokio::sync::Mutex<()>> {
    static GATES: LazyLock<Mutex<HashMap<PathBuf, Weak<tokio::sync::Mutex<()>>>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));
    let mut gates = lock_or_recover(&GATES);
    if let Some(existing) = gates.get(&data_path).and_then(Weak::upgrade) {
        return existing;
    }
    if gates.len() >= 256 {
        gates.retain(|_, weak| weak.strong_count() > 0);
    }
    let created = Arc::new(tokio::sync::Mutex::new(()));
    gates.insert(data_path, Arc::downgrade(&created));
    created
}

fn lock_or_recover<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

enum CommitResult {
    Committed,
    DurabilityFailed(CoreError),
}

fn commit_snapshot_sync(
    namespaces_dir: &Path,
    namespace: &str,
    encoded: &[u8],
    handoff: &CommitHandoff,
    hooks: &CommitHooks,
) -> CoreResult<CommitResult> {
    #[cfg(test)]
    let _finish = FinishGuard(hooks.clone());
    #[cfg(not(test))]
    let _ = hooks;
    if handoff.is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    let target = namespaces_dir.join(format!("{namespace}.json"));
    validate_real_directory(namespaces_dir)?;
    ensure_regular_or_missing(&target)?;
    let (temporary, mut file) = create_staging_file(namespaces_dir, namespace)?;
    let write_result = (|| -> std::io::Result<()> {
        use std::io::Write;
        file.write_all(encoded)?;
        file.flush()?;
        file.sync_all()?;
        Ok(())
    })();
    drop(file);
    if write_result.is_err() {
        let _ = std::fs::remove_file(&temporary);
        return Err(data_error("failed to write namespace staging file"));
    }
    validate_real_directory(namespaces_dir)?;
    ensure_regular_or_missing(&target)?;
    #[cfg(test)]
    hooks.run_pre_rename();
    if let Err(error) = validate_real_directory(namespaces_dir)
        .and_then(|()| ensure_regular_or_missing(&target))
    {
        let _ = std::fs::remove_file(&temporary);
        return Err(error);
    }
    // Single atomic cancellation-versus-commit handoff immediately before rename. Caller drop
    // can only transition OPEN -> CANCELLED; a successful worker transition OPEN -> COMMITTING
    // makes publication and durability non-cancellable while retaining namespace gate
    // serialization.
    if !handoff.begin_commit() {
        let _ = std::fs::remove_file(&temporary);
        return Err(CoreError::Cancelled);
    }
    #[cfg(test)]
    hooks.run_after_handoff();
    #[cfg(test)]
    if hooks.fail_rename {
        let _ = std::fs::remove_file(&temporary);
        return Err(data_error("failed to publish namespace snapshot"));
    }
    if std::fs::rename(&temporary, &target).is_err() {
        let _ = std::fs::remove_file(&temporary);
        return Err(data_error("failed to publish namespace snapshot"));
    }
    // Commit handoff won: publication and the durability barrier are non-cancellable.
    #[cfg(test)]
    hooks.run_after_rename();
    #[cfg(test)]
    if hooks.fail_parent_directory_sync {
        return Ok(CommitResult::DurabilityFailed(data_error(
            "failed to sync namespace directory",
        )));
    }
    match sync_parent_directory(&target) {
        Ok(()) => Ok(CommitResult::Committed),
        Err(source) => Ok(CommitResult::DurabilityFailed(source)),
    }
}

fn create_staging_file(
    namespaces_dir: &Path,
    namespace: &str,
) -> CoreResult<(PathBuf, std::fs::File)> {
    let process = std::process::id();
    for _ in 0..1024 {
        let counter = STAGING_COUNTER.fetch_add(1, Ordering::Relaxed);
        let temporary = namespaces_dir.join(format!(".{namespace}.{process}.{counter}.tmp"));
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)
        {
            Ok(file) => return Ok((temporary, file)),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(_) => return Err(data_error("failed to create namespace staging file")),
        }
    }
    Err(data_error("failed to allocate unique namespace staging file"))
}

#[cfg(unix)]
fn sync_parent_directory(target: &Path) -> CoreResult<()> {
    let parent = target
        .parent()
        .ok_or_else(|| data_error("namespace directory is missing"))?;
    let directory = std::fs::File::open(parent)
        .map_err(|_| data_error("failed to open namespace directory"))?;
    directory
        .sync_all()
        .map_err(|_| data_error("failed to sync namespace directory"))
}

#[cfg(not(unix))]
fn sync_parent_directory(_target: &Path) -> CoreResult<()> {
    Ok(())
}

/// Test-only fault-injection hooks for deterministic cancellation and durability tests.
#[derive(Clone, Default)]
pub(crate) struct CommitHooks {
    #[cfg(test)]
    pub(crate) pre_rename: Option<Arc<dyn Fn() + Send + Sync>>,
    #[cfg(test)]
    pub(crate) after_handoff: Option<Arc<dyn Fn() + Send + Sync>>,
    #[cfg(test)]
    pub(crate) after_rename: Option<Arc<dyn Fn() + Send + Sync>>,
    #[cfg(test)]
    pub(crate) fail_rename: bool,
    #[cfg(test)]
    pub(crate) fail_parent_directory_sync: bool,
    #[cfg(test)]
    pub(crate) on_finish: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl CommitHooks {
    #[cfg(test)]
    fn run_pre_rename(&self) {
        if let Some(hook) = &self.pre_rename {
            hook();
        }
    }

    #[cfg(test)]
    fn run_after_handoff(&self) {
        if let Some(hook) = &self.after_handoff {
            hook();
        }
    }

    #[cfg(test)]
    fn run_after_rename(&self) {
        if let Some(hook) = &self.after_rename {
            hook();
        }
    }

    #[cfg(test)]
    fn finish(&self) {
        if let Some(hook) = &self.on_finish {
            hook();
        }
    }
}

#[cfg(test)]
struct FinishGuard(CommitHooks);

#[cfg(test)]
impl Drop for FinishGuard {
    fn drop(&mut self) {
        self.0.finish();
    }
}
