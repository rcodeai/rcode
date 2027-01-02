//! UUID workspace storage layout, on-demand binding scan, lazy atomic workspace creation,
//! and transaction-scoped relocation (`DST-API-06`, `DST-INV-03`, `PROTO-API-15`).
//!
//! Workspace storage lives directly beneath `<DataRoot>/workspaces/<uuid-v4>/` with closed
//! `metadata.json` binding metadata and no persisted index. Reads (`lookup`/`list`) never create
//! directories; `ensure` lazily creates one complete workspace tree atomically; relocation is
//! reachable only through a gate-held [`WorkspaceStorageTransaction`] and rewrites only
//! `metadata.json`. All workspace metadata and namespace operations serialize through the one
//! DataStore-owned workspace gate.

use crate::storage::{ActiveDataStore, CommitHooks};
use async_trait::async_trait;
use rcode_core::{CoreError, CoreResult};
use rcode_protocol::{
    MoveOutcome, WorkspaceNamespaces, WorkspaceStorage, WorkspaceStorageEntry,
    WorkspaceStorageMetadata, WorkspaceStorageTransaction,
};
use std::collections::HashSet;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;
use uuid::{Uuid, Version};

const METADATA_FILE: &str = "metadata.json";
const DATA_STORE_DIR: &str = "data_store";
const NAMESPACES_DIR: &str = "namespaces";
const SESSIONS_DIR: &str = "sessions";
const METADATA_MAX_BYTES: u64 = 1_048_576;

const HANDOFF_OPEN: u8 = 0;
const HANDOFF_CANCELLED: u8 = 1;
const HANDOFF_COMMITTING: u8 = 2;

static STAGING_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Single atomic cancellation-versus-commit handoff immediately before a publication rename.
/// Caller-future drop may only transition `OPEN -> CANCELLED`; a successful worker transition
/// `OPEN -> COMMITTING` makes publication and the post-publish durability barrier
/// non-cancellable while the running worker still retains gate serialization.
struct WorkspaceHandoff {
    state: AtomicU8,
}

impl WorkspaceHandoff {
    fn new() -> Arc<Self> {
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

struct WorkspaceCancelOnDrop {
    handoff: Arc<WorkspaceHandoff>,
}

impl WorkspaceCancelOnDrop {
    fn new(handoff: Arc<WorkspaceHandoff>) -> Self {
        Self { handoff }
    }
}

impl Drop for WorkspaceCancelOnDrop {
    fn drop(&mut self) {
        let _ = self.handoff.cancel();
    }
}

#[cfg(test)]
mod test_hooks {
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::sync::mpsc::{self, Receiver, Sender};
    use std::sync::{Arc, LazyLock, Mutex, MutexGuard};
    use std::time::Duration;

    pub(crate) struct BlockGate {
        entered: Mutex<Sender<()>>,
        release: Mutex<Receiver<()>>,
    }

    impl BlockGate {
        pub(crate) fn new() -> (Arc<Self>, Receiver<()>, Sender<()>) {
            let (entered_tx, entered_rx) = mpsc::channel();
            let (release_tx, release_rx) = mpsc::channel();
            (
                Arc::new(Self {
                    entered: Mutex::new(entered_tx),
                    release: Mutex::new(release_rx),
                }),
                entered_rx,
                release_tx,
            )
        }

        pub(crate) fn wait(&self) {
            let sender = self
                .entered
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let _ = sender.send(());
            drop(sender);
            let receiver = self
                .release
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let _ = receiver.recv_timeout(Duration::from_secs(10));
        }
    }

    #[derive(Default)]
    struct Hooks {
        fail_ensure_before_publish: bool,
        fail_relocate_before_publish: bool,
        fail_ensure_workspaces_parent_sync: bool,
        fail_relocate_post_publish_sync: bool,
        fail_relocate_open_sync_directory: bool,
        block_ensure_before_commit: Option<Arc<BlockGate>>,
        block_relocate_before_commit: Option<Arc<BlockGate>>,
        ensure_warnings: usize,
    }

    impl Hooks {
        fn is_empty(&self) -> bool {
            !self.fail_ensure_before_publish
                && !self.fail_relocate_before_publish
                && !self.fail_ensure_workspaces_parent_sync
                && !self.fail_relocate_post_publish_sync
                && !self.fail_relocate_open_sync_directory
                && self.block_ensure_before_commit.is_none()
                && self.block_relocate_before_commit.is_none()
                && self.ensure_warnings == 0
        }
    }

    static HOOKS: LazyLock<Mutex<HashMap<PathBuf, Hooks>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));

    fn lock() -> MutexGuard<'static, HashMap<PathBuf, Hooks>> {
        HOOKS
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn with_hooks<R>(root: &Path, action: impl FnOnce(&mut Hooks) -> R) -> R {
        let mut hooks = lock();
        let entry = hooks.entry(root.to_path_buf()).or_default();
        let result = action(entry);
        let empty = entry.is_empty();
        if empty {
            hooks.remove(root);
        }
        result
    }

    pub(crate) fn set_fail_ensure(root: &Path) {
        with_hooks(root, |hooks| hooks.fail_ensure_before_publish = true);
    }

    pub(crate) fn set_fail_relocate(root: &Path) {
        with_hooks(root, |hooks| hooks.fail_relocate_before_publish = true);
    }

    pub(crate) fn set_fail_ensure_workspaces_parent_sync(root: &Path) {
        with_hooks(root, |hooks| hooks.fail_ensure_workspaces_parent_sync = true);
    }

    pub(crate) fn set_fail_relocate_post_publish_sync(root: &Path) {
        with_hooks(root, |hooks| hooks.fail_relocate_post_publish_sync = true);
    }

    pub(crate) fn set_fail_relocate_open_sync_directory(root: &Path) {
        with_hooks(root, |hooks| {
            hooks.fail_relocate_open_sync_directory = true
        });
    }

    pub(crate) fn set_block_ensure(root: &Path, gate: Arc<BlockGate>) {
        with_hooks(root, |hooks| {
            hooks.block_ensure_before_commit = Some(gate)
        });
    }

    pub(crate) fn set_block_relocate(root: &Path, gate: Arc<BlockGate>) {
        with_hooks(root, |hooks| {
            hooks.block_relocate_before_commit = Some(gate)
        });
    }

    pub(crate) fn take_fail_ensure(root: &Path) -> bool {
        with_hooks(root, |hooks| {
            std::mem::take(&mut hooks.fail_ensure_before_publish)
        })
    }

    pub(crate) fn take_fail_relocate(root: &Path) -> bool {
        with_hooks(root, |hooks| {
            std::mem::take(&mut hooks.fail_relocate_before_publish)
        })
    }

    pub(crate) fn take_fail_ensure_workspaces_parent_sync(root: &Path) -> bool {
        with_hooks(root, |hooks| {
            std::mem::take(&mut hooks.fail_ensure_workspaces_parent_sync)
        })
    }

    pub(crate) fn take_fail_relocate_post_publish_sync(root: &Path) -> bool {
        with_hooks(root, |hooks| {
            std::mem::take(&mut hooks.fail_relocate_post_publish_sync)
        })
    }

    pub(crate) fn take_fail_relocate_open_sync_directory(root: &Path) -> bool {
        with_hooks(root, |hooks| {
            std::mem::take(&mut hooks.fail_relocate_open_sync_directory)
        })
    }

    pub(crate) fn take_block_ensure(root: &Path) -> Option<Arc<BlockGate>> {
        with_hooks(root, |hooks| {
            hooks.block_ensure_before_commit.take()
        })
    }

    pub(crate) fn take_block_relocate(root: &Path) -> Option<Arc<BlockGate>> {
        with_hooks(root, |hooks| {
            hooks.block_relocate_before_commit.take()
        })
    }

    pub(crate) fn record_ensure_warning(root: &Path) {
        with_hooks(root, |hooks| hooks.ensure_warnings += 1);
    }

    pub(crate) fn take_ensure_warnings(root: &Path) -> usize {
        with_hooks(root, |hooks| std::mem::take(&mut hooks.ensure_warnings))
    }
}

fn workspace_error(message: &'static str) -> CoreError {
    CoreError::External {
        extension: "data_store".to_string(),
        message: message.to_string(),
    }
}

fn is_link_like(metadata: &fs::Metadata) -> bool {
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

/// Lexical canonical absolute path rule: nonempty, absolute, NUL-free, and composed only of
/// root/prefix/normal components (no `.` or `..` traversal).
fn is_lexically_canonical_absolute(path: &Path) -> bool {
    let bytes = path.as_os_str().as_encoded_bytes();
    if bytes.is_empty() || bytes.contains(&0) || !path.is_absolute() {
        return false;
    }
    path.components().all(|component| {
        matches!(
            component,
            Component::Prefix(_) | Component::RootDir | Component::Normal(_)
        )
    })
}

fn validate_lexical_directory_arg(directory: &Path) -> CoreResult<()> {
    if !is_lexically_canonical_absolute(directory) {
        return Err(workspace_error(
            "workspace directory must be a canonical absolute path",
        ));
    }
    Ok(())
}

/// Exactly one lowercase hyphenated UUIDv4 spelling.
fn is_workspace_id(value: &str) -> bool {
    let Ok(parsed) = Uuid::parse_str(value) else {
        return false;
    };
    parsed.get_version() == Some(Version::Random)
        && value.len() == 36
        && value == parsed.hyphenated().to_string()
}

fn validate_real_directory(path: &Path) -> CoreResult<()> {
    let metadata = fs::symlink_metadata(path)
        .map_err(|_| workspace_error("workspace path is not a real directory"))?;
    if is_link_like(&metadata) || !metadata.is_dir() {
        return Err(workspace_error("workspace path is not a real directory"));
    }
    let canonical = fs::canonicalize(path)
        .map_err(|_| workspace_error("failed to resolve workspace directory"))?;
    if !canonical.is_absolute() || canonical != path {
        return Err(workspace_error("workspace directory is not canonical"));
    }
    Ok(())
}

/// Requires an existing real canonical absolute directory (never a symlink or file).
fn validate_canonical_existing_directory(directory: &Path) -> CoreResult<()> {
    validate_lexical_directory_arg(directory)?;
    let metadata = fs::symlink_metadata(directory)
        .map_err(|_| workspace_error("workspace directory is not an existing directory"))?;
    if is_link_like(&metadata) || !metadata.is_dir() {
        return Err(workspace_error(
            "workspace directory is not an existing directory",
        ));
    }
    let canonical = fs::canonicalize(directory)
        .map_err(|_| workspace_error("failed to resolve workspace directory"))?;
    if !canonical.is_absolute() || canonical != directory {
        return Err(workspace_error("workspace directory is not canonical"));
    }
    Ok(())
}

/// Read-only lookup rule: an existing target must be a real canonical directory (no
/// symlink/non-directory alias); an absent canonical directory is simply unbound.
fn validate_existing_directory_if_present(directory: &Path) -> CoreResult<()> {
    validate_lexical_directory_arg(directory)?;
    match fs::symlink_metadata(directory) {
        Ok(metadata) => {
            if is_link_like(&metadata) || !metadata.is_dir() {
                return Err(workspace_error(
                    "workspace directory is not a canonical directory",
                ));
            }
            let canonical = fs::canonicalize(directory)
                .map_err(|_| workspace_error("failed to resolve workspace directory"))?;
            if !canonical.is_absolute() || canonical != directory {
                return Err(workspace_error("workspace directory is not canonical"));
            }
            Ok(())
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(_) => Err(workspace_error("failed to inspect workspace directory")),
    }
}

fn validate_child_component(component: &str) -> CoreResult<()> {
    if component.is_empty()
        || component == "."
        || component == ".."
        || component.as_bytes().contains(&0)
        || component.as_bytes().contains(&b'/')
        || component.as_bytes().contains(&b'\\')
    {
        return Err(workspace_error("invalid workspace child name"));
    }
    Ok(())
}

/// Validates the lexical containment of `<canonical_root>/workspaces` beneath its root.
fn validate_workspaces_lexical(canonical_root: &Path, workspaces_root: &Path) -> CoreResult<()> {
    if !is_lexically_canonical_absolute(canonical_root)
        || !is_lexically_canonical_absolute(workspaces_root)
        || workspaces_root == canonical_root
        || workspaces_root.parent() != Some(canonical_root)
    {
        return Err(workspace_error("workspaces directory escapes the data root"));
    }
    Ok(())
}

/// Reports whether a real, non-symlink, canonical `workspaces` directory exists. An absent
/// directory returns `Ok(false)` and is never created.
fn inspect_workspaces_root(canonical_root: &Path, workspaces_root: &Path) -> CoreResult<bool> {
    validate_workspaces_lexical(canonical_root, workspaces_root)?;
    match fs::symlink_metadata(workspaces_root) {
        Ok(metadata) => {
            if is_link_like(&metadata) || !metadata.is_dir() {
                return Err(workspace_error(
                    "workspaces directory is not a real directory",
                ));
            }
            validate_real_directory(workspaces_root)?;
            Ok(true)
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(_) => Err(workspace_error("failed to inspect workspaces directory")),
    }
}

fn read_metadata_sync(root: &Path) -> CoreResult<WorkspaceStorageMetadata> {
    let metadata_path = root.join(METADATA_FILE);
    let metadata = fs::symlink_metadata(&metadata_path)
        .map_err(|_| workspace_error("workspace metadata is missing"))?;
    if is_link_like(&metadata) || !metadata.is_file() {
        return Err(workspace_error(
            "workspace metadata is not a regular file",
        ));
    }
    if metadata.len() > METADATA_MAX_BYTES {
        return Err(workspace_error("workspace metadata is too large"));
    }
    let file = OpenOptions::new()
        .read(true)
        .open(&metadata_path)
        .map_err(|_| workspace_error("failed to open workspace metadata"))?;
    let opened = file
        .metadata()
        .map_err(|_| workspace_error("failed to inspect workspace metadata"))?;
    if !opened.is_file() {
        return Err(workspace_error(
            "workspace metadata is not a regular file",
        ));
    }
    let mut bytes = Vec::new();
    file.take(METADATA_MAX_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| workspace_error("failed to read workspace metadata"))?;
    if bytes.len() as u64 > METADATA_MAX_BYTES {
        return Err(workspace_error("workspace metadata is too large"));
    }
    let decoded: WorkspaceStorageMetadata = serde_json::from_slice(&bytes)
        .map_err(|_| workspace_error("workspace metadata is invalid"))?;
    if !is_lexically_canonical_absolute(&decoded.directory) {
        return Err(workspace_error(
            "workspace metadata directory is not canonical",
        ));
    }
    match fs::symlink_metadata(&decoded.directory) {
        Ok(metadata) => {
            if is_link_like(&metadata) || !metadata.is_dir() {
                return Err(workspace_error(
                    "workspace metadata directory is not a real directory",
                ));
            }
            let canonical = fs::canonicalize(&decoded.directory).map_err(|_| {
                workspace_error("failed to resolve workspace metadata directory")
            })?;
            if !canonical.is_absolute() || canonical != decoded.directory {
                return Err(workspace_error(
                    "workspace metadata directory is not canonical",
                ));
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(_) => {
            return Err(workspace_error(
                "failed to inspect workspace metadata directory",
            ))
        }
    }
    Ok(decoded)
}

fn scan_entries_sync(active: &ActiveDataStore) -> CoreResult<Vec<WorkspaceStorageEntry>> {
    let canonical_root = active.canonical_root();
    let workspaces_root = active.workspaces_root();
    validate_real_directory(canonical_root)?;
    if !inspect_workspaces_root(canonical_root, &workspaces_root)? {
        return Ok(Vec::new());
    }
    let read_dir = fs::read_dir(&workspaces_root)
        .map_err(|_| workspace_error("failed to read workspaces directory"))?;
    let mut entries = Vec::new();
    let mut directories = HashSet::new();
    for child in read_dir {
        let child = child.map_err(|_| workspace_error("failed to read workspaces directory"))?;
        let name = child
            .file_name()
            .into_string()
            .map_err(|_| workspace_error("workspace storage entry name is invalid"))?;
        if !is_workspace_id(&name) {
            return Err(workspace_error(
                "workspace storage contains an unexpected entry",
            ));
        }
        let root = workspaces_root.join(&name);
        validate_real_directory(&root)?;
        if root.parent() != Some(workspaces_root.as_path()) {
            return Err(workspace_error(
                "workspace directory escapes the workspaces root",
            ));
        }
        let metadata = read_metadata_sync(&root)?;
        if !directories.insert(metadata.directory.clone()) {
            return Err(workspace_error("duplicate workspace directory binding"));
        }
        entries.push(WorkspaceStorageEntry {
            id: name,
            directory: metadata.directory,
            root,
        });
    }
    entries.sort_by(|left, right| {
        left.directory
            .cmp(&right.directory)
            .then_with(|| left.id.cmp(&right.id))
    });
    Ok(entries)
}

fn create_real_child_directory(parent: &Path, component: &str) -> CoreResult<PathBuf> {
    validate_child_component(component)?;
    validate_real_directory(parent)?;
    let path = parent.join(component);
    match fs::symlink_metadata(&path) {
        Ok(metadata) => {
            if is_link_like(&metadata) || !metadata.is_dir() {
                return Err(workspace_error("workspace path is not a real directory"));
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            match fs::create_dir(&path) {
                Ok(()) => {}
                Err(create_error) if create_error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(_) => return Err(workspace_error("failed to create workspace directory")),
            }
            let metadata = fs::symlink_metadata(&path)
                .map_err(|_| workspace_error("failed to inspect workspace directory"))?;
            if is_link_like(&metadata) || !metadata.is_dir() {
                return Err(workspace_error("workspace path is not a real directory"));
            }
        }
        Err(_) => return Err(workspace_error("failed to inspect workspace directory")),
    }
    validate_real_directory(&path)?;
    if path.parent() != Some(parent) {
        return Err(workspace_error("workspace directory escapes its parent"));
    }
    Ok(path)
}

fn ensure_workspaces_root(canonical_root: &Path, workspaces_root: &Path) -> CoreResult<PathBuf> {
    validate_workspaces_lexical(canonical_root, workspaces_root)?;
    validate_real_directory(canonical_root)?;
    match fs::symlink_metadata(workspaces_root) {
        Ok(metadata) => {
            if is_link_like(&metadata) || !metadata.is_dir() {
                return Err(workspace_error(
                    "workspaces directory is not a real directory",
                ));
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            match fs::create_dir(workspaces_root) {
                Ok(()) => {}
                Err(create_error) if create_error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(_) => return Err(workspace_error("failed to create workspaces directory")),
            }
            sync_directory(canonical_root)?;
        }
        Err(_) => return Err(workspace_error("failed to inspect workspaces directory")),
    }
    validate_real_directory(workspaces_root)?;
    if workspaces_root.parent() != Some(canonical_root) {
        return Err(workspace_error("workspaces directory escapes the data root"));
    }
    Ok(workspaces_root.to_path_buf())
}

fn encode_metadata(directory: &Path) -> CoreResult<Vec<u8>> {
    let metadata = WorkspaceStorageMetadata {
        directory: directory.to_path_buf(),
    };
    serde_json::to_vec(&metadata)
        .map_err(|_| workspace_error("failed to encode workspace metadata"))
}

fn write_new_metadata_file(path: &Path, directory: &Path) -> CoreResult<()> {
    let encoded = encode_metadata(directory)?;
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(|_| workspace_error("failed to create workspace metadata"))?;
    file.write_all(&encoded)
        .map_err(|_| workspace_error("failed to write workspace metadata"))?;
    file.flush()
        .map_err(|_| workspace_error("failed to write workspace metadata"))?;
    file.sync_all()
        .map_err(|_| workspace_error("failed to sync workspace metadata"))?;
    Ok(())
}

/// Builds one complete workspace tree under a fresh private staging directory at the canonical
/// DataRoot sibling level, outside `<DataRoot>/workspaces/`, so a crash or failure before
/// publication can never leave a non-UUID child inside the scanned workspaces root while still
/// allowing one same-filesystem atomic directory rename into `<DataRoot>/workspaces/<uuid>`.
struct StagingDir {
    path: PathBuf,
    active: bool,
}

impl StagingDir {
    fn create(parent: &Path) -> CoreResult<Self> {
        validate_real_directory(parent)?;
        for _ in 0..1024 {
            let counter = STAGING_COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = parent.join(format!(
                ".workspace-staging-{}-{counter}.tmp",
                std::process::id()
            ));
            match fs::create_dir(&path) {
                Ok(()) => {
                    if path.parent() != Some(parent) {
                        let _ = fs::remove_dir(&path);
                        return Err(workspace_error(
                            "workspace staging directory escapes its parent",
                        ));
                    }
                    if let Err(error) = validate_real_directory(&path) {
                        let _ = fs::remove_dir(&path);
                        return Err(error);
                    }
                    return Ok(Self { path, active: true });
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(_) => {
                    return Err(workspace_error("failed to create workspace staging directory"))
                }
            }
        }
        Err(workspace_error(
            "failed to allocate workspace staging directory",
        ))
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for StagingDir {
    fn drop(&mut self) {
        if self.active {
            let _ = fs::remove_dir_all(&self.path);
        }
    }
}

fn log_committed_durability_warning(canonical_root: &Path) {
    #[cfg(test)]
    test_hooks::record_ensure_warning(canonical_root);
    #[cfg(not(test))]
    let _ = canonical_root;
    tracing::warn!("workspace publication committed but required directory sync failed");
}

fn ensure_sync(
    active: &ActiveDataStore,
    directory: &Path,
    handoff: &WorkspaceHandoff,
    log_warning: bool,
) -> CoreResult<MoveOutcome<WorkspaceStorageEntry>> {
    validate_canonical_existing_directory(directory)?;
    let existing = scan_entries_sync(active)?;
    if let Some(entry) = existing
        .iter()
        .find(|entry| entry.directory.as_path() == directory)
    {
        return Ok(MoveOutcome {
            value: entry.clone(),
            durability_warning: false,
        });
    }
    if handoff.is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    let canonical_root = active.canonical_root();
    let workspaces_root = active.workspaces_root();
    let workspaces_root = ensure_workspaces_root(canonical_root, &workspaces_root)?;
    let mut staging = StagingDir::create(canonical_root)?;
    let data_store = create_real_child_directory(staging.path(), DATA_STORE_DIR)?;
    let namespaces = create_real_child_directory(&data_store, NAMESPACES_DIR)?;
    let sessions = create_real_child_directory(staging.path(), SESSIONS_DIR)?;
    write_new_metadata_file(&staging.path().join(METADATA_FILE), directory)?;
    sync_directory(&namespaces)?;
    sync_directory(&data_store)?;
    sync_directory(&sessions)?;
    sync_directory(staging.path())?;
    let id = loop {
        let id = Uuid::new_v4().to_string();
        match fs::symlink_metadata(workspaces_root.join(&id)) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => break id,
            Ok(_) => continue,
            Err(_) => return Err(workspace_error("failed to inspect workspace target")),
        }
    };
    #[cfg(test)]
    if let Some(gate) = test_hooks::take_block_ensure(active.canonical_root()) {
        gate.wait();
    }
    #[cfg(test)]
    if test_hooks::take_fail_ensure(active.canonical_root()) {
        return Err(workspace_error("injected workspace publish failure"));
    }
    if handoff.is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    // Pre-open the published workspace directory and its parent chain (`workspaces` and
    // `DataRoot`) before the commit handoff. Once the rename commits, all three directories are
    // synced; any failure on that chain is reported through the committed warning channel.
    let root_handle = match open_directory_for_sync(staging.path()) {
        Ok(handle) => handle,
        Err(error) => return Err(error),
    };
    let workspaces_handle = match open_directory_for_sync(&workspaces_root) {
        Ok(handle) => handle,
        Err(error) => return Err(error),
    };
    let canonical_handle = match open_directory_for_sync(canonical_root) {
        Ok(handle) => handle,
        Err(error) => return Err(error),
    };
    if !handoff.begin_commit() {
        return Err(CoreError::Cancelled);
    }
    let root = workspaces_root.join(&id);
    if fs::rename(staging.path(), &root).is_err() {
        return Err(workspace_error("failed to publish workspace directory"));
    }
    staging.disarm();
    #[cfg(test)]
    let injected_parent_sync_failure =
        test_hooks::take_fail_ensure_workspaces_parent_sync(active.canonical_root());
    #[cfg(not(test))]
    let injected_parent_sync_failure = false;
    let workspaces_sync = sync_open_directory(workspaces_handle);
    let canonical_sync = sync_open_directory(canonical_handle);
    let root_sync = sync_open_directory(root_handle);
    let durability_warning = workspaces_sync.is_err()
        || canonical_sync.is_err()
        || root_sync.is_err()
        || injected_parent_sync_failure;
    if durability_warning && log_warning {
        log_committed_durability_warning(active.canonical_root());
    }
    Ok(MoveOutcome {
        value: WorkspaceStorageEntry {
            id,
            directory: directory.to_path_buf(),
            root,
        },
        durability_warning,
    })
}

fn create_staging_file(directory: &Path) -> CoreResult<(PathBuf, File)> {
    let process = std::process::id();
    for _ in 0..1024 {
        let counter = STAGING_COUNTER.fetch_add(1, Ordering::Relaxed);
        let temporary = directory.join(format!(".metadata.{process}.{counter}.tmp"));
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)
        {
            Ok(file) => return Ok((temporary, file)),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(_) => return Err(workspace_error("failed to create workspace staging file")),
        }
    }
    Err(workspace_error(
        "failed to allocate workspace staging file",
    ))
}

fn require_regular_metadata_target(root: &Path) -> CoreResult<PathBuf> {
    let target = root.join(METADATA_FILE);
    let metadata = fs::symlink_metadata(&target)
        .map_err(|_| workspace_error("workspace metadata is missing"))?;
    if is_link_like(&metadata) || !metadata.is_file() {
        return Err(workspace_error(
            "workspace metadata is not a regular file",
        ));
    }
    Ok(target)
}

/// Rewrites `metadata.json` atomically. Returns `Ok(durability_warning)` only after the rename
/// has committed; every error path removes the staging file and leaves the prior metadata
/// intact. The target directory sync handle is opened before the commit handoff/rename so an
/// open failure is a zero-mutation pre-commit error, while a later sync failure is reported as a
/// committed durability warning instead of an error.
fn write_metadata_atomic(
    root: &Path,
    directory: &Path,
    handoff: &WorkspaceHandoff,
    fail_before_publish: bool,
    fail_open_sync_directory: bool,
    fail_post_publish_sync: bool,
) -> CoreResult<bool> {
    validate_real_directory(root)?;
    let _ = require_regular_metadata_target(root)?;
    let encoded = encode_metadata(directory)?;
    let (temporary, mut file) = create_staging_file(root)?;
    let write_result = (|| -> io::Result<()> {
        file.write_all(&encoded)?;
        file.flush()?;
        file.sync_all()?;
        Ok(())
    })();
    drop(file);
    if write_result.is_err() {
        let _ = fs::remove_file(&temporary);
        return Err(workspace_error("failed to write workspace metadata"));
    }
    validate_real_directory(root)?;
    if let Err(error) = require_regular_metadata_target(root) {
        let _ = fs::remove_file(&temporary);
        return Err(error);
    }
    if fail_before_publish {
        let _ = fs::remove_file(&temporary);
        return Err(workspace_error("injected workspace metadata publish failure"));
    }
    if handoff.is_cancelled() {
        let _ = fs::remove_file(&temporary);
        return Err(CoreError::Cancelled);
    }
    let sync_handle = if fail_open_sync_directory {
        Err(workspace_error("injected workspace directory open failure"))
    } else {
        open_directory_for_sync(root)
    };
    let sync_handle = match sync_handle {
        Ok(handle) => handle,
        Err(error) => {
            let _ = fs::remove_file(&temporary);
            return Err(error);
        }
    };
    // Single atomic cancellation-versus-commit handoff immediately before rename.
    if !handoff.begin_commit() {
        let _ = fs::remove_file(&temporary);
        return Err(CoreError::Cancelled);
    }
    if fs::rename(&temporary, root.join(METADATA_FILE)).is_err() {
        let _ = fs::remove_file(&temporary);
        return Err(workspace_error("failed to publish workspace metadata"));
    }
    // The rename committed: post-publication sync failures are reported as a committed
    // durability warning, never as an error, rollback, or retry.
    let sync_failure = sync_open_directory(sync_handle).is_err() || fail_post_publish_sync;
    Ok(sync_failure)
}

fn relocate_sync(
    active: &ActiveDataStore,
    from: &Path,
    to: &Path,
    handoff: &WorkspaceHandoff,
) -> CoreResult<MoveOutcome<WorkspaceStorageEntry>> {
    validate_lexical_directory_arg(from)?;
    validate_lexical_directory_arg(to)?;
    let entries = scan_entries_sync(active)?;
    let Some(source) = entries
        .iter()
        .find(|entry| entry.directory.as_path() == from)
        .cloned()
    else {
        return Err(workspace_error("workspace directory is not bound"));
    };
    if from == to {
        return Ok(MoveOutcome {
            value: source,
            durability_warning: false,
        });
    }
    validate_canonical_existing_directory(to)?;
    if entries
        .iter()
        .any(|entry| entry.directory.as_path() == to)
    {
        return Err(workspace_error(
            "target workspace directory is already bound",
        ));
    }
    let workspaces_root = active.workspaces_root();
    validate_real_directory(&workspaces_root)?;
    validate_real_directory(&source.root)?;
    if source.root.parent() != Some(workspaces_root.as_path()) {
        return Err(workspace_error(
            "workspace directory escapes the workspaces root",
        ));
    }
    let current = read_metadata_sync(&source.root)?;
    if current.directory != source.directory {
        return Err(workspace_error(
            "workspace binding changed during relocation",
        ));
    }
    #[cfg(test)]
    if let Some(gate) = test_hooks::take_block_relocate(active.canonical_root()) {
        gate.wait();
    }
    #[cfg(test)]
    let fail_before_publish = test_hooks::take_fail_relocate(active.canonical_root());
    #[cfg(not(test))]
    let fail_before_publish = false;
    #[cfg(test)]
    let fail_post_publish_sync =
        test_hooks::take_fail_relocate_post_publish_sync(active.canonical_root());
    #[cfg(not(test))]
    let fail_post_publish_sync = false;
    #[cfg(test)]
    let fail_open_sync_directory =
        test_hooks::take_fail_relocate_open_sync_directory(active.canonical_root());
    #[cfg(not(test))]
    let fail_open_sync_directory = false;
    if handoff.is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    let durability_warning = write_metadata_atomic(
        &source.root,
        to,
        handoff,
        fail_before_publish,
        fail_open_sync_directory,
        fail_post_publish_sync,
    )?;
    Ok(MoveOutcome {
        value: WorkspaceStorageEntry {
            id: source.id,
            directory: to.to_path_buf(),
            root: source.root,
        },
        durability_warning,
    })
}

#[cfg(unix)]
struct DirectorySyncHandle(File);

#[cfg(not(unix))]
struct DirectorySyncHandle;

#[cfg(unix)]
fn open_directory_for_sync(directory: &Path) -> CoreResult<DirectorySyncHandle> {
    File::open(directory)
        .map(DirectorySyncHandle)
        .map_err(|_| workspace_error("failed to open workspace directory"))
}

#[cfg(not(unix))]
fn open_directory_for_sync(_directory: &Path) -> CoreResult<DirectorySyncHandle> {
    Ok(DirectorySyncHandle)
}

#[cfg(unix)]
fn sync_open_directory(handle: DirectorySyncHandle) -> CoreResult<()> {
    handle
        .0
        .sync_all()
        .map_err(|_| workspace_error("failed to sync workspace directory"))
}

#[cfg(not(unix))]
fn sync_open_directory(_handle: DirectorySyncHandle) -> CoreResult<()> {
    Ok(())
}

fn sync_directory(directory: &Path) -> CoreResult<()> {
    let handle = open_directory_for_sync(directory)?;
    sync_open_directory(handle)
}

fn validate_entry_binding_lexical(
    workspaces_root: &Path,
    entry: &WorkspaceStorageEntry,
) -> CoreResult<()> {
    if !is_lexically_canonical_absolute(workspaces_root) {
        return Err(workspace_error("workspaces directory is not canonical"));
    }
    if !is_workspace_id(&entry.id) {
        return Err(workspace_error("workspace id is invalid"));
    }
    let expected = workspaces_root.join(&entry.id);
    if entry.root != expected
        || entry.root == workspaces_root
        || !entry.root.starts_with(workspaces_root)
    {
        return Err(workspace_error(
            "workspace entry root does not match its id",
        ));
    }
    if !is_lexically_canonical_absolute(&entry.directory) {
        return Err(workspace_error(
            "workspace entry directory is not canonical",
        ));
    }
    Ok(())
}

/// Revalidates one bound workspace entry under the workspace gate (filesystem I/O: call only
/// from a blocking worker while holding the gate). A deleted, rebound, symlinked, or corrupt
/// workspace fails closed value-free.
pub(crate) fn revalidate_workspace_binding_sync(
    workspaces_root: &Path,
    id: &str,
    root: &Path,
) -> CoreResult<WorkspaceStorageEntry> {
    if !is_lexically_canonical_absolute(workspaces_root) {
        return Err(workspace_error("workspaces directory is not canonical"));
    }
    let Some(canonical_root) = workspaces_root.parent() else {
        return Err(workspace_error("workspaces directory is not contained"));
    };
    validate_workspaces_lexical(canonical_root, workspaces_root)?;
    validate_real_directory(canonical_root)?;
    if !is_workspace_id(id) {
        return Err(workspace_error("workspace id is invalid"));
    }
    let expected = workspaces_root.join(id);
    if root != expected.as_path() {
        return Err(workspace_error(
            "workspace entry root does not match its id",
        ));
    }
    if !inspect_workspaces_root(canonical_root, workspaces_root)? {
        return Err(workspace_error("workspaces directory is missing"));
    }
    validate_real_directory(root)?;
    if root.parent() != Some(workspaces_root) {
        return Err(workspace_error(
            "workspace directory escapes the workspaces root",
        ));
    }
    let metadata = read_metadata_sync(root)?;
    Ok(WorkspaceStorageEntry {
        id: id.to_string(),
        directory: metadata.directory,
        root: root.to_path_buf(),
    })
}

/// Shared workspace binding handed to the namespace persistence implementation
/// (`workspace_namespaces.rs`). Every namespace operation acquires the workspace gate and
/// revalidates this binding under it before touching `<root>/data_store/namespaces`.
#[derive(Clone)]
pub(crate) struct WorkspaceNamespaceBinding {
    active: Arc<ActiveDataStore>,
    id: String,
    root: PathBuf,
    hooks: CommitHooks,
}

impl WorkspaceNamespaceBinding {
    /// Acquires the one DataStore-owned workspace gate (cancellation-safe).
    pub(crate) async fn lock_gate(&self) -> tokio::sync::OwnedMutexGuard<()> {
        self.active.workspace_gate().lock_owned().await
    }

    /// Revalidates the bound workspace entry under the held gate; must be called from a
    /// blocking worker while holding the guard returned by [`Self::lock_gate`].
    pub(crate) fn revalidate_locked(&self) -> CoreResult<()> {
        revalidate_workspace_binding_sync(&self.active.workspaces_root(), &self.id, &self.root)
            .map(|_| ())
    }

    pub(crate) fn commit_hooks(&self) -> CommitHooks {
        self.hooks.clone()
    }

    pub(crate) fn workspace_root(&self) -> &Path {
        &self.root
    }
}

/// Synchronous zero-I/O factory binding used by `WorkspaceStorage::workspace_namespaces`.
pub(crate) fn namespace_binding(
    active: Arc<ActiveDataStore>,
    entry: &WorkspaceStorageEntry,
    hooks: CommitHooks,
) -> CoreResult<WorkspaceNamespaceBinding> {
    validate_entry_binding_lexical(&active.workspaces_root(), entry)?;
    Ok(WorkspaceNamespaceBinding {
        active,
        id: entry.id.clone(),
        root: entry.root.clone(),
        hooks,
    })
}

/// Shared ownership of one acquired workspace-gate guard. The transaction and each running
/// blocking worker hold an `Arc` clone, so caller-future cancellation or transaction drop never
/// releases the gate until every running worker completes; dropping the last holder releases it.
struct WorkspaceGateHold {
    _guard: std::sync::Mutex<Option<tokio::sync::OwnedMutexGuard<()>>>,
}

impl WorkspaceGateHold {
    fn new(guard: tokio::sync::OwnedMutexGuard<()>) -> Arc<Self> {
        Arc::new(Self {
            _guard: std::sync::Mutex::new(Some(guard)),
        })
    }
}

struct WorkspaceStorageTxn {
    active: Arc<ActiveDataStore>,
    gate: Arc<WorkspaceGateHold>,
    operation_gate: Arc<tokio::sync::Mutex<()>>,
}

impl WorkspaceStorageTxn {
    /// Runs one blocking operation under the single held workspace gate (never reacquiring it).
    /// The operation gate serializes transaction methods even after an earlier method future was
    /// dropped while its blocking worker was still running; both the operation guard and the
    /// shared workspace-gate hold stay in that worker until it finishes.
    async fn run<T: Send + 'static>(
        &mut self,
        operation: impl FnOnce(&ActiveDataStore, &WorkspaceHandoff) -> CoreResult<T> + Send + 'static,
    ) -> CoreResult<T> {
        let operation_guard = Arc::clone(&self.operation_gate).lock_owned().await;
        let active = Arc::clone(&self.active);
        let gate = Arc::clone(&self.gate);
        let handoff = WorkspaceHandoff::new();
        let cancel_guard = WorkspaceCancelOnDrop::new(Arc::clone(&handoff));
        let joined = tokio::task::spawn_blocking(move || {
            let _operation_guard = operation_guard;
            let _gate = gate;
            operation(&active, &handoff)
        })
        .await;
        drop(cancel_guard);
        match joined {
            Ok(result) => result,
            Err(_) => Err(workspace_error("workspace transaction task failed")),
        }
    }
}

#[async_trait]
impl WorkspaceStorageTransaction for WorkspaceStorageTxn {
    async fn list(&mut self) -> CoreResult<Vec<WorkspaceStorageEntry>> {
        self.run(|active, _handoff| scan_entries_sync(active)).await
    }

    async fn ensure(
        &mut self,
        directory: &Path,
    ) -> CoreResult<MoveOutcome<WorkspaceStorageEntry>> {
        validate_lexical_directory_arg(directory)?;
        let directory = directory.to_path_buf();
        self.run(move |active, handoff| ensure_sync(active, &directory, handoff, false))
            .await
    }

    async fn relocate(
        &mut self,
        from: &Path,
        to: &Path,
    ) -> CoreResult<MoveOutcome<WorkspaceStorageEntry>> {
        validate_lexical_directory_arg(from)?;
        validate_lexical_directory_arg(to)?;
        let from = from.to_path_buf();
        let to = to.to_path_buf();
        self.run(move |active, handoff| relocate_sync(active, &from, &to, handoff))
            .await
    }
}

// Spec: PROTO-API-15, DST-API-06
#[async_trait]
impl WorkspaceStorage for crate::DataStoreFacade {
    async fn lookup(&self, directory: &Path) -> CoreResult<Option<WorkspaceStorageEntry>> {
        validate_lexical_directory_arg(directory)?;
        let active = self.active()?;
        let guard = active.workspace_gate().lock_owned().await;
        let directory = directory.to_path_buf();
        tokio::task::spawn_blocking(move || -> CoreResult<Option<WorkspaceStorageEntry>> {
            let _guard = guard;
            validate_existing_directory_if_present(&directory)?;
            let entries = scan_entries_sync(&active)?;
            Ok(entries
                .into_iter()
                .find(|entry| entry.directory == directory))
        })
        .await
        .map_err(|_| workspace_error("workspace lookup task failed"))?
    }

    async fn list(&self) -> CoreResult<Vec<WorkspaceStorageEntry>> {
        let active = self.active()?;
        let guard = active.workspace_gate().lock_owned().await;
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            scan_entries_sync(&active)
        })
        .await
        .map_err(|_| workspace_error("workspace list task failed"))?
    }

    async fn ensure(&self, directory: &Path) -> CoreResult<WorkspaceStorageEntry> {
        validate_lexical_directory_arg(directory)?;
        let active = self.active()?;
        let guard = active.workspace_gate().lock_owned().await;
        let directory = directory.to_path_buf();
        let handoff = WorkspaceHandoff::new();
        let cancel_guard = WorkspaceCancelOnDrop::new(Arc::clone(&handoff));
        let joined = tokio::task::spawn_blocking(move || {
            let _guard = guard;
            ensure_sync(&active, &directory, &handoff, true)
        })
        .await;
        drop(cancel_guard);
        let outcome = joined.map_err(|_| workspace_error("workspace ensure task failed"))??;
        Ok(outcome.value)
    }

    async fn transaction(&self) -> CoreResult<Box<dyn WorkspaceStorageTransaction>> {
        let active = self.active()?;
        let guard = active.workspace_gate().lock_owned().await;
        let gate = WorkspaceGateHold::new(guard);
        let transaction: Box<dyn WorkspaceStorageTransaction> = Box::new(WorkspaceStorageTxn {
            active,
            gate,
            operation_gate: Arc::new(tokio::sync::Mutex::new(())),
        });
        Ok(transaction)
    }

    fn workspace_namespaces(
        &self,
        entry: &WorkspaceStorageEntry,
    ) -> CoreResult<Arc<dyn WorkspaceNamespaces>> {
        let active = self.active()?;
        let binding = namespace_binding(active, entry, self.inner.commit_hooks())?;
        let handle: Arc<dyn WorkspaceNamespaces> = Arc::new(
            crate::workspace_namespaces::WorkspaceNamespaceHandle::new(binding),
        );
        Ok(handle)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::activate_sync;
    use crate::workspace_namespaces::WorkspaceNamespaceHandle;
    use rcode_protocol::{
        DataApplied, DataExpectation, DataMutationOutcome, DataNamespace, WorkspaceNamespaces,
        WorkspaceStorage,
    };
    use std::path::{Path, PathBuf};
    use std::sync::atomic::AtomicBool;
    use std::sync::Arc;
    use std::time::Duration;

    fn assert_external(error: CoreError) {
        match error {
            CoreError::External { extension, .. } => assert_eq!(extension, "data_store"),
            other => panic!("expected data_store External error, got {other:?}"),
        }
    }

    fn fixture_storage(active: Arc<ActiveDataStore>) -> Arc<dyn WorkspaceStorage> {
        let home: crate::home::HomeReader =
            Arc::new(|| -> Option<PathBuf> { None });
        let inner = crate::ExtensionInner {
            home,
            sealed: AtomicBool::new(false),
            active: std::sync::Mutex::new(Some(active)),
            test_hooks: std::sync::Mutex::new(None),
        };
        let facade = Arc::new(crate::DataStoreFacade {
            inner: Arc::new(inner),
        });
        let storage: Arc<dyn WorkspaceStorage> = facade;
        storage
    }

    fn active_fixture() -> (tempfile::TempDir, Arc<ActiveDataStore>, Arc<dyn WorkspaceStorage>) {
        let temp = tempfile::TempDir::new().expect("temp dir");
        let active = Arc::new(activate_sync(temp.path().join("data-root")).expect("activate"));
        let storage = fixture_storage(Arc::clone(&active));
        (temp, active, storage)
    }

    fn canonical_project(temp: &tempfile::TempDir, name: &str) -> PathBuf {
        let path = temp.path().join(name);
        std::fs::create_dir_all(&path).expect("create project");
        std::fs::canonicalize(&path).expect("canonical project")
    }

    fn staging_siblings(root: &Path) -> Vec<PathBuf> {
        match std::fs::read_dir(root) {
            Ok(entries) => entries
                .map(|entry| entry.expect("entry").path())
                .filter(|path| {
                    path.file_name()
                        .and_then(|name| name.to_str())
                        .is_some_and(|name| name.starts_with(".workspace-staging-"))
                })
                .collect(),
            Err(_) => Vec::new(),
        }
    }

    fn workspaces_root_children(active: &ActiveDataStore) -> Vec<PathBuf> {
        match std::fs::read_dir(active.workspaces_root()) {
            Ok(entries) => entries
                .map(|entry| entry.expect("entry").path())
                .collect(),
            Err(_) => Vec::new(),
        }
    }

    #[tokio::test]
    async fn ws01_workspace_namespace_durability_and_precommit_failure_parity() {
        let temp = tempfile::TempDir::new().expect("temp dir");
        let active = Arc::new(activate_sync(temp.path().join("data-root")).expect("activate"));
        let project = temp.path().join("project");
        std::fs::create_dir_all(&project).expect("create project");
        let project = std::fs::canonicalize(&project).expect("canonical project");
        let entry = ensure_sync(&active, &project, &WorkspaceHandoff::new(), false)
            .expect("ensure")
            .value;
        let namespace = DataNamespace::new("mcp", "servers").expect("namespace");

        // Pre-commit rename failure leaves no committed entry and surfaces a value-free error.
        let failing = WorkspaceNamespaceHandle::new(
            namespace_binding(
                Arc::clone(&active),
                &entry,
                CommitHooks {
                    fail_rename: true,
                    ..Default::default()
                },
            )
            .expect("binding"),
        );
        let error = failing
            .set(
                &namespace,
                "k",
                DataExpectation::Any,
                serde_json::json!("v"),
            )
            .await
            .expect_err("rename failure");
        assert_external(error);
        let normal = WorkspaceNamespaceHandle::new(
            namespace_binding(Arc::clone(&active), &entry, CommitHooks::default())
                .expect("binding"),
        );
        assert!(normal.get(&namespace, "k").await.expect("get").is_none());

        // Post-publication durability failure is explicit and visible state is not rolled back.
        let durability = WorkspaceNamespaceHandle::new(
            namespace_binding(
                Arc::clone(&active),
                &entry,
                CommitHooks {
                    fail_parent_directory_sync: true,
                    ..Default::default()
                },
            )
            .expect("binding"),
        );
        let outcome = durability
            .set(
                &namespace,
                "k",
                DataExpectation::Any,
                serde_json::json!("v"),
            )
            .await
            .expect("mutation outcome");
        match outcome {
            DataMutationOutcome::CommittedDurabilityFailure { commit, source } => {
                assert!(matches!(commit.applied, DataApplied::Set(_)));
                assert_external(source);
            }
            other => panic!("unexpected durability outcome: {other:?}"),
        }
        let stored = normal
            .get(&namespace, "k")
            .await
            .expect("get after durability failure")
            .expect("published value remains visible");
        assert_eq!(stored.revision, 1);
    }

    #[test]
    fn ws01_ensure_pre_publish_failure_cleans_partial_entry() {
        let temp = tempfile::TempDir::new().expect("temp dir");
        let active = activate_sync(temp.path().join("data-root")).expect("activate");
        let project = temp.path().join("project");
        std::fs::create_dir_all(&project).expect("create project");
        let project = std::fs::canonicalize(&project).expect("canonical project");

        test_hooks::set_fail_ensure(active.canonical_root());
        let error = ensure_sync(&active, &project, &WorkspaceHandoff::new(), false)
            .expect_err("injected publish failure");
        assert_external(error);
        assert_eq!(
            workspaces_root_children(&active).len(),
            0,
            "pre-publish failure must leave no partial entry"
        );
        assert!(
            staging_siblings(active.canonical_root()).is_empty(),
            "pre-publish failure must clean the sibling staging directory"
        );

        let entry = ensure_sync(&active, &project, &WorkspaceHandoff::new(), false)
            .expect("ensure after failure")
            .value;
        assert_eq!(scan_entries_sync(&active).expect("scan"), vec![entry]);
        assert!(staging_siblings(active.canonical_root()).is_empty());
    }

    #[test]
    fn ws01_relocate_pre_publish_failure_preserves_metadata_and_cleans_staging() {
        let temp = tempfile::TempDir::new().expect("temp dir");
        let active = activate_sync(temp.path().join("data-root")).expect("activate");
        let from = temp.path().join("from");
        let to = temp.path().join("to");
        std::fs::create_dir_all(&from).expect("create from");
        std::fs::create_dir_all(&to).expect("create to");
        let from = std::fs::canonicalize(&from).expect("canonical from");
        let to = std::fs::canonicalize(&to).expect("canonical to");
        let entry = ensure_sync(&active, &from, &WorkspaceHandoff::new(), false)
            .expect("ensure")
            .value;
        let metadata_path = entry.root.join(METADATA_FILE);
        let before = std::fs::read(&metadata_path).expect("read metadata");

        test_hooks::set_fail_relocate(active.canonical_root());
        let error = relocate_sync(&active, &from, &to, &WorkspaceHandoff::new())
            .expect_err("injected publish failure");
        assert_external(error);
        assert_eq!(
            std::fs::read(&metadata_path).expect("read metadata"),
            before,
            "failed relocation leaves prior metadata intact"
        );
        let leftovers: Vec<_> = std::fs::read_dir(&entry.root)
            .expect("read workspace root")
            .map(|child| child.expect("root child").file_name())
            .filter(|name| name.to_string_lossy().contains(".tmp"))
            .collect();
        assert!(leftovers.is_empty(), "staging file must be removed");
        assert_eq!(scan_entries_sync(&active).expect("scan"), vec![entry.clone()]);

        let outcome = relocate_sync(&active, &from, &to, &WorkspaceHandoff::new())
            .expect("relocate after failure");
        assert!(!outcome.durability_warning);
        let moved = outcome.value;
        assert_eq!(moved.id, entry.id);
        assert_eq!(moved.root, entry.root);
        assert_eq!(moved.directory, to);
        assert_eq!(
            read_metadata_sync(&moved.root)
                .expect("read metadata")
                .directory,
            to
        );
        assert_eq!(scan_entries_sync(&active).expect("scan"), vec![moved]);
    }

    #[tokio::test]
    async fn ws01_stale_workspace_staging_sibling_outside_scan_does_not_fail_operations() {
        let (temp, active, storage) = active_fixture();
        let stale = active.canonical_root().join(format!(
            ".workspace-staging-{}-999999.tmp",
            std::process::id()
        ));
        std::fs::create_dir_all(stale.join("data_store")).expect("create stale staging");
        std::fs::write(stale.join(METADATA_FILE), b"{broken").expect("write stale metadata");

        let project = canonical_project(&temp, "project");
        assert!(storage.list().await.expect("empty list").is_empty());
        let entry = storage
            .ensure(&project)
            .await
            .expect("ensure works beside stale staging sibling");
        assert_eq!(storage.list().await.expect("list"), vec![entry.clone()]);
        assert_eq!(
            storage.lookup(&project).await.expect("lookup"),
            Some(entry.clone())
        );
        assert_eq!(
            workspaces_root_children(&active),
            vec![entry.root.clone()],
            "workspaces root contains only the published UUID directory"
        );
        assert!(
            stale.exists(),
            "stale sibling outside workspaces is ignored, not deleted or modified"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ws01_public_ensure_cancel_before_handoff_cleans_staging_and_releases_gate() {
        let (temp, active, storage) = active_fixture();
        let project = canonical_project(&temp, "project");
        let (gate, entered_rx, release_tx) = test_hooks::BlockGate::new();
        test_hooks::set_block_ensure(active.canonical_root(), gate);

        let task_storage = Arc::clone(&storage);
        let task_project = project.clone();
        let task = tokio::spawn(async move { task_storage.ensure(&task_project).await });
        tokio::task::spawn_blocking(move || entered_rx.recv_timeout(Duration::from_secs(5)))
            .await
            .expect("entered wait joins")
            .expect("ensure worker entered pre-commit block");
        task.abort();
        let _ = task.await;

        // The cancelled public call's worker still holds the gate until its cleanup finishes.
        let blocked = tokio::time::timeout(Duration::from_millis(100), storage.list()).await;
        assert!(
            blocked.is_err(),
            "workspace gate remains held while the cancelled ensure worker runs"
        );
        release_tx.send(()).expect("release ensure worker");
        let entries = tokio::time::timeout(Duration::from_secs(5), storage.list())
            .await
            .expect("list timeout")
            .expect("list succeeds after cleanup");
        assert!(entries.is_empty(), "cancelled ensure must not publish a workspace");
        assert!(workspaces_root_children(&active).is_empty());
        assert!(
            staging_siblings(active.canonical_root()).is_empty(),
            "cancelled ensure must clean its sibling staging directory"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ws01_transaction_cancel_before_handoff_retains_gate_and_serializes() {
        let (temp, active, storage) = active_fixture();
        let from = canonical_project(&temp, "from");
        let to = canonical_project(&temp, "to");
        let entry = storage.ensure(&from).await.expect("ensure");
        let (gate, entered_rx, release_tx) = test_hooks::BlockGate::new();
        test_hooks::set_block_relocate(active.canonical_root(), gate);
        let mut transaction = storage.transaction().await.expect("transaction");

        {
            let entered_wait = tokio::task::spawn_blocking(move || {
                entered_rx.recv_timeout(Duration::from_secs(5))
            });
            let mut relocate = transaction.relocate(&from, &to);
            tokio::select! {
                result = relocate.as_mut() => {
                    panic!("relocate completed before blocked worker was released: {result:?}")
                }
                entered = entered_wait => {
                    entered
                        .expect("entered wait joins")
                        .expect("relocate worker entered pre-commit block");
                }
            }
        }

        // Dropping only the method future cancelled it without releasing the retained gate.
        let blocked = tokio::time::timeout(Duration::from_millis(100), storage.list()).await;
        assert!(
            blocked.is_err(),
            "transaction gate stays held after the cancelled method future is dropped"
        );
        release_tx.send(()).expect("release relocate worker");

        // The next transaction method waits for the abandoned worker, then runs serialized.
        let listed = tokio::time::timeout(Duration::from_secs(5), transaction.list())
            .await
            .expect("transaction list timeout")
            .expect("transaction list succeeds after cancelled worker");
        assert_eq!(listed, vec![entry.clone()]);
        assert_eq!(
            read_metadata_sync(&entry.root)
                .expect("metadata")
                .directory,
            from,
            "cancelled relocation must not rewrite the binding"
        );
        let leftovers: Vec<_> = std::fs::read_dir(&entry.root)
            .expect("read workspace root")
            .map(|child| child.expect("root child").file_name())
            .filter(|name| name.to_string_lossy().contains(".tmp"))
            .collect();
        assert!(leftovers.is_empty(), "cancelled relocation cleans staging");

        let outcome = tokio::time::timeout(Duration::from_secs(5), transaction.relocate(&from, &to))
            .await
            .expect("relocate timeout")
            .expect("relocate commits after cancelled worker");
        assert!(!outcome.durability_warning);
        assert_eq!(
            outcome.value,
            WorkspaceStorageEntry {
                id: entry.id.clone(),
                directory: to.clone(),
                root: entry.root.clone(),
            }
        );
        drop(transaction);
        assert_eq!(
            storage.lookup(&to).await.expect("lookup to"),
            Some(outcome.value)
        );
    }

    #[tokio::test]
    async fn ws01_relocate_post_publish_sync_failure_returns_committed_warning() {
        let (temp, active, storage) = active_fixture();
        let from = canonical_project(&temp, "from");
        let to = canonical_project(&temp, "to");
        let entry = storage.ensure(&from).await.expect("ensure");
        let mut transaction = storage.transaction().await.expect("transaction");

        let noop = transaction
            .relocate(&from, &from)
            .await
            .expect("no-op relocation");
        assert!(!noop.durability_warning);
        assert_eq!(noop.value, entry);

        test_hooks::set_fail_relocate_post_publish_sync(active.canonical_root());
        let outcome = transaction
            .relocate(&from, &to)
            .await
            .expect("committed relocation returns MoveOutcome");
        assert!(outcome.durability_warning);
        assert_eq!(outcome.value.id, entry.id);
        assert_eq!(outcome.value.root, entry.root);
        assert_eq!(outcome.value.directory, to);
        drop(transaction);

        assert_eq!(
            read_metadata_sync(&entry.root)
                .expect("read metadata")
                .directory,
            to,
            "committed binding remains authoritative after sync failure"
        );
        assert_eq!(
            storage.lookup(&to).await.expect("lookup to"),
            Some(outcome.value.clone())
        );
        assert!(storage.lookup(&from).await.expect("lookup from").is_none());
        let leftovers: Vec<_> = std::fs::read_dir(&entry.root)
            .expect("read workspace root")
            .map(|child| child.expect("root child").file_name())
            .filter(|name| name.to_string_lossy().contains(".tmp"))
            .collect();
        assert!(leftovers.is_empty(), "no staging files remain after relocate");
    }

    #[tokio::test]
    async fn ws01_relocate_pre_publish_open_failure_leaves_binding_unchanged() {
        let (temp, active, storage) = active_fixture();
        let from = canonical_project(&temp, "from");
        let to = canonical_project(&temp, "to");
        let entry = storage.ensure(&from).await.expect("ensure");
        test_hooks::set_fail_relocate_open_sync_directory(active.canonical_root());
        let mut transaction = storage.transaction().await.expect("transaction");
        let error = transaction
            .relocate(&from, &to)
            .await
            .expect_err("pre-publish directory open failure");
        assert_external(error);
        drop(transaction);
        assert_eq!(
            storage.lookup(&from).await.expect("lookup from"),
            Some(entry.clone())
        );
        assert!(storage.lookup(&to).await.expect("lookup to").is_none());
        assert_eq!(
            read_metadata_sync(&entry.root)
                .expect("read metadata")
                .directory,
            from,
            "pre-publish open failure leaves prior binding intact"
        );
        let leftovers: Vec<_> = std::fs::read_dir(&entry.root)
            .expect("read workspace root")
            .map(|child| child.expect("root child").file_name())
            .filter(|name| name.to_string_lossy().contains(".tmp"))
            .collect();
        assert!(leftovers.is_empty(), "pre-publish failure removes staging file");

        let mut transaction = storage.transaction().await.expect("transaction");
        let outcome = transaction
            .relocate(&from, &to)
            .await
            .expect("relocate after pre-publish failure");
        assert!(!outcome.durability_warning);
        assert_eq!(outcome.value.directory, to);
    }

    #[tokio::test]
    async fn ws01_ensure_post_publish_sync_failure_logs_warning_and_returns_entry() {
        let (temp, active, storage) = active_fixture();
        let project = canonical_project(&temp, "project");
        test_hooks::set_fail_ensure_workspaces_parent_sync(active.canonical_root());
        let entry = storage
            .ensure(&project)
            .await
            .expect("committed ensure keeps its entry return");
        assert_eq!(storage.list().await.expect("list"), vec![entry.clone()]);
        assert_eq!(
            test_hooks::take_ensure_warnings(active.canonical_root()),
            1,
            "committed workspaces parent sync failure logs one value-free warning"
        );

        let existing = storage.ensure(&project).await.expect("existing mapping");
        assert_eq!(existing, entry);
        assert_eq!(
            test_hooks::take_ensure_warnings(active.canonical_root()),
            0,
            "existing mapping is a no-warning no-op"
        );

        let second = canonical_project(&temp, "second");
        test_hooks::set_fail_ensure_workspaces_parent_sync(active.canonical_root());
        let mut transaction = storage.transaction().await.expect("transaction");
        let second_outcome = transaction
            .ensure(&second)
            .await
            .expect("transaction ensure returns MoveOutcome");
        assert!(second_outcome.durability_warning);
        let second_entry = second_outcome.value;
        assert_eq!(
            test_hooks::take_ensure_warnings(active.canonical_root()),
            0,
            "transaction ensure propagates the committed warning without logging"
        );
        let existing_outcome = transaction
            .ensure(&second)
            .await
            .expect("transaction ensure existing binding");
        assert!(!existing_outcome.durability_warning);
        assert_eq!(existing_outcome.value, second_entry);
        drop(transaction);
        assert_eq!(
            storage.lookup(&second).await.expect("lookup"),
            Some(second_entry)
        );
    }
}
