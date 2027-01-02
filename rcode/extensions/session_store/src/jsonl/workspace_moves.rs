//! Workspace-backed session moves, serialized by the workspace storage transaction.

use super::{data_error, decode_session_meta, id, unknown_session, JsonlSessionStore, PROMPT_CACHE_FILE};
use crate::locks::{lock_or_recover, pending_creates, shared_workspace_session_gate};
use rcode_core::{CoreError, CoreResult};
use rcode_protocol::{MoveOutcome, SessionId, SessionMeta, WorkspaceStorage, WorkspaceStorageEntry};
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::OwnedMutexGuard;

#[cfg(test)]
mod test_hooks {
    use std::sync::{Arc, LazyLock, Mutex};

    #[derive(Default)]
    pub(super) struct Hooks {
        pub(super) fail_source_sync: bool,
        pub(super) force_exdev: bool,
        pub(super) prepublication: Option<Arc<dyn Fn() + Send + Sync>>,
    }

    pub(super) static SERIAL: Mutex<()> = Mutex::new(());
    pub(super) static SYNC_CALLS: LazyLock<Mutex<Vec<std::path::PathBuf>>> =
        LazyLock::new(|| Mutex::new(Vec::new()));
    pub(super) static HOOKS: LazyLock<Mutex<Hooks>> = LazyLock::new(|| Mutex::new(Hooks::default()));

    pub(super) fn snapshot() -> Hooks {
        let guard = HOOKS.lock().unwrap_or_else(|error| error.into_inner());
        Hooks {
            fail_source_sync: guard.fail_source_sync,
            force_exdev: guard.force_exdev,
            prepublication: guard.prepublication.clone(),
        }
    }
}

struct PublicationHandoff {
    cancelled: AtomicBool,
    published: AtomicBool,
    caller_dropped: AtomicBool,
}

impl PublicationHandoff {
    fn cancel(&self) {
        self.caller_dropped.store(true, Ordering::Release);
        if !self.published.load(Ordering::Acquire) {
            self.cancelled.store(true, Ordering::Release);
        }
    }

    fn reopen_for_transfer(&self) {
        if !self.published.load(Ordering::Acquire) {
            self.cancelled.store(self.caller_dropped.load(Ordering::Acquire), Ordering::Release);
        }
    }

    fn close(&self) -> CoreResult<()> {
        if self.caller_dropped.load(Ordering::Acquire) || self.cancelled.load(Ordering::Acquire) {
            return Err(data_error("session move cancelled before publication"));
        }
        self.published.store(true, Ordering::Release);
        if self.cancelled.load(Ordering::Acquire) {
            return Err(data_error("session move cancelled before publication"));
        }
        Ok(())
    }
}

struct CancelOnDrop(Arc<PublicationHandoff>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

impl JsonlSessionStore {
    pub(crate) async fn move_session_workspace(
        &self,
        session_id: &SessionId,
        to: &Path,
    ) -> CoreResult<MoveOutcome<SessionMeta>> {
        let storage = self.workspace_storage().ok_or_else(|| unsupported("move_session"))?;
        id::validate_session_id(session_id)?;
        let handoff = Arc::new(PublicationHandoff {
            cancelled: AtomicBool::new(false),
            published: AtomicBool::new(false),
            caller_dropped: AtomicBool::new(false),
        });
        let _cancel = CancelOnDrop(Arc::clone(&handoff));
        let session_id = session_id.clone();
        let to = to.to_path_buf();
        tokio::task::spawn_blocking(move || move_session(storage, session_id, to, &handoff))
            .await
            .map_err(|error| data_error(format!("session move transaction interrupted: {error}")))?
    }

    pub(crate) async fn relocate_workspace_storage(
        &self,
        from: &Path,
        to: &Path,
    ) -> CoreResult<MoveOutcome<WorkspaceStorageEntry>> {
        let storage = self.workspace_storage().ok_or_else(|| unsupported("relocate_workspace"))?;
        let handoff = Arc::new(PublicationHandoff {
            cancelled: AtomicBool::new(false),
            published: AtomicBool::new(false),
            caller_dropped: AtomicBool::new(false),
        });
        let _cancel = CancelOnDrop(Arc::clone(&handoff));
        let from = from.to_path_buf();
        let to = to.to_path_buf();
        tokio::task::spawn_blocking(move || relocate_workspace(storage, from, to, &handoff))
            .await
            .map_err(|error| data_error(format!("workspace relocation transaction interrupted: {error}")))?
    }
}

fn unsupported(operation: &str) -> CoreError {
    CoreError::External {
        extension: "rcode-protocol".to_string(),
        message: format!("{operation} is not supported by this session store"),
    }
}

fn validate_path(path: &Path, must_exist: bool) -> CoreResult<()> {
    if !path.is_absolute()
        || path
            .components()
            .any(|part| matches!(part, Component::CurDir | Component::ParentDir))
    {
        return Err(CoreError::Config(
            "workspace directory must be canonical and absolute".to_string(),
        ));
    }
    match std::fs::canonicalize(path) {
        Ok(canonical) if canonical == path && std::fs::metadata(path)?.is_dir() => Ok(()),
        Err(error) if !must_exist && error.kind() == ErrorKind::NotFound => Ok(()),
        _ => Err(CoreError::Config(
            "workspace directory must be canonical and absolute".to_string(),
        )),
    }
}

fn directory(path: &Path) -> CoreResult<bool> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_dir() => Ok(true),
        Ok(_) => Err(data_error("unsafe workspace session directory")),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn session_path(entry: &WorkspaceStorageEntry, id: &SessionId) -> CoreResult<PathBuf> {
    if !directory(&entry.root)? {
        return Err(data_error("workspace root is missing"));
    }
    let _ = directory(&entry.root.join("sessions"))?;
    Ok(entry.root.join("sessions").join(&id.0))
}

fn find_session(
    entries: &[WorkspaceStorageEntry],
    id: &SessionId,
) -> CoreResult<(WorkspaceStorageEntry, SessionMeta)> {
    let mut found = None;
    for entry in entries {
        let root = session_path(entry, id)?;
        if !directory(&root)? {
            continue;
        }
        let encoded = std::fs::read(root.join("meta.json"))?;
        let mut meta = decode_session_meta(&encoded, true)?;
        if meta.session_id != *id {
            return Err(unknown_session(id));
        }
        meta.directory = Some(entry.directory.clone());
        if found.replace((entry.clone(), meta)).is_some() {
            return Err(data_error("duplicate session identity across workspaces"));
        }
    }
    found.ok_or_else(|| unknown_session(id))
}

fn try_session_gate(
    storage: &Arc<dyn WorkspaceStorage>,
    id: &SessionId,
) -> CoreResult<OwnedMutexGuard<()>> {
    shared_workspace_session_gate(storage, id)
        .try_lock_owned()
        .map_err(|_| data_error("session is busy"))
}

fn clear_cache(entry: &WorkspaceStorageEntry, id: &SessionId) -> CoreResult<()> {
    let root = session_path(entry, id)?;
    if !directory(&root)? {
        return Err(unknown_session(id));
    }
    let cache = root.join(PROMPT_CACHE_FILE);
    match std::fs::symlink_metadata(&cache) {
        Ok(metadata) if metadata.file_type().is_file() => std::fs::remove_file(cache).map_err(Into::into),
        Ok(_) => Err(data_error("unsafe prompt cache path")),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn sync_dir(path: &Path) -> CoreResult<()> {
    #[cfg(unix)]
    {
        std::fs::File::open(path)?.sync_all()?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

fn sync_target_chain(target: &WorkspaceStorageEntry, target_path: &Path) -> CoreResult<()> {
    let sessions = target.root.join("sessions");
    if !directory(&target_sessions_dir(&target.root))? || !directory(&sessions)? {
        return Err(data_error("target workspace chain is incomplete"));
    }
    sync_dir(&sessions)?;
    sync_dir(&target.root)?;
    if let Some(workspaces) = target.root.parent() {
        sync_dir(workspaces)?;
    }
    if directory(target_path)? {
        sync_dir(target_path)?;
    }
    Ok(())
}

fn target_sessions_dir(root: &Path) -> PathBuf {
    root.join("sessions")
}

fn move_session(
    storage: Arc<dyn WorkspaceStorage>,
    id: SessionId,
    to: PathBuf,
    handoff: &PublicationHandoff,
) -> CoreResult<MoveOutcome<SessionMeta>> {
    validate_path(&to, true)?;
    let runtime_handle = tokio::runtime::Handle::current();
    let mut transaction = runtime_handle.block_on(storage.transaction())?;
    let entries = runtime_handle.block_on(transaction.list())?;
    super::move_journal::recover(&entries)?;
    let _guard = try_session_gate(&storage, &id)?;
    {
        let pending_registry = pending_creates(&storage);
        let pending = lock_or_recover(&pending_registry);
        if pending.iter().any(|item| item.id == id) {
            return Err(data_error("session is busy"));
        }
    }
    let (source, mut meta) = find_session(&entries, &id)?;
    let destination_entry = entries.iter().find(|entry| entry.directory == to);
    if destination_entry.is_some_and(|entry| entry.id == source.id) {
        handoff.close()?;
        return Ok(MoveOutcome { value: meta, durability_warning: false });
    }
    if let Some(target) = entries.iter().find(|entry| entry.directory == to) {
        let target_path = session_path(target, &id)?;
        match std::fs::symlink_metadata(target_path) {
            Ok(_) => return Err(data_error("target session already exists")),
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    let ensured = runtime_handle.block_on(transaction.ensure(&to))?;
    let target = ensured.value;
    let source_path = session_path(&source, &id)?;
    let target_path = session_path(&target, &id)?;
    match std::fs::symlink_metadata(&target_path) {
        Ok(_) => return Err(data_error("target session already exists")),
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let target_sessions = target_sessions_dir(&target.root);
    if !directory(&target_sessions)? {
        std::fs::create_dir(&target_sessions)?;
        sync_dir(&target.root)?;
        if let Some(workspaces) = target.root.parent() {
            sync_dir(workspaces)?;
        }
    }
    sync_target_chain(&target, &target_path)?;
    clear_cache(&source, &id)?;
    handoff.close()?;
    let force_exdev = {
        #[cfg(test)]
        { test_hooks::snapshot().force_exdev }
        #[cfg(not(test))]
        { false }
    };
    let rename_result = if force_exdev {
        Err(std::io::Error::from(ErrorKind::CrossesDevices))
    } else {
        std::fs::rename(&source_path, &target_path)
    };
    let warning = match rename_result {
        Ok(()) => sync_move_parents(&source_path, &target_path, |path| {
            super::sync_append_transaction_parent_directory_sync(path)
        }),
        Err(error) if error.kind() == ErrorKind::CrossesDevices => cross_device_move(
            &source,
            &target,
            &id,
            handoff,
            |source, target, id, close| {
                super::move_journal::transfer(source, target, id, close)
            },
        )?,
        Err(error) => return Err(error.into()),
    };
    meta.directory = Some(target.directory);
    Ok(MoveOutcome { value: meta, durability_warning: ensured.durability_warning || warning })
}

fn relocate_workspace(
    storage: Arc<dyn WorkspaceStorage>,
    from: PathBuf,
    to: PathBuf,
    handoff: &PublicationHandoff,
) -> CoreResult<MoveOutcome<WorkspaceStorageEntry>> {
    validate_path(&from, false)?;
    validate_path(&to, true)?;
    let runtime_handle = tokio::runtime::Handle::current();
    let mut transaction = runtime_handle.block_on(storage.transaction())?;
    let entries = runtime_handle.block_on(transaction.list())?;
    super::move_journal::recover(&entries)?;
    let source = entries
        .iter()
        .find(|entry| entry.directory == from)
        .ok_or_else(|| data_error("workspace is not bound"))?;
    if entries.iter().any(|entry| entry.directory == to && entry.id != source.id) {
        return Err(data_error("target workspace is already bound"));
    }
    let sessions = source.root.join("sessions");
    if !directory(&source.root)? {
        return Err(data_error("workspace root is missing"));
    }
    let mut ids = Vec::new();
    if directory(&sessions)? {
        for item in std::fs::read_dir(sessions)? {
            let item = item?;
            if !item.file_type()?.is_dir() {
                return Err(data_error("unsafe workspace session directory"));
            }
            let name = item
                .file_name()
                .into_string()
                .map_err(|_| data_error("invalid session identity"))?;
            let id = SessionId::new(name);
            id::validate_session_id(&id)?;
            ids.push(id);
        }
    }
    ids.sort_by(|a, b| a.0.cmp(&b.0));
    let _guards: Vec<_> = ids
        .iter()
        .map(|id| try_session_gate(&storage, id))
        .collect::<CoreResult<_>>()?;
    {
        let pending_registry = pending_creates(&storage);
        let pending = lock_or_recover(&pending_registry);
        if pending.iter().any(|item| item.directory == from || ids.contains(&item.id)) {
            return Err(data_error("session is busy"));
        }
    }
    handoff.close()?;
    runtime_handle.block_on(transaction.relocate(&from, &to))
}

fn sync_move_parents(
    source_path: &Path,
    target_path: &Path,
    sync: impl Fn(&Path) -> std::io::Result<()>,
) -> bool {
    #[cfg(test)]
    let fail_source = test_hooks::snapshot().fail_source_sync;
    #[cfg(not(test))]
    let fail_source = false;
    let source_sync = if fail_source {
        Err(std::io::Error::other("injected source parent sync failure"))
    } else {
        sync(source_path)
    };
    #[cfg(test)]
    test_hooks::SYNC_CALLS.lock().unwrap_or_else(|error| error.into_inner()).push(target_path.to_path_buf());
    let target_sync = sync(target_path);
    source_sync.is_err() || target_sync.is_err()
}

fn cross_device_move(
    source: &WorkspaceStorageEntry,
    target: &WorkspaceStorageEntry,
    id: &SessionId,
    handoff: &PublicationHandoff,
    transfer: impl FnOnce(
        &WorkspaceStorageEntry,
        &WorkspaceStorageEntry,
        &SessionId,
        &mut dyn FnMut() -> CoreResult<()>,
    ) -> CoreResult<bool>,
) -> CoreResult<bool> {
    handoff.reopen_for_transfer();
    let mut close = || {
        #[cfg(test)]
        if let Some(hook) = test_hooks::snapshot().prepublication {
            hook();
        }
        handoff.close()
    };
    transfer(source, target, id, &mut close)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Barrier};
    use tokio::sync::Mutex as AsyncMutex;

    struct TestWorkspace {
        base: PathBuf,
        entries: Arc<AsyncMutex<Vec<WorkspaceStorageEntry>>>,
    }

    struct TestTransaction {
        base: PathBuf,
        entries: tokio::sync::OwnedMutexGuard<Vec<WorkspaceStorageEntry>>,
    }

    #[async_trait::async_trait]
    impl WorkspaceStorage for TestWorkspace {
        async fn lookup(&self, directory: &Path) -> CoreResult<Option<Workspace>> {
            Ok(self.entries.lock().await.iter().find(|entry| entry.directory == directory).cloned())
        }
        async fn list(&self) -> CoreResult<Vec<WorkspaceStorageEntry>> {
            Ok(self.entries_snapshot().await)
        }
        async fn ensure(&self, directory: &Path) -> CoreResult<WorkspaceStorageEntry> {
            self.transaction().await?.ensure(directory).await.map(|outcome| outcome.value)
        }
        async fn transaction(&self) -> CoreResult<Box<dyn rcode_protocol::WorkspaceStorageTransaction>> {
            Ok(Box::new(TestTransaction {
                base: self.base.clone(),
                entries: self.entries.clone().lock_owned().await,
            }))
        }
        fn workspace_namespaces(
            &self,
            _entry: &WorkspaceStorageEntry,
        ) -> CoreResult<Arc<dyn rcode_protocol::WorkspaceNamespaces>> {
            Err(data_error("unsupported"))
        }
    }

    type Workspace = WorkspaceStorageEntry;

    impl TestWorkspace {
        fn new(base: PathBuf) -> Self {
            Self { base, entries: Arc::new(AsyncMutex::new(Vec::new())) }
        }
        async fn entries_snapshot(&self) -> Vec<WorkspaceStorageEntry> {
            self.entries.lock().await.clone()
        }
    }

    #[async_trait::async_trait]
    impl rcode_protocol::WorkspaceStorageTransaction for TestTransaction {
        async fn list(&mut self) -> CoreResult<Vec<WorkspaceStorageEntry>> {
            Ok(self.entries.clone())
        }
        async fn ensure(&mut self, directory: &Path) -> CoreResult<MoveOutcome<WorkspaceStorageEntry>> {
            if let Some(entry) = self.entries.iter().find(|entry| entry.directory == directory) {
                return Ok(MoveOutcome { value: entry.clone(), durability_warning: false });
            }
            let id = format!("00000000-0000-4000-8000-{:012x}", self.entries.len() + 1);
            let root = self.base.join("workspaces").join(&id);
            std::fs::create_dir_all(root.join("sessions"))?;
            std::fs::write(
                root.join("metadata.json"),
                serde_json::to_vec(&serde_json::json!({"directory": directory}))
                    .map_err(|error| data_error(format!("serialize workspace metadata: {error}")))?,
            )?;
            let entry = WorkspaceStorageEntry {
                id,
                directory: directory.to_path_buf(),
                root: std::fs::canonicalize(root)?,
            };
            self.entries.push(entry.clone());
            Ok(MoveOutcome { value: entry, durability_warning: false })
        }
        async fn relocate(&mut self, from: &Path, to: &Path) -> CoreResult<MoveOutcome<WorkspaceStorageEntry>> {
            let entry = self.entries.iter_mut().find(|entry| entry.directory == from)
                .ok_or_else(|| data_error("workspace not bound"))?;
            std::fs::write(
                entry.root.join("metadata.json"),
                serde_json::to_vec(&serde_json::json!({"directory": to}))
                    .map_err(|error| data_error(format!("serialize workspace metadata: {error}")))?,
            )?;
            entry.directory = to.to_path_buf();
            Ok(MoveOutcome { value: entry.clone(), durability_warning: false })
        }
    }

    async fn fixture() -> (tempfile::TempDir, Arc<JsonlSessionStore>, PathBuf, PathBuf, SessionId) {
        let temp = tempfile::tempdir().unwrap();
        let first = std::fs::canonicalize(temp.path()).unwrap().join("first");
        let second = std::fs::canonicalize(temp.path()).unwrap().join("second");
        std::fs::create_dir(&first).unwrap();
        std::fs::create_dir(&second).unwrap();
        let workspace: Arc<dyn WorkspaceStorage> =
            Arc::new(TestWorkspace::new(temp.path().join("data")));
        let store = JsonlSessionStore::open_workspace_for_test(workspace.clone()).await.unwrap();
        let source = workspace.ensure(&first).await.unwrap();
        let session_id = SessionId::new("ws02-move");
        let meta = SessionMeta {
            session_id: session_id.clone(),
            title: Some("move".to_string()),
            directory: None,
            created_at_ms: 1,
            tags: Vec::new(),
            metadata: Default::default(),
            extra: Default::default(),
        };
        let session_dir = source.root.join("sessions").join(&session_id.0);
        std::fs::create_dir(&session_dir).unwrap();
        std::fs::write(session_dir.join("meta.json"), serde_json::to_vec(&meta).unwrap()).unwrap();
        (temp, store, first, second, session_id)
    }

    struct HookReset;

    impl Drop for HookReset {
        fn drop(&mut self) {
            *test_hooks::HOOKS.lock().unwrap_or_else(|error| error.into_inner()) =
                test_hooks::Hooks::default();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn ws02_move_attempts_both_parent_syncs_after_source_failure() {
        let _serial = test_hooks::SERIAL.lock().unwrap_or_else(|error| error.into_inner());
        let _reset = HookReset;
        let (_temp, store, _first, second, id) = fixture().await;
        test_hooks::HOOKS.lock().unwrap().fail_source_sync = true;
        test_hooks::SYNC_CALLS.lock().unwrap().clear();
        let outcome = store.move_session_workspace(&id, &second).await.unwrap();
        assert!(outcome.durability_warning);
        let calls = test_hooks::SYNC_CALLS.lock().unwrap().clone();
        assert_eq!(calls.len(), 1, "target parent sync must be attempted despite source failure");
        assert!(calls[0].ends_with("ws02-move"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn ws02_cross_device_caller_drop_at_prepublication_preserves_source() {
        let _serial = test_hooks::SERIAL.lock().unwrap_or_else(|error| error.into_inner());
        let _reset = HookReset;
        let (temp, store, _first, second, id) = fixture().await;
        let arrived = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        {
            let mut hooks = test_hooks::HOOKS.lock().unwrap();
            hooks.force_exdev = true;
            let arrived_hook = Arc::clone(&arrived);
            let release_hook = Arc::clone(&release);
            hooks.prepublication = Some(Arc::new(move || {
                arrived_hook.wait();
                release_hook.wait();
            }));
        }
        let task_store = Arc::clone(&store);
        let target = second.clone();
        let task = tokio::spawn(async move { task_store.move_session_workspace(&id, &target).await });
        let arrived_wait = Arc::clone(&arrived);
        tokio::task::spawn_blocking(move || arrived_wait.wait()).await.unwrap();
        task.abort();
        assert!(task.await.is_err(), "caller future must be dropped before releasing publication");
        let release_wait = Arc::clone(&release);
        tokio::task::spawn_blocking(move || release_wait.wait()).await.unwrap();
        {
            let mut hooks = test_hooks::HOOKS.lock().unwrap();
            hooks.force_exdev = false;
            hooks.prepublication = None;
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let workspaces = workspace_roots(&temp);
        let source_exists = workspaces.iter().any(|root| root.join("sessions").join("ws02-move/meta.json").exists());
        assert!(source_exists, "cancelled move must retain source session");
        assert_eq!(
            workspaces.iter().filter(|root| root.join("sessions").join("ws02-move").exists()).count(),
            1,
            "cancelled move must leave exactly one session copy"
        );
    }

    fn workspace_roots(temp: &tempfile::TempDir) -> Vec<PathBuf> {
        std::fs::read_dir(temp.path().join("data/workspaces"))
            .map(|entries| entries.filter_map(|entry| entry.ok().map(|e| e.path())).collect())
            .unwrap_or_default()
    }
}
