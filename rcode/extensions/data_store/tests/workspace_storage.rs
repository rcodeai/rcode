//! `DST-ACC-07` workspace storage acceptance: lazy UUID layout, fail-closed scan/validation,
//! concurrent single-winner `ensure`, transaction-gate serialization/retention, relocation
//! safety, namespace binding revalidation, lifecycle, and inert legacy non-interference
//! (`DST-API-06`, `DST-INV-03`, `PROTO-API-15`).

use async_trait::async_trait;
use rcode_core::{
    ConfigDocument, ConfigValidationPayload, CoreError, CoreResult, Extension, HookOutcome,
    Scope, HOOK_CONFIG_VALIDATE,
};
use rcode_data_store::{DataRoot, DataStoreExtension};
use rcode_protocol::{
    DataExpectation, DataNamespace, WorkspaceNamespaces, WorkspaceStorage,
    WorkspaceStorageEntry, WorkspaceStorageMetadata,
};
use serde_json::json;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;

const INACTIVE_MESSAGE: &str = "data_store is not activated";

struct Harness {
    temp: TempDir,
    storage: Arc<dyn WorkspaceStorage>,
    canonical_root: PathBuf,
}

async fn validate_startup(scope: &Scope) -> CoreResult<()> {
    let snapshot = scope.config();
    let mut payload = ConfigValidationPayload {
        current: Arc::clone(&snapshot),
        candidate: snapshot,
        changed_sections: Vec::new(),
        rejection_reason: None,
    };
    match scope
        .hooks()
        .trigger(&HOOK_CONFIG_VALIDATE, scope, &mut payload)
        .await?
    {
        HookOutcome::Continue => Ok(()),
        HookOutcome::ShortCircuit => Err(CoreError::ConfigReloadRejected {
            reason: payload
                .rejection_reason
                .expect("validation rejection must set a diagnostic"),
        }),
    }
}

async fn start_extension(temp: TempDir, root: PathBuf) -> Harness {
    let scope = Scope::new_root(ConfigDocument::new());
    let registered = DataRoot::new(root.clone()).expect("absolute data root");
    scope
        .register_service::<DataRoot>(Arc::new(registered))
        .expect("register data root service");
    let extension = Arc::new(DataStoreExtension::with_home(Some(temp.path().join("home"))));
    extension.init(&scope).await.expect("init");
    validate_startup(&scope).await.expect("startup validation");
    scope.config_store().freeze_startup().expect("freeze startup");
    extension.post_init(&scope).await.expect("post init");
    let storage = scope
        .require_service::<dyn WorkspaceStorage>()
        .expect("WorkspaceStorage service");
    let canonical_root = fs::canonicalize(&root).expect("canonical data root");
    Harness {
        temp,
        storage,
        canonical_root,
    }
}

async fn setup() -> Harness {
    let temp = TempDir::new().expect("temp dir");
    let root = temp.path().join("data-root");
    start_extension(temp, root).await
}

fn new_project(harness: &Harness, name: &str) -> PathBuf {
    let path = harness.temp.path().join("projects").join(name);
    fs::create_dir_all(&path).expect("create project dir");
    fs::canonicalize(&path).expect("canonical project dir")
}

fn workspaces_root(harness: &Harness) -> PathBuf {
    harness.canonical_root.join("workspaces")
}

fn workspace_dirs(harness: &Harness) -> Vec<PathBuf> {
    let root = workspaces_root(harness);
    match fs::read_dir(root) {
        Ok(entries) => entries
            .map(|entry| entry.expect("read workspace child").path())
            .collect(),
        Err(_) => Vec::new(),
    }
}

fn metadata_path(entry: &WorkspaceStorageEntry) -> PathBuf {
    entry.root.join("metadata.json")
}

fn metadata_bytes(entry: &WorkspaceStorageEntry) -> Vec<u8> {
    fs::read(metadata_path(entry)).expect("read metadata")
}

fn decode_metadata(entry: &WorkspaceStorageEntry) -> WorkspaceStorageMetadata {
    serde_json::from_slice(&metadata_bytes(entry)).expect("decode metadata")
}

fn assert_workspace_external(error: CoreError) {
    match error {
        CoreError::External { extension, .. } => assert_eq!(extension, "data_store"),
        other => panic!("expected data_store External error, got {other:?}"),
    }
}

fn assert_inactive(error: CoreError) {
    match error {
        CoreError::External { extension, message } => {
            assert_eq!(extension, "data_store");
            assert_eq!(message, INACTIVE_MESSAGE);
        }
        other => panic!("expected inactive data_store error, got {other:?}"),
    }
}

fn is_uuid_v4_lowercase(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() != 36
        || bytes[8] != b'-'
        || bytes[13] != b'-'
        || bytes[18] != b'-'
        || bytes[23] != b'-'
        || value.chars().any(|c| c.is_ascii_uppercase())
    {
        return false;
    }
    let parsed = uuid::Uuid::parse_str(value).expect("parse uuid");
    parsed.get_version() == Some(uuid::Version::Random) && parsed.to_string() == value
}

async fn assert_still_blocked<T>(
    result_rx: &mut tokio::sync::oneshot::Receiver<T>,
    what: &str,
) {
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        result_rx.try_recv().is_err(),
        "{what} must wait while the workspace gate is held"
    );
}

async fn await_result<T>(
    mut result_rx: tokio::sync::oneshot::Receiver<T>,
    what: &str,
) -> T {
    tokio::time::timeout(Duration::from_secs(5), &mut result_rx)
        .await
        .unwrap_or_else(|_| panic!("{what} did not resume after the workspace gate released"))
        .expect("operation result")
}

#[tokio::test]
async fn ws01_workspace_service_registers_in_init_and_is_inactive_until_post_init() {
    let temp = TempDir::new().expect("temp dir");
    let root = temp.path().join("data-root");
    let project = temp.path().join("project");
    fs::create_dir_all(&project).expect("create project");
    let project = fs::canonicalize(&project).expect("canonical project");

    let scope = Scope::new_root(ConfigDocument::new());
    let registered = DataRoot::new(root.clone()).expect("absolute data root");
    scope
        .register_service::<DataRoot>(Arc::new(registered))
        .expect("register root");
    let extension = Arc::new(DataStoreExtension::with_home(Some(temp.path().join("home"))));
    extension.init(&scope).await.expect("init");

    assert!(
        !root.join("workspaces").exists(),
        "init must not create the workspaces directory"
    );
    let storage = scope
        .require_service::<dyn WorkspaceStorage>()
        .expect("WorkspaceStorage registered in init");
    assert_inactive(
        storage
            .list()
            .await
            .expect_err("inactive list must fail"),
    );
    assert_inactive(
        storage
            .lookup(&project)
            .await
            .expect_err("inactive lookup must fail"),
    );
    assert_inactive(
        storage
            .ensure(&project)
            .await
            .expect_err("inactive ensure must fail"),
    );
    assert_inactive(
        storage
            .transaction()
            .await
            .err()
            .expect("inactive transaction must fail"),
    );
    let forged = WorkspaceStorageEntry {
        id: uuid::Uuid::new_v4().to_string(),
        directory: project.clone(),
        root: root.join("workspaces").join(uuid::Uuid::new_v4().to_string()),
    };
    assert_inactive(
        storage
            .workspace_namespaces(&forged)
            .err()
            .expect("inactive namespace factory must fail"),
    );

    // Duplicate service registration fails without overwriting or partially registering.
    let duplicate = Arc::new(DataStoreExtension::with_home(Some(temp.path().join("home"))));
    assert!(matches!(
        duplicate.init(&scope).await.expect_err("duplicate init"),
        CoreError::DuplicateService(_)
    ));

    // A separately pre-registered WorkspaceStorage rejects init without registering DataStore.
    struct DummyWorkspaceStorage;
    #[async_trait]
    impl WorkspaceStorage for DummyWorkspaceStorage {
        async fn lookup(&self, _directory: &Path) -> CoreResult<Option<WorkspaceStorageEntry>> {
            Ok(None)
        }
        async fn list(&self) -> CoreResult<Vec<WorkspaceStorageEntry>> {
            Ok(Vec::new())
        }
        async fn ensure(&self, _directory: &Path) -> CoreResult<WorkspaceStorageEntry> {
            unreachable!()
        }
        async fn transaction(
            &self,
        ) -> CoreResult<Box<dyn rcode_protocol::WorkspaceStorageTransaction>> {
            unreachable!()
        }
        fn workspace_namespaces(
            &self,
            _entry: &WorkspaceStorageEntry,
        ) -> CoreResult<Arc<dyn WorkspaceNamespaces>> {
            unreachable!()
        }
    }
    let conflict_scope = Scope::new_root(ConfigDocument::new());
    conflict_scope
        .register_service::<dyn WorkspaceStorage>(Arc::new(DummyWorkspaceStorage))
        .expect("pre-register workspace storage");
    let conflicting = Arc::new(DataStoreExtension::with_home(None));
    assert!(matches!(
        conflicting.init(&conflict_scope).await.expect_err("duplicate workspace storage"),
        CoreError::DuplicateService(_)
    ));
    assert!(conflict_scope
        .service::<dyn rcode_protocol::DataStore>()
        .is_none());

    // Activation still creates no workspaces directory.
    validate_startup(&scope).await.expect("validation");
    scope.config_store().freeze_startup().expect("freeze");
    extension.post_init(&scope).await.expect("post_init");
    assert!(
        !root.join("workspaces").exists(),
        "post_init activation must not create the workspaces directory"
    );
    assert!(storage.list().await.expect("empty list").is_empty());
    assert!(storage
        .lookup(&project)
        .await
        .expect("read-only lookup")
        .is_none());
    assert!(!root.join("workspaces").exists());

    extension.shutdown(&scope).await.expect("shutdown");
    assert_inactive(
        storage
            .list()
            .await
            .expect_err("shutdown deactivates workspace storage"),
    );
    assert_inactive(
        storage
            .workspace_namespaces(&forged)
            .err()
            .expect("shutdown deactivates namespace factory"),
    );
}

#[tokio::test]
async fn ws01_ensure_creates_one_uuid_workspace_tree_lazily_and_idempotently() {
    let harness = setup().await;
    let first_dir = new_project(&harness, "first");
    let second_dir = new_project(&harness, "second");

    assert!(!workspaces_root(&harness).exists());
    assert!(harness
        .storage
        .lookup(&first_dir)
        .await
        .expect("lookup before ensure")
        .is_none());
    assert!(harness.storage.list().await.expect("empty list").is_empty());
    assert!(
        !workspaces_root(&harness).exists(),
        "reads must never create the workspaces directory"
    );

    let first = harness
        .storage
        .ensure(&first_dir)
        .await
        .expect("ensure first workspace");
    assert!(is_uuid_v4_lowercase(&first.id));
    assert_eq!(first.directory, first_dir);
    assert_eq!(
        first.root,
        workspaces_root(&harness).join(&first.id),
        "entry root is the canonical workspaces-root child"
    );
    assert!(first.root.is_dir());
    assert!(first.root.join("data_store/namespaces").is_dir());
    assert!(first.root.join("sessions").is_dir());
    let decoded = decode_metadata(&first);
    assert_eq!(decoded.directory, first_dir);
    let raw_metadata: serde_json::Value =
        serde_json::from_slice(&metadata_bytes(&first)).expect("metadata json");
    let object = raw_metadata.as_object().expect("metadata object");
    assert_eq!(object.len(), 1, "metadata.json is a closed shape");
    assert!(object.contains_key("directory"));
    assert_eq!(
        fs::read_dir(workspaces_root(&harness))
            .expect("read workspaces")
            .count(),
        1,
        "one UUID entry and no staging leftovers"
    );

    // Idempotent ensure returns the existing entry without rewriting metadata or adding entries.
    let before = metadata_bytes(&first);
    let again = harness
        .storage
        .ensure(&first_dir)
        .await
        .expect("repeat ensure");
    assert_eq!(again, first);
    assert_eq!(metadata_bytes(&first), before);
    assert_eq!(
        fs::read_dir(workspaces_root(&harness))
            .expect("read workspaces")
            .count(),
        1
    );
    let looked_up = harness
        .storage
        .lookup(&first_dir)
        .await
        .expect("lookup")
        .expect("bound entry");
    assert_eq!(looked_up, first);
    assert!(harness
        .storage
        .lookup(&second_dir)
        .await
        .expect("unbound lookup")
        .is_none());

    let second = harness
        .storage
        .ensure(&second_dir)
        .await
        .expect("ensure second workspace");
    assert_ne!(second.id, first.id);
    assert_eq!(
        fs::read_dir(workspaces_root(&harness))
            .expect("read workspaces")
            .count(),
        2
    );
    let listed = harness.storage.list().await.expect("list");
    assert_eq!(listed.len(), 2);
    let mut expected = vec![first.clone(), second.clone()];
    expected.sort_by(|left, right| {
        left.directory
            .cmp(&right.directory)
            .then_with(|| left.id.cmp(&right.id))
    });
    assert_eq!(listed, expected);

    // Validation rejects relative, traversal, missing, file, and symlinked workspace dirs.
    assert_workspace_external(
        harness
            .storage
            .ensure(Path::new("relative"))
            .await
            .expect_err("relative ensure"),
    );
    assert_workspace_external(
        harness
            .storage
            .ensure(&first_dir.join("nested").join(".."))
            .await
            .expect_err("non-canonical ensure"),
    );
    assert_workspace_external(
        harness
            .storage
            .ensure(&harness.temp.path().join("missing-project"))
            .await
            .expect_err("missing directory ensure"),
    );
    let file = harness.temp.path().join("not-a-dir");
    fs::write(&file, b"file").expect("write file");
    assert_workspace_external(
        harness
            .storage
            .ensure(&file)
            .await
            .expect_err("file ensure"),
    );
    assert_workspace_external(
        harness
            .storage
            .lookup(Path::new("relative"))
            .await
            .expect_err("relative lookup"),
    );
    #[cfg(unix)]
    {
        let real = new_project(&harness, "real");
        let link = harness.temp.path().join("projects/link");
        std::os::unix::fs::symlink(&real, &link).expect("create symlink project");
        assert_workspace_external(
            harness
                .storage
                .ensure(&link)
                .await
                .expect_err("symlink ensure"),
        );
    }
    let listed_after = harness.storage.list().await.expect("list after rejections");
    assert_eq!(listed_after, expected);
}

#[tokio::test]
async fn ws01_concurrent_ensure_single_winner_and_transaction_gate_exclusivity() {
    let harness = setup().await;
    let project = new_project(&harness, "shared");

    let mut tasks = Vec::new();
    for _ in 0..16 {
        let storage = Arc::clone(&harness.storage);
        let project = project.clone();
        tasks.push(tokio::spawn(async move { storage.ensure(&project).await }));
    }
    let mut entries = Vec::new();
    for task in tasks {
        entries.push(task.await.expect("ensure task").expect("ensure succeeds"));
    }
    let first = entries[0].clone();
    assert!(entries.iter().all(|entry| entry.id == first.id));
    assert_eq!(
        fs::read_dir(workspaces_root(&harness))
            .expect("read workspaces")
            .count(),
        1,
        "concurrent ensure must produce exactly one UUID binding"
    );

    // A held transaction owns the single workspace gate: public reads wait, transaction methods
    // operate without reacquiring the gate, and drop releases it.
    let mut transaction = harness
        .storage
        .transaction()
        .await
        .expect("acquire transaction");
    assert_eq!(
        transaction.list().await.expect("transaction list"),
        vec![first.clone()]
    );
    let second_dir = new_project(&harness, "inside-transaction");
    let second_outcome = transaction
        .ensure(&second_dir)
        .await
        .expect("transaction ensure under held gate");
    assert!(!second_outcome.durability_warning);
    let second = second_outcome.value;
    assert_ne!(second.id, first.id);
    assert_eq!(transaction.list().await.expect("transaction list").len(), 2);

    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (done_tx, mut done_rx) = tokio::sync::oneshot::channel();
    let storage = Arc::clone(&harness.storage);
    let waiter = tokio::spawn(async move {
        let _ = started_tx.send(());
        let result = storage.list().await;
        let _ = done_tx.send(result);
    });
    started_rx.await.expect("waiter started");
    assert_still_blocked(&mut done_rx, "public list").await;
    drop(transaction);
    let entries = await_result(done_rx, "public list")
        .await
        .expect("list after release");
    assert_eq!(entries.len(), 2);
    waiter.await.expect("waiter joins");

    // A transaction error still releases the gate when dropped.
    let mut failing = harness
        .storage
        .transaction()
        .await
        .expect("acquire transaction");
    assert_workspace_external(
        failing
            .relocate(&new_project(&harness, "unbound"), &new_project(&harness, "unbound-target"))
            .await
            .expect_err("unbound relocation"),
    );
    drop(failing);
    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
    let storage = Arc::clone(&harness.storage);
    let waiter = tokio::spawn(async move {
        let result = storage.list().await;
        let _ = done_tx.send(result);
    });
    tokio::time::timeout(Duration::from_secs(5), done_rx)
        .await
        .expect("gate released after transaction drop")
        .expect("list result")
        .expect("list succeeds");
    waiter.await.expect("waiter joins");
}

#[tokio::test]
async fn ws01_transaction_gate_is_exclusive_across_public_and_namespace_operations() {
    let harness = setup().await;
    let project = new_project(&harness, "project");
    let entry = harness.storage.ensure(&project).await.expect("ensure");
    let namespaces = harness
        .storage
        .workspace_namespaces(&entry)
        .expect("namespace handle");
    let namespace = DataNamespace::new("mcp", "servers").expect("namespace");

    let transaction = harness
        .storage
        .transaction()
        .await
        .expect("acquire transaction");

    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (done_tx, mut done_rx) = tokio::sync::oneshot::channel();
    let storage = Arc::clone(&harness.storage);
    let waiter = tokio::spawn(async move {
        let _ = started_tx.send(());
        let result = storage.lookup(&project).await;
        let _ = done_tx.send(result);
    });
    started_rx.await.expect("lookup waiter started");

    let (ns_started_tx, ns_started_rx) = tokio::sync::oneshot::channel();
    let (ns_done_tx, mut ns_done_rx) = tokio::sync::oneshot::channel();
    let ns_waiter = tokio::spawn(async move {
        let _ = ns_started_tx.send(());
        let result = namespaces.keys(&namespace).await;
        let _ = ns_done_tx.send(result);
    });
    ns_started_rx.await.expect("namespace waiter started");
    assert_still_blocked(&mut done_rx, "public lookup").await;
    assert_still_blocked(&mut ns_done_rx, "namespace keys").await;

    drop(transaction);
    let looked_up = await_result(done_rx, "public lookup")
        .await
        .expect("lookup ok")
        .expect("entry present");
    assert_eq!(looked_up, entry);
    let keys = await_result(ns_done_rx, "namespace keys")
        .await
        .expect("namespace keys ok");
    assert!(keys.is_empty());
    waiter.await.expect("lookup joins");
    ns_waiter.await.expect("namespace joins");
}

#[tokio::test]
async fn ws01_relocate_changes_only_metadata_binding_and_rejects_conflicts() {
    tokio::time::timeout(Duration::from_secs(10), async {
    let harness = setup().await;
    let from = new_project(&harness, "from");
    let to = new_project(&harness, "to");
    let other = new_project(&harness, "other");
    let entry = harness.storage.ensure(&from).await.expect("ensure from");
    let other_entry = harness.storage.ensure(&other).await.expect("ensure other");
    let session_dir = entry.root.join("sessions").join("session-1");
    fs::create_dir_all(&session_dir).expect("create session dir");
    let session_meta = session_dir.join("meta.json");
    fs::write(&session_meta, b"{\"title\":\"kept\"}").expect("write session meta");
    let session_bytes = fs::read(&session_meta).expect("read session meta");
    let workspace_namespace = entry.root.join("data_store/namespaces/mcp.servers.json");
    fs::write(&workspace_namespace, b"{\"version\":1,\"entries\":{}}")
        .expect("write workspace namespace");
    let namespace_bytes = fs::read(&workspace_namespace).expect("read workspace namespace");

    let mut transaction = harness
        .storage
        .transaction()
        .await
        .expect("acquire transaction");
    let moved_outcome = transaction
        .relocate(&from, &to)
        .await
        .expect("relocate workspace");
    assert!(!moved_outcome.durability_warning);
    let moved = moved_outcome.value;
    assert_eq!(moved.id, entry.id, "id is preserved");
    assert_eq!(moved.root, entry.root, "root is preserved");
    assert_eq!(moved.directory, to);
    assert_eq!(decode_metadata(&moved).directory, to);
    assert_eq!(fs::read(&session_meta).expect("session meta kept"), session_bytes);
    assert_eq!(
        fs::read(&workspace_namespace).expect("workspace namespace kept"),
        namespace_bytes
    );
    assert_eq!(
        transaction.list().await.expect("list after relocate"),
        {
            let mut entries = vec![moved.clone(), other_entry.clone()];
            entries.sort_by(|left, right| {
                left.directory
                    .cmp(&right.directory)
                    .then_with(|| left.id.cmp(&right.id))
            });
            entries
        }
    );

    // from == to is an idempotent no-op without rewriting metadata.
    let before = metadata_bytes(&moved);
    let noop = transaction.relocate(&to, &to).await.expect("no-op relocate");
    assert!(!noop.durability_warning);
    assert_eq!(noop.value, moved);
    assert_eq!(metadata_bytes(&moved), before);
    drop(transaction);

    assert!(harness
        .storage
        .lookup(&from)
        .await
        .expect("lookup old")
        .is_none());
    assert_eq!(
        harness
            .storage
            .lookup(&to)
            .await
            .expect("lookup new")
            .expect("bound at destination"),
        moved
    );

    // Conflict with an existing target binding fails without mutation.
    let mut transaction = harness
        .storage
        .transaction()
        .await
        .expect("acquire transaction");
    let before = metadata_bytes(&moved);
    assert_workspace_external(
        transaction
            .relocate(&to, &other)
            .await
            .expect_err("target bound to another workspace"),
    );
    assert_eq!(metadata_bytes(&moved), before);
    assert!(
        transaction
            .list()
            .await
            .expect("list after conflict")
            .iter()
            .any(|entry| entry == &other_entry),
        "conflicting target remains bound"
    );
    // Unbound source fails without mutation; unbound from == to also fails.
    let unbound = new_project(&harness, "unbound");
    assert_workspace_external(
        transaction
            .relocate(&unbound, &to)
            .await
            .expect_err("unbound source"),
    );
    assert_workspace_external(
        transaction
            .relocate(&unbound, &unbound)
            .await
            .expect_err("unbound no-op"),
    );
    // Non-canonical, missing, and file destinations fail without mutation.
    assert_workspace_external(
        transaction
            .relocate(&to, &to.join("nested").join(".."))
            .await
            .expect_err("non-canonical destination"),
    );
    assert_workspace_external(
        transaction
            .relocate(&to, &harness.temp.path().join("missing-target"))
            .await
            .expect_err("missing destination"),
    );
    let target_file = harness.temp.path().join("target-file");
    fs::write(&target_file, b"file").expect("write target file");
    assert_workspace_external(
        transaction
            .relocate(&to, &target_file)
            .await
            .expect_err("file destination"),
    );
    #[cfg(unix)]
    {
        let real_target = new_project(&harness, "real-target");
        let link_target = harness.temp.path().join("projects/link-target");
        std::os::unix::fs::symlink(&real_target, &link_target).expect("symlink target");
        assert_workspace_external(
            transaction
                .relocate(&to, &link_target)
                .await
                .expect_err("symlink destination"),
        );
    }
    assert_eq!(metadata_bytes(&moved), before);
    assert_eq!(fs::read(&session_meta).expect("session meta kept"), session_bytes);
    assert_eq!(
        fs::read(&workspace_namespace).expect("workspace namespace kept"),
        namespace_bytes
    );
    let leftovers: Vec<_> = fs::read_dir(&moved.root)
        .expect("read workspace root")
        .map(|entry| entry.expect("root child").file_name())
        .filter(|name| name.to_string_lossy().contains(".tmp"))
        .collect();
    assert!(leftovers.is_empty(), "no staging files remain after relocate");
    })
    .await
    .expect("workspace relocation test timed out");
}

#[tokio::test]
async fn ws01_crash_left_staging_sibling_outside_workspaces_is_ignored() {
    let harness = setup().await;
    let stale = harness
        .canonical_root
        .join(format!(".workspace-staging-{}-999999.tmp", std::process::id()));
    fs::create_dir_all(stale.join("data_store/namespaces")).expect("create stale staging tree");
    fs::write(stale.join("metadata.json"), b"{not published").expect("write stale metadata");
    let project = new_project(&harness, "project");
    let entry = harness
        .storage
        .ensure(&project)
        .await
        .expect("ensure works beside a crash-left staging sibling");
    assert_eq!(harness.storage.list().await.expect("list"), vec![entry.clone()]);
    assert_eq!(
        harness.storage.lookup(&project).await.expect("lookup"),
        Some(entry.clone())
    );
    assert_eq!(
        workspace_dirs(&harness),
        vec![entry.root.clone()],
        "workspaces root scans only published UUID directories"
    );
    assert!(stale.exists(), "unrelated sibling outside workspaces is untouched");
}

#[tokio::test]
async fn ws01_corrupt_duplicate_symlink_and_non_uuid_entries_fail_closed() {
    let harness = setup().await;
    let first_dir = new_project(&harness, "first");
    let first = harness.storage.ensure(&first_dir).await.expect("ensure first");

    // Malformed JSON metadata fails every read path without repair or new creation.
    let corrupt = b"{not json".to_vec();
    fs::write(metadata_path(&first), &corrupt).expect("corrupt metadata");
    assert_workspace_external(
        harness.storage.list().await.expect_err("list corrupt metadata"),
    );
    assert_workspace_external(
        harness
            .storage
            .lookup(&first_dir)
            .await
            .expect_err("lookup corrupt metadata"),
    );
    assert_workspace_external(
        harness
            .storage
            .ensure(&first_dir)
            .await
            .expect_err("ensure corrupt metadata"),
    );
    assert_eq!(metadata_bytes(&first), corrupt, "corrupt metadata is not repaired");
    assert_eq!(workspace_dirs(&harness).len(), 1);

    // Unknown fields fail closed.
    let unknown = json!({"directory": first_dir.clone(), "extra": true})
        .to_string()
        .into_bytes();
    fs::write(metadata_path(&first), &unknown).expect("write unknown field metadata");
    assert_workspace_external(
        harness.storage.list().await.expect_err("unknown metadata field"),
    );
    assert_eq!(metadata_bytes(&first), unknown);

    // Non-canonical directory values fail closed.
    for invalid in [
        json!({"directory": "relative/path"}).to_string(),
        json!({"directory": format!("{}/../escape", first_dir.display())}).to_string(),
        json!({"directory": ""}).to_string(),
    ] {
        fs::write(metadata_path(&first), invalid.as_bytes()).expect("write invalid directory");
        assert_workspace_external(
            harness
                .storage
                .lookup(&first_dir)
                .await
                .expect_err("non-canonical binding"),
        );
        assert_eq!(
            fs::read(metadata_path(&first)).expect("read metadata"),
            invalid.as_bytes().to_vec()
        );
    }

    // Valid metadata restored; metadata replaced by a directory is rejected.
    let valid = json!({"directory": first_dir.clone()}).to_string().into_bytes();
    fs::write(metadata_path(&first), &valid).expect("restore metadata");
    assert_eq!(harness.storage.list().await.expect("valid list"), vec![first.clone()]);

    let non_regular_harness = setup().await;
    let project = new_project(&non_regular_harness, "project");
    let entry = non_regular_harness
        .storage
        .ensure(&project)
        .await
        .expect("ensure");
    fs::remove_file(metadata_path(&entry)).expect("remove metadata");
    fs::create_dir(metadata_path(&entry)).expect("create directory at metadata");
    assert_workspace_external(
        non_regular_harness
            .storage
            .list()
            .await
            .expect_err("directory metadata fails"),
    );
    #[cfg(unix)]
    {
        let symlink_harness = setup().await;
        let project = new_project(&symlink_harness, "project");
        let entry = symlink_harness
            .storage
            .ensure(&project)
            .await
            .expect("ensure");
        let target = symlink_harness.temp.path().join("metadata-target.json");
        fs::write(
            &target,
            json!({"directory": project}).to_string().as_bytes(),
        )
        .expect("write target metadata");
        fs::remove_file(metadata_path(&entry)).expect("remove metadata");
        std::os::unix::fs::symlink(&target, metadata_path(&entry)).expect("symlink metadata");
        assert_workspace_external(
            symlink_harness
                .storage
                .list()
                .await
                .expect_err("symlink metadata fails"),
        );
    }

    // Non-UUID child entries fail closed without skipping.
    let extra = workspaces_root(&harness).join("not-a-uuid");
    fs::create_dir(&extra).expect("create non-uuid child");
    assert_workspace_external(
        harness.storage.list().await.expect_err("non-uuid child fails"),
    );
    assert_workspace_external(
        harness
            .storage
            .ensure(&new_project(&harness, "other"))
            .await
            .expect_err("ensure fails on non-uuid child"),
    );
    fs::remove_dir(&extra).expect("remove non-uuid child");
    assert_eq!(harness.storage.list().await.expect("valid after cleanup"), vec![first.clone()]);

    #[cfg(unix)]
    {
        // Symlink child entry fails closed and never escapes the workspaces root.
        let outside = harness.temp.path().join("outside-workspace");
        fs::create_dir(&outside).expect("create outside dir");
        fs::create_dir_all(outside.join("metadata-dir")).expect("nested");
        let link_child = workspaces_root(&harness).join(uuid::Uuid::new_v4().to_string());
        std::os::unix::fs::symlink(&outside, &link_child).expect("symlink child");
        assert_workspace_external(
            harness.storage.list().await.expect_err("symlink child fails"),
        );
        fs::remove_file(&link_child).expect("remove symlink child");
        assert_eq!(
            harness.storage.list().await.expect("valid after symlink cleanup"),
            vec![first.clone()]
        );

        // A symlinked workspaces root is rejected.
        let root_link_harness = setup().await;
        let project = new_project(&root_link_harness, "project");
        root_link_harness
            .storage
            .ensure(&project)
            .await
            .expect("ensure");
        let outside = root_link_harness.temp.path().join("outside-root");
        fs::create_dir(&outside).expect("create outside root");
        fs::remove_dir_all(workspaces_root(&root_link_harness)).expect("remove workspaces");
        std::os::unix::fs::symlink(&outside, workspaces_root(&root_link_harness))
            .expect("symlink workspaces root");
        assert_workspace_external(
            root_link_harness
                .storage
                .list()
                .await
                .expect_err("symlink workspaces root fails"),
        );
        assert!(fs::read_dir(&outside).expect("outside untouched").next().is_none());
    }
}

#[tokio::test]
async fn ws01_duplicate_directory_binding_fails_closed_without_a_winner() {
    let harness = setup().await;
    let project = new_project(&harness, "project");
    let first = harness.storage.ensure(&project).await.expect("ensure");
    let duplicate_id = uuid::Uuid::new_v4().to_string();
    let duplicate_root = workspaces_root(&harness).join(&duplicate_id);
    fs::create_dir(&duplicate_root).expect("create duplicate uuid dir");
    let duplicate_metadata = json!({"directory": project.clone()})
        .to_string()
        .into_bytes();
    fs::write(duplicate_root.join("metadata.json"), &duplicate_metadata)
        .expect("write duplicate metadata");
    let first_metadata = metadata_bytes(&first);

    assert_workspace_external(
        harness
            .storage
            .list()
            .await
            .expect_err("duplicate binding list"),
    );
    assert_workspace_external(
        harness
            .storage
            .lookup(&project)
            .await
            .expect_err("duplicate binding lookup"),
    );
    assert_workspace_external(
        harness
            .storage
            .ensure(&project)
            .await
            .expect_err("duplicate binding ensure"),
    );
    assert_eq!(metadata_bytes(&first), first_metadata);
    assert_eq!(
        fs::read(duplicate_root.join("metadata.json")).expect("read duplicate"),
        duplicate_metadata
    );
    assert_eq!(workspace_dirs(&harness).len(), 2);
}

#[tokio::test]
async fn ws01_activation_rejects_existing_symlink_or_file_workspaces_path() {
    for mode in ["file", "symlink"] {
        let temp = TempDir::new().expect("temp dir");
        let root = temp.path().join("data-root");
        fs::create_dir_all(&root).expect("create root");
        let workspaces = root.join("workspaces");
        if mode == "file" {
            fs::write(&workspaces, b"blocking file").expect("write blocking file");
        } else {
            #[cfg(unix)]
            {
                let outside = temp.path().join("outside");
                fs::create_dir(&outside).expect("create outside");
                std::os::unix::fs::symlink(&outside, &workspaces).expect("symlink workspaces");
            }
            #[cfg(not(unix))]
            {
                fs::write(&workspaces, b"blocking file").expect("write blocking file");
            }
        }
        let scope = Scope::new_root(ConfigDocument::new());
        scope
            .register_service::<DataRoot>(Arc::new(DataRoot::new(root).expect("root")))
            .expect("register root");
        let extension = Arc::new(DataStoreExtension::with_home(Some(temp.path().join("home"))));
        extension.init(&scope).await.expect("init");
        validate_startup(&scope).await.expect("validation");
        scope.config_store().freeze_startup().expect("freeze");
        let error = extension
            .post_init(&scope)
            .await
            .expect_err("invalid workspaces path must fail activation");
        assert_workspace_external(error);
        let storage = scope
            .require_service::<dyn WorkspaceStorage>()
            .expect("service remains registered");
        assert_inactive(
            storage
                .list()
                .await
                .expect_err("inactive after activation failure"),
        );
    }
}

#[tokio::test]
async fn ws01_namespace_factory_rejects_foreign_entries_and_revalidates_under_gate() {
    let harness = setup().await;
    let first_dir = new_project(&harness, "first");
    let second_dir = new_project(&harness, "second");
    let entry = harness.storage.ensure(&first_dir).await.expect("ensure first");
    let other = harness.storage.ensure(&second_dir).await.expect("ensure second");

    // Foreign/mismatched entries are rejected synchronously without I/O.
    let mut forged = entry.clone();
    forged.root = other.root.clone();
    assert_workspace_external(
        harness
            .storage
            .workspace_namespaces(&forged)
            .err()
            .expect("mismatched root"),
    );
    let mut wrong_id = entry.clone();
    wrong_id.id = other.id.clone();
    assert_workspace_external(
        harness
            .storage
            .workspace_namespaces(&wrong_id)
            .err()
            .expect("mismatched id"),
    );
    let mut relative_root = entry.clone();
    relative_root.root = PathBuf::from("workspaces/relative");
    assert_workspace_external(
        harness
            .storage
            .workspace_namespaces(&relative_root)
            .err()
            .expect("relative root"),
    );
    let mut traversal = entry.clone();
    traversal.id = "../escape".to_string();
    assert_workspace_external(
        harness
            .storage
            .workspace_namespaces(&traversal)
            .err()
            .expect("traversal id"),
    );
    let mut uppercase = entry.clone();
    uppercase.id = uppercase.id.to_ascii_uppercase();
    uppercase.root = workspaces_root(&harness).join(&uppercase.id);
    assert_workspace_external(
        harness
            .storage
            .workspace_namespaces(&uppercase)
            .err()
            .expect("uppercase uuid"),
    );
    let mut non_canonical_dir = entry.clone();
    non_canonical_dir.directory = PathBuf::from("relative");
    assert_workspace_external(
        harness
            .storage
            .workspace_namespaces(&non_canonical_dir)
            .err()
            .expect("non-canonical directory"),
    );
    let mut foreign_root = entry.clone();
    foreign_root.root = harness.canonical_root.join("shared");
    assert_workspace_external(
        harness
            .storage
            .workspace_namespaces(&foreign_root)
            .err()
            .expect("foreign root"),
    );

    let namespaces = harness
        .storage
        .workspace_namespaces(&entry)
        .expect("valid handle");
    let namespace = DataNamespace::new("mcp", "servers").expect("namespace");
    assert!(namespaces
        .keys(&namespace)
        .await
        .expect("empty keys")
        .is_empty());

    // A namespace handle stays bound across metadata-only relocation.
    let relocated_dir = new_project(&harness, "relocated");
    let mut transaction = harness
        .storage
        .transaction()
        .await
        .expect("transaction");
    transaction
        .relocate(&first_dir, &relocated_dir)
        .await
        .expect("relocate");
    drop(transaction);
    assert!(namespaces.keys(&namespace).await.expect("keys after relocate").is_empty());

    // Mutations through the handle work under the shared workspace gate.
    let outcome = namespaces
        .set(
            &namespace,
            "server",
            DataExpectation::Absent,
            json!({"identity_digest": "digest"}),
        )
        .await
        .expect("set namespace entry");
    assert!(matches!(
        outcome,
        rcode_protocol::DataMutationOutcome::Applied(_)
    ));
    let stored = namespaces
        .get(&namespace, "server")
        .await
        .expect("get entry")
        .expect("entry present");
    assert_eq!(stored.revision, 1);
    assert_eq!(stored.value, json!({"identity_digest": "digest"}));

    // Corrupt metadata makes later namespace operations fail closed without writing.
    fs::write(metadata_path(&entry), b"{").expect("corrupt metadata");
    assert_workspace_external(
        namespaces
            .keys(&namespace)
            .await
            .expect_err("corrupt binding read fails"),
    );
    assert_workspace_external(
        namespaces
            .set(&namespace, "other", DataExpectation::Any, json!(1))
            .await
            .expect_err("corrupt binding write fails"),
    );
    assert_eq!(
        fs::read(metadata_path(&entry)).expect("metadata"),
        b"{".to_vec()
    );

    // Restore metadata, then delete the workspace root: the handle fails closed and never
    // recreates the missing workspace directory.
    fs::write(
        metadata_path(&entry),
        json!({"directory": relocated_dir.clone()}).to_string(),
    )
    .expect("restore metadata");
    fs::remove_dir_all(&entry.root).expect("delete workspace root");
    assert_workspace_external(
        namespaces
            .keys(&namespace)
            .await
            .expect_err("deleted workspace fails"),
    );
    assert!(!entry.root.exists(), "namespace handle must not recreate workspace root");
    assert!(harness.storage.lookup(&relocated_dir).await.expect("lookup").is_none());
}

#[tokio::test]
async fn ws01_legacy_local_entries_remain_byte_identical_and_undiscovered() {
    let temp = TempDir::new().expect("temp dir");
    let root = temp.path().join("data-root");
    fs::create_dir_all(root.join("local/sessions/legacy/data")).expect("legacy session dir");
    fs::create_dir_all(root.join("local/data_store/namespaces")).expect("legacy namespaces");
    fs::create_dir_all(root.join("shared")).expect("shared");
    let legacy_session = root.join("local/sessions/legacy/data/messages.jsonl");
    let legacy_mcp = root.join("local/data_store/namespaces/mcp.servers.json");
    let legacy_cli = root.join("local/frontend-cli-state.json");
    let config = root.join("shared/config.toml");
    fs::write(&legacy_session, b"{\"legacy\":true}\n").expect("write legacy session");
    fs::write(
        &legacy_mcp,
        b"{\"version\":1,\"entries\":{\"ws.0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\":{\"revision\":1,\"value\":true}}}",
    )
    .expect("write legacy mcp");
    fs::write(&legacy_cli, b"{\"state\":1}").expect("write legacy cli");
    fs::write(&config, b"existing = true\n").expect("write config");
    let files = [
        (legacy_session.clone(), fs::read(&legacy_session).unwrap()),
        (legacy_mcp.clone(), fs::read(&legacy_mcp).unwrap()),
        (legacy_cli.clone(), fs::read(&legacy_cli).unwrap()),
        (config.clone(), fs::read(&config).unwrap()),
    ];

    let harness = start_extension(temp, root).await;
    let project = new_project(&harness, "project");
    let entry = harness
        .storage
        .ensure(&project)
        .await
        .expect("ensure workspace");
    let listed = harness.storage.list().await.expect("list");
    assert_eq!(listed, vec![entry.clone()]);
    assert!(
        harness
            .storage
            .lookup(&harness.canonical_root.join("local/sessions/legacy"))
            .await
            .expect("lookup legacy path")
            .is_none(),
        "legacy local sessions are never discovered as workspaces"
    );
    assert!(!harness
        .canonical_root
        .join("local/sessions/legacy/data/session")
        .exists());

    let relocated_dir = new_project(&harness, "relocated");
    let mut transaction = harness.storage.transaction().await.expect("transaction");
    transaction
        .relocate(&project, &relocated_dir)
        .await
        .expect("relocate");
    drop(transaction);

    let namespaces = harness
        .storage
        .workspace_namespaces(&entry)
        .expect("handle");
    let namespace = DataNamespace::new("mcp", "servers").expect("namespace");
    namespaces
        .set(&namespace, "local", DataExpectation::Any, json!(true))
        .await
        .expect("workspace namespace write");

    for (path, expected) in &files {
        assert_eq!(
            fs::read(path).expect("legacy file readable").as_slice(),
            expected.as_slice(),
            "legacy file {} must remain byte-identical",
            path.display()
        );
    }
    assert!(
        harness
            .canonical_root
            .join("local/sessions/legacy/data/messages.jsonl")
            .is_file()
    );
    assert!(!harness
        .canonical_root
        .join("local/sessions")
        .read_dir()
        .expect("legacy sessions dir")
        .any(|child| child
            .expect("child")
            .file_name()
            .to_string_lossy()
            .contains("session-")));
    let workspace_namespaces = entry.root.join("data_store/namespaces/mcp.servers.json");
    assert!(workspace_namespaces.is_file());
    assert_eq!(
        fs::read(&legacy_mcp)
            .expect("legacy mcp kept")
            .as_slice(),
        files[1].1.as_slice()
    );
}
