//! Deterministic, isolated tests for roots, global namespace storage, durability boundaries,
//! configuration validation and session delegation (`DST-ACC-01..05`).
//!
//! Every test uses its own `Scope` and unique `tempfile::TempDir`; default-root tests inject a
//! temporary home seam and never consult the real home directory (`CTR-INV-07`).

use super::*;
use crate::config_bindings::{
    LOCAL_COMPARATOR_ID, SHARED_COMPARATOR_ID,
};
use crate::storage::CommitHooks;
use async_trait::async_trait;
use rcode_config_contract::{BindingRegistry, PresentationKey};
use rcode_core::{
    ConfigDocument, ConfigReloadStatus, ConfigValidationPayload, CoreError, CoreResult,
    EventReceiver, Extension, HookOutcome, Scope, ScopeFilter, TOPIC_CONFIG_RESTART_REQUIRED,
};
use rcode_protocol::keys::SESSION_DATA;
use rcode_protocol::{
    AgentId, DataApplied, DataCommit, DataEntry, DataExpectation, DataMutationOutcome,
    DataNamespace, DataScope, DataStore, DialogMessage, SessionDataAccess, SessionDataCapability,
    SessionDataGrant, SessionDataOwner, SessionId, SessionLease, SessionMeta, SessionModelPatch,
    SessionStore, StoreDeleteOutcome, StoreModelPatchOutcome, DATA_KEY_MAX_BYTES,
    DATA_NAMESPACE_MAX_BYTES, DATA_NAMESPACE_MAX_KEYS, DATA_VALUE_MAX_BYTES,
};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex as StdMutex, Weak};
use std::task::Poll;

struct Harness {
    _temp: tempfile::TempDir,
    scope: Scope,
    extension: Arc<DataStoreExtension>,
    store: Arc<dyn DataStore>,
}

fn explicit_document(temp: &tempfile::TempDir) -> ConfigDocument {
    let shared = temp.path().join("shared");
    let local = temp.path().join("local");
    raw_document(json!({
        "shared_dir": shared.to_string_lossy(),
        "local_dir": local.to_string_lossy(),
    }))
}

fn raw_document(section: Value) -> ConfigDocument {
    let mut document = ConfigDocument::new();
    document.insert(CONFIG_NAMESPACE.to_string(), section);
    document
}

fn restart_paths() -> Vec<ConfigPath> {
    vec![
        ConfigPath::new([CONFIG_NAMESPACE, "local_dir"]).expect("valid local_dir path"),
        ConfigPath::new([CONFIG_NAMESPACE, "shared_dir"]).expect("valid shared_dir path"),
    ]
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

async fn start_extension(
    extension: &DataStoreExtension,
    scope: &Scope,
) -> CoreResult<()> {
    extension.init(scope).await?;
    let result = async {
        validate_startup(scope).await?;
        scope.config_store().freeze_startup()?;
        extension.post_init(scope).await
    }
    .await;
    if result.is_err() {
        let _ = extension.shutdown(scope).await;
    }
    result
}

async fn setup_explicit() -> Harness {
    let temp = tempfile::TempDir::new().expect("temp dir");
    let document = explicit_document(&temp);
    let (scope, _authority) = Scope::new_root_with_config_source(document);
    let extension = Arc::new(DataStoreExtension::with_home(Some(temp.path().join("home"))));
    start_extension(&extension, &scope)
        .await
        .expect("extension startup");
    let store = scope
        .require_service::<dyn DataStore>()
        .expect("DataStore service registered");
    Harness {
        _temp: temp,
        scope,
        extension,
        store,
    }
}

fn namespace(owner: &str, name: &str) -> DataNamespace {
    DataNamespace::new(owner, name).expect("valid namespace")
}

async fn has_pending_event<T: Send + Sync + 'static>(receiver: &mut EventReceiver<T>) -> bool {
    let mut receive = std::pin::pin!(receiver.recv());
    std::future::poll_fn(|context| match receive.as_mut().poll(context) {
        Poll::Ready(_) => Poll::Ready(true),
        Poll::Pending => Poll::Ready(false),
    })
    .await
}

fn external_message(error: &CoreError) -> Option<&str> {
    match error {
        CoreError::External { extension, message } if extension == "data_store" => Some(message),
        _ => None,
    }
}

fn expect_data_access_err(result: CoreResult<Box<dyn SessionDataAccess>>) -> CoreError {
    match result {
        Ok(_) => panic!("expected session data access error"),
        Err(error) => error,
    }
}

#[tokio::test]
async fn extension_identity_lifecycle_service_and_activation_failure() {
    let extension = DataStoreExtension::with_home(Some(PathBuf::from("/tmp/injected-home")));
    assert_eq!(extension.name(), "data_store");
    assert!(extension.depends_on().is_empty());
    assert_eq!(extension.after(), &["config_loader"]);

    let scope = Scope::new_root(ConfigDocument::new());
    extension.init(&scope).await.expect("init registers service");
    let store = scope
        .require_service::<dyn DataStore>()
        .expect("service registered in init");
    let error = store.roots().expect_err("inactive before post_init");
    assert_eq!(external_message(&error), Some("data_store is not activated"));
    let namespace = namespace("owner", "name");
    assert!(store
        .get(DataScope::Shared, &namespace, "k")
        .await
        .is_err());
    assert!(store
        .extension_dir(DataScope::Shared, "alpha")
        .await
        .is_err());

    // Duplicate canonical service registration fails with the existing duplicate-service error.
    let duplicate = DataStoreExtension::with_home(Some(PathBuf::from("/tmp/injected-home")));
    let error = duplicate.init(&scope).await.expect_err("duplicate service");
    assert!(matches!(error, CoreError::DuplicateService(_)));

    // quiesce is a no-op in every phase.
    for phase in [
        QuiescePhase::StopIngress,
        QuiescePhase::DrainProducers,
        QuiescePhase::DrainObservers,
    ] {
        extension.quiesce(&scope, phase).await.expect("no-op quiesce");
    }

    // Shutdown is idempotent and safe before activation.
    extension.shutdown(&scope).await.expect("pre-activation shutdown");
    extension.shutdown(&scope).await.expect("idempotent shutdown");
    assert_eq!(
        external_message(&store.roots().expect_err("shut down service inactive")),
        Some("data_store is not activated")
    );

    // Activation failure (equal canonical roots) leaves no active state and no fallback.
    let temp = tempfile::TempDir::new().expect("temp dir");
    let same = temp.path().join("same-root");
    let document = raw_document(json!({
        "shared_dir": same.to_string_lossy(),
        "local_dir": same.to_string_lossy(),
    }));
    let (scope, _authority) = Scope::new_root_with_config_source(document);
    let failing = Arc::new(DataStoreExtension::with_home(Some(temp.path().join("home"))));
    failing.init(&scope).await.expect("init");
    validate_startup(&scope).await.expect("valid section shape");
    scope.config_store().freeze_startup().expect("freeze");
    failing
        .post_init(&scope)
        .await
        .expect_err("equal roots must fail activation");
    let service = scope
        .require_service::<dyn DataStore>()
        .expect("facade remains registered");
    assert_eq!(
        external_message(&service.roots().expect_err("inactive after failure")),
        Some("data_store is not activated")
    );
    assert!(!same.join("data_store").exists(), "no partial active layout installed");
    failing.shutdown(&scope).await.expect("cleanup shutdown");

    // A root path that is an existing file also fails startup without fallback.
    let file_root = temp.path().join("not-a-directory");
    std::fs::write(&file_root, b"file").expect("create file root");
    let local = temp.path().join("local-root");
    let document = raw_document(json!({
        "shared_dir": file_root.to_string_lossy(),
        "local_dir": local.to_string_lossy(),
    }));
    let (scope, _authority) = Scope::new_root_with_config_source(document);
    let failing = Arc::new(DataStoreExtension::with_home(None));
    failing.init(&scope).await.expect("init");
    validate_startup(&scope).await.expect("valid paths");
    scope.config_store().freeze_startup().expect("freeze");
    assert!(failing.post_init(&scope).await.is_err());
    assert!(failing.shutdown(&scope).await.is_ok());
}

#[tokio::test]
async fn run_awaits_root_cancellation() {
    let harness = setup_explicit().await;
    let extension = Arc::clone(&harness.extension);
    let scope = harness.scope.clone();
    let task = tokio::spawn(async move { extension.run(scope).await });
    harness.scope.cancel();
    task.await.expect("join run").expect("run exits cleanly");
}

#[tokio::test]
async fn roots_layout_extension_dirs_and_distinct_shared_local_paths() {
    let temp = tempfile::TempDir::new().expect("temp dir");
    let shared = temp.path().join("shared");
    let local = temp.path().join("local");
    // Pre-existing other-owner entries must remain untouched by activation.
    std::fs::create_dir_all(shared.join("sessions")).expect("create sessions entry");
    std::fs::write(shared.join("config.toml"), b"existing = true\n").expect("write config");
    let document = raw_document(json!({
        "shared_dir": shared.to_string_lossy(),
        "local_dir": local.to_string_lossy(),
    }));
    let (scope, _authority) = Scope::new_root_with_config_source(document);
    let extension = Arc::new(DataStoreExtension::with_home(None));
    start_extension(&extension, &scope)
        .await
        .expect("activation without home for explicit paths");
    let store = scope
        .require_service::<dyn DataStore>()
        .expect("DataStore service");

    let roots = store.roots().expect("activated roots");
    assert!(roots.shared.is_absolute() && roots.local.is_absolute());
    assert_eq!(roots.shared, std::fs::canonicalize(&shared).expect("canonical shared"));
    assert_eq!(roots.local, std::fs::canonicalize(&local).expect("canonical local"));
    assert_ne!(roots.shared, roots.local);
    assert_eq!(
        std::fs::read(shared.join("config.toml")).expect("config preserved"),
        b"existing = true\n"
    );
    assert!(shared.join("sessions").is_dir());
    for root in [&roots.shared, &roots.local] {
        assert!(root.join("data_store").join("namespaces").is_dir());
        assert!(root.join("extensions").is_dir());
        // Activation creates no namespace files or lock files.
        let entries: Vec<_> = std::fs::read_dir(root.join("data_store").join("namespaces"))
            .expect("namespaces dir")
            .collect();
        assert!(entries.is_empty(), "namespace files and locks are created lazily");
    }

    let shared_ext = store
        .extension_dir(DataScope::Shared, "alpha_1-beta")
        .await
        .expect("shared extension dir");
    let local_ext = store
        .extension_dir(DataScope::Local, "alpha_1-beta")
        .await
        .expect("local extension dir");
    assert_eq!(shared_ext, roots.shared.join("extensions").join("alpha_1-beta"));
    assert_eq!(local_ext, roots.local.join("extensions").join("alpha_1-beta"));
    assert_ne!(shared_ext, local_ext);
    assert!(shared_ext.is_dir() && local_ext.is_dir());
    assert_eq!(
        store
            .extension_dir(DataScope::Shared, "alpha_1-beta")
            .await
            .expect("idempotent extension dir"),
        shared_ext
    );

    let too_long_extension = "x".repeat(65);
    for invalid in [
        "",
        ".",
        "..",
        "Alpha",
        "a/b",
        "../escape",
        "a b",
        too_long_extension.as_str(),
    ] {
        assert!(store
            .extension_dir(DataScope::Shared, invalid)
            .await
            .is_err());
    }
    assert!(!roots.shared.join("escape").exists());

    // Existing file at the helper directory path is rejected, never replaced.
    std::fs::write(roots.shared.join("extensions").join("blocker"), b"owner file")
        .expect("blocking file");
    assert!(store
        .extension_dir(DataScope::Shared, "blocker")
        .await
        .is_err());
    assert_eq!(
        std::fs::read(roots.shared.join("extensions").join("blocker")).expect("file untouched"),
        b"owner file"
    );

    // The same namespace name maps to distinct files under shared and local roots.
    let ns = namespace("owner", "state");
    store
        .set(
            DataScope::Shared,
            &ns,
            "key",
            DataExpectation::Any,
            json!("shared-value"),
        )
        .await
        .expect("shared set");
    assert!(store
        .get(DataScope::Local, &ns, "key")
        .await
        .expect("local lookup")
        .is_none());
    store
        .set(
            DataScope::Local,
            &ns,
            "key",
            DataExpectation::Any,
            json!("local-value"),
        )
        .await
        .expect("local set");
    assert_eq!(
        store
            .get(DataScope::Shared, &ns, "key")
            .await
            .expect("shared get")
            .expect("shared entry")
            .value,
        json!("shared-value")
    );
    assert_eq!(
        store
            .get(DataScope::Local, &ns, "key")
            .await
            .expect("local get")
            .expect("local entry")
            .value,
        json!("local-value")
    );
    assert!(roots
        .shared
        .join("data_store")
        .join("namespaces")
        .join("owner.state.json")
        .is_file());
    assert!(roots
        .local
        .join("data_store")
        .join("namespaces")
        .join("owner.state.json")
        .is_file());
    assert!(roots
        .shared
        .join("data_store")
        .join("namespaces")
        .join("owner.state.lock")
        .is_file());
}

#[tokio::test]
async fn portable_store_owned_paths_and_containment_reject_aliases() {
    let harness = setup_explicit().await;
    let store = &harness.store;
    let roots = store.roots().expect("roots");
    let ns_dir = roots.shared.join("data_store").join("namespaces");

    let reserved = DataNamespace::new("con", "state").expect("reserved namespace");
    let outcome = store
        .set(
            DataScope::Shared,
            &reserved,
            "k",
            DataExpectation::Any,
            json!("con-value"),
        )
        .await
        .expect("set reserved namespace");
    assert!(matches!(outcome, DataMutationOutcome::Applied(_)));
    assert!(ns_dir.join("_con.state.json").is_file());
    assert!(ns_dir.join("_con.state.lock").is_file());
    let names = |dir: &Path| -> Vec<String> {
        std::fs::read_dir(dir)
            .expect("read dir")
            .filter_map(|entry| entry.ok())
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect()
    };
    assert!(!names(&ns_dir).iter().any(|name| name == "con.state.json"));
    assert_eq!(
        store
            .get(DataScope::Shared, &reserved, "k")
            .await
            .expect("get reserved namespace")
            .expect("reserved entry")
            .value,
        json!("con-value")
    );

    for (owner, name, encoded) in [
        ("nul", "x", "_nul.x"),
        ("prn", "x", "_prn.x"),
        ("aux", "x", "_aux.x"),
        ("com0", "x", "_com0.x"),
        ("com9", "x", "_com9.x"),
        ("lpt0", "x", "_lpt0.x"),
        ("lpt9", "x", "_lpt9.x"),
    ] {
        let ns = DataNamespace::new(owner, name).expect("reserved namespace");
        store
            .set(DataScope::Shared, &ns, "k", DataExpectation::Any, json!(owner))
            .await
            .expect("set reserved");
        assert!(ns_dir.join(format!("{encoded}.json")).is_file());
        assert!(!names(&ns_dir)
            .iter()
            .any(|entry| entry == &format!("{owner}.{name}.json")));
        assert!(ns_dir.join(format!("{encoded}.lock")).is_file());
    }

    // Non-reserved first or later dot-separated components stay unchanged.
    let normal = DataNamespace::new("conx", "con").expect("normal namespace");
    store
        .set(DataScope::Shared, &normal, "k", DataExpectation::Any, json!("normal"))
        .await
        .expect("set normal");
    assert!(ns_dir.join("conx.con.json").is_file());
    assert!(!ns_dir.join("_conx.con.json").exists());
    // A leading `_` cannot collide because validated identifiers must start [a-z0-9].
    assert!(DataNamespace::new("_con", "state").is_err());

    for (extension, encoded) in [
        ("con", "_con"),
        ("prn", "_prn"),
        ("com0", "_com0"),
        ("lpt9", "_lpt9"),
    ] {
        let path = store
            .extension_dir(DataScope::Shared, extension)
            .await
            .expect("reserved extension directory");
        assert_eq!(path, roots.shared.join("extensions").join(encoded));
        assert!(path.is_dir());
    }
    let normal_ext = store
        .extension_dir(DataScope::Shared, "console")
        .await
        .expect("normal extension directory");
    assert_eq!(normal_ext, roots.shared.join("extensions").join("console"));
}

#[cfg(unix)]
#[tokio::test]
async fn store_owned_paths_reject_symlink_aliases_and_escapes() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::TempDir::new().expect("temp dir");
    let shared = temp.path().join("shared");
    let local = temp.path().join("local");
    let outside = temp.path().join("outside");
    std::fs::create_dir_all(&outside).expect("outside dir");
    std::fs::create_dir_all(&shared).expect("shared dir");
    std::fs::create_dir_all(&local).expect("local dir");

    // Activation rejects a store-owned descendant that is a symlink escaping its root.
    symlink(&outside, shared.join("data_store")).expect("symlink data_store");
    let document = raw_document(json!({
        "shared_dir": shared.to_string_lossy(),
        "local_dir": local.to_string_lossy(),
    }));
    let (scope, _authority) = Scope::new_root_with_config_source(document);
    let extension = Arc::new(DataStoreExtension::with_home(None));
    extension.init(&scope).await.expect("init");
    validate_startup(&scope).await.expect("validation");
    scope.config_store().freeze_startup().expect("freeze");
    extension
        .post_init(&scope)
        .await
        .expect_err("symlinked data_store descendant must be rejected");
    assert!(std::fs::read_dir(&outside).expect("outside dir").next().is_none());
    extension.shutdown(&scope).await.expect("shutdown");

    // Activation rejects distinct root spellings that alias through a symlink root.
    let temp_alias = tempfile::TempDir::new().expect("temp alias dir");
    let real_root = temp_alias.path().join("real");
    std::fs::create_dir_all(&real_root).expect("real root");
    let link_root = temp_alias.path().join("link");
    symlink(&real_root, &link_root).expect("root symlink");
    let document_alias = raw_document(json!({
        "shared_dir": real_root.to_string_lossy(),
        "local_dir": link_root.to_string_lossy(),
    }));
    let (scope_alias, _authority_alias) = Scope::new_root_with_config_source(document_alias);
    let extension_alias = Arc::new(DataStoreExtension::with_home(None));
    extension_alias.init(&scope_alias).await.expect("init");
    validate_startup(&scope_alias).await.expect("validation");
    scope_alias
        .config_store()
        .freeze_startup()
        .expect("freeze");
    extension_alias
        .post_init(&scope_alias)
        .await
        .expect_err("aliasing root symlink must be rejected");
    extension_alias.shutdown(&scope_alias).await.expect("shutdown");

    // Activated store rejects symlink aliases introduced at store-owned paths later.
    let harness = setup_explicit().await;
    let store = &harness.store;
    let roots = store.roots().expect("roots");
    let outside_child = outside.join("ext-target");
    symlink(
        &outside_child,
        roots.shared.join("extensions").join("alpha"),
    )
    .expect("symlink extension child");
    assert!(store
        .extension_dir(DataScope::Shared, "alpha")
        .await
        .is_err());
    assert!(!outside_child.exists());

    std::fs::remove_file(roots.shared.join("extensions").join("alpha"))
        .expect("remove symlink child");
    std::fs::remove_dir(roots.shared.join("extensions")).expect("remove extensions dir");
    symlink(&outside, roots.shared.join("extensions")).expect("symlink extensions dir");
    assert!(store
        .extension_dir(DataScope::Shared, "beta")
        .await
        .is_err());
    assert!(!outside.join("beta").exists());

    // Symlinked data and lock files fail closed and are never followed or rewritten.
    let ns_dir = roots.local.join("data_store").join("namespaces");
    let outside_data = outside.join("target.json");
    let outside_bytes = b"{\"version\":1,\"entries\":{}}".to_vec();
    std::fs::write(&outside_data, &outside_bytes).expect("outside data");
    let data_ns = namespace("owner", "linked");
    symlink(&outside_data, ns_dir.join("owner.linked.json")).expect("data symlink");
    assert!(store.get(DataScope::Local, &data_ns, "k").await.is_err());
    assert!(store
        .set(DataScope::Local, &data_ns, "k", DataExpectation::Any, json!("v"))
        .await
        .is_err());
    assert_eq!(
        std::fs::read(&outside_data).expect("outside data unchanged"),
        outside_bytes
    );

    let lock_ns = namespace("owner", "linked-lock");
    let outside_lock = outside.join("target.lock");
    let outside_lock_bytes = b"outside-lock-bytes".to_vec();
    std::fs::write(&outside_lock, &outside_lock_bytes).expect("outside lock");
    symlink(&outside_lock, ns_dir.join("owner.linked-lock.lock")).expect("lock symlink");
    assert!(store
        .set(DataScope::Local, &lock_ns, "k", DataExpectation::Any, json!("v"))
        .await
        .is_err());
    assert_eq!(
        std::fs::read(&outside_lock).expect("outside lock unchanged"),
        outside_lock_bytes
    );
    assert!(!ns_dir.join("owner.linked-lock.json").exists());
}

#[tokio::test]
async fn namespace_storage_cas_revisions_limits_and_fail_closed_corruption() {
    let harness = setup_explicit().await;
    let store = &harness.store;
    let ns = namespace("owner", "state");
    let scope = DataScope::Shared;

    assert!(store.get(scope, &ns, "k").await.expect("missing get").is_none());
    assert!(!store.contains(scope, &ns, "k").await.expect("missing contains"));
    assert!(store.keys(scope, &ns).await.expect("missing keys").is_empty());

    // JSON null is a present value and distinct from absence.
    let outcome = store
        .set(scope, &ns, "null-key", DataExpectation::Absent, Value::Null)
        .await
        .expect("set null");
    assert!(matches!(
        outcome,
        DataMutationOutcome::Applied(DataCommit { applied: DataApplied::Set(DataEntry { revision: 1, value: Value::Null }) })
    ));
    let entry = store
        .get(scope, &ns, "null-key")
        .await
        .expect("get null")
        .expect("present null");
    assert_eq!(entry.value, Value::Null);
    assert_eq!(entry.revision, 1);
    assert!(store.contains(scope, &ns, "null-key").await.expect("contains null"));

    // CAS conflict writes nothing and reports the current entry.
    let outcome = store
        .set(scope, &ns, "null-key", DataExpectation::Absent, json!(2))
        .await
        .expect("conflicting set");
    match outcome {
        DataMutationOutcome::Conflict { current: Some(current) } => {
            assert_eq!(current.revision, 1);
            assert_eq!(current.value, Value::Null);
        }
        other => panic!("expected conflict, got {other:?}"),
    }
    let outcome = store
        .set(scope, &ns, "null-key", DataExpectation::Revision(1), json!("two"))
        .await
        .expect("revision set");
    assert!(matches!(
        outcome,
        DataMutationOutcome::Applied(DataCommit { applied: DataApplied::Set(DataEntry { revision: 2, .. }) })
    ));
    let outcome = store
        .set(scope, &ns, "null-key", DataExpectation::Revision(1), json!("stale"))
        .await
        .expect("stale set");
    assert!(matches!(outcome, DataMutationOutcome::Conflict { current: Some(DataEntry { revision: 2, .. }) }));
    assert_eq!(
        store.get(scope, &ns, "null-key").await.expect("get").expect("entry").value,
        json!("two")
    );

    // Remove expectations: Absent rejects presence, stale Revision conflicts, exact succeeds.
    assert!(matches!(
        store
            .remove(scope, &ns, "null-key", DataExpectation::Absent)
            .await
            .expect("remove absent on present"),
        DataMutationOutcome::Conflict { current: Some(_) }
    ));
    assert!(matches!(
        store
            .remove(scope, &ns, "null-key", DataExpectation::Revision(1))
            .await
            .expect("remove stale"),
        DataMutationOutcome::Conflict { current: Some(DataEntry { revision: 2, .. }) }
    ));
    assert!(matches!(
        store
            .remove(scope, &ns, "null-key", DataExpectation::Revision(2))
            .await
            .expect("remove exact"),
        DataMutationOutcome::Applied(DataCommit { applied: DataApplied::Removed })
    ));
    assert!(store.get(scope, &ns, "null-key").await.expect("removed get").is_none());
    assert!(matches!(
        store
            .remove(scope, &ns, "null-key", DataExpectation::Any)
            .await
            .expect("remove missing any"),
        DataMutationOutcome::Unchanged
    ));
    assert!(matches!(
        store
            .remove(scope, &ns, "null-key", DataExpectation::Absent)
            .await
            .expect("remove missing absent"),
        DataMutationOutcome::Unchanged
    ));
    let outcome = store
        .set(scope, &ns, "null-key", DataExpectation::Absent, json!("recreated"))
        .await
        .expect("recreate");
    assert!(matches!(
        outcome,
        DataMutationOutcome::Applied(DataCommit { applied: DataApplied::Set(DataEntry { revision: 1, .. }) })
    ));

    // Keys are ascending unique String order.
    for key in ["b", "a", "c", "a"] {
        store
            .set(scope, &ns, key, DataExpectation::Any, json!(key))
            .await
            .expect("set key");
    }
    assert_eq!(
        store.keys(scope, &ns).await.expect("sorted keys"),
        vec!["a", "b", "c", "null-key"]
    );

    // Bounds are rejected before commit without changing state.
    let too_long_key = "k".repeat(DATA_KEY_MAX_BYTES + 1);
    let error = store
        .set(scope, &ns, &too_long_key, DataExpectation::Any, json!(1))
        .await
        .expect_err("key limit");
    assert!(matches!(error, CoreError::LimitExceeded { .. }));
    assert!(store.get(scope, &ns, "a").await.expect("unchanged").is_some());
    assert!(store.set(scope, &ns, "", DataExpectation::Any, json!(1)).await.is_err());
    assert!(store
        .set(scope, &ns, "bad\0key", DataExpectation::Any, json!(1))
        .await
        .is_err());
    let huge = Value::String("v".repeat(DATA_VALUE_MAX_BYTES));
    let error = store
        .set(scope, &ns, "huge", DataExpectation::Any, huge)
        .await
        .expect_err("value limit");
    assert!(matches!(error, CoreError::LimitExceeded { .. }));
    assert!(store.get(scope, &ns, "huge").await.expect("no huge entry").is_none());

    // Atomic clear and no-op empty clear.
    let outcome = store.clear(scope, &ns).await.expect("clear");
    assert!(matches!(
        outcome,
        DataMutationOutcome::Applied(DataCommit { applied: DataApplied::Cleared { removed: 4 } })
    ));
    assert!(store.keys(scope, &ns).await.expect("cleared keys").is_empty());
    assert!(matches!(
        store.clear(scope, &ns).await.expect("empty clear"),
        DataMutationOutcome::Unchanged
    ));

    // Corrupt, unknown-version and malformed files fail closed for reads and mutations,
    // and are never repaired, truncated, or treated as empty.
    let roots = store.roots().expect("roots");
    let corrupt_path = roots
        .shared
        .join("data_store")
        .join("namespaces")
        .join("owner.corrupt.json");
    let corrupt_ns = namespace("owner", "corrupt");
    let bad_bytes = b"{not-json-secret-value".to_vec();
    std::fs::write(&corrupt_path, &bad_bytes).expect("write corrupt snapshot");
    for result in [
        store.get(scope, &corrupt_ns, "k").await.map(|_| ()),
        store.contains(scope, &corrupt_ns, "k").await.map(|_| ()),
        store.keys(scope, &corrupt_ns).await.map(|_| ()),
        store
            .set(scope, &corrupt_ns, "k", DataExpectation::Any, json!("secret-value"))
            .await
            .map(|_| ()),
        store.clear(scope, &corrupt_ns).await.map(|_| ()),
    ] {
        let error = result.expect_err("corrupt namespace must fail closed");
        assert!(!error.to_string().contains("secret-value"));
    }
    assert_eq!(
        std::fs::read(&corrupt_path).expect("corrupt bytes remain"),
        bad_bytes
    );

    let unknown_version_path = roots
        .shared
        .join("data_store")
        .join("namespaces")
        .join("owner.unknown.json");
    let unknown_version_ns = namespace("owner", "unknown");
    let unknown_bytes =
        br#"{"version":2,"entries":{"k":{"revision":1,"value":null}}}"#.to_vec();
    std::fs::write(&unknown_version_path, &unknown_bytes).expect("write unknown version");
    assert!(store.get(scope, &unknown_version_ns, "k").await.is_err());
    assert!(store
        .set(scope, &unknown_version_ns, "k", DataExpectation::Any, json!(1))
        .await
        .is_err());
    assert_eq!(
        std::fs::read(&unknown_version_path).expect("unknown bytes remain"),
        unknown_bytes
    );

    // Revision overflow is rejected before mutation.
    let overflow_path = roots
        .shared
        .join("data_store")
        .join("namespaces")
        .join("owner.overflow.json");
    let overflow_ns = namespace("owner", "overflow");
    let overflow_bytes =
        br#"{"version":1,"entries":{"k":{"revision":18446744073709551615,"value":1}}}"#.to_vec();
    std::fs::write(&overflow_path, &overflow_bytes).expect("write overflow snapshot");
    assert!(store
        .set(scope, &overflow_ns, "k", DataExpectation::Any, json!(2))
        .await
        .is_err());
    assert_eq!(
        store
            .get(scope, &overflow_ns, "k")
            .await
            .expect("overflow entry remains")
            .expect("entry")
            .value,
        json!(1)
    );
    assert_eq!(
        std::fs::read(&overflow_path).expect("overflow bytes remain"),
        overflow_bytes
    );

    // Stored key/value/field corruption is rejected without replacement.
    let malformed_path = roots
        .shared
        .join("data_store")
        .join("namespaces")
        .join("owner.malformed.json");
    let malformed_ns = namespace("owner", "malformed");
    let malformed_bytes = br#"{"version":1,"entries":{"k":{"revision":0,"value":1}},"extra":true}"#.to_vec();
    std::fs::write(&malformed_path, &malformed_bytes).expect("write malformed snapshot");
    assert!(store.keys(scope, &malformed_ns).await.is_err());
    assert_eq!(
        std::fs::read(&malformed_path).expect("malformed bytes remain"),
        malformed_bytes
    );

    // Namespace key-count and encoded-size limits fail closed without truncating the file.
    let many_path = roots
        .shared
        .join("data_store")
        .join("namespaces")
        .join("owner.many.json");
    let many_ns = namespace("owner", "many");
    let mut many_entries = serde_json::Map::new();
    for index in 0..=DATA_NAMESPACE_MAX_KEYS {
        many_entries.insert(
            format!("key-{index}"),
            json!({"revision": 1, "value": null}),
        );
    }
    let many_bytes =
        serde_json::to_vec(&json!({"version": 1, "entries": many_entries})).expect("many bytes");
    std::fs::write(&many_path, &many_bytes).expect("write many snapshot");
    let error = store
        .keys(scope, &many_ns)
        .await
        .expect_err("key count limit");
    assert!(matches!(error, CoreError::LimitExceeded { .. }));
    assert_eq!(std::fs::read(&many_path).expect("many bytes remain"), many_bytes);

    let oversized_path = roots
        .shared
        .join("data_store")
        .join("namespaces")
        .join("owner.oversized.json");
    let oversized_ns = namespace("owner", "oversized");
    let oversized_file = std::fs::File::create(&oversized_path).expect("create oversized file");
    oversized_file
        .set_len(DATA_NAMESPACE_MAX_BYTES as u64 + 1)
        .expect("size oversized file");
    drop(oversized_file);
    let error = store
        .get(scope, &oversized_ns, "k")
        .await
        .expect_err("namespace byte limit");
    assert!(matches!(error, CoreError::LimitExceeded { .. }));
    assert_eq!(
        std::fs::metadata(&oversized_path)
            .expect("oversized metadata")
            .len(),
        DATA_NAMESPACE_MAX_BYTES as u64 + 1
    );
}

#[tokio::test]
async fn concurrent_same_namespace_cas_and_distinct_namespace_independence() {
    let temp = tempfile::TempDir::new().expect("temp dir");
    let shared = temp.path().join("shared");
    let local = temp.path().join("local");
    let document = || {
        raw_document(json!({
            "shared_dir": shared.to_string_lossy(),
            "local_dir": local.to_string_lossy(),
        }))
    };
    let (scope_a, _authority_a) = Scope::new_root_with_config_source(document());
    let ext_a = Arc::new(DataStoreExtension::with_home(None));
    start_extension(&ext_a, &scope_a).await.expect("store A");
    let store_a = scope_a.require_service::<dyn DataStore>().expect("service A");

    let (scope_b, _authority_b) = Scope::new_root_with_config_source(document());
    let ext_b = Arc::new(DataStoreExtension::with_home(None));
    start_extension(&ext_b, &scope_b).await.expect("store B");
    let store_b = scope_b.require_service::<dyn DataStore>().expect("service B");

    let ns = namespace("owner", "contended");
    store_a
        .set(DataScope::Shared, &ns, "counter", DataExpectation::Absent, json!(0))
        .await
        .expect("initial counter");

    let barrier = Arc::new(tokio::sync::Barrier::new(8));
    let mut tasks = Vec::new();
    for index in 0..8usize {
        let store = if index % 2 == 0 {
            Arc::clone(&store_a)
        } else {
            Arc::clone(&store_b)
        };
        let barrier = Arc::clone(&barrier);
        let ns = ns.clone();
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            store
                .set(
                    DataScope::Shared,
                    &ns,
                    "counter",
                    DataExpectation::Revision(1),
                    json!(index),
                )
                .await
        }));
    }
    let mut applied = 0usize;
    let mut conflicts = 0usize;
    for task in tasks {
        match task.await.expect("join CAS").expect("CAS result") {
            DataMutationOutcome::Applied(DataCommit { applied: DataApplied::Set(entry) }) => {
                assert_eq!(entry.revision, 2);
                applied += 1;
            }
            DataMutationOutcome::Conflict { current: Some(current) } => {
                assert_eq!(current.revision, 2);
                conflicts += 1;
            }
            other => panic!("unexpected concurrent CAS outcome: {other:?}"),
        }
    }
    assert_eq!(applied, 1);
    assert_eq!(conflicts, 7);
    let final_entry = store_b
        .get(DataScope::Shared, &ns, "counter")
        .await
        .expect("final get")
        .expect("final entry");
    assert_eq!(final_entry.revision, 2);

    // A mutation held before commit in one namespace does not block a distinct namespace.
    let namespace_a = namespace("owner", "independent-a");
    let namespace_b = namespace("owner", "independent-b");
    let entered = Arc::new(tokio::sync::Notify::new());
    let entered_hook = Arc::clone(&entered);
    let release = Arc::new((StdMutex::new(false), Condvar::new()));
    let release_hook = Arc::clone(&release);
    ext_a.set_test_hooks(CommitHooks {
        pre_rename: Some(Arc::new(move || {
            entered_hook.notify_one();
            let (lock, condvar) = &*release_hook;
            let mut released = lock.lock().expect("barrier mutex");
            while !*released {
                released = condvar.wait(released).expect("barrier condvar");
            }
        })),
        ..Default::default()
    });
    let store_a_for_pause = Arc::clone(&store_a);
    let namespace_a_clone = namespace_a.clone();
    let paused_task = tokio::spawn(async move {
        store_a_for_pause
            .set(
                DataScope::Shared,
                &namespace_a_clone,
                "k",
                DataExpectation::Any,
                json!("a"),
            )
            .await
    });
    entered.notified().await;
    let independent = store_b
        .set(
            DataScope::Shared,
            &namespace_b,
            "k",
            DataExpectation::Any,
            json!("b"),
        )
        .await
        .expect("independent namespace mutation");
    assert!(matches!(independent, DataMutationOutcome::Applied(_)));
    {
        let (lock, condvar) = &*release;
        *lock.lock().expect("barrier mutex") = true;
        condvar.notify_all();
    }
    let paused_outcome = paused_task
        .await
        .expect("join paused")
        .expect("paused mutation");
    assert!(matches!(paused_outcome, DataMutationOutcome::Applied(_)));
    ext_a.clear_test_hooks();
}

#[tokio::test]
async fn pre_commit_cancellation_and_post_commit_durability_failure() {
    let harness = setup_explicit().await;
    let ns = namespace("owner", "durability");
    let scope = DataScope::Shared;

    // Cancellation after staging but before rename leaves prior state intact and cleans staging.
    let entered = Arc::new(tokio::sync::Notify::new());
    let finished = Arc::new(tokio::sync::Notify::new());
    let entered_hook = Arc::clone(&entered);
    let finished_hook = Arc::clone(&finished);
    let release = Arc::new((StdMutex::new(false), Condvar::new()));
    let release_hook = Arc::clone(&release);
    harness.extension.set_test_hooks(CommitHooks {
        pre_rename: Some(Arc::new(move || {
            entered_hook.notify_one();
            let (lock, condvar) = &*release_hook;
            let mut released = lock.lock().expect("barrier mutex");
            while !*released {
                released = condvar.wait(released).expect("barrier condvar");
            }
        })),
        on_finish: Some(Arc::new(move || {
            finished_hook.notify_one();
        })),
        ..Default::default()
    });
    let store = Arc::clone(&harness.store);
    let ns_clone = ns.clone();
    let task = tokio::spawn(async move {
        store
            .set(scope, &ns_clone, "cancelled", DataExpectation::Any, json!("never"))
            .await
    });
    entered.notified().await;
    task.abort();
    assert!(task.await.expect_err("task aborted").is_cancelled());
    {
        let (lock, condvar) = &*release;
        *lock.lock().expect("barrier mutex") = true;
        condvar.notify_all();
    }
    finished.notified().await;
    harness.extension.clear_test_hooks();
    assert!(harness
        .store
        .get(scope, &ns, "cancelled")
        .await
        .expect("get after cancellation")
        .is_none());
    let namespaces_dir = harness
        .store
        .roots()
        .expect("roots")
        .shared
        .join("data_store")
        .join("namespaces");
    let leftovers: Vec<_> = std::fs::read_dir(&namespaces_dir)
        .expect("namespaces dir")
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| name.contains(".tmp"))
        .collect();
    assert!(leftovers.is_empty(), "pre-commit cancellation cleans staging files");

    // Post-rename directory-sync failure reports committed durability failure with visible state.
    harness.extension.set_test_hooks(CommitHooks {
        fail_parent_directory_sync: true,
        ..Default::default()
    });
    let outcome = harness
        .store
        .set(scope, &ns, "durable", DataExpectation::Absent, json!("visible"))
        .await
        .expect("committed with durability failure");
    match outcome {
        DataMutationOutcome::CommittedDurabilityFailure { commit, source } => {
            assert!(matches!(
                commit,
                DataCommit { applied: DataApplied::Set(DataEntry { revision: 1, .. }) }
            ));
            assert!(matches!(source, CoreError::External { .. }));
        }
        other => panic!("expected committed durability failure, got {other:?}"),
    }
    harness.extension.clear_test_hooks();
    let visible = harness
        .store
        .get(scope, &ns, "durable")
        .await
        .expect("visible after durability failure")
        .expect("visible entry");
    assert_eq!(visible.value, json!("visible"));
    assert_eq!(visible.revision, 1);

    // Rename failure leaves the previous committed value authoritative and reports no commit.
    harness.extension.set_test_hooks(CommitHooks {
        fail_rename: true,
        ..Default::default()
    });
    assert!(harness
        .store
        .set(scope, &ns, "durable", DataExpectation::Revision(1), json!("replacement"))
        .await
        .is_err());
    harness.extension.clear_test_hooks();
    assert_eq!(
        harness
            .store
            .get(scope, &ns, "durable")
            .await
            .expect("old bytes remain")
            .expect("old entry")
            .value,
        json!("visible")
    );

    // Once rename begins, dropping the caller future cannot undo the commit.
    let renamed = Arc::new(tokio::sync::Notify::new());
    let finished = Arc::new(tokio::sync::Notify::new());
    let renamed_hook = Arc::clone(&renamed);
    let finished_hook = Arc::clone(&finished);
    let release = Arc::new((StdMutex::new(false), Condvar::new()));
    let release_hook = Arc::clone(&release);
    harness.extension.set_test_hooks(CommitHooks {
        after_rename: Some(Arc::new(move || {
            renamed_hook.notify_one();
            let (lock, condvar) = &*release_hook;
            let mut released = lock.lock().expect("barrier mutex");
            while !*released {
                released = condvar.wait(released).expect("barrier condvar");
            }
        })),
        on_finish: Some(Arc::new(move || {
            finished_hook.notify_one();
        })),
        ..Default::default()
    });
    let store = Arc::clone(&harness.store);
    let ns_clone = ns.clone();
    let task = tokio::spawn(async move {
        store
            .set(
                scope,
                &ns_clone,
                "durable",
                DataExpectation::Revision(1),
                json!("committed-after-drop"),
            )
            .await
    });
    renamed.notified().await;
    task.abort();
    let _ = task.await;
    {
        let (lock, condvar) = &*release;
        *lock.lock().expect("barrier mutex") = true;
        condvar.notify_all();
    }
    finished.notified().await;
    harness.extension.clear_test_hooks();
    let entry = harness
        .store
        .get(scope, &ns, "durable")
        .await
        .expect("post-drop get")
        .expect("committed entry");
    assert_eq!(entry.revision, 2);
    assert_eq!(entry.value, json!("committed-after-drop"));
}

#[tokio::test]
async fn commit_handoff_survives_caller_drop_quiesce_and_shutdown() {
    let harness = setup_explicit().await;
    let roots = harness.store.roots().expect("roots");
    let ns = namespace("owner", "handoff");
    let scope = DataScope::Shared;

    let entered = Arc::new(tokio::sync::Notify::new());
    let finished = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new((StdMutex::new(false), Condvar::new()));
    let entered_hook = Arc::clone(&entered);
    let finished_hook = Arc::clone(&finished);
    let release_hook = Arc::clone(&release);
    harness.extension.set_test_hooks(CommitHooks {
        after_handoff: Some(Arc::new(move || {
            entered_hook.notify_one();
            let (lock, condvar) = &*release_hook;
            let mut released = lock.lock().expect("barrier mutex");
            while !*released {
                released = condvar.wait(released).expect("barrier condvar");
            }
        })),
        on_finish: Some(Arc::new(move || {
            finished_hook.notify_one();
        })),
        ..Default::default()
    });

    let store = Arc::clone(&harness.store);
    let ns_clone = ns.clone();
    let task = tokio::spawn(async move {
        store
            .set(
                scope,
                &ns_clone,
                "handoff",
                DataExpectation::Any,
                json!("committed-after-handoff"),
            )
            .await
    });
    entered.notified().await;

    // Post-handoff commit retains same-namespace serialization while simply paused; a second
    // mutation for the same namespace must remain pending.
    let store_second = Arc::clone(&harness.store);
    let ns_second = ns.clone();
    let mut second = tokio::spawn(async move {
        store_second
            .set(
                scope,
                &ns_second,
                "second",
                DataExpectation::Any,
                json!("second"),
            )
            .await
    });
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), &mut second)
            .await
            .is_err(),
        "post-handoff commit must retain namespace serialization"
    );
    second.abort();
    let _ = second.await;

    // Caller drop cannot cancel a commit after handoff; quiesce neither waits for nor cancels
    // it, and shutdown releases service state without aborting the in-flight publication.
    task.abort();
    let _ = task.await;
    harness
        .extension
        .quiesce(&harness.scope, QuiescePhase::DrainProducers)
        .await
        .expect("quiesce");
    harness
        .extension
        .shutdown(&harness.scope)
        .await
        .expect("shutdown");

    {
        let (lock, condvar) = &*release;
        *lock.lock().expect("barrier mutex") = true;
        condvar.notify_all();
    }
    finished.notified().await;
    harness.extension.clear_test_hooks();

    let committed_path = roots
        .shared
        .join("data_store")
        .join("namespaces")
        .join("owner.handoff.json");
    let committed =
        std::fs::read_to_string(&committed_path).expect("committed snapshot visible after drop");
    assert!(committed.contains("committed-after-handoff"));
    let namespaces_dir = committed_path.parent().expect("namespaces dir");
    let leftovers: Vec<_> = std::fs::read_dir(namespaces_dir)
        .expect("namespaces dir")
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| name.contains(".tmp"))
        .collect();
    assert!(leftovers.is_empty(), "post-handoff commit cleans staging files");
}

#[tokio::test]
async fn config_defaults_validation_pending_restart_and_representation_equivalence() {
    // Defaults use the injected immutable home seam.
    let temp = tempfile::TempDir::new().expect("temp dir");
    let home = temp.path().join("home");
    let (scope, authority) = Scope::new_root_with_config_source(ConfigDocument::new());
    let extension = Arc::new(DataStoreExtension::with_home(Some(home.clone())));
    start_extension(&extension, &scope).await.expect("default roots activation");
    let store = scope.require_service::<dyn DataStore>().expect("service");
    let roots = store.roots().expect("default roots");
    assert_eq!(
        roots.shared,
        std::fs::canonicalize(home.join(".rcode").join("shared")).expect("shared canonical")
    );
    assert_eq!(
        roots.local,
        std::fs::canonicalize(home.join(".rcode").join("local")).expect("local canonical")
    );
    assert_eq!(scope.config_store().restart_required_paths(), restart_paths());
    assert!(scope.config_store().pending_restart_paths().is_empty());

    // Binding registry exposes the two presentations and restart comparator IDs.
    let registry = scope.require_service::<BindingRegistry>().expect("binding registry");
    let graph = registry.verify().expect("verified owner graph");
    let metadata: Vec<_> = graph.presentation_metadata_iter().cloned().collect();
    let keys: Vec<PresentationKey> = metadata.iter().map(|entry| *entry.key()).collect();
    assert!(keys.contains(&PresentationKey::new(
        "data_store.shared_dir",
        rcode_config_contract::FieldPath::new(&["data_store", "shared_dir"]),
    )));
    assert!(keys.contains(&PresentationKey::new(
        "data_store.local_dir",
        rcode_config_contract::FieldPath::new(&["data_store", "local_dir"]),
    )));
    let shared_core_path = ConfigPath::new([CONFIG_NAMESPACE, "shared_dir"]).expect("path");
    let shared_restart = graph
        .restart_declaration_for_path(&shared_core_path)
        .expect("shared restart declaration");
    assert_eq!(shared_restart.comparator_id, SHARED_COMPARATOR_ID);
    let local_core_path = ConfigPath::new([CONFIG_NAMESPACE, "local_dir"]).expect("path");
    assert_eq!(
        graph
            .restart_declaration_for_path(&local_core_path)
            .expect("local restart declaration")
            .comparator_id,
        LOCAL_COMPARATOR_ID
    );

    // Omitted, explicit null and explicit default spelling normalize equal.
    let omitted = ConfigDocument::new();
    let explicit_null = raw_document(json!(null));
    let explicit_default = raw_document(json!({"shared_dir": "~/.rcode/shared"}));
    assert!((shared_restart.comparator)(&omitted, &explicit_null, &shared_core_path).expect("compare"));
    assert!((shared_restart.comparator)(&omitted, &explicit_default, &shared_core_path).expect("compare"));
    let explicit_different = raw_document(json!({"shared_dir": "/different/root"}));
    assert!(!(shared_restart.comparator)(&omitted, &explicit_different, &shared_core_path).expect("compare"));
    let local_restart = graph
        .restart_declaration_for_path(&local_core_path)
        .expect("local restart");
    assert!((local_restart.comparator)(&omitted, &raw_document(json!({"local_dir": "~/.rcode/local"})), &local_core_path).expect("compare"));

    // Representation-only reload applies without pending restart and without reopening storage.
    let mut restart_events = scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RESTART_REQUIRED, ScopeFilter::All)
        .expect("subscribe restart");
    let outcome = authority
        .propose_reload(
            &scope,
            raw_document(json!({"shared_dir": "~/.rcode/shared", "local_dir": null})),
        )
        .await
        .expect("representation-only reload");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert!(outcome.pending_paths.is_empty());
    assert!(scope.config_store().pending_restart_paths().is_empty());
    assert!(!has_pending_event(&mut restart_events).await);
    assert_eq!(store.roots().expect("active roots").shared, roots.shared);
    assert_eq!(store.roots().expect("active roots").local, roots.local);

    // A real root change becomes pending and never creates or activates the new root.
    let moved_shared = temp.path().join("moved-shared");
    let active_version = scope.config().version();
    let outcome = authority
        .propose_reload(
            &scope,
            raw_document(json!({
                "shared_dir": moved_shared.to_string_lossy(),
                "local_dir": null,
            })),
        )
        .await
        .expect("valid reload accepted as pending restart");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, active_version);
    assert_eq!(outcome.pending_paths, vec![shared_core_path.clone()]);
    assert_eq!(
        scope.config_store().pending_restart_paths(),
        vec![shared_core_path.clone()]
    );
    assert!(!moved_shared.exists(), "pending root must not be created or opened");
    assert_eq!(store.roots().expect("active roots unchanged").shared, roots.shared);

    // Validation is side-effect-free and rejects malformed paths value-free.
    let bad_dir = temp.path().join("never-created");
    for (section, field, code) in [
        (json!({"shared_dir": ""}), "shared_dir", "path"),
        (json!({"shared_dir": "relative/path"}), "shared_dir", "path"),
        (json!({"shared_dir": "~other/path"}), "shared_dir", "path"),
        (json!({"local_dir": format!("{}/", temp.path().join("trailing").display())}), "local_dir", "path"),
        (json!({"local_dir": format!("{}/.", temp.path().join("dot").display())}), "local_dir", "path"),
        (json!({"shared_dir": 42}), "shared_dir", "type"),
        (json!({"unknown": true}), "section", "unknown_field"),
    ] {
        let (bad_scope, _bad_authority) = Scope::new_root_with_config_source(raw_document(section));
        let bad_extension = Arc::new(DataStoreExtension::with_home(Some(home.clone())));
        bad_extension.init(&bad_scope).await.expect("init");
        let error = validate_startup(&bad_scope).await.expect_err("invalid config rejected");
        let CoreError::ConfigReloadRejected { reason } = error else {
            panic!("validation rejection must surface ConfigReloadRejected");
        };
        assert_eq!(reason.owner(), EXTENSION_NAME);
        assert_eq!(reason.field(), field);
        assert_eq!(reason.code(), code);
        let _ = bad_extension.shutdown(&bad_scope).await;
    }
    assert!(!bad_dir.exists());

    // Missing home rejects default roots but accepts explicit absolute roots.
    let (no_home_scope, _no_home_authority) = Scope::new_root_with_config_source(ConfigDocument::new());
    let no_home = Arc::new(DataStoreExtension::with_home(None));
    no_home.init(&no_home_scope).await.expect("init");
    let error = validate_startup(&no_home_scope)
        .await
        .expect_err("default roots require home");
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert_eq!(reason.field(), "shared_dir");
            assert_eq!(reason.code(), "missing_home");
        }
        other => panic!("unexpected missing-home error: {other:?}"),
    }
    let _ = no_home.shutdown(&no_home_scope).await;

    // Explicit leading `~` paths resolve through the same injected home seam.
    let explicit_home = temp.path().join("explicit-home");
    let (tilde_scope, _tilde_authority) = Scope::new_root_with_config_source(raw_document(
        json!({"shared_dir": "~/explicit-shared", "local_dir": "~/explicit-local"}),
    ));
    let tilde_extension = Arc::new(DataStoreExtension::with_home(Some(explicit_home.clone())));
    start_extension(&tilde_extension, &tilde_scope)
        .await
        .expect("explicit tilde roots activation");
    let tilde_roots = tilde_scope
        .require_service::<dyn DataStore>()
        .expect("tilde service")
        .roots()
        .expect("tilde roots");
    assert_eq!(
        tilde_roots.shared,
        std::fs::canonicalize(explicit_home.join("explicit-shared"))
            .expect("explicit shared canonical")
    );
    assert_eq!(
        tilde_roots.local,
        std::fs::canonicalize(explicit_home.join("explicit-local"))
            .expect("explicit local canonical")
    );
    let _ = tilde_extension.shutdown(&tilde_scope).await;
}

// ---------------------------------------------------------------------------
// Session delegation mocks and tests (`DST-ACC-04`)
// ---------------------------------------------------------------------------

struct MockSessionState {
    lease_requests: AtomicUsize,
    release_calls: AtomicUsize,
    get_calls: AtomicUsize,
    contains_calls: AtomicUsize,
    keys_calls: AtomicUsize,
    set_calls: AtomicUsize,
    remove_calls: AtomicUsize,
    clear_calls: AtomicUsize,
    entries: StdMutex<BTreeMap<(String, String, String, String), DataEntry>>,
    gate: StdMutex<Option<Arc<tokio::sync::Notify>>>,
    entered: Arc<tokio::sync::Notify>,
    leases: StdMutex<Vec<Weak<MockLease>>>,
    busy_sessions: StdMutex<Vec<String>>,
}

impl Default for MockSessionState {
    fn default() -> Self {
        Self {
            lease_requests: AtomicUsize::new(0),
            release_calls: AtomicUsize::new(0),
            get_calls: AtomicUsize::new(0),
            contains_calls: AtomicUsize::new(0),
            keys_calls: AtomicUsize::new(0),
            set_calls: AtomicUsize::new(0),
            remove_calls: AtomicUsize::new(0),
            clear_calls: AtomicUsize::new(0),
            entries: StdMutex::new(BTreeMap::new()),
            gate: StdMutex::new(None),
            entered: Arc::new(tokio::sync::Notify::new()),
            leases: StdMutex::new(Vec::new()),
            busy_sessions: StdMutex::new(Vec::new()),
        }
    }
}

impl MockSessionState {
    fn set_busy(&self, session_id: &SessionId, busy: bool) {
        let mut sessions = self.busy_sessions.lock().expect("busy sessions mutex");
        if busy {
            if !sessions.iter().any(|id| id == &session_id.0) {
                sessions.push(session_id.0.clone());
            }
        } else {
            sessions.retain(|id| id != &session_id.0);
        }
    }
}

fn owner_key(owner: &SessionDataOwner) -> String {
    match owner {
        SessionDataOwner::Session => "session".to_string(),
        SessionDataOwner::Agent(agent) => format!("agent:{}", agent.0),
    }
}

struct MockSessionStore {
    state: Arc<MockSessionState>,
}

impl MockSessionStore {
    fn new(state: Arc<MockSessionState>) -> Self {
        Self { state }
    }
}

fn unsupported_session_store() -> CoreError {
    CoreError::External {
        extension: "mock_session_store".to_string(),
        message: "unsupported in test mock".to_string(),
    }
}

#[async_trait]
impl SessionStore for MockSessionStore {
    async fn create_session(&self, _meta: SessionMeta) -> CoreResult<()> {
        Err(unsupported_session_store())
    }

    async fn list_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        Err(unsupported_session_store())
    }

    async fn load_session(&self, _session_id: &SessionId) -> CoreResult<SessionMeta> {
        Err(unsupported_session_store())
    }

    async fn patch_session_model(
        &self,
        _session_id: &SessionId,
        _patch: SessionModelPatch,
    ) -> CoreResult<StoreModelPatchOutcome> {
        Err(unsupported_session_store())
    }

    async fn delete_session(
        &self,
        _session_id: &SessionId,
    ) -> CoreResult<StoreDeleteOutcome> {
        Err(unsupported_session_store())
    }

    async fn lease_session(&self, session_id: &SessionId) -> CoreResult<Arc<dyn SessionLease>> {
        self.state.lease_requests.fetch_add(1, Ordering::SeqCst);
        let gate = self.state.gate.lock().expect("gate mutex").clone();
        if let Some(gate) = gate {
            self.state.entered.notify_one();
            gate.notified().await;
        }
        let lease = Arc::new(MockLease {
            session_id: session_id.clone(),
            state: Arc::clone(&self.state),
        });
        self.state
            .leases
            .lock()
            .expect("leases mutex")
            .push(Arc::downgrade(&lease));
        Ok(lease)
    }

    async fn try_lease_session(&self, session_id: &SessionId) -> CoreResult<Arc<dyn SessionLease>> {
        self.state.lease_requests.fetch_add(1, Ordering::SeqCst);
        if self
            .state
            .busy_sessions
            .lock()
            .expect("busy sessions mutex")
            .iter()
            .any(|id| id == &session_id.0)
        {
            return Err(CoreError::External {
                extension: "session_store".to_string(),
                message: "session is busy".to_string(),
            });
        }
        let lease = Arc::new(MockLease {
            session_id: session_id.clone(),
            state: Arc::clone(&self.state),
        });
        self.state
            .leases
            .lock()
            .expect("leases mutex")
            .push(Arc::downgrade(&lease));
        Ok(lease)
    }
}

struct MockLease {
    session_id: SessionId,
    state: Arc<MockSessionState>,
}

#[async_trait]
impl SessionLease for MockLease {
    fn session_id(&self) -> &SessionId {
        &self.session_id
    }

    async fn append_message(
        &self,
        _agent_id: &AgentId,
        _message: DialogMessage,
    ) -> CoreResult<()> {
        Ok(())
    }

    async fn load_messages(&self, _agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
        Ok(Vec::new())
    }

    async fn fork_messages(&self, _source_agent: &AgentId, _target_agent: &AgentId) -> CoreResult<()> {
        Ok(())
    }

    async fn data_get(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
        key: &str,
    ) -> CoreResult<Option<DataEntry>> {
        self.state.get_calls.fetch_add(1, Ordering::SeqCst);
        let map = self.state.entries.lock().expect("entries mutex");
        Ok(map
            .get(&(
                self.session_id.0.clone(),
                owner_key(owner),
                namespace.as_str().to_string(),
                key.to_string(),
            ))
            .cloned())
    }

    async fn data_contains(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
        key: &str,
    ) -> CoreResult<bool> {
        self.state.contains_calls.fetch_add(1, Ordering::SeqCst);
        let map = self.state.entries.lock().expect("entries mutex");
        Ok(map.contains_key(&(
            self.session_id.0.clone(),
            owner_key(owner),
            namespace.as_str().to_string(),
            key.to_string(),
        )))
    }

    async fn data_keys(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
    ) -> CoreResult<Vec<String>> {
        self.state.keys_calls.fetch_add(1, Ordering::SeqCst);
        let session = self.session_id.0.clone();
        let owner = owner_key(owner);
        let namespace = namespace.as_str().to_string();
        let map = self.state.entries.lock().expect("entries mutex");
        Ok(map
            .keys()
            .filter(|(entry_session, entry_owner, entry_namespace, _)| {
                entry_session == &session
                    && entry_owner == &owner
                    && entry_namespace == &namespace
            })
            .map(|(_, _, _, key)| key.clone())
            .collect())
    }

    async fn data_set(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
        key: &str,
        expectation: DataExpectation,
        value: Value,
    ) -> CoreResult<DataMutationOutcome> {
        self.state.set_calls.fetch_add(1, Ordering::SeqCst);
        let map_key = (
            self.session_id.0.clone(),
            owner_key(owner),
            namespace.as_str().to_string(),
            key.to_string(),
        );
        let mut map = self.state.entries.lock().expect("entries mutex");
        let current = map.get(&map_key).cloned();
        let matches = match expectation {
            DataExpectation::Any => true,
            DataExpectation::Absent => current.is_none(),
            DataExpectation::Revision(revision) => current
                .as_ref()
                .is_some_and(|entry| entry.revision == revision),
        };
        if !matches {
            return Ok(DataMutationOutcome::Conflict { current });
        }
        let revision = current
            .as_ref()
            .map(|entry| entry.revision.checked_add(1).expect("mock revision"))
            .unwrap_or(1);
        let entry = DataEntry { value, revision };
        map.insert(map_key, entry.clone());
        Ok(DataMutationOutcome::Applied(DataCommit {
            applied: DataApplied::Set(entry),
        }))
    }

    async fn data_remove(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
        key: &str,
        expectation: DataExpectation,
    ) -> CoreResult<DataMutationOutcome> {
        self.state.remove_calls.fetch_add(1, Ordering::SeqCst);
        let map_key = (
            self.session_id.0.clone(),
            owner_key(owner),
            namespace.as_str().to_string(),
            key.to_string(),
        );
        let mut map = self.state.entries.lock().expect("entries mutex");
        let current = map.get(&map_key).cloned();
        match expectation {
            DataExpectation::Any => {
                if current.is_none() {
                    return Ok(DataMutationOutcome::Unchanged);
                }
                map.remove(&map_key);
                Ok(DataMutationOutcome::Applied(DataCommit {
                    applied: DataApplied::Removed,
                }))
            }
            DataExpectation::Absent => {
                if current.is_none() {
                    Ok(DataMutationOutcome::Unchanged)
                } else {
                    Ok(DataMutationOutcome::Conflict { current })
                }
            }
            DataExpectation::Revision(revision) => {
                if current
                    .as_ref()
                    .is_some_and(|entry| entry.revision == revision)
                {
                    map.remove(&map_key);
                    Ok(DataMutationOutcome::Applied(DataCommit {
                        applied: DataApplied::Removed,
                    }))
                } else {
                    Ok(DataMutationOutcome::Conflict { current })
                }
            }
        }
    }

    async fn data_clear(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
    ) -> CoreResult<DataMutationOutcome> {
        self.state.clear_calls.fetch_add(1, Ordering::SeqCst);
        let session = self.session_id.0.clone();
        let owner = owner_key(owner);
        let namespace = namespace.as_str().to_string();
        let mut map = self.state.entries.lock().expect("entries mutex");
        let keys: Vec<_> = map
            .keys()
            .filter(|(entry_session, entry_owner, entry_namespace, _)| {
                entry_session == &session
                    && entry_owner == &owner
                    && entry_namespace == &namespace
            })
            .cloned()
            .collect();
        if keys.is_empty() {
            return Ok(DataMutationOutcome::Unchanged);
        }
        let removed = keys.len();
        for key in keys {
            map.remove(&key);
        }
        Ok(DataMutationOutcome::Applied(DataCommit {
            applied: DataApplied::Cleared { removed },
        }))
    }

    async fn release(&self) -> CoreResult<()> {
        self.state.release_calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

struct UnsupportedLease {
    session_id: SessionId,
    release_calls: AtomicUsize,
}

#[async_trait]
impl SessionLease for UnsupportedLease {
    fn session_id(&self) -> &SessionId {
        &self.session_id
    }

    async fn append_message(&self, _agent_id: &AgentId, _message: DialogMessage) -> CoreResult<()> {
        Ok(())
    }

    async fn load_messages(&self, _agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
        Ok(Vec::new())
    }

    async fn fork_messages(&self, _source_agent: &AgentId, _target_agent: &AgentId) -> CoreResult<()> {
        Ok(())
    }

    async fn release(&self) -> CoreResult<()> {
        self.release_calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

async fn setup_with_mock_store() -> (Harness, Arc<MockSessionState>, Arc<dyn SessionStore>) {
    let harness = setup_explicit().await;
    let state = Arc::new(MockSessionState::default());
    let mock: Arc<dyn SessionStore> = Arc::new(MockSessionStore::new(Arc::clone(&state)));
    harness
        .scope
        .register_service::<dyn SessionStore>(Arc::clone(&mock))
        .expect("register mock SessionStore");
    (harness, state, mock)
}

struct UnsupportedTryStore;

#[async_trait]
impl SessionStore for UnsupportedTryStore {
    async fn create_session(&self, _meta: SessionMeta) -> CoreResult<()> {
        Err(unsupported_session_store())
    }

    async fn list_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        Err(unsupported_session_store())
    }

    async fn load_session(&self, _session_id: &SessionId) -> CoreResult<SessionMeta> {
        Err(unsupported_session_store())
    }

    async fn patch_session_model(
        &self,
        _session_id: &SessionId,
        _patch: SessionModelPatch,
    ) -> CoreResult<StoreModelPatchOutcome> {
        Err(unsupported_session_store())
    }

    async fn delete_session(
        &self,
        _session_id: &SessionId,
    ) -> CoreResult<StoreDeleteOutcome> {
        Err(unsupported_session_store())
    }

    async fn lease_session(&self, _session_id: &SessionId) -> CoreResult<Arc<dyn SessionLease>> {
        Err(unsupported_session_store())
    }
}

#[tokio::test]
async fn current_session_data_reads_capability_revocation_and_delegates_once() {
    let (harness, state, _mock) = setup_with_mock_store().await;
    let store = &harness.store;

    let ns = namespace("owner", "session-data");
    let error = match store.current_session_data(&harness.scope) {
        Ok(_) => panic!("missing binding must error"),
        Err(error) => error,
    };
    assert!(matches!(error, CoreError::StateKeyMissing(key) if key == "session.data"));

    let session_id = SessionId::new("session-one");
    let lease: Arc<dyn SessionLease> = Arc::new(MockLease {
        session_id: session_id.clone(),
        state: Arc::clone(&state),
    });
    let (capability, revoker) = SessionDataGrant::new(Arc::clone(&lease));
    let child = harness.scope.fork();
    child.set_local(&SESSION_DATA, Arc::clone(&capability));
    let grandchild = child.fork();
    assert_eq!(state.lease_requests.load(Ordering::SeqCst), 0);

    let access = store
        .current_session_data(&grandchild)
        .expect("inherited capability binding");
    assert_eq!(access.session_id(), &session_id);
    assert_eq!(state.lease_requests.load(Ordering::SeqCst), 0);

    let owner = SessionDataOwner::Session;
    assert!(access.data_get(&owner, &ns, "k").await.expect("get").is_none());
    assert!(!access.data_contains(&owner, &ns, "k").await.expect("contains"));
    assert!(access.data_keys(&owner, &ns).await.expect("keys").is_empty());
    let outcome = access
        .data_set(&owner, &ns, "k", DataExpectation::Any, json!(null))
        .await
        .expect("set");
    assert!(matches!(outcome, DataMutationOutcome::Applied(_)));
    assert!(access.data_contains(&owner, &ns, "k").await.expect("contains after set"));
    assert_eq!(access.data_keys(&owner, &ns).await.expect("keys after set"), vec!["k"]);
    let outcome = access
        .data_remove(&owner, &ns, "k", DataExpectation::Revision(1))
        .await
        .expect("remove");
    assert!(matches!(outcome, DataMutationOutcome::Applied(_)));
    assert!(matches!(
        access.data_clear(&owner, &ns).await.expect("clear empty"),
        DataMutationOutcome::Unchanged
    ));
    // Every raw method delegates exactly once per call.
    assert_eq!(state.get_calls.load(Ordering::SeqCst), 1);
    assert_eq!(state.contains_calls.load(Ordering::SeqCst), 2);
    assert_eq!(state.keys_calls.load(Ordering::SeqCst), 2);
    assert_eq!(state.set_calls.load(Ordering::SeqCst), 1);
    assert_eq!(state.remove_calls.load(Ordering::SeqCst), 1);
    assert_eq!(state.clear_calls.load(Ordering::SeqCst), 1);

    // Local binding shadows inherited binding for routing.
    let other_session = SessionId::new("session-two");
    let other_state = Arc::new(MockSessionState::default());
    let other_lease: Arc<dyn SessionLease> = Arc::new(MockLease {
        session_id: other_session.clone(),
        state: other_state,
    });
    let (other_capability, _other_revoker) = SessionDataGrant::new(other_lease);
    grandchild.set_local(&SESSION_DATA, Arc::clone(&other_capability));
    let shadow = store.current_session_data(&grandchild).expect("local wins");
    assert_eq!(shadow.session_id(), &other_session);

    // Revocation is shared one-way; retained capability clones reject before touching the
    // lease and never release the runtime-owned full lease.
    let counts_before = (
        state.get_calls.load(Ordering::SeqCst),
        state.contains_calls.load(Ordering::SeqCst),
        state.keys_calls.load(Ordering::SeqCst),
        state.set_calls.load(Ordering::SeqCst),
        state.remove_calls.load(Ordering::SeqCst),
        state.clear_calls.load(Ordering::SeqCst),
    );
    let retained = store
        .current_session_data(&child)
        .expect("capability clone before revocation");
    revoker.revoke();
    assert!(revoker.is_revoked());
    for error in [
        retained
            .data_get(&owner, &ns, "k")
            .await
            .expect_err("revoked get"),
        retained
            .data_contains(&owner, &ns, "k")
            .await
            .expect_err("revoked contains"),
        retained
            .data_keys(&owner, &ns)
            .await
            .expect_err("revoked keys"),
        retained
            .data_set(&owner, &ns, "k", DataExpectation::Any, json!(1))
            .await
            .expect_err("revoked set"),
        retained
            .data_remove(&owner, &ns, "k", DataExpectation::Any)
            .await
            .expect_err("revoked remove"),
        retained
            .data_clear(&owner, &ns)
            .await
            .expect_err("revoked clear"),
    ] {
        assert!(matches!(error, CoreError::Cancelled));
    }
    assert_eq!(
        counts_before,
        (
            state.get_calls.load(Ordering::SeqCst),
            state.contains_calls.load(Ordering::SeqCst),
            state.keys_calls.load(Ordering::SeqCst),
            state.set_calls.load(Ordering::SeqCst),
            state.remove_calls.load(Ordering::SeqCst),
            state.clear_calls.load(Ordering::SeqCst),
        ),
        "revoked capability must reject before store access"
    );
    assert!(matches!(
        access.data_get(&owner, &ns, "k").await,
        Err(CoreError::Cancelled)
    ));
    assert_eq!(state.release_calls.load(Ordering::SeqCst), 0);
    drop(access);
    drop(retained);
    drop(capability);
    assert_eq!(state.release_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn open_session_data_routes_sessions_rejects_active_binding_and_fails_fast_busy() {
    let (harness, state, _mock) = setup_with_mock_store().await;
    let store = &harness.store;
    let ns = namespace("owner", "routing");

    // Standalone access acquires one lease and routes to the requested session.
    let session_a = SessionId::new("session-a");
    let session_b = SessionId::new("session-b");
    let access_a = store
        .open_session_data(&harness.scope, &session_a)
        .await
        .expect("open session a");
    let access_b = store
        .open_session_data(&harness.scope, &session_b)
        .await
        .expect("open session b");
    assert_eq!(state.lease_requests.load(Ordering::SeqCst), 2);
    assert_eq!(access_a.session_id(), &session_a);
    assert_eq!(access_b.session_id(), &session_b);
    let owner = SessionDataOwner::Agent(AgentId::new("agent-a"));
    access_a
        .data_set(&owner, &ns, "shared-key", DataExpectation::Any, json!("a"))
        .await
        .expect("set a");
    assert!(access_b
        .data_get(&owner, &ns, "shared-key")
        .await
        .expect("get b")
        .is_none());
    access_b
        .data_set(&owner, &ns, "shared-key", DataExpectation::Any, json!("b"))
        .await
        .expect("set b");
    assert_eq!(
        access_a
            .data_get(&owner, &ns, "shared-key")
            .await
            .expect("get a")
            .expect("entry a")
            .value,
        json!("a")
    );

    // Owner isolation between Session and Agent namespaces inside one session.
    assert!(access_a
        .data_get(&SessionDataOwner::Session, &ns, "shared-key")
        .await
        .expect("session owner get")
        .is_none());

    // Close surfaces lease release; drop releases the owned Arc synchronously.
    access_a.close().await.expect("close standalone");
    assert_eq!(state.release_calls.load(Ordering::SeqCst), 1);
    drop(access_b);
    let remaining = state
        .leases
        .lock()
        .expect("leases mutex")
        .iter()
        .filter_map(|weak| weak.upgrade())
        .count();
    assert_eq!(remaining, 0, "dropping the owning handle drops its lease Arc");

    // Any active scoped capability binding (local or inherited) is rejected immediately
    // without asking SessionStore, preventing active-turn self-deadlock or bypass.
    let requests_before = state.lease_requests.load(Ordering::SeqCst);
    let active_lease: Arc<dyn SessionLease> = Arc::new(MockLease {
        session_id: session_a.clone(),
        state: Arc::clone(&state),
    });
    let (active_capability, _active_revoker) = SessionDataGrant::new(active_lease);
    let active_scope = harness.scope.fork();
    active_scope.set_local(&SESSION_DATA, active_capability);
    let inherited_scope = active_scope.fork();
    let error = expect_data_access_err(
        store
            .open_session_data(&inherited_scope, &session_b)
            .await,
    );
    assert!(matches!(
        error,
        CoreError::External { extension, message }
            if extension == "data_store"
                && message == "active session data capability is already bound"
    ));
    assert_eq!(state.lease_requests.load(Ordering::SeqCst), requests_before);

    // A busy standalone session fails fast with the Protocol busy error, without waiting or
    // leaving a lease/access handle.
    let busy_session = SessionId::new("busy-session");
    state.set_busy(&busy_session, true);
    let requests_before = state.lease_requests.load(Ordering::SeqCst);
    let error = expect_data_access_err(
        store
            .open_session_data(&harness.scope, &busy_session)
            .await,
    );
    assert!(matches!(
        error,
        CoreError::External { extension, message }
            if extension == "session_store" && message == "session is busy"
    ));
    assert_eq!(state.lease_requests.load(Ordering::SeqCst), requests_before + 1);
    assert_eq!(
        state
            .leases
            .lock()
            .expect("leases mutex")
            .iter()
            .filter_map(|weak| weak.upgrade())
            .count(),
        0,
        "busy failure must not create a lease"
    );
    state.set_busy(&busy_session, false);
    let access = store
        .open_session_data(&harness.scope, &busy_session)
        .await
        .expect("open after busy clears");
    assert_eq!(access.session_id(), &busy_session);
    access.close().await.expect("close busy-cleared access");
    assert_eq!(state.release_calls.load(Ordering::SeqCst), 2);

    // Scope cancellation is observed before acquisition and never waits or asks SessionStore.
    let cancel_scope = harness.scope.fork();
    cancel_scope.cancel();
    let request_count = state.lease_requests.load(Ordering::SeqCst);
    let error = expect_data_access_err(
        store
            .open_session_data(&cancel_scope, &SessionId::new("cancelled-session"))
            .await,
    );
    assert!(matches!(error, CoreError::Cancelled));
    assert_eq!(state.lease_requests.load(Ordering::SeqCst), request_count);
}

#[tokio::test]
async fn open_session_data_reports_missing_service_and_unsupported_lease_defaults() {
    // Missing root SessionStore service reports the exact contract identity; cancellation is
    // checked before service resolution.
    let harness = setup_explicit().await;
    let error = expect_data_access_err(
        harness
            .store
            .open_session_data(&harness.scope, &SessionId::new("any"))
            .await,
    );
    assert!(matches!(error, CoreError::ServiceMissing("SessionStore")));
    let cancelled_scope = harness.scope.fork();
    cancelled_scope.cancel();
    let error = expect_data_access_err(
        harness
            .store
            .open_session_data(&cancelled_scope, &SessionId::new("any"))
            .await,
    );
    assert!(matches!(error, CoreError::Cancelled));

    // A custom store with the trait default nonblocking acquisition fails explicitly rather
    // than falling back to a waiting lease.
    harness
        .scope
        .register_service::<dyn SessionStore>(Arc::new(UnsupportedTryStore))
        .expect("register custom store");
    let error = expect_data_access_err(
        harness
            .store
            .open_session_data(&harness.scope, &SessionId::new("legacy-store"))
            .await,
    );
    assert!(matches!(
        error,
        CoreError::External { extension, message }
            if extension == "session_store"
                && message == "nonblocking session lease acquisition is unsupported"
    ));

    // Default unsupported SessionLease data methods return explicit errors with no effects
    // through the revocable capability wrapper.
    let session_id = SessionId::new("legacy-session");
    let unsupported_lease = Arc::new(UnsupportedLease {
        session_id: session_id.clone(),
        release_calls: AtomicUsize::new(0),
    });
    let unsupported: Arc<dyn SessionLease> = unsupported_lease.clone();
    let (capability, _revoker) = SessionDataGrant::new(unsupported);
    let scope = harness.scope.fork();
    scope.set_local(&SESSION_DATA, Arc::clone(&capability));
    let access = harness
        .store
        .current_session_data(&scope)
        .expect("capability over unsupported lease");
    let ns = namespace("owner", "legacy");
    let owner = SessionDataOwner::Session;
    for error in [
        access.data_get(&owner, &ns, "k").await.expect_err("unsupported get"),
        access.data_contains(&owner, &ns, "k").await.expect_err("unsupported contains"),
        access.data_keys(&owner, &ns).await.expect_err("unsupported keys"),
        access
            .data_set(&owner, &ns, "k", DataExpectation::Any, json!(1))
            .await
            .expect_err("unsupported set"),
        access
            .data_remove(&owner, &ns, "k", DataExpectation::Any)
            .await
            .expect_err("unsupported remove"),
        access.data_clear(&owner, &ns).await.expect_err("unsupported clear"),
    ] {
        match error {
            CoreError::External { extension, message } => {
                assert_eq!(extension, "session_store");
                assert_eq!(message, "session namespace data is unsupported");
            }
            other => panic!("unexpected unsupported error: {other:?}"),
        }
    }
    assert_eq!(unsupported_lease.release_calls.load(Ordering::SeqCst), 0);
    assert!(scope
        .get_inherited::<Arc<dyn SessionDataCapability>>(&SESSION_DATA)
        .expect("present")
        .is_some());

    // Session access never writes session files under DataStore roots.
    fn collect_files(path: &Path, out: &mut Vec<PathBuf>) {
        if let Ok(entries) = std::fs::read_dir(path) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    collect_files(&path, out);
                } else {
                    out.push(path);
                }
            }
        }
    }
    let roots = harness.store.roots().expect("roots");
    let mut shared_files = Vec::new();
    let mut local_files = Vec::new();
    collect_files(&roots.shared.join("data_store").join("namespaces"), &mut shared_files);
    collect_files(&roots.local.join("data_store").join("namespaces"), &mut local_files);
    assert!(shared_files.is_empty());
    assert!(local_files.is_empty());
}

// ---------------------------------------------------------------------------
// Cross-process CAS / file-lock contention (`DST-ACC-03`, `DST-INV-02`) and lease drop release
// ---------------------------------------------------------------------------

use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

const TWO_PROCESS_TEST_NAME: &str =
    "tests::cross_process_global_cas_contention_and_namespace_independence";
const TWO_PROCESS_CHILD_ENV: &str = "RCODE_DATA_STORE_TWO_PROCESS_CHILD_CONFIG";
const TWO_PROCESS_WORKERS: usize = 4;
const TWO_PROCESS_INCREMENTS: usize = 25;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TwoProcessChildConfig {
    shared_dir: PathBuf,
    local_dir: PathBuf,
    barrier_dir: PathBuf,
    worker: usize,
    increments: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TwoProcessChildResult {
    worker: usize,
    increments_applied: usize,
    exclusive_claim_won: bool,
}

async fn run_two_process_child(config: TwoProcessChildConfig) {
    let document = raw_document(json!({
        "shared_dir": config.shared_dir.to_string_lossy(),
        "local_dir": config.local_dir.to_string_lossy(),
    }));
    let (scope, _authority) = Scope::new_root_with_config_source(document);
    let extension = Arc::new(DataStoreExtension::with_home(Some(
        config.barrier_dir.join(format!("home-{}", config.worker)),
    )));
    start_extension(&extension, &scope)
        .await
        .expect("child extension startup");
    let store = scope
        .require_service::<dyn DataStore>()
        .expect("child DataStore service");

    // Distinct per-worker namespace used to prove independence under heavy contention.
    let independent = namespace(
        "two-proc",
        &format!("worker-{}-independent", config.worker),
    );
    let contended = namespace("two-proc", "contended");

    // Ready barrier: only contend once every child process has activated its own facade.
    std::fs::write(
        config.barrier_dir.join(format!("ready-{}", config.worker)),
        b"ready",
    )
    .expect("write ready marker");
    let start_path = config.barrier_dir.join("start");
    let start_deadline = Instant::now() + Duration::from_secs(30);
    while !start_path.exists() {
        assert!(
            Instant::now() < start_deadline,
            "timed out waiting for cross-process start barrier"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    store
        .set(
            DataScope::Shared,
            &independent,
            "marker",
            DataExpectation::Absent,
            json!({ "owner": config.worker }),
        )
        .await
        .expect("independent namespace initial set");

    let mut increments_applied = 0usize;
    while increments_applied < config.increments {
        let current = store
            .get(DataScope::Shared, &contended, "counter")
            .await
            .expect("get counter")
            .expect("counter entry present");
        let next_value = current
            .value
            .as_u64()
            .expect("counter value is u64")
            .checked_add(1)
            .expect("counter value increment");
        match store
            .set(
                DataScope::Shared,
                &contended,
                "counter",
                DataExpectation::Revision(current.revision),
                json!(next_value),
            )
            .await
            .expect("counter CAS set")
        {
            DataMutationOutcome::Applied(DataCommit {
                applied: DataApplied::Set(entry),
            }) => {
                assert_eq!(entry.revision, current.revision + 1);
                assert_eq!(entry.value, json!(next_value));
                increments_applied += 1;
            }
            DataMutationOutcome::Conflict { current: _ } => {
                tokio::task::yield_now().await;
            }
            other => panic!("unexpected counter CAS outcome: {other:?}"),
        }
    }

    let exclusive_claim_won = match store
        .set(
            DataScope::Shared,
            &contended,
            "exclusive-claim",
            DataExpectation::Absent,
            json!({ "winner": config.worker }),
        )
        .await
        .expect("exclusive Absent claim")
    {
        DataMutationOutcome::Applied(DataCommit {
            applied: DataApplied::Set(entry),
        }) => {
            assert_eq!(entry.revision, 1);
            true
        }
        DataMutationOutcome::Conflict { current } => {
            let current = current.expect("lost Absent claim has current entry");
            assert_eq!(current.revision, 1);
            false
        }
        other => panic!("unexpected Absent claim outcome: {other:?}"),
    };

    let independent_entry = store
        .get(DataScope::Shared, &independent, "marker")
        .await
        .expect("independent get")
        .expect("independent marker present");
    assert_eq!(independent_entry.revision, 1);
    assert_eq!(independent_entry.value, json!({ "owner": config.worker }));

    // Result file is the child completion sentinel and is published atomically last.
    let result = TwoProcessChildResult {
        worker: config.worker,
        increments_applied,
        exclusive_claim_won,
    };
    let result_name = format!("result-{}.json", config.worker);
    let staging = config.barrier_dir.join(format!("{result_name}.tmp"));
    std::fs::write(
        &staging,
        serde_json::to_vec(&result).expect("serialize child result"),
    )
    .expect("write child result staging");
    std::fs::rename(&staging, config.barrier_dir.join(&result_name))
        .expect("publish child result");

    extension
        .shutdown(&scope)
        .await
        .expect("child extension shutdown");
}

struct SpawnedChildren {
    entries: Vec<(usize, Child, Option<ExitStatus>)>,
}

impl SpawnedChildren {
    fn kill_remaining(&mut self) {
        for (_, child, status) in &mut self.entries {
            if status.is_none() {
                match child.try_wait() {
                    Ok(Some(done)) => *status = Some(done),
                    _ => {
                        let _ = child.kill();
                        let _ = child.wait();
                    }
                }
            }
        }
    }
}

impl Drop for SpawnedChildren {
    fn drop(&mut self) {
        self.kill_remaining();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cross_process_global_cas_contention_and_namespace_independence() {
    if let Ok(raw) = std::env::var(TWO_PROCESS_CHILD_ENV) {
        let config: TwoProcessChildConfig =
            serde_json::from_str(&raw).expect("valid child config json");
        tokio::time::timeout(Duration::from_secs(45), run_two_process_child(config))
            .await
            .expect("child cross-process workload timed out");
        return;
    }

    let temp = tempfile::TempDir::new().expect("temp dir");
    let shared = temp.path().join("shared");
    let local = temp.path().join("local");
    let document = || {
        raw_document(json!({
            "shared_dir": shared.to_string_lossy(),
            "local_dir": local.to_string_lossy(),
        }))
    };
    let (scope, _authority) = Scope::new_root_with_config_source(document());
    let extension = Arc::new(DataStoreExtension::with_home(Some(
        temp.path().join("parent-home"),
    )));
    start_extension(&extension, &scope)
        .await
        .expect("parent extension startup");
    let store = scope
        .require_service::<dyn DataStore>()
        .expect("parent DataStore facade");

    let contended = namespace("two-proc", "contended");
    let seeded = store
        .set(
            DataScope::Shared,
            &contended,
            "counter",
            DataExpectation::Absent,
            json!(0),
        )
        .await
        .expect("seed counter");
    match &seeded {
        DataMutationOutcome::Applied(DataCommit {
            applied: DataApplied::Set(entry),
        }) => {
            assert_eq!(entry.revision, 1);
            assert_eq!(entry.value, json!(0));
        }
        other => panic!("unexpected seed counter outcome: {other:?}"),
    }

    let exe = std::env::current_exe().expect("current_exe test binary");
    let mut spawned = SpawnedChildren {
        entries: Vec::new(),
    };
    for worker in 0..TWO_PROCESS_WORKERS {
        let payload = serde_json::to_string(&TwoProcessChildConfig {
            shared_dir: shared.clone(),
            local_dir: local.clone(),
            barrier_dir: temp.path().to_path_buf(),
            worker,
            increments: TWO_PROCESS_INCREMENTS,
        })
        .expect("serialize child config");
        let child = Command::new(&exe)
            .arg(TWO_PROCESS_TEST_NAME)
            .arg("--exact")
            .arg("--test-threads=1")
            .arg("--nocapture")
            .env(TWO_PROCESS_CHILD_ENV, payload)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn child test process");
        spawned.entries.push((worker, child, None));
    }

    // Bounded ready-barrier wait that also fails fast if any child exits prematurely.
    let ready_deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let mut ready = 0usize;
        for (worker, child, status) in &mut spawned.entries {
            if let Some(done) = child.try_wait().expect("try_wait child") {
                let code = done.code();
                if status.is_none() {
                    *status = Some(done);
                }
                panic!(
                    "child {worker} exited before ready barrier (code {code:?})"
                );
            }
            if temp
                .path()
                .join(format!("ready-{worker}"))
                .exists()
            {
                ready += 1;
            }
        }
        if ready == TWO_PROCESS_WORKERS {
            break;
        }
        assert!(
            Instant::now() < ready_deadline,
            "timed out waiting for child ready markers ({ready}/{TWO_PROCESS_WORKERS})"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    std::fs::write(temp.path().join("start"), b"start").expect("publish start barrier");

    // Bounded child completion wait; Drop guard kills/reaps children on any panic or timeout.
    let exit_deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let mut exited = 0usize;
        for (_, child, status) in &mut spawned.entries {
            if status.is_none() {
                if let Some(done) = child.try_wait().expect("try_wait child exit") {
                    *status = Some(done);
                }
            }
            if status.is_some() {
                exited += 1;
            }
        }
        if exited == spawned.entries.len() {
            break;
        }
        if Instant::now() >= exit_deadline {
            spawned.kill_remaining();
            panic!("timed out waiting for cross-process CAS children to exit");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    for (worker, _, status) in &spawned.entries {
        let status = status.expect("reaped child status");
        assert!(
            status.success(),
            "child {worker} failed with exit status {status}"
        );
    }

    let mut results = Vec::with_capacity(TWO_PROCESS_WORKERS);
    for worker in 0..TWO_PROCESS_WORKERS {
        let bytes = std::fs::read(temp.path().join(format!("result-{worker}.json")))
            .expect("child result sentinel exists");
        let result: TwoProcessChildResult =
            serde_json::from_slice(&bytes).expect("child result is valid json");
        assert_eq!(result.worker, worker);
        assert_eq!(result.increments_applied, TWO_PROCESS_INCREMENTS);
        results.push(result);
    }
    let winners: Vec<usize> = results
        .iter()
        .filter(|result| result.exclusive_claim_won)
        .map(|result| result.worker)
        .collect();
    assert_eq!(
        winners.len(),
        1,
        "exactly one Absent claim winner across all OS processes"
    );
    let winner = winners[0];

    // Exact final value and revision through the public DataStore facade.
    let total_increments = (TWO_PROCESS_WORKERS * TWO_PROCESS_INCREMENTS) as u64;
    let counter = store
        .get(DataScope::Shared, &contended, "counter")
        .await
        .expect("final counter get")
        .expect("final counter entry");
    assert_eq!(counter.value, json!(total_increments));
    assert_eq!(counter.revision, 1 + total_increments);

    let claim = store
        .get(DataScope::Shared, &contended, "exclusive-claim")
        .await
        .expect("final claim get")
        .expect("final claim entry");
    assert_eq!(claim.value, json!({ "winner": winner }));
    assert_eq!(claim.revision, 1);

    let keys = store
        .keys(DataScope::Shared, &contended)
        .await
        .expect("contended keys");
    assert_eq!(keys, vec!["counter".to_string(), "exclusive-claim".to_string()]);

    for worker in 0..TWO_PROCESS_WORKERS {
        let independent = namespace("two-proc", &format!("worker-{worker}-independent"));
        let marker = store
            .get(DataScope::Shared, &independent, "marker")
            .await
            .expect("independent marker get")
            .expect("independent marker entry");
        assert_eq!(marker.revision, 1);
        assert_eq!(marker.value, json!({ "owner": worker }));
        assert_eq!(
            store.keys(DataScope::Shared, &independent).await.expect("independent keys"),
            vec!["marker".to_string()]
        );
    }

    // Raw on-disk namespace files: only .json and .lock direct regular files, no leftover
    // staging files, every .json is a valid versioned snapshot matching committed state.
    let namespaces_dir = shared.join("data_store").join("namespaces");
    let mut json_files = Vec::new();
    let mut contended_files = 0usize;
    for entry in std::fs::read_dir(&namespaces_dir).expect("read namespaces dir") {
        let entry = entry.expect("dir entry");
        assert!(
            entry.file_type().expect("file type").is_file(),
            "unexpected non-regular entry in namespaces dir: {:?}",
            entry.file_name()
        );
        let name = entry.file_name().to_string_lossy().into_owned();
        let extension = Path::new(&name)
            .extension()
            .and_then(|ext| ext.to_str())
            .unwrap_or("");
        assert!(
            extension == "json" || extension == "lock",
            "unexpected leftover file in namespaces dir: {name}"
        );
        if extension == "json" {
            let bytes = std::fs::read(entry.path()).expect("read namespace json");
            let value: Value =
                serde_json::from_slice(&bytes).expect("namespace file is valid JSON");
            assert_eq!(value["version"], json!(1));
            let entries = value["entries"]
                .as_object()
                .expect("snapshot entries is an object");
            for stored in entries.values() {
                assert!(stored["revision"].as_u64().is_some_and(|rev| rev >= 1));
                assert!(stored.get("value").is_some());
            }
            if entries.contains_key("counter") {
                contended_files += 1;
                assert_eq!(
                    entries["counter"]["value"],
                    json!(total_increments)
                );
                assert_eq!(
                    entries["counter"]["revision"],
                    json!(1 + total_increments)
                );
                assert_eq!(entries["exclusive-claim"]["revision"], json!(1));
            }
            json_files.push(name);
        }
    }
    assert_eq!(contended_files, 1);
    assert_eq!(json_files.len(), TWO_PROCESS_WORKERS + 1);

    let local_namespaces = local.join("data_store").join("namespaces");
    assert_eq!(
        std::fs::read_dir(&local_namespaces)
            .expect("read local namespaces dir")
            .count(),
        0,
        "shared-namespace contention must not write Local scope"
    );

    extension
        .shutdown(&scope)
        .await
        .expect("parent extension shutdown");
}

#[derive(Default)]
struct DropTrackingState {
    held: StdMutex<Vec<String>>,
    drops: AtomicUsize,
    release_calls: AtomicUsize,
}

impl DropTrackingState {
    fn is_held(&self, session_id: &SessionId) -> bool {
        self.held
            .lock()
            .expect("held mutex")
            .iter()
            .any(|id| id == &session_id.0)
    }
}

struct DropTrackingStore {
    state: Arc<DropTrackingState>,
}

impl DropTrackingStore {
    fn acquire(&self, session_id: &SessionId) -> CoreResult<Arc<dyn SessionLease>> {
        let mut held = self.state.held.lock().expect("held mutex");
        if held.iter().any(|id| id == &session_id.0) {
            return Err(CoreError::External {
                extension: "session_store".to_string(),
                message: "session is busy".to_string(),
            });
        }
        held.push(session_id.0.clone());
        drop(held);
        Ok(Arc::new(DropTrackingLease {
            session_id: session_id.clone(),
            state: Arc::clone(&self.state),
        }))
    }
}

#[async_trait]
impl SessionStore for DropTrackingStore {
    async fn create_session(&self, _meta: SessionMeta) -> CoreResult<()> {
        Err(unsupported_session_store())
    }

    async fn list_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        Err(unsupported_session_store())
    }

    async fn load_session(&self, _session_id: &SessionId) -> CoreResult<SessionMeta> {
        Err(unsupported_session_store())
    }

    async fn patch_session_model(
        &self,
        _session_id: &SessionId,
        _patch: SessionModelPatch,
    ) -> CoreResult<StoreModelPatchOutcome> {
        Err(unsupported_session_store())
    }

    async fn delete_session(
        &self,
        _session_id: &SessionId,
    ) -> CoreResult<StoreDeleteOutcome> {
        Err(unsupported_session_store())
    }

    async fn lease_session(&self, session_id: &SessionId) -> CoreResult<Arc<dyn SessionLease>> {
        self.acquire(session_id)
    }

    async fn try_lease_session(&self, session_id: &SessionId) -> CoreResult<Arc<dyn SessionLease>> {
        self.acquire(session_id)
    }
}

struct DropTrackingLease {
    session_id: SessionId,
    state: Arc<DropTrackingState>,
}

impl Drop for DropTrackingLease {
    fn drop(&mut self) {
        self.state
            .held
            .lock()
            .expect("held mutex")
            .retain(|id| id != &self.session_id.0);
        self.state.drops.fetch_add(1, Ordering::SeqCst);
    }
}

#[async_trait]
impl SessionLease for DropTrackingLease {
    fn session_id(&self) -> &SessionId {
        &self.session_id
    }

    async fn append_message(&self, _agent_id: &AgentId, _message: DialogMessage) -> CoreResult<()> {
        Ok(())
    }

    async fn load_messages(&self, _agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
        Ok(Vec::new())
    }

    async fn fork_messages(&self, _source_agent: &AgentId, _target_agent: &AgentId) -> CoreResult<()> {
        Ok(())
    }

    async fn release(&self) -> CoreResult<()> {
        self.state
            .held
            .lock()
            .expect("held mutex")
            .retain(|id| id != &self.session_id.0);
        self.state.release_calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn open_session_data_drop_releases_underlying_lease_for_immediate_reacquisition() {
    let harness = setup_explicit().await;
    let state = Arc::new(DropTrackingState::default());
    let tracking: Arc<dyn SessionStore> = Arc::new(DropTrackingStore {
        state: Arc::clone(&state),
    });
    harness
        .scope
        .register_service::<dyn SessionStore>(tracking)
        .expect("register tracking SessionStore");

    let session_id = SessionId::new("drop-release-session");
    let first = harness
        .store
        .open_session_data(&harness.scope, &session_id)
        .await
        .expect("first standalone open");
    assert!(state.is_held(&session_id));

    // While SessionAccess is alive the underlying lease is genuinely exclusive.
    let busy_error = expect_data_access_err(
        harness
            .store
            .open_session_data(&harness.scope, &session_id)
            .await,
    );
    match &busy_error {
        CoreError::External { extension, message } => {
            assert_eq!(extension, "session_store");
            assert_eq!(message, "session is busy");
        }
        other => panic!("unexpected busy error: {other:?}"),
    }

    // Dropping SessionAccess drops the last lease handle synchronously (no async release call)
    // and the lease is immediately reacquirable on the very next nonblocking acquisition.
    drop(first);
    assert_eq!(state.drops.load(Ordering::SeqCst), 1);
    assert_eq!(state.release_calls.load(Ordering::SeqCst), 0);
    assert!(!state.is_held(&session_id));

    let second = harness
        .store
        .open_session_data(&harness.scope, &session_id)
        .await
        .expect("lease immediately reacquirable after drop");
    second.close().await.expect("close second access");
    assert_eq!(state.release_calls.load(Ordering::SeqCst), 1);
    assert!(!state.is_held(&session_id));

    let third = harness
        .store
        .open_session_data(&harness.scope, &session_id)
        .await
        .expect("lease immediately reacquirable after close");
    drop(third);
    assert!(!state.is_held(&session_id));
    assert_eq!(state.drops.load(Ordering::SeqCst), 3);
}
