use async_trait::async_trait;
use crate::system::SystemStore;
use crate::VaultExtension;
use rcode_core::{
    ConfigDocument, ConfigPath, ConfigReloadStatus, ConfigValidationPayload, CoreError,
    CoreResult, EngineBuilder, Extension, HookOutcome, QuiescePhase, Scope, ScopeFilter,
    HOOK_CONFIG_VALIDATE,
};
use rcode_protocol::{operation_message_kinds, topics, ActivityStatus, DataRoot};
use rcode_vault_contract::{Vault, VaultError};
use serde_json::json;
use std::collections::HashMap;
use std::future::{poll_fn, Future};
use std::sync::{Arc, Condvar, Mutex};
use std::task::Poll;
use tokio::sync::Semaphore;
use zeroize::Zeroizing;

/// VEX-ACC-01: registration and shutdown do not touch the injected home.

#[tokio::test]
async fn init_registers_lazy_root_service_without_storage_access() {
    let home = tempfile::tempdir().expect("temporary home");
    let engine = EngineBuilder::new()
        .register(VaultExtension::new(Some(home.path().to_path_buf())))
        .expect("register vault")
        .build()
        .expect("build engine");
    let root = engine.root_scope();

    assert!(root.service::<dyn Vault>().is_none());
    engine.init().await.expect("initialize engine");
    assert!(root.service::<dyn Vault>().is_some());
    assert!(!home.path().join(".rcode").exists());

    engine.shutdown().await.expect("shutdown engine");
    assert!(!home.path().join(".rcode").exists());
}

/// VEX-API-01: reject storage access before startup freeze, then admit the first operation immediately.
#[tokio::test]
async fn operations_require_startup_freeze_without_delaying_first_use() {
    let home = tempfile::tempdir().expect("temporary home");
    let extension = VaultExtension::with_system(
        Some(home.path().to_path_buf()),
        Arc::new(AbsentSystem),
    );
    let scope = Scope::new_root(Default::default());
    extension.init(&scope).await.expect("register vault service");

    let vault = scope.service::<dyn Vault>().expect("registered vault");
    let key = rcode_vault_contract::VaultKey::new("test", "freeze")
        .expect("valid test key");
    assert_eq!(vault.get(&key).await.err(), Some(VaultError::Unavailable));
    assert!(!home.path().join(".rcode").exists());

    scope.config_store().freeze_startup().expect("freeze startup");
    assert!(vault.get(&key).await.expect("first post-freeze operation").is_none());
    assert!(home.path().join(".rcode/local/vault.db").exists());

    extension.shutdown(&scope).await.expect("drain vault workers");
}


/// VEX-API-01, EXT-INV-07, VEX-API-03: cancelled callers do not detach work or warning delivery.

#[tokio::test]
async fn cancelled_call_is_joined_before_drain_and_fallback_warning_is_published_once() {
    let home = tempfile::tempdir().expect("temporary home");
    let system = Arc::new(BlockingSystem::new());
    let extension = Arc::new(VaultExtension::with_system(
        Some(home.path().to_path_buf()),
        system.clone(),
    ));
    let scope = Scope::new_root(Default::default());
    extension.init(&scope).await.expect("register vault service");
    scope.config_store().freeze_startup().expect("freeze startup before vault access");


    let root_id = scope.id();
    let mut messages = scope
        .event_bus()
        .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::Exact(root_id))
        .expect("subscribe before run boundary");
    let run_extension = Arc::clone(&extension);
    let run_scope = scope.clone();
    let run = tokio::spawn(async move { run_extension.run(run_scope).await });

    let vault = scope.service::<dyn Vault>().expect("registered vault");
    let key = rcode_vault_contract::VaultKey::new("test", "cancelled")
        .expect("valid test key");
    let _release_on_drop = BlockingReleaseGuard(Arc::clone(&system.release));
    let mut caller = tokio::spawn(async move { vault.get(&key).await });

    let entered = tokio::select! {
        biased;
        result = &mut caller => {
            match result.expect("vault caller task panicked before blocking system hook") {
                Ok(_) => panic!("vault call completed before reaching the blocking system hook"),
                Err(error) => panic!("vault call failed before reaching the blocking system hook: {error:?}"),
            }
        },
        entered = system.entered.acquire() => entered.expect("blocking system hook is open"),
    };
    entered.forget();
    caller.abort();
    assert!(caller.await.expect_err("caller was cancelled").is_cancelled());

    let mut drain = Box::pin(extension.quiesce(&scope, QuiescePhase::DrainObservers));
    let pending = poll_fn(|context| Poll::Ready(drain.as_mut().poll(context).is_pending())).await;
    assert!(pending, "drain must wait for the admitted blocking operation");

    let rejected = scope
        .service::<dyn Vault>()
        .expect("registered vault")
        .get(&rcode_vault_contract::VaultKey::new("test", "late").expect("valid test key"))
        .await;
    assert_eq!(rejected.err(), Some(VaultError::Unavailable));

    system.release();
    drain.await.expect("drain completes after worker joins");
    let mut events = messages
        .drain_observer_snapshot()
        .expect("broadcast observer snapshot");
    assert_eq!(events.len(), 1, "fallback notification published");
    let event = events.pop().expect("fallback notification published");
    assert_eq!(event.payload.kind, operation_message_kinds::VAULT_KEY_FILE_FALLBACK);
    assert_eq!(event.payload.operation_id, None);
    assert_eq!(event.payload.source.kind(), "internal");
    assert_eq!(event.payload.status, ActivityStatus::Partial);
    assert!(event.payload.content.contains("Copying both vault files defeats at-rest protection"));

    extension.shutdown(&scope).await.expect("idempotent shutdown drain");
    assert!(messages
        .drain_observer_snapshot()
        .expect("broadcast observer snapshot")
        .is_empty());
    scope.cancel();
    run.await.expect("run task joined").expect("run succeeds");
}


/// VEX-ACC-01: a consumer can successfully use the service from `post_init`.

#[tokio::test]
async fn consumer_can_use_vault_during_post_init_after_all_init_registrations() {
    let home = tempfile::tempdir().expect("temporary home");
    let engine = EngineBuilder::new()
        .register(VaultExtension::with_system(
            Some(home.path().to_path_buf()),
            Arc::new(AbsentSystem),
        ))
        .expect("register vault")
        .register(PostInitConsumer)
        .expect("register consumer")
        .build()
        .expect("build engine");
    let root = engine.root_scope();
    let mut messages = root
        .event_bus()
        .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::Exact(root.id()))
        .expect("subscribe before initialization");

    engine.init().await.expect("consumer uses registered vault in post_init");
    assert!(home.path().join(".rcode/local/vault.db").exists());
    assert!(messages
        .drain_observer_snapshot()
        .expect("broadcast observer snapshot")
        .is_empty());

    engine.shutdown().await.expect("shutdown engine");
    assert!(messages
        .drain_observer_snapshot()
        .expect("broadcast observer snapshot")
        .is_empty());
}

/// VEX-API-03, PROTO-API-12: defer the early fallback diagnostic until the run boundary.
#[tokio::test]
async fn early_fallback_diagnostic_waits_until_run_boundary() {
    let scope = Scope::new_root(Default::default());
    let _messages = scope
        .event_bus()
        .subscribe_observer(
            &topics::OPERATION_MESSAGE,
            ScopeFilter::Exact(scope.id()),
        )
        .expect("subscribe before run boundary");
    let state = crate::warning::State::new();
    crate::warning::record(&state, crate::warning::Notice::FileFallback);

    let log = Arc::new(Mutex::new(Vec::new()));
    let writer_log = Arc::clone(&log);
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .with_writer(move || CapturedLogWriter(Arc::clone(&writer_log)))
        .finish();
    let _subscriber = tracing::subscriber::set_default(subscriber);

    scope.cancel();
    crate::warning::run(&scope, &state).await;

    let log = String::from_utf8(log.lock().expect("diagnostic log").clone())
        .expect("UTF-8 diagnostic");
    assert_eq!(
        log.matches("Vault is using private key-file custody").count(),
        1
    );
}


/// VEX-API-01..03, CQC-API-01: startup configuration resolves validated paths and
/// registers all three restart-only fields.
#[tokio::test]
async fn startup_config_resolves_validated_paths_and_registers_restart_fields() {
    let home = tempfile::tempdir().expect("temporary home");
    let store_path = home.path().join("custom-vault.db");
    let key_path = home.path().join("custom-vault.key");
    let mut initial = ConfigDocument::new();
    initial.insert(
        "vault".to_string(),
        json!({
            "system_storage": false,
            "store_path": store_path.to_string_lossy().to_string(),
            "key_path": key_path.to_string_lossy().to_string(),
        }),
    );
    let (root, authority) = Scope::new_root_with_config_source(ConfigDocument::new());
    let extension = VaultExtension::with_system(
        Some(home.path().to_path_buf()),
        Arc::new(AbsentSystem),
    );
    extension.init(&root).await.expect("register vault");
    authority
        .replace_initial(&root, initial)
        .expect("install startup configuration");
    let snapshot = root.config();
    let mut payload = ConfigValidationPayload {
        current: Arc::clone(&snapshot),
        candidate: snapshot,
        changed_sections: Vec::new(),
        rejection_reason: None,
    };
    let outcome = root
        .hooks()
        .trigger(&HOOK_CONFIG_VALIDATE, &root, &mut payload)
        .await
        .expect("startup validation hook");
    assert!(
        matches!(outcome, HookOutcome::Continue),
        "startup vault configuration rejected: {:?}",
        payload.rejection_reason
    );
    root.config_store().freeze_startup().expect("freeze startup");

    assert_eq!(
        root.config_store().restart_required_paths(),
        vec![
            ConfigPath::new(["vault", "key_path"]).expect("key path"),
            ConfigPath::new(["vault", "store_path"]).expect("store path"),
            ConfigPath::new(["vault", "system_storage"]).expect("system storage path"),
        ]
    );
    let vault = root.require_service::<dyn Vault>().expect("vault service");
    let key = rcode_vault_contract::VaultKey::new("test", "startup").expect("valid key");
    assert!(vault.get(&key).await.expect("first operation").is_none());
    assert!(store_path.exists(), "configured database path is used");
    assert!(key_path.exists(), "configured key path is used");

    extension.shutdown(&root).await.expect("shutdown vault");
}

/// VEX-API-03: explicit file custody is silent and never probes the system store.
#[tokio::test]
async fn explicit_file_configuration_is_silent_and_skips_system_probe() {
    let home = tempfile::tempdir().expect("temporary home");
    let mut config = ConfigDocument::new();
    config.insert("vault".to_string(), json!({ "system_storage": false }));
    let extension = Arc::new(VaultExtension::with_system(
        Some(home.path().to_path_buf()),
        Arc::new(NoProbeSystem),
    ));
    let scope = Scope::new_root(config);
    extension.init(&scope).await.expect("register vault");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze startup");
    let mut messages = scope
        .event_bus()
        .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::Exact(scope.id()))
        .expect("subscribe before run boundary");
    let run_extension = Arc::clone(&extension);
    let run_scope = scope.clone();
    let run = tokio::spawn(async move { run_extension.run(run_scope).await });
    tokio::task::yield_now().await;

    let vault = scope.service::<dyn Vault>().expect("registered vault");
    let key = rcode_vault_contract::VaultKey::new("test", "explicit_file").expect("valid key");
    assert!(vault.get(&key).await.expect("explicit file operation").is_none());
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain vault");
    assert!(messages
        .drain_observer_snapshot()
        .expect("broadcast observer snapshot")
        .is_empty());
    extension.shutdown(&scope).await.expect("shutdown vault");
    assert!(home.path().join(".rcode/local/vault.key").exists());
    scope.cancel();
    run.await.expect("run task joined").expect("run succeeds");
}

/// VEX-API-01, VEX-API-03, VEX-ACC-06: tri-state restart comparisons keep omitted,
/// false, and true distinct, and a later reload cannot change the active vault.
#[tokio::test]
async fn restart_only_vault_settings_keep_validated_startup_values_after_reload() {
    let home = tempfile::tempdir().expect("temporary home");
    let mut initial = ConfigDocument::new();
    initial.insert("vault".to_string(), json!({ "system_storage": false }));
    let (root, authority) = Scope::new_root_with_config_source(initial);
    let extension = VaultExtension::with_system(
        Some(home.path().to_path_buf()),
        Arc::new(AbsentSystem),
    );
    extension.init(&root).await.expect("initialize engine");
    root.config_store().freeze_startup().expect("freeze startup");

    let vault = root.require_service::<dyn Vault>().expect("vault service");
    let key = rcode_vault_contract::VaultKey::new("test", "restart").expect("valid key");
    assert!(vault.get(&key).await.expect("first use").is_none());
    let default_store = home.path().join(".rcode/local/vault.db");
    assert!(default_store.exists());

    // Omission is distinct from explicit false; the desired change is pending restart.
    let outcome = authority
        .propose_reload(&root, ConfigDocument::new())
        .await
        .expect("reload omitting system_storage");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(
        outcome.pending_paths,
        vec![ConfigPath::new(["vault", "system_storage"]).expect("path")]
    );

    let other_store = home.path().join("other-vault.db");
    let other_key = home.path().join("other-vault.key");
    let mut changed = ConfigDocument::new();
    changed.insert(
        "vault".to_string(),
        json!({
            "system_storage": true,
            "store_path": other_store.to_string_lossy().to_string(),
            "key_path": other_key.to_string_lossy().to_string(),
        }),
    );
    let outcome = authority
        .propose_reload(&root, changed)
        .await
        .expect("reload changing vault settings");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(
        outcome.pending_paths,
        vec![
            ConfigPath::new(["vault", "key_path"]).expect("key path"),
            ConfigPath::new(["vault", "store_path"]).expect("store path"),
            ConfigPath::new(["vault", "system_storage"]).expect("system storage path"),
        ]
    );
    let expected_active = json!({ "system_storage": false });
    let current = root.config_store().current();
    assert_eq!(current.raw_section("vault"), Some(&expected_active));
    assert!(vault.get(&key).await.expect("old settings remain active").is_none());
    assert!(default_store.exists());
    assert!(!other_store.exists());
    assert!(!other_key.exists());

    extension.shutdown(&root).await.expect("shutdown");
}

/// VEX-API-01, VEX-API-02, VEX-ACC-01: a registered canonical `DataRoot` supplies
/// omitted defaults even without an injected home, while explicit `~/` paths keep
/// expanding from the injected home.
#[tokio::test]
async fn registered_data_root_supplies_defaults_and_explicit_home_paths_are_preserved() {
    let temp = tempfile::tempdir().expect("temporary directory");
    let home = temp.path().join("home");
    let root = temp.path().join("data-root");
    let key = rcode_vault_contract::VaultKey::new("test", "root_default").expect("valid key");

    let scope = Scope::new_root(ConfigDocument::new());
    scope
        .register_service::<DataRoot>(
            Arc::new(DataRoot::new(root.clone()).expect("absolute data root")),
        )
        .expect("register data root");
    let extension = VaultExtension::with_system(None, Arc::new(AbsentSystem));
    extension.init(&scope).await.expect("initialize root-backed vault");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze startup");
    let vault = scope.service::<dyn Vault>().expect("registered vault");
    assert!(vault
        .get(&key)
        .await
        .expect("root-derived first use")
        .is_none());
    assert!(root.join("local/vault.db").exists());
    assert!(root.join("local/vault.key").exists());
    extension.shutdown(&scope).await.expect("shutdown root-backed vault");

    let explicit_scope = Scope::new_root(ConfigDocument::new());
    explicit_scope
        .register_service::<DataRoot>(
            Arc::new(DataRoot::new(root.clone()).expect("absolute data root")),
        )
        .expect("register data root");
    let extension = VaultExtension::with_system(Some(home.clone()), Arc::new(AbsentSystem));
    extension
        .init(&explicit_scope)
        .await
        .expect("initialize explicit vault");
    explicit_scope
        .config_store()
        .freeze_startup()
        .expect("freeze startup");
    let explicit_vault = explicit_scope.service::<dyn Vault>().expect("registered vault");
    assert!(explicit_vault
        .get(&key)
        .await
        .expect("root default still used when explicit paths are absent")
        .is_none());
    assert!(root.join("local/vault.db").exists());
    extension
        .shutdown(&explicit_scope)
        .await
        .expect("shutdown explicit vault");

    let mut config = ConfigDocument::new();
    config.insert(
        "vault".to_string(),
        json!({
            "system_storage": false,
            "store_path": "~/custom-vault.db",
            "key_path": "~/custom-vault.key"
        }),
    );
    let override_scope = Scope::new_root(config);
    override_scope
        .register_service::<DataRoot>(
            Arc::new(DataRoot::new(root.clone()).expect("absolute data root")),
        )
        .expect("register data root");
    let extension = VaultExtension::with_system(Some(home.clone()), Arc::new(NoProbeSystem));
    extension
        .init(&override_scope)
        .await
        .expect("initialize override vault");
    override_scope
        .config_store()
        .freeze_startup()
        .expect("freeze startup");
    let override_vault = override_scope.service::<dyn Vault>().expect("registered vault");
    assert!(override_vault
        .get(&key)
        .await
        .expect("explicit home paths")
        .is_none());
    assert!(home.join("custom-vault.db").exists());
    assert!(home.join("custom-vault.key").exists());
    assert!(!root.join("custom-vault.db").exists());
    extension
        .shutdown(&override_scope)
        .await
        .expect("shutdown override vault");
}

/// VEX-API-01, VEX-ACC-01: missing injected home fails lazily on first use; explicit
/// absolute paths work without an injected home.
#[tokio::test]
async fn missing_home_fails_lazily_and_absolute_paths_work_without_home() {
    let key = rcode_vault_contract::VaultKey::new("test", "no_home").expect("valid key");
    let extension = VaultExtension::with_system(None, Arc::new(AbsentSystem));
    let scope = Scope::new_root(ConfigDocument::new());
    extension.init(&scope).await.expect("initialize without home");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze startup");
    let vault = scope.service::<dyn Vault>().expect("registered vault");
    assert_eq!(vault.get(&key).await.err(), Some(VaultError::Unavailable));
    extension
        .shutdown(&scope)
        .await
        .expect("shutdown without home");

    let directory = tempfile::tempdir().expect("temporary directory");
    let store_path = directory.path().join("vault.db");
    let key_path = directory.path().join("vault.key");
    let mut config = ConfigDocument::new();
    config.insert(
        "vault".to_string(),
        json!({
            "system_storage": false,
            "store_path": store_path.to_string_lossy().to_string(),
            "key_path": key_path.to_string_lossy().to_string(),
        }),
    );
    let extension = VaultExtension::with_system(None, Arc::new(NoProbeSystem));
    let scope = Scope::new_root(config);
    extension
        .init(&scope)
        .await
        .expect("initialize absolute paths without home");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze startup");
    let vault = scope.service::<dyn Vault>().expect("registered vault");
    assert!(vault
        .get(&key)
        .await
        .expect("absolute paths do not require home")
        .is_none());
    assert!(store_path.exists());
    assert!(key_path.exists());
    extension.shutdown(&scope).await.expect("shutdown absolute vault");
}

/// VEX-API-03, VEX-API-05, PROTO-API-12: both explicit migration directions emit one
/// directional `vault.key_migrated` warning using a mocked credential store.
#[tokio::test]
async fn explicit_migrations_publish_directional_warnings_with_mocked_system_store() {
    let home = tempfile::tempdir().expect("temporary home");
    let path = home.path().to_path_buf();
    let key = rcode_vault_contract::VaultKey::new("test", "migration").expect("valid key");
    let file_key = home.path().join(".rcode/local/vault.key");

    // Stage 1: automatic mode with a mocked unavailable credential store creates file custody.
    let file_system = Arc::new(MemorySystem::new(false));
    let first = VaultExtension::with_system(Some(path.clone()), file_system);
    let first_scope = Scope::new_root(ConfigDocument::new());
    first.init(&first_scope).await.expect("initialize file vault");
    first_scope
        .config_store()
        .freeze_startup()
        .expect("freeze file startup");
    let first_vault = first_scope.service::<dyn Vault>().expect("registered vault");
    first_vault
        .put(&key, rcode_vault_contract::VaultValue::new(b"migrated".to_vec()).expect("value"))
        .await
        .expect("seed file-custody vault");
    first.shutdown(&first_scope).await.expect("shutdown file vault");
    assert!(file_key.exists());

    // Stage 2: explicit true migrates file custody to system custody and publishes once.
    let system_system = Arc::new(MemorySystem::new(true));
    let second = Arc::new(VaultExtension::with_system(
        Some(path.clone()),
        system_system.clone(),
    ));
    let mut config = ConfigDocument::new();
    config.insert("vault".to_string(), json!({ "system_storage": true }));
    let scope = Scope::new_root(config);
    second.init(&scope).await.expect("initialize migrating vault");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze migrating startup");
    let mut messages = scope
        .event_bus()
        .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::Exact(scope.id()))
        .expect("subscribe before run boundary");
    let run_extension = Arc::clone(&second);
    let run_scope = scope.clone();
    let run = tokio::spawn(async move { run_extension.run(run_scope).await });
    tokio::task::yield_now().await;

    let vault = scope.service::<dyn Vault>().expect("registered vault");
    let loaded = vault
        .get(&key)
        .await
        .expect("read after file-to-system migration")
        .expect("seeded value");
    assert_eq!(loaded.expose(), b"migrated");
    assert_eq!(system_system.key_count(), 1);
    assert!(!file_key.exists(), "old matching key file was deleted");
    second
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain migrating vault");
    let events = messages
        .drain_observer_snapshot()
        .expect("broadcast observer snapshot");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].payload.kind, operation_message_kinds::VAULT_KEY_MIGRATED);
    assert_eq!(events[0].payload.operation_id, None);
    assert_eq!(events[0].payload.source.kind(), "internal");
    assert_eq!(events[0].payload.status, ActivityStatus::Partial);
    assert!(events[0]
        .payload
        .content
        .contains("from a private key file to system storage"));
    assert!(events[0].payload.content.contains("Old backups"));
    second.shutdown(&scope).await.expect("shutdown migrated vault");
    scope.cancel();
    run.await.expect("run task joined").expect("run succeeds");

    // Stage 3: explicit false migrates system custody back to file custody and publishes once.
    let third = Arc::new(VaultExtension::with_system(
        Some(path.clone()),
        system_system.clone(),
    ));
    let mut config = ConfigDocument::new();
    config.insert("vault".to_string(), json!({ "system_storage": false }));
    let scope = Scope::new_root(config);
    third.init(&scope).await.expect("initialize reverse migration");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze reverse migration startup");
    let mut messages = scope
        .event_bus()
        .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::Exact(scope.id()))
        .expect("subscribe before run boundary");
    let run_extension = Arc::clone(&third);
    let run_scope = scope.clone();
    let run = tokio::spawn(async move { run_extension.run(run_scope).await });
    tokio::task::yield_now().await;

    let vault = scope.service::<dyn Vault>().expect("registered vault");
    let loaded = vault
        .get(&key)
        .await
        .expect("read after system-to-file migration")
        .expect("seeded value");
    assert_eq!(loaded.expose(), b"migrated");
    assert_eq!(system_system.key_count(), 0);
    assert!(file_key.exists());
    third
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain reverse migration");
    let events = messages
        .drain_observer_snapshot()
        .expect("broadcast observer snapshot");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].payload.kind, operation_message_kinds::VAULT_KEY_MIGRATED);
    assert!(events[0]
        .payload
        .content
        .contains("from system storage (the OS keyring) to a private key file"));
    assert!(events[0]
        .payload
        .content
        .contains("Copying both vault files defeats at-rest protection"));
    third.shutdown(&scope).await.expect("shutdown reverse vault");
    scope.cancel();
    run.await.expect("run task joined").expect("run succeeds");
}

struct PostInitConsumer;

#[async_trait]
impl Extension for PostInitConsumer {
    fn name(&self) -> &str {
        "vault_post_init_consumer"
    }

    async fn post_init(&self, scope: &Scope) -> CoreResult<()> {
        let vault = scope.require_service::<dyn Vault>()?;
        let key = rcode_vault_contract::VaultKey::new("test", "post_init")
            .expect("valid test key");
        vault.get(&key).await.map_err(|_| CoreError::External {
            extension: self.name().to_string(),
            message: "vault failed during post_init".to_string(),
        })?;
        Ok(())
    }
}

struct AbsentSystem;

impl SystemStore for AbsentSystem {
    fn available(&self) -> Result<bool, VaultError> {
        Ok(false)
    }

    fn create(&self, _id: &[u8; 32], _key: &[u8; 32]) -> Result<(), VaultError> {
        Err(VaultError::Unavailable)
    }

    fn load(&self, _id: &[u8; 32]) -> Result<Zeroizing<[u8; 32]>, VaultError> {
        Err(VaultError::Unavailable)
    }
}
struct NoProbeSystem;

impl SystemStore for NoProbeSystem {
    fn available(&self) -> Result<bool, VaultError> {
        panic!("explicit file custody must not probe the system credential store");
    }

    fn create(&self, _id: &[u8; 32], _key: &[u8; 32]) -> Result<(), VaultError> {
        Err(VaultError::Unavailable)
    }

    fn load(&self, _id: &[u8; 32]) -> Result<Zeroizing<[u8; 32]>, VaultError> {
        Err(VaultError::Unavailable)
    }
}

struct MemorySystem {
    available: bool,
    keys: Mutex<HashMap<[u8; 32], [u8; 32]>>,
}

impl MemorySystem {
    fn new(available: bool) -> Self {
        Self {
            available,
            keys: Mutex::new(HashMap::new()),
        }
    }

    fn key_count(&self) -> usize {
        self.keys.lock().expect("memory key map").len()
    }
}

impl SystemStore for MemorySystem {
    fn available(&self) -> Result<bool, VaultError> {
        Ok(self.available)
    }

    fn create(&self, id: &[u8; 32], key: &[u8; 32]) -> Result<(), VaultError> {
        let mut keys = self.keys.lock().expect("memory key map");
        if keys.contains_key(id) {
            return Err(VaultError::UnsafeStorage);
        }
        keys.insert(*id, *key);
        Ok(())
    }

    fn load(&self, id: &[u8; 32]) -> Result<Zeroizing<[u8; 32]>, VaultError> {
        self.keys
            .lock()
            .expect("memory key map")
            .get(id)
            .copied()
            .map(Zeroizing::new)
            .ok_or(VaultError::Corrupt)
    }

    fn load_optional(&self, id: &[u8; 32]) -> Result<Option<Zeroizing<[u8; 32]>>, VaultError> {
        Ok(self
            .keys
            .lock()
            .expect("memory key map")
            .get(id)
            .copied()
            .map(Zeroizing::new))
    }

    fn delete_if_matches(
        &self,
        id: &[u8; 32],
        expected: &[u8; 32],
    ) -> Result<(), VaultError> {
        let mut keys = self.keys.lock().expect("memory key map");
        match keys.get(id) {
            Some(existing) if existing == expected => {
                keys.remove(id);
                Ok(())
            }
            Some(_) => Err(VaultError::Corrupt),
            None => Ok(()),
        }
    }
}

struct BlockingSystem {
    entered: Arc<Semaphore>,
    release: Arc<(Mutex<bool>, Condvar)>,
}

impl BlockingSystem {
    fn new() -> Self {
        Self {
            entered: Arc::new(Semaphore::new(0)),
            release: Arc::new((Mutex::new(false), Condvar::new())),
        }
    }

    fn release(&self) {
        let (released, signal) = &*self.release;
        *released.lock().expect("release lock") = true;
        signal.notify_all();
    }
}

impl SystemStore for BlockingSystem {
    fn available(&self) -> Result<bool, VaultError> {
        self.entered.add_permits(1);
        let (released, signal) = &*self.release;
        let mut released = released.lock().expect("release lock");
        while !*released {
            released = signal.wait(released).expect("wait for release");
        }
        Ok(false)
    }

    fn create(&self, _id: &[u8; 32], _key: &[u8; 32]) -> Result<(), VaultError> {
        Err(VaultError::Unavailable)
    }

    fn load(&self, _id: &[u8; 32]) -> Result<Zeroizing<[u8; 32]>, VaultError> {
        Err(VaultError::Unavailable)
    }
}

struct BlockingReleaseGuard(Arc<(Mutex<bool>, Condvar)>);

impl Drop for BlockingReleaseGuard {
    fn drop(&mut self) {
        let (released, signal) = &*self.0;
        *released.lock().expect("release lock") = true;
        signal.notify_all();
    }
}
struct CapturedLogWriter(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for CapturedLogWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("diagnostic log").extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
