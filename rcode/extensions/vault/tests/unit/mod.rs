use async_trait::async_trait;
use crate::system::SystemStore;
use crate::VaultExtension;
use rcode_core::{
    CheckpointBackend, CheckpointParticipation, CoreError, CoreResult, EngineBuilder, Extension,
    InMemoryCheckpointBackend, QuiescePhase, Scope, ScopeFilter,
};
use rcode_protocol::{operation_message_kinds, topics, ActivityStatus};
use rcode_vault_contract::{Vault, VaultError};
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
        .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
        .build()
        .expect("build engine");
    let backend: Arc<dyn CheckpointBackend> = Arc::new(InMemoryCheckpointBackend::new());
    let root = engine.root_scope();
    root.register_service(backend).expect("register test checkpoint backend");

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
        .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
        .build()
        .expect("build engine");
    let backend: Arc<dyn CheckpointBackend> = Arc::new(InMemoryCheckpointBackend::new());
    let root = engine.root_scope();
    root.register_service(backend).expect("register test checkpoint backend");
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
    crate::warning::record_file_fallback(&state);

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


struct PostInitConsumer;

#[async_trait]
impl Extension for PostInitConsumer {
    fn name(&self) -> &str {
        "vault_post_init_consumer"
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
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
