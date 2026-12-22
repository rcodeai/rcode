//! Deterministic wrapper lifecycle tests against the real file backend (`CSP-ACC-02`,
//! `CSP-ACC-13`, `CSP-ACC-15`).
//!
//! Every test uses a unique `tempfile::TempDir`, an absolute configured checkpoint root, and
//! no process-environment or current-directory mutation (`CSP-ACC-10`, `CTR-INV-07`).

use async_trait::async_trait;
use rcode_checkpoint_support::{
    create_extension, CheckpointNamespace, CheckpointSupport, FileCheckpointBackend,
};
use rcode_core::{
    BoxFuture, CheckpointBackend, CheckpointData, CheckpointParticipant, CheckpointParticipation,
    ConfigDiagnostic, ConfigDocument, ConfigStore, ConfigValidationPayload, CoreError, CoreResult,
    EngineBuilder, Extension, HookOutcome, InMemoryCheckpointBackend, ParticipantSnapshot,
    PreparedRestore, Scope, HOOK_CONFIG_VALIDATE, CHECKPOINT_FORMAT_VERSION,
};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const NAMESPACE: &str = "lifecycle";

fn checkpoint_document(root: &Path) -> ConfigDocument {
    let mut document = ConfigDocument::new();
    document.insert(
        "checkpoint".to_string(),
        serde_json::json!({ "directory": root.to_string_lossy().into_owned() }),
    );
    document
}

fn builder(document: ConfigDocument) -> EngineBuilder {
    EngineBuilder::new()
        .with_initial_config(document)
        .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
        .with_checkpoint_preparation_timeout(Duration::from_secs(5))
        .with_shutdown_timeout(Duration::from_secs(5))
}

fn support(namespace: &str) -> CheckpointSupport {
    CheckpointSupport::new(CheckpointNamespace::new(namespace).unwrap()).unwrap()
}

fn namespace(value: &str) -> CheckpointNamespace {
    CheckpointNamespace::new(value).unwrap()
}

/// Commits one real generation outside an engine, then releases the namespace lock.
async fn seed_generation(
    root: &Path,
    namespace_name: &str,
    participant_id: &str,
    payload: &[u8],
) -> u64 {
    let backend = FileCheckpointBackend::open_default(
        namespace(namespace_name),
        ConfigStore::new(checkpoint_document(root)),
    )
    .await
    .unwrap();
    let staging = backend
        .stage(
            CheckpointData {
                format_version: CHECKPOINT_FORMAT_VERSION,
                generation: 0,
                participants: vec![ParticipantSnapshot {
                    participant_id: participant_id.to_string(),
                    schema_version: 7,
                    payload: payload.to_vec(),
                }],
            },
            &[participant_id.to_string()],
            None,
        )
        .await
        .unwrap();
    let generation = staging.commit().await.unwrap();
    backend.release_lock().await.unwrap();
    generation
}

struct ProbeParticipant {
    log: Arc<Mutex<Vec<String>>>,
}

#[async_trait]
impl CheckpointParticipant for ProbeParticipant {
    fn schema_version(&self) -> u32 {
        7
    }

    async fn capture(&self, _scope: &Scope) -> CoreResult<Vec<u8>> {
        self.log.lock().unwrap().push("capture".to_string());
        Ok(b"captured".to_vec())
    }

    async fn prepare_restore(
        &self,
        scope: &Scope,
        schema_version: u32,
        payload: &[u8],
    ) -> CoreResult<PreparedRestore> {
        assert!(
            scope.require_service::<dyn CheckpointBackend>().is_ok(),
            "the checkpoint backend must be available before restore"
        );
        self.log.lock().unwrap().push(format!(
            "prepare_restore:{schema_version}:{}",
            String::from_utf8_lossy(payload)
        ));
        Ok(Box::new(()))
    }

    async fn apply_restore(&self, _scope: &Scope, _prepared: PreparedRestore) -> CoreResult<()> {
        self.log.lock().unwrap().push("apply_restore".to_string());
        Ok(())
    }
}

struct ProbeExtension {
    name: &'static str,
    log: Arc<Mutex<Vec<String>>>,
    participant: Option<Arc<ProbeParticipant>>,
    fail_post_init: bool,
}

impl ProbeExtension {
    fn stateless(name: &'static str, log: &Arc<Mutex<Vec<String>>>) -> Self {
        Self {
            name,
            log: Arc::clone(log),
            participant: None,
            fail_post_init: false,
        }
    }

    fn participant(
        name: &'static str,
        log: &Arc<Mutex<Vec<String>>>,
    ) -> (Self, Arc<ProbeParticipant>) {
        let participant = Arc::new(ProbeParticipant { log: Arc::clone(log) });
        (
            Self {
                name,
                log: Arc::clone(log),
                participant: Some(Arc::clone(&participant)),
                fail_post_init: false,
            },
            participant,
        )
    }

    fn failing_post_init(name: &'static str, log: &Arc<Mutex<Vec<String>>>) -> Self {
        Self {
            name,
            log: Arc::clone(log),
            participant: None,
            fail_post_init: true,
        }
    }
}

#[async_trait]
impl Extension for ProbeExtension {
    fn name(&self) -> &str {
        self.name
    }
    fn after(&self) -> &[&str] {
        &["checkpoint_support"]
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        match &self.participant {
            Some(participant) => {
                let participant: Arc<dyn CheckpointParticipant> = participant.clone();
                CheckpointParticipation::Participant(participant)
            }
            None => CheckpointParticipation::Stateless,
        }
    }

    async fn post_init(&self, _scope: &Scope) -> CoreResult<()> {
        self.log.lock().unwrap().push(format!("post_init:{}", self.name));
        if self.fail_post_init {
            Err(CoreError::Config("forced post-init failure".to_string()))
        } else {
            Ok(())
        }
    }
}

/// Registers a backend before `CheckpointSupport` so activation fails during `post_init` (`CSP-API-01`).
struct PreRegisteredBackend {
    registered: Arc<AtomicBool>,
}

#[async_trait]
impl Extension for PreRegisteredBackend {
    fn name(&self) -> &str {
        "pre_registered_backend"
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        scope.register_service::<dyn CheckpointBackend>(Arc::new(
            InMemoryCheckpointBackend::new(),
        ))?;
        self.registered.store(true, Ordering::SeqCst);
        Ok(())
    }
}

/// Confirms checkpoint activation waits until after every extension's `init`.
struct InitActivationProbe;

#[async_trait]
impl Extension for InitActivationProbe {
    fn name(&self) -> &str {
        "init_activation_probe"
    }

    fn after(&self) -> &[&str] {
        &["checkpoint_support"]
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        if scope.require_service::<dyn CheckpointBackend>().is_ok() {
            return Err(CoreError::Config(
                "checkpoint backend service registered during init".to_string(),
            ));
        }
        Ok(())
    }
}

struct StartupValidationRejector;

fn reject_startup_validation<'a>(
    _scope: &'a Scope,
    payload: &'a mut ConfigValidationPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.rejection_reason = Some(ConfigDiagnostic::new(
            "startup_validation_rejector",
            "config",
            "rejected",
            "startup rejected for test",
        ));
        Ok(HookOutcome::ShortCircuit)
    })
}

#[async_trait]
impl Extension for StartupValidationRejector {
    fn name(&self) -> &str {
        "startup_validation_rejector"
    }

    fn after(&self) -> &[&str] {
        &["checkpoint_support"]
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        scope.hooks().register(&HOOK_CONFIG_VALIDATE, 1, reject_startup_validation)
    }
}

#[test]
fn extension_identity_and_participation_follow_the_contract() {
    assert!(CheckpointNamespace::new("bad/name").is_err());
    assert_eq!(namespace(NAMESPACE).as_str(), NAMESPACE);

    let support = support(NAMESPACE);
    assert_eq!(support.name(), "checkpoint_support");
    assert!(support.depends_on().is_empty());
    assert_eq!(support.after().len(), 1);
    assert_eq!(support.after()[0], "config_loader");
    assert!(matches!(
        support.checkpoint_participation(),
        CheckpointParticipation::Stateless
    ));
}

#[tokio::test]
async fn discovered_extension_requires_namespace_service_before_checkpoint_io() {
    let temp = tempfile::tempdir().unwrap();
    let checkpoint_root = temp.path().join("checkpoints");
    let engine = builder(checkpoint_document(&checkpoint_root))
        .register_arc(create_extension().unwrap())
        .unwrap()
        .build()
        .unwrap();

    let error = engine.init().await.expect_err("namespace service is required");
    assert!(matches!(error, CoreError::ServiceMissing(_)));
    assert!(!checkpoint_root.exists());
}

#[tokio::test]
async fn discovered_extension_uses_the_injected_namespace() {
    let temp = tempfile::tempdir().unwrap();
    let checkpoint_root = temp.path().join("checkpoints");
    let engine = builder(checkpoint_document(&checkpoint_root))
        .register_arc(create_extension().unwrap())
        .unwrap()
        .build()
        .unwrap();
    engine
        .root_scope()
        .register_service(Arc::new(namespace("selected")))
        .unwrap();

    engine.init().await.unwrap();
    assert!(checkpoint_root.join("selected").is_dir());
    assert_eq!(std::fs::read_dir(&checkpoint_root).unwrap().count(), 1);
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn post_init_activates_backend_and_restores_the_newest_generation_after_global_post_init() {
    let temp = tempfile::tempdir().unwrap();
    let document = checkpoint_document(temp.path());
    assert_eq!(
        seed_generation(temp.path(), NAMESPACE, "probe", b"older-payload").await,
        1
    );
    assert_eq!(
        seed_generation(temp.path(), NAMESPACE, "probe", b"newest-payload").await,
        2
    );

    let log = Arc::new(Mutex::new(Vec::<String>::new()));
    let (probe, participant) = ProbeExtension::participant("probe", &log);
    let tail = ProbeExtension::stateless("tail", &log);
    let engine = builder(document.clone())
        .register(support(NAMESPACE))
        .unwrap()
        .register(InitActivationProbe)
        .unwrap()
        .register(probe)
        .unwrap()
        .register(tail)
        .unwrap()
        .build()
        .unwrap();

    engine.init().await.unwrap();
    assert!(
        temp.path().join(NAMESPACE).is_dir(),
        "post_init must create the checkpoint namespace"
    );
    assert!(
        engine
            .root_scope()
            .require_service::<dyn CheckpointBackend>()
            .is_ok(),
        "post_init must register the singular backend service"
    );
    assert_eq!(
        log.lock().unwrap().clone(),
        vec![
            "post_init:probe".to_string(),
            "post_init:tail".to_string(),
            "prepare_restore:7:newest-payload".to_string(),
            "apply_restore".to_string(),
        ],
        "restore runs after every post_init and applies the newest committed generation"
    );
    assert_eq!(participant.schema_version(), 7);

    engine.shutdown().await.unwrap();
    // Shutdown awaited `release_lock`: a fresh backend immediately reacquires the namespace.
    let reopened = FileCheckpointBackend::open_default(
        namespace(NAMESPACE),
        ConfigStore::new(document),
    )
    .await
    .unwrap();
    let latest = reopened.load_latest().await.unwrap().expect("seeded generation");
    assert_eq!(latest.generation, 2);
    reopened.release_lock().await.unwrap();
}

#[tokio::test]
async fn post_init_fails_before_service_registration_when_the_namespace_lock_is_held() {
    let temp = tempfile::tempdir().unwrap();
    let document = checkpoint_document(temp.path());
    let holder = FileCheckpointBackend::open_default(
        namespace(NAMESPACE),
        ConfigStore::new(document.clone()),
    )
    .await
    .unwrap();

    let engine = builder(document.clone())
        .register(support(NAMESPACE))
        .unwrap()
        .build()
        .unwrap();
    let error = match engine.init().await {
        Ok(()) => panic!("lock contention must fail startup"),
        Err(error) => error,
    };
    assert!(matches!(&error, CoreError::Checkpoint(_)), "unexpected error: {error}");
    assert!(
        matches!(
            engine.root_scope().require_service::<dyn CheckpointBackend>(),
            Err(CoreError::ServiceMissing(_))
        ),
        "the backend service must not be registered when lock acquisition fails"
    );

    holder.release_lock().await.unwrap();
    let retry = builder(document)
        .register(support(NAMESPACE))
        .unwrap()
        .build()
        .unwrap();
    retry.init().await.unwrap();
    retry.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_second_root_backend_is_a_composition_error_and_the_new_lock_is_released() {
    let temp = tempfile::tempdir().unwrap();
    let document = checkpoint_document(temp.path());
    let registered = Arc::new(AtomicBool::new(false));
    let engine = builder(document.clone())
        .register(PreRegisteredBackend { registered: Arc::clone(&registered) })
        .unwrap()
        .register(support(NAMESPACE))
        .unwrap()
        .build()
        .unwrap();

    let error = match engine.init().await {
        Ok(()) => panic!("a second root backend must fail startup"),
        Err(error) => error,
    };
    assert!(registered.load(Ordering::SeqCst));
    assert!(matches!(&error, CoreError::DuplicateService(_)), "unexpected error: {error}");

    // The failed registration released the namespace lock before propagating the error.
    let reopened = FileCheckpointBackend::open_default(
        namespace(NAMESPACE),
        ConfigStore::new(document),
    )
    .await
    .unwrap();
    reopened.release_lock().await.unwrap();
}

#[tokio::test]
async fn post_init_failure_rolls_back_and_awaits_the_namespace_release() {
    let temp = tempfile::tempdir().unwrap();
    let document = checkpoint_document(temp.path());
    let log = Arc::new(Mutex::new(Vec::<String>::new()));
    let engine = builder(document.clone())
        .register(support(NAMESPACE))
        .unwrap()
        .register(ProbeExtension::failing_post_init("failing", &log))
        .unwrap()
        .build()
        .unwrap();

    let error = match engine.init().await {
        Ok(()) => panic!("post-init failure must fail startup"),
        Err(error) => error,
    };
    assert!(matches!(&error, CoreError::Config(_)), "unexpected error: {error}");
    assert!(log
        .lock()
        .unwrap()
        .iter()
        .any(|entry| entry == "post_init:failing"));

    // Reverse-shutdown rollback awaited `CheckpointSupport::shutdown` -> `release_lock`.
    let reopened = FileCheckpointBackend::open_default(
        namespace(NAMESPACE),
        ConfigStore::new(document),
    )
    .await
    .unwrap();
    reopened.release_lock().await.unwrap();
}

#[tokio::test]
async fn run_exits_on_cancellation_and_shutdown_releases_the_namespace_lock() {
    let temp = tempfile::tempdir().unwrap();
    let document = checkpoint_document(temp.path());
    let engine = builder(document.clone())
        .register(support(NAMESPACE))
        .unwrap()
        .build()
        .unwrap();
    engine.init().await.unwrap();

    let root = engine.root_scope();
    tokio::spawn(async move { root.request_shutdown() });
    engine.run().await.unwrap();
    engine.shutdown().await.unwrap();

    let reopened = FileCheckpointBackend::open_default(
        namespace(NAMESPACE),
        ConfigStore::new(document),
    )
    .await
    .unwrap();
    let latest = reopened.load_latest().await.unwrap().expect("graceful generation");
    assert_eq!(latest.generation, 1);
    assert!(latest.participants.is_empty());
    reopened.release_lock().await.unwrap();
}

#[tokio::test]
async fn validation_failure_does_not_create_or_register_the_checkpoint_backend() {
    let temp = tempfile::tempdir().unwrap();
    let namespace_directory = temp.path().join(NAMESPACE);
    let engine = builder(checkpoint_document(temp.path()))
        .register(support(NAMESPACE))
        .unwrap()
        .register(StartupValidationRejector)
        .unwrap()
        .build()
        .unwrap();

    let error = match engine.init().await {
        Ok(()) => panic!("startup validation rejection must fail startup"),
        Err(error) => error,
    };
    let CoreError::ConfigReloadRejected { reason } = error else {
        panic!("startup validation rejection must fail with ConfigReloadRejected");
    };
    assert_eq!(
        reason,
        ConfigDiagnostic::new(
            "startup_validation_rejector",
            "config",
            "rejected",
            "startup rejected for test",
        )
    );
    assert!(
        !namespace_directory.exists(),
        "validation failure must not create checkpoint files or acquire its lock"
    );
    assert!(matches!(
        engine.root_scope().require_service::<dyn CheckpointBackend>(),
        Err(CoreError::ServiceMissing(_))
    ));
}
