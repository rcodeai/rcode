//! Deterministic, isolated tests for both storage backends (`STR-ACC-01..22`, `CTR-INV-07`).
//!
//! Every test builds its own `Scope::new_root(...)` (never a `std::env` / CWD mutation) and the
//! JSONL tests own a unique `tempfile::TempDir`. The default-layout tests inject a workspace
//! storage service and never consult the real home directory. Concurrency
//! is synchronized with a `Barrier` or a per-instance transaction/listing gate, and hot-reload
//! tests observe the
//! store's settings watch channel, never sleeps. Lease tests use poll-once futures plus
//! (where a multi-step operation must complete) a bounded safety timeout, never a
//! synchronization sleep.
//!
//! Spec: STR-ACC-01..22

use super::*;
#[path = "ws02_fixture.rs"]
mod ws02_fixture;

use ws02_fixture::WorkspaceFixture;
use rcode_protocol::WorkspaceStorage;
use rcode_config_contract::{
    ApplyTiming, AuxiliaryInput, AuxiliaryRole, BindingGraph, BindingRegistry, Disclosure,
    EvidenceSet, FieldSourceEvidence, InputSyntax, PendingObservation, PersistenceSensitivity,
    PresentationBatch, PresentationEvidence, PresentationInput, PresentationMetadata,
    PresentationRequest, PresentationView, SourceFlags,
};
use crate::home::HomeReader;
use crate::jsonl::{
    write_interrupted_named_admission_for_test, JsonlSessionStore, ListingGate, TransactionGate,
};
use crate::memory::MemorySessionStore;
use crate::locks::shared_session_gate;
use crate::runtime::{HotSettings, StoreRuntime};
use rcode_core::{
    ConfigDiagnostic, ConfigDocument, ConfigPath, ConfigReloadStatus,
    ConfigResolutionContext, ConfigSourceAuthority, ConfigValidationPayload, CoreError, CoreResult,
    EventEnvelope, EventReceiver, Extension, HookOutcome, Scope, ScopeFilter,
    HOOK_CONFIG_VALIDATE, TOPIC_CONFIG_RELOADED, TOPIC_CONFIG_RESTART_REQUIRED,
};
use rcode_protocol::{
    agent_history_binding_bytes, project_turn_status_value, session_metadata_keys,
    AgentArtifactSnapshot, AgentId, AgentHistoryBinding, AgentLaunchKind, AgentMailboxSnapshot,
    AgentModelSettings, AgentRecovery, AgentRecoveryCeiling, AgentRecoveryPhase,
    AgentRecoverySettings, AgentRetryBlockReason, AgentRetryState, ArtifactEntry,
    ChildConversation, ContextMode, DataRoot, DialogMessage, FiniteTemperature, ModelFieldPatch,
    ModelSpec,
    NativeContinuationDialect, PrivateToolResult, ProviderContinuation, Role,
    SessionId, SessionMeta, SessionModelConfig, SessionModelPatch, SessionSettingsInitializer,
    SessionStore, StoreDeleteOutcome, ThinkingDisplay, TokenMeasurements, ToolCallRequest,
    ToolCallResult, TurnCompletionStatus,
    TurnDisplayAnchor, TurnDisplayAnchorKind, TurnId, TurnInterval, TurnMetricsRecord,
    TurnMetricsSummary, TurnMetricsTotals, TurnStreamOutputMetrics, WorkspaceCeiling,
    AGENT_RECOVERY_VERSION,
    PROVIDER_CONTINUATION_KEY, THINKING_DISPLAY_KEY, TOOL_PRESENTATION_KEY,
    TOOL_RESULT_IS_ERROR_KEY, TOOL_RESULT_OUTCOME_KEY, TOOL_RESULT_OUTCOME_UNKNOWN,
};
use sha2::{Digest, Sha256};
use rcode_protocol::prompt_cache::{
    PromptCacheBinding, PromptCacheStrategy, SessionPromptCache, MAX_PROMPT_CACHE_BYTES,
};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

struct Harness {
    scope: Scope,
    authority: ConfigSourceAuthority,
    extension: Arc<SessionStoreExtension>,
    store: Arc<dyn SessionStore>,
}

fn memory_config() -> SessionStoreConfig {
    SessionStoreConfig {
        backend: StoreBackend::Memory,
        data_dir: None,
        fsync_on_append: false,
    }
}

fn jsonl_config(data_dir: &Path) -> SessionStoreConfig {
    SessionStoreConfig {
        backend: StoreBackend::Jsonl,
        data_dir: Some(data_dir.to_path_buf()),
        fsync_on_append: false,
    }
}

/// JSONL configuration with the omitted `data_dir` (workspace-backed default layout).
fn home_jsonl_config() -> SessionStoreConfig {
    SessionStoreConfig {
        backend: StoreBackend::Jsonl,
        data_dir: None,
        fsync_on_append: false,
    }
}

fn document(config: &SessionStoreConfig) -> ConfigDocument {
    let mut document = ConfigDocument::new();
    document.insert(
        CONFIG_NAMESPACE.to_string(),
        serde_json::to_value(config).expect("serialize session_store config"),
    );
    document
}

fn raw_document(section: Value) -> ConfigDocument {
    let mut document = ConfigDocument::new();
    document.insert(CONFIG_NAMESPACE.to_string(), section);
    document
}

fn restart_paths() -> Vec<ConfigPath> {
    vec![
        ConfigPath::new([CONFIG_NAMESPACE, "backend"]).expect("valid backend path"),
        ConfigPath::new([CONFIG_NAMESPACE, "data_dir"]).expect("valid data_dir path"),
    ]
}

fn data_dir_path() -> ConfigPath {
    ConfigPath::new([CONFIG_NAMESPACE, "data_dir"]).expect("valid data_dir path")
}

fn home_reader(home: impl Into<PathBuf>) -> HomeReader {
    let home = home.into();
    Arc::new(move || Some(home.clone()))
}

fn missing_home_reader() -> HomeReader {
    Arc::new(|| None)
}

async fn setup(config: SessionStoreConfig) -> Harness {
    setup_document(document(&config)).await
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

async fn start_extension(extension: &SessionStoreExtension, scope: &Scope) -> CoreResult<()> {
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

async fn setup_document(initial: ConfigDocument) -> Harness {
    let (scope, authority) = Scope::new_root_with_config_source(initial);
    let extension = Arc::new(SessionStoreExtension::new());
    start_extension(&extension, &scope).await.expect("extension startup");
    let store = scope
        .require_service::<dyn SessionStore>()
        .expect("SessionStore service registered");
    Harness { scope, authority, extension, store }
}

async fn setup_with_home(config: SessionStoreConfig, home: HomeReader) -> Harness {
    let (scope, authority) = Scope::new_root_with_config_source(document(&config));
    let extension = Arc::new(SessionStoreExtension::with_home_reader(home));
    start_extension(&extension, &scope).await.expect("extension startup");
    let store = scope
        .require_service::<dyn SessionStore>()
        .expect("SessionStore service registered");
    Harness { scope, authority, extension, store }
}
async fn ws02_setup(workspace: Arc<dyn WorkspaceStorage>, home: HomeReader) -> Harness {
    let (scope, authority) = Scope::new_root_with_config_source(document(&home_jsonl_config()));
    scope.register_service::<dyn WorkspaceStorage>(workspace).expect("workspace service");
    let extension = Arc::new(SessionStoreExtension::with_home_reader(home));
    start_extension(&extension, &scope).await.expect("extension startup");
    let store = scope.require_service::<dyn SessionStore>().expect("session store");
    Harness { scope, authority, extension, store }
}


async fn setup_with_data_root_inputs(
    config: SessionStoreConfig,
    home: HomeReader,
    registered_data_root: Option<DataRoot>,
) -> Harness {
    let (scope, authority) = Scope::new_root_with_config_source(document(&config));
    if let Some(root) = registered_data_root {
        scope
            .register_service(Arc::new(root))
            .expect("DataRoot service registered");
    }
    let extension = Arc::new(SessionStoreExtension::with_home_reader(home));
    start_extension(&extension, &scope).await.expect("extension startup");
    let store = scope
        .require_service::<dyn SessionStore>()
        .expect("SessionStore service registered");
    Harness { scope, authority, extension, store }
}

fn make_presentation_batch(
    scope: &Scope,
    graph: &BindingGraph,
    metadata: PresentationMetadata,
    include_source: bool,
) -> PresentationBatch {
    let snapshot = scope.config();
    let field_sources = if include_source {
        metadata
            .field_closure()
            .iter()
            .map(|field| FieldSourceEvidence {
                path: *field.path(),
                source: SourceFlags {
                    file: true,
                    ..SourceFlags::default()
                },
            })
            .collect()
    } else {
        Vec::new()
    };
    let evidence = EvidenceSet::new(
        field_sources,
        Some(PendingObservation::from_core_admission(
            Arc::clone(&snapshot),
            scope.config_store().pending_restart_paths(),
        )),
    );
    let input = PresentationInput::from_selected_view(
        PresentationView::Effective,
        Arc::clone(&snapshot),
        PresentationEvidence::from_exact_view(Arc::clone(&snapshot), evidence),
    );
    let request = PresentationRequest {
        view: PresentationView::Effective,
        metadata,
    };
    PresentationBatch::new(vec![(request, input)], graph.clone())
        .expect("valid presentation batch")
}

fn spawn_run(
    extension: &Arc<SessionStoreExtension>,
    scope: &Scope,
) -> tokio::task::JoinHandle<CoreResult<()>> {
    let extension = Arc::clone(extension);
    let scope = scope.clone();
    tokio::spawn(async move { extension.run(scope).await })
}

async fn wait_for_settings(
    mut settings: tokio::sync::watch::Receiver<HotSettings>,
    fsync: bool,
) {
    loop {
        let applied = {
            let hot = settings.borrow();
            hot.fsync_on_append == fsync
        };
        if applied {
            return;
        }
        settings.changed().await.expect("session_store settings watch closed");
    }
}

/// Polls an observer receiver exactly once: a queued event wins over the immediately-ready
/// fallback, so absent events are detected without sleeps or timeouts.
async fn try_recv<T: Send + Sync + 'static>(
    receiver: &mut EventReceiver<T>,
) -> Option<EventEnvelope<T>> {
    tokio::select! {
        biased;
        event = receiver.recv() => event,
        _ = std::future::ready(()) => None,
    }
}

fn json_map(entries: &[(&str, Value)]) -> Map<String, Value> {
    entries.iter().map(|(key, value)| ((*key).to_string(), value.clone())).collect()
}

fn rich_meta(session_id: &SessionId, created_at_ms: u64) -> SessionMeta {
    SessionMeta {
        session_id: session_id.clone(),
        title: Some(format!("session {}", session_id.0)),
        created_at_ms,
        directory: None,
        tags: vec!["alpha".to_string(), "beta".to_string()],
        metadata: BTreeMap::from([
            ("owner".to_string(), "tester".to_string()),
            ("nested:key".to_string(), "值".to_string()),
        ]),
        extra: json_map(&[("custom", json!({"count": [1, 2, 3], "flag": true}))]),
    }
}

fn session_settings(meta: &SessionMeta) -> &Map<String, Value> {
    meta.extra
        .get(session_metadata_keys::SESSION_SETTINGS)
        .and_then(Value::as_object)
        .expect("session settings must be a JSON object")
}

struct RecordingSettingsInitializer<F> {
    calls: Arc<AtomicUsize>,
    apply: F,
}

impl<F> SessionSettingsInitializer for RecordingSettingsInitializer<F>
where
    F: Fn(&mut SessionMeta) -> CoreResult<()> + Send + Sync,
{
    fn initialize(&self, meta: &mut SessionMeta) -> CoreResult<()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        (self.apply)(meta)
    }
}

fn settings_initializer<F>(
    calls: &Arc<AtomicUsize>,
    apply: F,
) -> RecordingSettingsInitializer<F>
where
    F: Fn(&mut SessionMeta) -> CoreResult<()> + Send + Sync,
{
    RecordingSettingsInitializer { calls: Arc::clone(calls), apply }
}

struct ConcurrentSettingsInitializer {
    calls: Arc<AtomicUsize>,
    provider: &'static str,
    unique_key: &'static str,
    other_key: &'static str,
    saw_other: Arc<AtomicBool>,
}

impl SessionSettingsInitializer for ConcurrentSettingsInitializer {
    fn initialize(&self, meta: &mut SessionMeta) -> CoreResult<()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let mut settings = meta
            .extra
            .get(session_metadata_keys::SESSION_SETTINGS)
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        if settings.contains_key(self.other_key) {
            self.saw_other.store(true, Ordering::SeqCst);
        }
        // Deliberately writes full captured defaults; the store must keep concurrent winners.
        settings.insert(
            "agent_runtime.default_provider".to_string(),
            json!(self.provider),
        );
        settings.insert(self.unique_key.to_string(), json!(self.provider));
        meta.extra.insert(
            session_metadata_keys::SESSION_SETTINGS.to_string(),
            Value::Object(settings),
        );
        meta.metadata.insert(
            session_metadata_keys::MODEL.to_string(),
            format!("{}/primary:default", self.provider),
        );
        meta.metadata.insert(
            session_metadata_keys::MODEL_FALLBACKS.to_string(),
            String::new(),
        );
        Ok(())
    }
}

async fn exercise_initialize_session_settings_contract(
    store: &dyn SessionStore,
    session: SessionId,
    existing_metadata_path: Option<&Path>,
) {
    let initial = rich_meta(&session, 910);
    store
        .create_session(initial.clone())
        .await
        .expect("create settings session");

    let calls = Arc::new(AtomicUsize::new(0));
    let candidate_initial = initial.clone();
    let first = settings_initializer(&calls, move |meta| {
        assert_eq!(
            &*meta, &candidate_initial,
            "initializer receives the latest metadata clone"
        );
        // Unrelated candidate mutations must never be committed.
        meta.title = Some("mutated title".to_string());
        meta.tags.push("mutated".to_string());
        meta.metadata.insert("owner".to_string(), "mutated".to_string());
        meta.extra.insert("custom".to_string(), json!({"mutated": true}));
        meta.extra.insert("unrelated_extra".to_string(), json!("ignored"));
        let mut settings = Map::new();
        settings.insert(
            "agent_runtime.default_provider".to_string(),
            json!("captured-provider"),
        );
        settings.insert(
            "agent_runtime.default_thinking_level".to_string(),
            json!("high"),
        );
        settings.insert("tool_runtime.edit_mode".to_string(), json!("sloppy"));
        settings.insert(
            "unknown.encoded%2Epath".to_string(),
            json!({"nested": [1, 2]}),
        );
        meta.extra.insert(
            session_metadata_keys::SESSION_SETTINGS.to_string(),
            Value::Object(settings),
        );
        meta.metadata.insert(
            session_metadata_keys::MODEL.to_string(),
            "captured/primary:high".to_string(),
        );
        meta.metadata.insert(
            session_metadata_keys::MODEL_FALLBACKS.to_string(),
            String::new(),
        );
        Ok(())
    });
    let first_outcome = store
        .initialize_session_settings(&session, &first)
        .await
        .expect("initialize missing settings and models");
    assert!(first_outcome.changed);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let initialized = first_outcome.meta;
    assert_eq!(initialized.title, initial.title);
    assert_eq!(initialized.tags, initial.tags);
    assert_eq!(
        initialized.metadata.get("owner").map(String::as_str),
        Some("tester")
    );
    assert_eq!(
        initialized.metadata.get("nested:key").map(String::as_str),
        Some("值")
    );
    assert_eq!(initialized.extra.get("custom"), initial.extra.get("custom"));
    assert_eq!(initialized.extra.get("unrelated_extra"), None);
    assert_eq!(
        initialized
            .metadata
            .get(session_metadata_keys::MODEL)
            .map(String::as_str),
        Some("captured/primary:high")
    );
    assert_eq!(
        initialized
            .metadata
            .get(session_metadata_keys::MODEL_FALLBACKS)
            .map(String::as_str),
        Some("")
    );
    let settings = session_settings(&initialized);
    assert_eq!(
        settings.get("agent_runtime.default_provider"),
        Some(&json!("captured-provider"))
    );
    assert_eq!(
        settings.get("agent_runtime.default_thinking_level"),
        Some(&json!("high"))
    );
    assert_eq!(settings.get("tool_runtime.edit_mode"), Some(&json!("sloppy")));
    assert_eq!(
        settings.get("unknown.encoded%2Epath"),
        Some(&json!({"nested": [1, 2]}))
    );
    assert_eq!(
        store.load_session(&session).await.expect("reload initialized session"),
        initialized
    );

    let existing_session = SessionId::new(format!("{}-existing", session.0));
    let mut existing_meta = rich_meta(&existing_session, 911);
    existing_meta.metadata.insert(
        session_metadata_keys::MODEL.to_string(),
        "kept/primary:xhigh".to_string(),
    );
    existing_meta
        .metadata
        .insert(session_metadata_keys::MODEL_FALLBACKS.to_string(), String::new());
    let mut existing_settings = Map::new();
    existing_settings.insert(
        "agent_runtime.default_provider".to_string(),
        json!("kept-provider"),
    );
    existing_settings.insert("agent_runtime.default_model".to_string(), json!(""));
    existing_settings.insert("tool_runtime.edit_rules".to_string(), json!([]));
    existing_settings.insert("unknown.path".to_string(), Value::Null);
    existing_settings.insert("unknown.empty".to_string(), json!(""));
    existing_meta.extra.insert(
        session_metadata_keys::SESSION_SETTINGS.to_string(),
        Value::Object(existing_settings),
    );
    store
        .create_session(existing_meta.clone())
        .await
        .expect("create existing settings session");
    let overwrite_calls = Arc::new(AtomicUsize::new(0));
    let overwrite = settings_initializer(&overwrite_calls, |meta| {
        let settings = meta
            .extra
            .get_mut(session_metadata_keys::SESSION_SETTINGS)
            .and_then(Value::as_object_mut)
            .expect("candidate carries latest settings");
        settings.insert(
            "agent_runtime.default_provider".to_string(),
            json!("overwritten-provider"),
        );
        settings.insert(
            "agent_runtime.default_model".to_string(),
            json!("overwritten-model"),
        );
        settings.insert(
            "agent_runtime.default_thinking_level".to_string(),
            json!("low"),
        );
        settings.insert("tool_runtime.edit_rules".to_string(), json!(["overwritten"]));
        settings.remove("unknown.path");
        settings.remove("unknown.empty");
        meta.metadata.insert(
            session_metadata_keys::MODEL.to_string(),
            "overwritten/model:low".to_string(),
        );
        meta.metadata.insert(
            session_metadata_keys::MODEL_FALLBACKS.to_string(),
            "overwritten/fallback:default".to_string(),
        );
        meta.metadata.insert("unrelated".to_string(), "ignored".to_string());
        Ok(())
    });
    let overwrite_outcome = store
        .initialize_session_settings(&existing_session, &overwrite)
        .await
        .expect("initialize existing settings session");
    assert!(overwrite_outcome.changed);
    let mut expected = existing_meta.clone();
    expected
        .extra
        .get_mut(session_metadata_keys::SESSION_SETTINGS)
        .and_then(Value::as_object_mut)
        .expect("expected settings object")
        .insert(
            "agent_runtime.default_thinking_level".to_string(),
            json!("low"),
        );
    assert_eq!(overwrite_outcome.meta, expected);
    let merged = session_settings(&overwrite_outcome.meta);
    assert_eq!(
        merged.get("agent_runtime.default_provider"),
        Some(&json!("kept-provider"))
    );
    assert_eq!(
        merged.get("agent_runtime.default_model"),
        Some(&json!(""))
    );
    assert_eq!(
        merged.get("agent_runtime.default_thinking_level"),
        Some(&json!("low"))
    );
    assert_eq!(
        merged.get("tool_runtime.edit_rules"),
        Some(&json!([]))
    );
    assert_eq!(merged.get("unknown.path"), Some(&Value::Null));
    assert_eq!(merged.get("unknown.empty"), Some(&json!("")));
    assert_eq!(
        overwrite_outcome
            .meta
            .metadata
            .get(session_metadata_keys::MODEL)
            .map(String::as_str),
        Some("kept/primary:xhigh")
    );
    assert_eq!(
        overwrite_outcome
            .meta
            .metadata
            .get(session_metadata_keys::MODEL_FALLBACKS)
            .map(String::as_str),
        Some("")
    );
    assert_eq!(overwrite_outcome.meta.metadata.get("unrelated"), None);
    assert_eq!(
        store
            .load_session(&existing_session)
            .await
            .expect("reload overwrite session"),
        expected
    );

    let before_noop = existing_metadata_path
        .map(|path| std::fs::read(path).expect("read metadata before no-op"));
    let noop_calls = Arc::new(AtomicUsize::new(0));
    let noop = settings_initializer(&noop_calls, |meta| {
        meta.extra.remove(session_metadata_keys::SESSION_SETTINGS);
        meta.metadata.insert(
            session_metadata_keys::MODEL.to_string(),
            "noop/model:low".to_string(),
        );
        Ok(())
    });
    let noop_outcome = store
        .initialize_session_settings(&existing_session, &noop)
        .await
        .expect("no-op initialization succeeds");
    assert!(!noop_outcome.changed);
    assert_eq!(noop_outcome.meta, expected);
    assert_eq!(noop_calls.load(Ordering::SeqCst), 1);
    if let (Some(path), Some(before)) = (existing_metadata_path, before_noop) {
        assert_eq!(
            std::fs::read(path).expect("read metadata after no-op"),
            before,
            "no-op initialization leaves metadata bytes unchanged"
        );
    }

    let before_error = existing_metadata_path
        .map(|path| std::fs::read(path).expect("read metadata before error"));
    let error_calls = Arc::new(AtomicUsize::new(0));
    let failing = settings_initializer(&error_calls, |meta| {
        let settings = meta
            .extra
            .get_mut(session_metadata_keys::SESSION_SETTINGS)
            .and_then(Value::as_object_mut)
            .expect("candidate carries latest settings");
        settings.insert("agent_runtime.fallback_models".to_string(), json!([]));
        Err(CoreError::Config("initializer rejected".to_string()))
    });
    let error = store
        .initialize_session_settings(&existing_session, &failing)
        .await
        .expect_err("initializer error propagates");
    assert!(matches!(error, CoreError::Config(_)));
    assert_eq!(error_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        store
            .load_session(&existing_session)
            .await
            .expect("reload after failed initialization"),
        expected
    );
    if let (Some(path), Some(before)) = (existing_metadata_path, before_error) {
        assert_eq!(
            std::fs::read(path).expect("read metadata after error"),
            before,
            "failed initialization leaves metadata bytes unchanged"
        );
    }

    let invalid_candidate_session = SessionId::new(format!("{}-invalid-candidate", session.0));
    let invalid_candidate_meta = rich_meta(&invalid_candidate_session, 912);
    store
        .create_session(invalid_candidate_meta.clone())
        .await
        .expect("create invalid candidate session");
    let invalid_candidate_calls = Arc::new(AtomicUsize::new(0));
    let invalid_candidate = settings_initializer(&invalid_candidate_calls, |meta| {
        meta.metadata.insert(
            session_metadata_keys::MODEL.to_string(),
            "legacy/suffixless".to_string(),
        );
        Ok(())
    });
    let error = store
        .initialize_session_settings(&invalid_candidate_session, &invalid_candidate)
        .await
        .expect_err("invalid supplied model metadata rejects initialization");
    assert!(matches!(error, CoreError::External { .. }));
    assert_eq!(
        store
            .list_sessions()
            .await
            .expect("list after invalid candidate")
            .into_iter()
            .find(|meta| meta.session_id == invalid_candidate_session),
        Some(invalid_candidate_meta)
    );

    let malformed_session = SessionId::new(format!("{}-malformed-settings", session.0));
    let mut malformed_meta = rich_meta(&malformed_session, 913);
    malformed_meta.extra.insert(
        session_metadata_keys::SESSION_SETTINGS.to_string(),
        json!("not an object"),
    );
    store
        .create_session(malformed_meta.clone())
        .await
        .expect("create malformed settings session");
    let malformed_calls = Arc::new(AtomicUsize::new(0));
    let malformed_initializer = settings_initializer(&malformed_calls, |_| Ok(()));
    let error = store
        .initialize_session_settings(&malformed_session, &malformed_initializer)
        .await
        .expect_err("malformed reserved settings reject initialization");
    assert!(matches!(error, CoreError::External { .. }));
    assert_eq!(
        malformed_calls.load(Ordering::SeqCst),
        0,
        "invalid stored inputs reject before invoking the initializer"
    );
    assert_eq!(
        store
            .list_sessions()
            .await
            .expect("list after malformed settings")
            .into_iter()
            .find(|meta| meta.session_id == malformed_session),
        Some(malformed_meta)
    );

    let legacy_session = SessionId::new(format!("{}-legacy-model", session.0));
    let mut legacy_meta = rich_meta(&legacy_session, 914);
    legacy_meta.metadata.insert(
        session_metadata_keys::MODEL.to_string(),
        "legacy/suffixless".to_string(),
    );
    store
        .create_session(legacy_meta.clone())
        .await
        .expect("create legacy model session");
    let legacy_calls = Arc::new(AtomicUsize::new(0));
    let legacy_initializer = settings_initializer(&legacy_calls, |_| Ok(()));
    let error = store
        .initialize_session_settings(&legacy_session, &legacy_initializer)
        .await
        .expect_err("invalid stored model metadata rejects initialization");
    assert!(matches!(error, CoreError::External { .. }));
    assert_eq!(legacy_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        store
            .list_sessions()
            .await
            .expect("list after legacy model reject")
            .into_iter()
            .find(|meta| meta.session_id == legacy_session),
        Some(legacy_meta)
    );

    let missing = SessionId::new(format!("{}-missing", session.0));
    let missing_calls = Arc::new(AtomicUsize::new(0));
    let missing_initializer = settings_initializer(&missing_calls, |_| Ok(()));
    let error = store
        .initialize_session_settings(&missing, &missing_initializer)
        .await
        .expect_err("missing session rejects initialization");
    match error {
        CoreError::External { extension, .. } => assert_eq!(extension, "session_store"),
        other => panic!("expected CoreError::External, got {other:?}"),
    }
    assert_eq!(missing_calls.load(Ordering::SeqCst), 0);
    assert!(store
        .list_sessions()
        .await
        .expect("list after missing initialization")
        .iter()
        .all(|meta| meta.session_id != missing));
}

async fn exercise_concurrent_session_settings_initialization(
    store: &dyn SessionStore,
    session: SessionId,
) {
    let initial = rich_meta(&session, 920);
    store
        .create_session(initial.clone())
        .await
        .expect("create concurrent settings session");
    let calls = Arc::new(AtomicUsize::new(0));
    let saw_first_other = Arc::new(AtomicBool::new(false));
    let saw_second_other = Arc::new(AtomicBool::new(false));
    let first = ConcurrentSettingsInitializer {
        calls: Arc::clone(&calls),
        provider: "provider-a",
        unique_key: "tool_runtime.edit_mode",
        other_key: "session_store.fsync_on_append",
        saw_other: Arc::clone(&saw_first_other),
    };
    let second = ConcurrentSettingsInitializer {
        calls: Arc::clone(&calls),
        provider: "provider-b",
        unique_key: "session_store.fsync_on_append",
        other_key: "tool_runtime.edit_mode",
        saw_other: Arc::clone(&saw_second_other),
    };
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let first_barrier = Arc::clone(&barrier);
    let first_future = async {
        first_barrier.wait().await;
        store.initialize_session_settings(&session, &first).await
    };
    let second_barrier = Arc::clone(&barrier);
    let second_future = async {
        second_barrier.wait().await;
        store.initialize_session_settings(&session, &second).await
    };
    let (first_result, second_result) = tokio::join!(first_future, second_future);
    let first_outcome = first_result.expect("first concurrent initialization");
    let second_outcome = second_result.expect("second concurrent initialization");
    assert!(first_outcome.changed);
    assert!(second_outcome.changed);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_ne!(
        saw_first_other.load(Ordering::SeqCst),
        saw_second_other.load(Ordering::SeqCst),
        "exactly one concurrent initializer observes the other's committed settings under the lease"
    );
    let final_meta = store
        .load_session(&session)
        .await
        .expect("reload concurrent settings");
    assert_eq!(final_meta.title, initial.title);
    assert_eq!(
        final_meta.metadata.get("owner").map(String::as_str),
        Some("tester")
    );
    let settings = session_settings(&final_meta);
    let provider = settings
        .get("agent_runtime.default_provider")
        .and_then(Value::as_str)
        .expect("concurrent provider setting");
    assert!(matches!(provider, "provider-a" | "provider-b"));
    assert_eq!(
        settings.get("tool_runtime.edit_mode").and_then(Value::as_str),
        Some("provider-a")
    );
    assert_eq!(
        settings
            .get("session_store.fsync_on_append")
            .and_then(Value::as_str),
        Some("provider-b")
    );
    let expected_model = format!("{provider}/primary:default");
    assert_eq!(
        final_meta
            .metadata
            .get(session_metadata_keys::MODEL)
            .map(String::as_str),
        Some(expected_model.as_str()),
        "the winning provider and model stay paired"
    );
    assert_eq!(
        final_meta
            .metadata
            .get(session_metadata_keys::MODEL_FALLBACKS)
            .map(String::as_str),
        Some("")
    );
}

fn prompt_cache_record(binding: u64) -> SessionPromptCache {
    SessionPromptCache {
        version: 1,
        binding: PromptCacheBinding { version: 1, digest: format!("{binding:064x}") },
        strategy: PromptCacheStrategy::Implicit,
        usage: None,
    }
}

fn prompt_cache_record_with_usage(
    binding: u64,
    cache_read_input_tokens: u64,
) -> SessionPromptCache {
    SessionPromptCache {
        usage: Some(TokenMeasurements {
            cache_read_input_tokens: Some(cache_read_input_tokens),
            ..TokenMeasurements::default()
        }),
        ..prompt_cache_record(binding)
    }
}


fn turn_metrics_record(
    record_id: &str,
    parent_record_id: Option<&str>,
    agent_id: &AgentId,
) -> TurnMetricsRecord {
    let mut totals = TurnMetricsTotals::default();
    totals.observe_provider(TokenMeasurements {
        input_tokens: Some(10),
        output_tokens: Some(4),
        cache_read_input_tokens: Some(2),
        cache_write_input_tokens: Some(3),
    });
    totals.tool_successes = 1;
    TurnMetricsRecord {
        record_id: record_id.to_string(),
        parent_record_id: parent_record_id.map(str::to_string),
        agent_id: agent_id.clone(),
        turn_id: TurnId::new(format!("turn-{record_id}")),
        status: TurnCompletionStatus::Completed,
        completed_at_ms: 100,
        duration_ms: 25,
        totals,
        intervals: Vec::new(),
        response_ledger: false,
    }
}

async fn exercise_turn_journal(
    store: &dyn SessionStore,
    session_id: &SessionId,
) -> TurnMetricsSummary {
    store
        .create_session(rich_meta(session_id, 100))
        .await
        .expect("create metrics session");
    let root_agent = AgentId::new("metrics-root");
    let child_agent = AgentId::new("metrics-child");
    let lease = store.lease_session(session_id).await.expect("metrics lease");

    let root = turn_metrics_record("root-record", None, &root_agent);
    assert!(lease.record_turn_metrics(&root).await.expect("record root turn"));
    assert!(lease.record_turn_metrics(&root).await.expect("deduplicate root turn"));

    let child = turn_metrics_record("child-record", Some("root-record"), &child_agent);
    let sibling_a = turn_metrics_record("sibling-a", Some("root-record"), &child_agent);
    let sibling_b = turn_metrics_record("sibling-b", Some("root-record"), &child_agent);
    let (child_recorded, sibling_a_recorded, sibling_b_recorded) = tokio::join!(
        lease.record_turn_metrics(&child),
        lease.record_turn_metrics(&sibling_a),
        lease.record_turn_metrics(&sibling_b),
    );
    assert!(child_recorded.expect("record child turn"));
    assert!(sibling_a_recorded.expect("record first sibling turn"));
    assert!(sibling_b_recorded.expect("record second sibling turn"));

    let summary = lease
        .summarize_turn_metrics()
        .await
        .expect("summarize metrics")
        .expect("official stores support turn metrics");
    assert_eq!(summary.root_turns, 1);
    assert_eq!(summary.subagent_turns, 3);
    assert_eq!(summary.totals.completed_responses, 4);
    assert_eq!(summary.totals.input_tokens.known_sum, 40);
    assert_eq!(summary.totals.input_tokens.reported_responses, 4);
    assert_eq!(
        summary.last_root_turn.as_ref().map(|record| record.record_id.as_str()),
        Some("root-record")
    );

    lease
        .append_message(&root_agent, DialogMessage::user("old", 1))
        .await
        .expect("append old message");
    lease
        .append_message(&root_agent, DialogMessage::user("new", 2))
        .await
        .expect("append new message");
    let complete = vec![DialogMessage::user("old", 1), DialogMessage::user("new", 2)];
    assert_eq!(
        lease.load_messages(&root_agent).await.expect("load complete history"),
        complete
    );
    lease
        .fork_messages(&root_agent, &child_agent)
        .await
        .expect("fork complete history");
    assert_eq!(
        lease.load_messages(&child_agent).await.expect("load forked history"),
        complete
    );
    assert_eq!(
        lease.summarize_turn_metrics().await.expect("summary after fork"),
        Some(summary.clone()),
        "message appends and forks do not copy or prune session metrics"
    );
    lease.release().await.expect("release metrics lease");
    summary
}
async fn exercise_child_registry(
    store: &dyn SessionStore,
    first_session: &SessionId,
    second_session: &SessionId,
) -> (ChildConversation, ChildConversation) {
    store
        .create_session(rich_meta(first_session, 100))
        .await
        .expect("create first child registry session");
    store
        .create_session(rich_meta(second_session, 200))
        .await
        .expect("create second child registry session");

    let first = ChildConversation {
        child_agent_id: AgentId::new("child-agent"),
        parent_agent_id: AgentId::new("parent-agent"),
        role: Some("worker".to_string()),
        title: Some("Research child".to_string()),
        context_mode: ContextMode::ForkedSnapshot,
        created_at: None,
        resumed_at: None,
    };
    let second = ChildConversation {
        child_agent_id: first.child_agent_id.clone(),
        parent_agent_id: AgentId::new("other-parent"),
        role: Some("reviewer".to_string()),
        title: Some("Review child".to_string()),
        context_mode: ContextMode::SharedWorkspace,
        created_at: None,
        resumed_at: None,
    };
    let lease = store.lease_session(first_session).await.expect("first registry lease");
    assert_eq!(
        lease
            .load_child_conversation(&first.child_agent_id)
            .await
            .expect("load unregistered first child"),
        None
    );
    let (registered, duplicate) = tokio::join!(
        lease.register_child_conversation(&first),
        lease.register_child_conversation(&first),
    );
    assert!(registered.expect("register first child"));
    assert!(duplicate.expect("idempotent sibling registration"));
    let conflicting = ChildConversation {
        title: Some("Renamed child".to_string()),
        ..first.clone()
    };
    assert!(
        lease.register_child_conversation(&conflicting).await.is_err(),
        "an immutable registration cannot be replaced"
    );
    assert_eq!(
        lease
            .load_child_conversation(&first.child_agent_id)
            .await
            .expect("load registered first child"),
        Some(first.clone())
    );
    lease.release().await.expect("release first registry lease");

    let lease = store.lease_session(second_session).await.expect("second registry lease");
    assert_eq!(
        lease
            .load_child_conversation(&second.child_agent_id)
            .await
            .expect("same child ID is isolated by session"),
        None
    );
    assert!(lease
        .register_child_conversation(&second)
        .await
        .expect("register same child ID in other session"));
    assert_eq!(
        lease
            .load_child_conversation(&second.child_agent_id)
            .await
            .expect("load other session child"),
        Some(second.clone())
    );
    lease.release().await.expect("release second registry lease");
    (first, second)
}

async fn exercise_child_resume(
    store: &dyn SessionStore,
    session_id: &SessionId,
) -> ChildConversation {
    store
        .create_session(rich_meta(session_id, 100))
        .await
        .expect("create child resume session");
    let registration = ChildConversation {
        child_agent_id: AgentId::new("resumed-child"),
        parent_agent_id: AgentId::new("resume-parent"),
        role: Some("worker".to_string()),
        title: Some("Resumable child".to_string()),
        context_mode: ContextMode::ForkedSnapshot,
        created_at: Some(100),
        resumed_at: None,
    };
    let lease = store.lease_session(session_id).await.expect("lease child resume session");
    assert!(
        lease
            .record_child_resume(&AgentId::new("orphan-child"), 150)
            .await
            .is_err(),
        "resume updates never create an unregistered child"
    );
    assert!(lease
        .register_child_conversation(&registration)
        .await
        .expect("register child before resume"));
    assert!(lease
        .record_child_resume(&registration.child_agent_id, 200)
        .await
        .expect("record first admitted resume"));

    // Re-registering the immutable identity must not clear the mutable resume timestamp.
    assert!(lease
        .register_child_conversation(&registration)
        .await
        .expect("idempotently re-register child"));
    let conflicting = ChildConversation {
        created_at: Some(101),
        ..registration.clone()
    };
    assert!(
        lease.register_child_conversation(&conflicting).await.is_err(),
        "registration cannot replace its first creation timestamp"
    );
    assert!(lease
        .record_child_resume(&registration.child_agent_id, 300)
        .await
        .expect("record latest admitted resume"));

    let expected = ChildConversation {
        resumed_at: Some(300),
        ..registration
    };
    assert_eq!(
        lease
            .load_child_conversation(&expected.child_agent_id)
            .await
            .expect("load resumed child"),
        Some(expected.clone())
    );
    assert_eq!(
        lease
            .list_child_conversations()
            .await
            .expect("list resumed child")
            .expect("official backend supports child listing"),
        vec![expected.clone()]
    );
    lease.release().await.expect("release child resume lease");
    expected
}

fn named_child_conversation(
    child_id: &str,
    parent_id: &str,
    title: Option<&str>,
    created_at: Option<u64>,
) -> ChildConversation {
    ChildConversation {
        child_agent_id: AgentId::new(child_id),
        parent_agent_id: AgentId::new(parent_id),
        role: Some("worker".to_string()),
        title: title.map(str::to_string),
        context_mode: ContextMode::ForkedSnapshot,
        created_at,
        resumed_at: None,
    }
}

async fn exercise_named_child_admission_rules(
    store: &dyn SessionStore,
    session_id: &SessionId,
) {
    store
        .create_session(rich_meta(session_id, 10))
        .await
        .expect("create named admission session");
    let lease = store
        .lease_session(session_id)
        .await
        .expect("lease named admission session");

    let first = named_child_conversation("named-first", "parent", Some("  Alpha  "), Some(10));
    assert!(lease
        .register_named_child_conversation(&first, None)
        .await
        .expect("register first named child"));
    assert!(lease
        .register_named_child_conversation(&first, None)
        .await
        .expect("idempotent named registration"));

    let trimmed_duplicate =
        named_child_conversation("named-second", "parent", Some("Alpha"), Some(11));
    assert!(
        lease
            .register_named_child_conversation(&trimmed_duplicate, None)
            .await
            .is_err(),
        "trimmed names must be unique within a session"
    );
    assert_eq!(
        lease
            .load_child_conversation(&trimmed_duplicate.child_agent_id)
            .await
            .expect("load rejected named child"),
        None,
        "a conflicting name must not be registered"
    );

    let case_distinct =
        named_child_conversation("named-third", "parent", Some("alpha"), Some(12));
    assert!(lease
        .register_named_child_conversation(&case_distinct, None)
        .await
        .expect("name comparison is case-sensitive"));

    let blank_one =
        named_child_conversation("named-blank-one", "parent", Some(" \t "), Some(13));
    let blank_two =
        named_child_conversation("named-blank-two", "parent", Some(""), Some(14));
    assert!(lease
        .register_named_child_conversation(&blank_one, None)
        .await
        .expect("blank named child remains anonymous"));
    assert!(lease
        .register_named_child_conversation(&blank_two, None)
        .await
        .expect("distinct blank named child remains anonymous"));

    let conflicting = ChildConversation {
        title: Some("Renamed".to_string()),
        ..first.clone()
    };
    assert!(lease
        .register_named_child_conversation(&conflicting, None)
        .await
        .is_err());
    assert_eq!(
        lease
            .load_child_conversation(&first.child_agent_id)
            .await
            .expect("load original named child"),
        Some(first.clone()),
        "the immutable original title and identity remain committed"
    );
    let listed = lease
        .list_child_conversations()
        .await
        .expect("list named children")
        .expect("official store supports child listing");
    assert_eq!(listed.len(), 4);
    lease.release().await.expect("release named admission lease");
}

#[tokio::test]
async fn memory_named_child_admission_is_trimmed_case_sensitive_and_idempotent() {
    let harness = setup(memory_config()).await;
    let session = SessionId::new("memory-named-admission");
    exercise_named_child_admission_rules(&*harness.store, &session).await;
}

#[tokio::test]
async fn jsonl_named_child_admission_is_trimmed_case_sensitive_and_idempotent() {
    let temp = tempfile::tempdir().expect("temp dir");
    let harness = setup(jsonl_config(temp.path())).await;
    let session = SessionId::new("jsonl-named-admission");
    exercise_named_child_admission_rules(&*harness.store, &session).await;
}

async fn exercise_concurrent_named_admission(
    store: Arc<dyn SessionStore>,
    session_id: SessionId,
) {
    store
        .create_session(rich_meta(&session_id, 20))
        .await
        .expect("create concurrent named session");
    let lease = store
        .lease_session(&session_id)
        .await
        .expect("lease concurrent named session");
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let first = named_child_conversation("concurrent-a", "parent", Some("  Shared Name "), Some(21));
    let second = named_child_conversation("concurrent-b", "parent", Some("Shared Name"), Some(22));
    let first_lease = Arc::clone(&lease);
    let second_lease = Arc::clone(&lease);
    let first_barrier = Arc::clone(&barrier);
    let second_barrier = Arc::clone(&barrier);
    let first_task = tokio::spawn(async move {
        first_barrier.wait().await;
        first_lease.register_named_child_conversation(&first, None).await
    });
    let second_task = tokio::spawn(async move {
        second_barrier.wait().await;
        second_lease.register_named_child_conversation(&second, None).await
    });
    let (first_result, second_result) = tokio::join!(first_task, second_task);
    let first_result = first_result.expect("join first concurrent admission");
    let second_result = second_result.expect("join second concurrent admission");
    let first_ok = matches!(&first_result, Ok(true));
    let second_ok = matches!(&second_result, Ok(true));
    let ok_count =
        (if first_ok { 1 } else { 0 }) + (if second_ok { 1 } else { 0 });
    assert_eq!(ok_count, 1, "exactly one concurrent trimmed name wins");
    let error_count = (if first_result.is_err() { 1 } else { 0 })
        + (if second_result.is_err() { 1 } else { 0 });
    assert_eq!(error_count, 1, "the conflicting concurrent admission fails");
    let listed = lease
        .list_child_conversations()
        .await
        .expect("list concurrent named children")
        .expect("official store supports child listing");
    assert_eq!(listed.len(), 1);
    lease.release().await.expect("release concurrent named lease");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_named_child_admission_serializes_concurrent_duplicates() {
    let harness = setup(memory_config()).await;
    exercise_concurrent_named_admission(
        Arc::clone(&harness.store),
        SessionId::new("memory-concurrent-named"),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_named_child_admission_serializes_concurrent_duplicates() {
    let temp = tempfile::tempdir().expect("temp dir");
    let harness = setup(jsonl_config(temp.path())).await;
    exercise_concurrent_named_admission(
        Arc::clone(&harness.store),
        SessionId::new("jsonl-concurrent-named"),
    )
    .await;
}

async fn exercise_named_fork_admission(store: &dyn SessionStore, session_id: &SessionId) {
    store
        .create_session(rich_meta(session_id, 30))
        .await
        .expect("create named fork session");
    let lease = store
        .lease_session(session_id)
        .await
        .expect("lease named fork session");
    let source = AgentId::new("named-parent");
    let existing_target = AgentId::new("named-target");
    let source_messages = vec![
        DialogMessage::user("source task", 31),
        DialogMessage::assistant(
            "",
            vec![ToolCallRequest {
                id: "active-call".to_string(),
                name: "shell".to_string(),
                arguments: json_map(&[("command", json!("echo active"))]),
            }],
            32,
        ),
    ];
    for message in &source_messages {
        lease
            .append_message(&source, message.clone())
            .await
            .expect("append named fork source");
    }
    let old_target = DialogMessage::user("existing target", 33);
    lease
        .append_message(&existing_target, old_target.clone())
        .await
        .expect("append existing target");

    let failed = named_child_conversation(
        existing_target.0.as_str(),
        "parent",
        Some("Reserved Name"),
        Some(34),
    );
    let mismatched_batch = Some(Arc::<[String]>::from(vec!["wrong-call".to_string()]));
    assert!(
        lease
            .register_named_child_conversation(&failed, Some((&source, mismatched_batch)))
            .await
            .is_err(),
        "a mismatched active batch rejects the named fork"
    );
    assert_eq!(
        lease
            .load_child_conversation(&existing_target)
            .await
            .expect("load target after failed named fork"),
        None,
        "failed named fork leaves no registration"
    );
    assert_eq!(
        lease
            .load_messages(&existing_target)
            .await
            .expect("load target history after failed named fork"),
        vec![old_target.clone()],
        "failed named fork preserves existing target history"
    );

    let name_owner =
        named_child_conversation("name-owner", "parent", Some(" Reserved Name "), Some(35));
    assert!(lease
        .register_named_child_conversation(&name_owner, None)
        .await
        .expect("a failed fork does not occupy its name"));

    let active_call_ids = Some(Arc::<[String]>::from(vec!["active-call".to_string()]));
    let forked =
        named_child_conversation("forked-child", "parent", Some("Forked Child"), Some(36));
    assert!(lease
        .register_named_child_conversation(&forked, Some((&source, active_call_ids)))
        .await
        .expect("validated named fork commits"));
    assert_eq!(
        lease
            .load_child_conversation(&forked.child_agent_id)
            .await
            .expect("load forked registration"),
        Some(forked.clone())
    );
    assert_eq!(
        lease
            .load_messages(&forked.child_agent_id)
            .await
            .expect("load forked history"),
        vec![source_messages[0].clone()],
        "the validated prefix is the only retained history"
    );
    lease.release().await.expect("release named fork lease");
}

#[tokio::test]
async fn memory_named_fork_admission_commits_atomically_and_failure_leaves_no_state() {
    let harness = setup(memory_config()).await;
    let session = SessionId::new("memory-named-fork");
    exercise_named_fork_admission(&*harness.store, &session).await;
}

#[tokio::test]
async fn jsonl_named_fork_admission_commits_atomically_and_failure_leaves_no_state() {
    let temp = tempfile::tempdir().expect("temp dir");
    let harness = setup(jsonl_config(temp.path())).await;
    let session = SessionId::new("jsonl-named-fork");
    exercise_named_fork_admission(&*harness.store, &session).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_named_fork_target_history_sync_failure_rolls_back_cleanly() {
    let temp = tempfile::tempdir().expect("temp dir");
    let session = SessionId::new("jsonl-named-target-sync");
    let source = AgentId::new("target-sync-source");
    let target = AgentId::new("target-sync-target");
    let mut store = Arc::new(direct_jsonl_store_with_fsync(temp.path()).await);
    store
        .create_session(rich_meta(&session, 70))
        .await
        .expect("create target sync session");
    let lease = store.lease_session(&session).await.expect("seed lease");
    lease
        .append_message(&source, DialogMessage::user("source", 71))
        .await
        .expect("append source");
    let old_target = DialogMessage::user("old target", 72);
    lease
        .append_message(&target, old_target.clone())
        .await
        .expect("append old target");
    lease.release().await.expect("release seed lease");
    drop(lease);

    let session_dir = temp.path().join("sessions").join(&session.0);
    let target_path = session_dir
        .join("agents")
        .join(format!("{}.jsonl", target.0));
    let original_target = std::fs::read(&target_path).expect("read original target");
    let gate = Arc::new(TransactionGate::new());
    gate.fail_next_directory_sync();
    attach_test_gate(&mut store, &gate);
    let lease = store.lease_session(&session).await.expect("fault lease");
    let child = named_child_conversation(
        target.0.as_str(),
        "parent",
        Some("Target Sync Rollback"),
        Some(73),
    );
    let admission_lease = Arc::clone(&lease);
    let source_for_task = source.clone();
    let admission = tokio::spawn(async move {
        admission_lease
            .register_named_child_conversation(&child, Some((&source_for_task, None)))
            .await
    });
    must_complete(gate.wait_entered()).await;
    gate.release();
    assert!(
        must_complete(admission)
            .await
            .expect("join target sync admission")
            .is_err(),
        "failed target history directory sync rejects the admission"
    );
    assert_eq!(
        std::fs::read(&target_path).expect("read restored target"),
        original_target,
        "rollback restores target history before returning the sync error"
    );
    assert_eq!(
        lease
            .load_child_conversation(&target)
            .await
            .expect("load child after sync rollback"),
        None
    );
    assert_eq!(
        lease
            .load_messages(&target)
            .await
            .expect("load target after sync rollback"),
        vec![old_target]
    );
    assert!(
        !session_dir
            .join(format!(
                ".named-admission-{}.pending",
                target.0.to_ascii_lowercase()
            ))
            .exists(),
        "clean rollback removes the pending marker"
    );
    assert!(
        !session_dir
            .join(format!(
                ".named-admission-{}.backup",
                target.0.to_ascii_lowercase()
            ))
            .exists(),
        "clean rollback discards the backup after marker removal"
    );
    let owner = named_child_conversation(
        "target-sync-name-owner",
        "parent",
        Some("Target Sync Rollback"),
        Some(74),
    );
    assert!(lease
        .register_named_child_conversation(&owner, None)
        .await
        .expect("failed target sync does not occupy the name"));
    lease.release().await.expect("release fault lease");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_named_fork_marker_cleanup_sync_failure_stays_unresolved() {
    let temp = tempfile::tempdir().expect("temp dir");
    let session = SessionId::new("jsonl-named-cleanup-sync");
    let source = AgentId::new("cleanup-sync-source");
    let target = AgentId::new("cleanup-sync-target");
    let mut store = Arc::new(direct_jsonl_store_with_fsync(temp.path()).await);
    store
        .create_session(rich_meta(&session, 80))
        .await
        .expect("create cleanup sync session");
    let lease = store.lease_session(&session).await.expect("seed lease");
    lease
        .append_message(&source, DialogMessage::user("source", 81))
        .await
        .expect("append source");
    let old_target = DialogMessage::user("cleanup old target", 82);
    lease
        .append_message(&target, old_target.clone())
        .await
        .expect("append cleanup old target");
    lease.release().await.expect("release seed lease");
    drop(lease);

    let session_dir = temp.path().join("sessions").join(&session.0);
    let target_path = session_dir
        .join("agents")
        .join(format!("{}.jsonl", target.0));
    let children_path = session_dir.join("children.jsonl");
    let original_target = std::fs::read(&target_path).expect("read cleanup target");
    assert!(!children_path.exists());
    let marker_path = session_dir.join(format!(
        ".named-admission-{}.pending",
        target.0.to_ascii_lowercase()
    ));
    let backup_path = session_dir.join(format!(
        ".named-admission-{}.backup",
        target.0.to_ascii_lowercase()
    ));

    let gate = Arc::new(TransactionGate::new());
    gate.fail_cleanup_directory_sync();
    attach_test_gate(&mut store, &gate);
    let lease = store.lease_session(&session).await.expect("cleanup lease");
    let child = named_child_conversation(
        target.0.as_str(),
        "parent",
        Some("Cleanup Sync Unresolved"),
        Some(83),
    );
    let admission_lease = Arc::clone(&lease);
    let source_for_task = source.clone();
    let admission = tokio::spawn(async move {
        admission_lease
            .register_named_child_conversation(&child, Some((&source_for_task, None)))
            .await
    });
    must_complete(gate.wait_entered()).await;
    gate.release();
    assert!(
        must_complete(admission)
            .await
            .expect("join cleanup sync admission")
            .is_err(),
        "unconfirmed marker removal must not acknowledge success"
    );
    assert!(
        marker_path.exists(),
        "sync failure after marker unlink leaves the admission visibly unresolved"
    );
    assert!(
        backup_path.exists(),
        "backup is retained until pending marker removal is durable"
    );
    assert_eq!(
        std::fs::read(&target_path).expect("read durable rollback target"),
        original_target,
        "rollback state becomes durable before marker cleanup is attempted"
    );
    assert!(
        !children_path.exists(),
        "rollback restores the absent registry before marker cleanup"
    );
    lease.release().await.expect("release unresolved lease");
    drop(lease);

    assert!(marker_path.exists());
    assert!(backup_path.exists());

    let resolved = store
        .existing_lease(&session)
        .await
        .expect("lease resolution");
    assert_eq!(
        resolved
            .load_child_conversation(&target)
            .await
            .expect("resolve interrupted cleanup"),
        None
    );
    assert_eq!(
        resolved
            .load_messages(&target)
            .await
            .expect("load restored target after cleanup resolution"),
        vec![old_target]
    );
    assert!(!marker_path.exists(), "resolution clears pending marker");
    assert!(!backup_path.exists(), "resolution discards backup last");
    let owner = named_child_conversation(
        "cleanup-sync-name-owner",
        "parent",
        Some("Cleanup Sync Unresolved"),
        Some(84),
    );
    assert!(resolved
        .register_named_child_conversation(&owner, None)
        .await
        .expect("resolved failed admission does not occupy its name"));
    resolved.release().await.expect("release resolution lease");
}

async fn exercise_legacy_named_duplicates(store: &dyn SessionStore, session_id: &SessionId) {
    store
        .create_session(rich_meta(session_id, 40))
        .await
        .expect("create legacy duplicate session");
    let lease = store
        .lease_session(session_id)
        .await
        .expect("lease legacy duplicate session");
    let first = named_child_conversation("legacy-a", "parent", Some("Legacy Name"), Some(41));
    let second = named_child_conversation("legacy-b", "parent", Some("Legacy Name"), Some(42));
    assert!(lease
        .register_child_conversation(&first)
        .await
        .expect("legacy registration one"));
    assert!(lease
        .register_child_conversation(&second)
        .await
        .expect("legacy duplicate registration remains accepted"));
    assert_eq!(
        lease
            .list_child_conversations()
            .await
            .expect("list legacy duplicates")
            .expect("official store supports child listing")
            .len(),
        2,
        "restored legacy duplicates remain readable"
    );
    assert!(lease
        .register_named_child_conversation(&first, None)
        .await
        .expect("idempotent named re-registration of a legacy duplicate"));
    let conflicting = named_child_conversation("new-a", "parent", Some("  Legacy Name  "), Some(43));
    assert!(
        lease
            .register_named_child_conversation(&conflicting, None)
            .await
            .is_err(),
        "new named admission conflicts with a legacy duplicate title"
    );
    lease.release().await.expect("release legacy duplicate lease");
}

#[tokio::test]
async fn memory_named_admission_preserves_readable_legacy_duplicates() {
    let harness = setup(memory_config()).await;
    exercise_legacy_named_duplicates(&*harness.store, &SessionId::new("memory-legacy-duplicates"))
        .await;
}

#[tokio::test]
async fn jsonl_named_admission_preserves_readable_legacy_duplicates() {
    let temp = tempfile::tempdir().expect("temp dir");
    let harness = setup(jsonl_config(temp.path())).await;
    exercise_legacy_named_duplicates(&*harness.store, &SessionId::new("jsonl-legacy-duplicates"))
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_named_admission_cancellation_leaves_no_partial_state() {
    let temp = tempfile::tempdir().expect("temp dir");
    let session = SessionId::new("jsonl-named-cancel");
    let source = AgentId::new("cancel-source");
    let target = AgentId::new("cancel-target");
    let mut store = Arc::new(direct_jsonl_store(temp.path()).await);
    store
        .create_session(rich_meta(&session, 50))
        .await
        .expect("create cancel session");
    let lease = store
        .lease_session(&session)
        .await
        .expect("lease cancel session");
    lease
        .append_message(&source, DialogMessage::user("cancel source", 51))
        .await
        .expect("append cancel source");
    lease.release().await.expect("release initial cancel lease");
    drop(lease);

    let gate = Arc::new(TransactionGate::new());
    attach_test_gate(&mut store, &gate);
    let lease = store
        .lease_session(&session)
        .await
        .expect("lease cancel admission");
    let child = named_child_conversation(
        target.0.as_str(),
        "parent",
        Some("Cancelled Child"),
        Some(52),
    );
    let admission_lease = Arc::clone(&lease);
    let source_for_task = source.clone();
    let admission = tokio::spawn(async move {
        admission_lease
            .register_named_child_conversation(&child, Some((&source_for_task, None)))
            .await
    });
    must_complete(gate.wait_entered()).await;
    admission.abort();
    assert!(
        admission
            .await
            .expect_err("named admission caller is cancelled")
            .is_cancelled(),
        "the caller future is cancelled while the blocking transaction owns the lease"
    );
    gate.release();
    must_complete(lease.release()).await.expect("release waits for admission transaction");

    let confirmed = store
        .existing_lease(&session)
        .await
        .expect("lease after cancelled named admission");
    let listed = confirmed
        .list_child_conversations()
        .await
        .expect("list after cancelled named admission")
        .expect("official store supports child listing");
    let history = confirmed
        .load_messages(&target)
        .await
        .expect("load history after cancelled named admission");
    let committed = listed.len() == 1
        && listed[0].child_agent_id == target
        && history.len() == 1
        && history[0].content == "cancel source";
    let rolled_back = listed.is_empty() && history.is_empty();
    assert!(
        committed || rolled_back,
        "cancelled admission either commits fully or leaves nothing, never partial state"
    );
    let session_dir = temp.path().join("sessions").join(&session.0);
    assert!(
        !session_dir
            .read_dir()
            .expect("read session directory")
            .filter_map(|entry| entry.ok())
            .any(|entry| entry.file_name().to_string_lossy().starts_with(".named-admission-")),
        "no named-admission marker or backup remains after cancellation"
    );
    confirmed.release().await.expect("release confirmed cancel lease");
}

#[tokio::test]
async fn jsonl_interrupted_named_admission_resolves_consistently_and_preflight_is_read_only() {
    let temp = tempfile::tempdir().expect("temp dir");
    let session = SessionId::new("jsonl-named-interrupted");
    let source = AgentId::new("interrupt-source");
    let target = AgentId::new("interrupt-target");
    let sibling = AgentId::new("interrupt-sibling");
    let store = Arc::new(direct_jsonl_store(temp.path()).await);
    store
        .create_session(rich_meta(&session, 60))
        .await
        .expect("create interrupted session");
    let lease = store
        .lease_session(&session)
        .await
        .expect("lease interrupted session");
    lease
        .append_message(&source, DialogMessage::user("interrupted source", 61))
        .await
        .expect("append interrupted source");
    let original_target = vec![DialogMessage::user("original target", 62)];
    lease
        .append_message(&target, original_target[0].clone())
        .await
        .expect("append original target");
    let sibling_registration =
        named_child_conversation(sibling.0.as_str(), "parent", Some("Sibling"), Some(63));
    assert!(lease
        .register_child_conversation(&sibling_registration)
        .await
        .expect("register sibling before interruption"));
    lease.release().await.expect("release interrupted setup lease");
    drop(lease);

    let session_dir = temp.path().join("sessions").join(&session.0);
    let agents_dir = session_dir.join("agents");
    let target_path = agents_dir.join(format!("{}.jsonl", target.0));
    let children_path = session_dir.join("children.jsonl");
    let original_target_bytes = std::fs::read(&target_path).expect("read original target bytes");
    let original_children_bytes = std::fs::read(&children_path).expect("read original children bytes");

    let marker_path = write_interrupted_named_admission_for_test(
        &session_dir,
        &target,
        Some(&original_target_bytes),
        Some(&original_children_bytes),
    )
    .expect("write interrupted admission marker");
    let backup_path = session_dir.join(format!(
        ".named-admission-{}.backup",
        target.0.to_ascii_lowercase()
    ));
    assert!(backup_path.exists());
    let interrupted_child =
        named_child_conversation(target.0.as_str(), "parent", Some("Interrupted"), Some(64));
    std::fs::write(
        &target_path,
        [&b"{\"interrupted\":true}\n"[..]].concat(),
    )
    .expect("simulate partial target history");
    let mut interrupted_children = original_children_bytes.clone();
    interrupted_children.extend_from_slice(
        &serde_json::to_vec(&interrupted_child).expect("encode interrupted registration"),
    );
    interrupted_children.push(b'\n');
    std::fs::write(&children_path, &interrupted_children)
        .expect("simulate partial child registration");
    let pending_children =
        session_dir.join(".children.jsonl.pending");
    std::fs::write(&pending_children, b"").expect("simulate interrupted registry append");

    assert!(marker_path.exists());
    assert!(backup_path.exists());
    assert_eq!(
        std::fs::read(&target_path).expect("reread interrupted target"),
        [&b"{\"interrupted\":true}\n"[..]].concat()
    );
    assert_eq!(
        std::fs::read(&children_path).expect("reread interrupted children"),
        interrupted_children
    );
    assert!(pending_children.exists());

    // A normal lease-bound operation resolves the interrupted admission by rolling it back.
    let resolved = store
        .existing_lease(&session)
        .await
        .expect("lease to resolve interrupted admission");
    assert_eq!(
        resolved
            .load_child_conversation(&target)
            .await
            .expect("load target after interrupted resolution"),
        None
    );
    assert_eq!(
        resolved
            .load_messages(&target)
            .await
            .expect("load target history after interrupted resolution"),
        original_target
    );
    assert_eq!(
        resolved
            .list_child_conversations()
            .await
            .expect("list children after interrupted resolution")
            .expect("official store supports child listing"),
        vec![sibling_registration]
    );
    assert!(!marker_path.exists(), "resolution clears the pending marker");
    assert!(!backup_path.exists(), "resolution clears the backup history");
    assert!(
        !pending_children.exists(),
        "resolution clears the interrupted registry marker"
    );
    assert_eq!(
        std::fs::read(&target_path).expect("read restored target"),
        original_target_bytes
    );
    assert_eq!(
        std::fs::read(&children_path).expect("read restored children"),
        original_children_bytes
    );
    let name_owner =
        named_child_conversation("interrupted-name-owner", "parent", Some("Interrupted"), Some(65));
    assert!(resolved
        .register_named_child_conversation(&name_owner, None)
        .await
        .expect("interrupted name was rolled back and remains free"));
    resolved.release().await.expect("release resolved lease");
}

#[tokio::test]
async fn memory_child_resume_updates_registered_identity() {
    let harness = setup(memory_config()).await;
    let session = SessionId::new("memory-child-resume");
    let expected = exercise_child_resume(&*harness.store, &session).await;
    let lease = harness.store.lease_session(&session).await.expect("lease resumed child");
    assert_eq!(
        lease
            .load_child_conversation(&expected.child_agent_id)
            .await
            .expect("reload resumed child"),
        Some(expected)
    );
    lease.release().await.expect("release reloaded child lease");
}

#[tokio::test]
async fn jsonl_child_resume_is_tagged_durable_and_preserves_legacy_creation_time() {
    let temp = tempfile::tempdir().expect("temp dir");
    let mut config = jsonl_config(temp.path());
    config.fsync_on_append = true;
    let harness = setup(config.clone()).await;
    let session = SessionId::new("jsonl-child-resume");
    let expected = exercise_child_resume(&*harness.store, &session).await;

    let legacy_registration = ChildConversation {
        child_agent_id: AgentId::new("legacy-child"),
        parent_agent_id: AgentId::new("resume-parent"),
        role: None,
        title: None,
        context_mode: ContextMode::Isolated,
        created_at: None,
        resumed_at: None,
    };
    let lease = harness.store.lease_session(&session).await.expect("lease legacy child");
    assert!(lease
        .register_child_conversation(&legacy_registration)
        .await
        .expect("register legacy-shaped child"));
    assert!(lease
        .record_child_resume(&legacy_registration.child_agent_id, 400)
        .await
        .expect("resume legacy-shaped child"));
    let legacy_expected = ChildConversation {
        resumed_at: Some(400),
        ..legacy_registration
    };
    assert_eq!(
        lease
            .load_child_conversation(&legacy_expected.child_agent_id)
            .await
            .expect("load resumed legacy child"),
        Some(legacy_expected.clone())
    );
    lease.release().await.expect("release legacy child lease");

    let registry_path = temp
        .path()
        .join("sessions")
        .join(&session.0)
        .join("children.jsonl");
    let registry = std::fs::read(&registry_path).expect("read child registry journal");
    let lines = std::str::from_utf8(&registry)
        .expect("child registry UTF-8")
        .lines()
        .collect::<Vec<_>>();
    assert_eq!(lines.len(), 5, "resume calls append separate journal rows");
    let registration: Value = serde_json::from_str(lines[0]).expect("registration JSON");
    assert!(registration.get("kind").is_none(), "registration format stays unchanged");
    assert_eq!(registration["created_at"], 100);
    for (line, timestamp) in [(lines[1], 200), (lines[2], 300)] {
        let update: Value = serde_json::from_str(line).expect("tagged resume JSON");
        assert_eq!(update["kind"], "resume");
        assert_eq!(update["child_agent_id"], "resumed-child");
        assert_eq!(update["resumed_at"], timestamp);
    }
    let legacy_row: Value = serde_json::from_str(lines[3]).expect("legacy registration JSON");
    assert!(legacy_row.get("created_at").is_none());
    assert!(legacy_row.get("resumed_at").is_none());
    let legacy_update: Value = serde_json::from_str(lines[4]).expect("legacy resume JSON");
    assert_eq!(legacy_update["kind"], "resume");
    assert_eq!(legacy_update["child_agent_id"], "legacy-child");
    assert_eq!(legacy_update["resumed_at"], 400);

    let reopened = setup(config).await;
    let lease = reopened.store.lease_session(&session).await.expect("reopen child journal");
    assert_eq!(
        lease
            .load_child_conversation(&expected.child_agent_id)
            .await
            .expect("load durable resume update"),
        Some(expected)
    );
    assert_eq!(
        lease
            .load_child_conversation(&legacy_expected.child_agent_id)
            .await
            .expect("load durable legacy child update"),
        Some(legacy_expected),
        "resume updates preserve an unknown legacy creation timestamp"
    );
    lease.release().await.expect("release reopened child journal lease");
}



fn tool_presentation_provider_extra() -> Map<String, Value> {
    json_map(&[
        ("version", json!(3)),
        (
            "blocks",
            json!([
                {"type": "diff", "path": "src/lib.rs", "lines": ["+added", "-removed"]},
                {"type": "opaque", "value": [1, {"nested": true}]}
            ]),
        ),
    ])
}

fn attach_tool_presentation_provider_extra(
    message: &mut DialogMessage,
    session_id: &SessionId,
    agent_id: &AgentId,
    call: &ToolCallRequest,
    result: &ToolCallResult,
    provider_extra: &Map<String, Value>,
) {
    let (mode, status) = if result.is_error {
        ("collapsible", "failed")
    } else {
        ("collapsible", "succeeded")
    };
    let metadata = json!({
        "version": 1,
        "session_id": session_id,
        "agent_id": agent_id,
        "turn_id": TurnId::new("provider-extra-turn"),
        "execution_id": "exec-provider-extra",
        "call_id": call.id,
        "name": call.name,
        "title": call.name,
        "summary": status,
        "is_root": true,
        "truncated": result.truncated,
        "revision": 1,
        "mode": mode,
        "status": status,
        "references": [],
        "duration_ms": 0,
        "provider_extra": Value::Object(provider_extra.clone()),
    });
    message
        .extra
        .insert(TOOL_PRESENTATION_KEY.to_string(), metadata);
}

fn assert_tool_provider_extra(
    history: &[DialogMessage],
    expected_messages: usize,
    tool_message_index: usize,
    expected_extra: &Map<String, Value>,
    context: &str,
) {
    assert_eq!(
        history.len(),
        expected_messages,
        "{context}: display metadata must not add context entries"
    );
    let message = &history[tool_message_index];
    assert_eq!(
        message.role,
        Role::Tool,
        "{context}: provider_extra must stay attached to its tool message"
    );
    assert_eq!(
        message
            .extra
            .get(TOOL_PRESENTATION_KEY)
            .and_then(|metadata| metadata.get("provider_extra")),
        Some(&Value::Object(expected_extra.clone())),
        "{context}: provider_extra must survive unchanged"
    );
    assert!(
        history.iter().enumerate().all(|(index, candidate)| index == tool_message_index
            || !candidate.extra.contains_key(TOOL_PRESENTATION_KEY)),
        "{context}: tool presentation metadata must not attach to other entries"
    );
}

fn rich_messages() -> Vec<DialogMessage> {
    let mut user = DialogMessage::user("hello", 11);
    user.extra.insert("request_id".to_string(), json!("req-1"));

    let tool_call = ToolCallRequest {
        id: "call-1".to_string(),
        name: "shell".to_string(),
        arguments: json_map(&[("argv", json!(["ls", "-la"]))]),
    };
    let mut assistant = DialogMessage::assistant("", vec![tool_call.clone()], 12);
    assistant
        .extra
        .insert("provider".to_string(), json!({"name": "mock", "latency_ms": 7}));
    // Display-only thinking shares the persisted open metadata slot with unrelated extras
    // (`PROTO-API-01`, `PROTO-API-03`).
    assistant.extra.insert(
        THINKING_DISPLAY_KEY.to_string(),
        serde_json::to_value(ThinkingDisplay {
            turn_id: TurnId::new("turn-1"),
            text: "reviewed the request before answering".to_string(),
        })
        .expect("serialize thinking display"),
    );

    let result = ToolCallResult {
        call_id: "call-1".to_string(),
        name: "shell".to_string(),
        output: "ok".to_string(),
        is_error: false,
        truncated: false,
        images: Vec::new(),
    };
    let mut tool_message = DialogMessage::tool_result(&result, 13);
    attach_tool_presentation_provider_extra(
        &mut tool_message,
        &SessionId::new("s1-main"),
        &AgentId::new("main"),
        &tool_call,
        &result,
        &tool_presentation_provider_extra(),
    );
    vec![
        DialogMessage::system("be helpful", 10),
        user,
        assistant,
        tool_message,
    ]
}

fn assert_external_identity<T>(result: CoreResult<T>, operation: &str) {
    match result {
        Err(CoreError::External { extension, message }) => {
            assert_eq!(extension, "session_store", "{operation}: extension identity");
            assert!(!message.is_empty(), "{operation}: empty error message");
        }
        Err(other) => panic!("{operation}: expected CoreError::External, got {other:?}"),
        Ok(_) => panic!("{operation}: expected CoreError::External, got Ok"),
    }
}

fn assert_external_session_error(result: CoreResult<()>, operation: &str) {
    assert_external_identity(result, operation);
}

const TEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Bounded safety net for an operation that must eventually complete; it is never used to
/// synchronize with another task.
async fn must_complete<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(TEST_TIMEOUT, future)
        .await
        .expect("operation did not complete before the safety timeout")
}

/// Polls a lease-acquisition future exactly once and asserts it is still pending while
/// another holder owns the lease (`STR-ACC-08`, `STR-ACC-09`).
async fn assert_pending<F: Future>(future: &mut Pin<Box<F>>, operation: &str) {
    tokio::select! {
        biased;
        _ = &mut *future => panic!("{operation}: acquisition completed while the lease was held"),
        _ = std::future::ready(()) => {}
    }
}

/// Test-only convenience for the message operations that now exist only on `SessionLease`:
/// every helper acquires, uses, and releases a fresh lease (`STR-API-05`).
#[async_trait::async_trait]
trait StandaloneMessageOps {
    async fn append_message(
        &self,
        session_id: &SessionId,
        agent_id: &AgentId,
        message: DialogMessage,
    ) -> CoreResult<()>;
    async fn load_messages(
        &self,
        session_id: &SessionId,
        agent_id: &AgentId,
    ) -> CoreResult<Vec<DialogMessage>>;
    async fn fork_messages(
        &self,
        session_id: &SessionId,
        source_agent: &AgentId,
        target_agent: &AgentId,
    ) -> CoreResult<()>;
    async fn fork_child_messages(
        &self,
        session_id: &SessionId,
        source_agent: &AgentId,
        target_agent: &AgentId,
        active_call_ids: Option<&[String]>,
    ) -> CoreResult<()>;
}

#[async_trait::async_trait]
impl<T: SessionStore + ?Sized> StandaloneMessageOps for T {
    async fn append_message(
        &self,
        session_id: &SessionId,
        agent_id: &AgentId,
        message: DialogMessage,
    ) -> CoreResult<()> {
        let lease = self.lease_session(session_id).await?;
        let result = lease.append_message(agent_id, message).await;
        crate::common::released(result, lease.release().await)
    }

    async fn load_messages(
        &self,
        session_id: &SessionId,
        agent_id: &AgentId,
    ) -> CoreResult<Vec<DialogMessage>> {
        let lease = self.lease_session(session_id).await?;
        let result = lease.load_messages(agent_id).await;
        crate::common::released(result, lease.release().await)
    }

    async fn fork_messages(
        &self,
        session_id: &SessionId,
        source_agent: &AgentId,
        target_agent: &AgentId,
    ) -> CoreResult<()> {
        let lease = self.lease_session(session_id).await?;
        let result = lease.fork_messages(source_agent, target_agent).await;
        crate::common::released(result, lease.release().await)
    }

    async fn fork_child_messages(
        &self,
        session_id: &SessionId,
        source_agent: &AgentId,
        target_agent: &AgentId,
        active_call_ids: Option<&[String]>,
    ) -> CoreResult<()> {
        let lease = self.lease_session(session_id).await?;
        let result =
            lease
                .fork_child_messages(
                    source_agent,
                    target_agent,
                    active_call_ids.map(Arc::<[String]>::from),
                )
                .await;
        crate::common::released(result, lease.release().await)
    }
}

struct Snapshot {
    sessions: Vec<SessionMeta>,
    histories: Vec<(SessionId, AgentId, Vec<DialogMessage>)>,
}

/// Backend-agnostic contract exercise shared by the memory and JSONL tests (`STR-ACC-01..03`,
/// `STR-ACC-17`).
// Spec: STR-ACC-01..03, STR-ACC-17
async fn exercise_contract(store: &dyn SessionStore) -> Snapshot {
    let main = SessionId::new("s1-main");
    let unrelated = SessionId::new("s2-other");
    let mut main_meta = rich_meta(&main, 100);
    let unrelated_meta = rich_meta(&unrelated, 200);
    store.create_session(main_meta.clone()).await.expect("create main");
    store.create_session(unrelated_meta.clone()).await.expect("create other");

    assert_eq!(
        store.list_sessions().await.expect("list sessions"),
        vec![main_meta.clone(), unrelated_meta.clone()]
    );
    assert_eq!(
        must_complete(store.load_session(&main)).await.expect("load main metadata"),
        main_meta
    );

    let main_agent = AgentId::new("main");
    let child_agent = AgentId::new("child-1");
    let second_child = AgentId::new("child-2");
    let never_used = AgentId::new("never-used");
    let empty_fork = AgentId::new("empty-fork");

    // Missing-session operations are External errors carrying the store identity
    // (`PROTO-API-06`, `STR-ACC-01`).
    let ghost = SessionId::new("ghost");
    assert_external_identity(
        must_complete(store.load_session(&ghost)).await,
        "load missing session",
    );
    assert_external_identity(
        must_complete(store.update_session_metadata(&ghost, BTreeMap::new())).await,
        "update metadata for missing session",
    );
    assert_external_session_error(
        store.append_message(&ghost, &main_agent, DialogMessage::user("x", 0)).await,
        "append to missing session",
    );
    match store.load_messages(&ghost, &main_agent).await {
        Err(CoreError::External { extension, .. }) => assert_eq!(extension, "session_store"),
        other => panic!("load from missing session: expected External, got {other:?}"),
    }
    assert_external_session_error(
        store.fork_messages(&ghost, &main_agent, &child_agent).await,
        "fork from missing session",
    );
    assert_eq!(
        store.delete_session(&ghost).await.expect("delete missing session"),
        StoreDeleteOutcome::NotFound
    );

    // Missing agents inside an existing session are empty, never errors (`STR-ACC-01`).
    assert!(store
        .load_messages(&main, &main_agent)
        .await
        .expect("empty history")
        .is_empty());
    store
        .fork_messages(&main, &never_used, &empty_fork)
        .await
        .expect("fork missing source");
    assert!(store
        .load_messages(&main, &empty_fork)
        .await
        .expect("empty fork snapshot")
        .is_empty());

    let messages = rich_messages();
    for message in &messages {
        store
            .append_message(&main, &main_agent, message.clone())
            .await
            .expect("append message");
    }
    let loaded_main = store.load_messages(&main, &main_agent).await.expect("load main history");
    assert_eq!(loaded_main, messages);
    assert_tool_provider_extra(
        &loaded_main,
        messages.len(),
        3,
        &tool_presentation_provider_extra(),
        "round-trip tool metadata",
    );
    assert!(store
        .load_messages(&main, &never_used)
        .await
        .expect("unknown agent history")
        .is_empty());


    // Child forks validate and retain the full history or strip only the exact trailing active
    // batch, preserving all earlier message data (`STR-ACC-03`).
    let child_source = AgentId::new("child-history-source");
    let child_target = AgentId::new("child-history-target");
    let exact_malformed_target = AgentId::new("child-exact-malformed");
    let validated_target = AgentId::new("child-validated");
    let active_call_ids = vec!["active-a".to_string(), "active-b".to_string()];
    let mut historical_user = DialogMessage::user("prior request", 21);
    historical_user.extra.insert(
        "historical_user_metadata".to_string(),
        json!({"opaque": ["retained", 17], "nested": {"future": true}}),
    );
    let mut historical_assistant = DialogMessage::assistant(
        "",
        vec![ToolCallRequest {
            id: "prior-call".to_string(),
            name: "shell".to_string(),
            arguments: json_map(&[("command", json!("echo prior"))]),
        }],
        22,
    );
    historical_assistant.extra.insert(
        PROVIDER_CONTINUATION_KEY.to_string(),
        json!({"version": 93, "opaque_native": {"items": [3, {"future": true}]}}),
    );
    historical_assistant.extra.insert(
        "historical_assistant_metadata".to_string(),
        json!({"provider_specific": [false, "keep"]}),
    );
    let mut historical_result =
        DialogMessage::tool_outcome_unknown("prior-call".to_string(), 23);
    historical_result.extra.insert(
        "historical_result_metadata".to_string(),
        json!({"opaque_result": {"reason": "retained"}}),
    );
    let child_source_messages = vec![
        DialogMessage::system("preserve this prefix", 20),
        historical_user,
        historical_assistant,
        historical_result,
        DialogMessage::assistant(
            "",
            vec![
                ToolCallRequest {
                    id: active_call_ids[0].clone(),
                    name: "shell".to_string(),
                    arguments: json_map(&[("command", json!("echo active-a"))]),
                },
                ToolCallRequest {
                    id: active_call_ids[1].clone(),
                    name: "shell".to_string(),
                    arguments: json_map(&[("command", json!("echo active-b"))]),
                },
            ],
            24,
        ),
    ];
    for message in &child_source_messages {
        store
            .append_message(&main, &child_source, message.clone())
            .await
            .expect("append child-fork source");
    }
    let target_before = vec![DialogMessage::user("existing target history", 25)];
    for message in &target_before {
        store
            .append_message(&main, &child_target, message.clone())
            .await
            .expect("append existing child-fork target");
    }
    let target_exact = child_source_messages[..child_source_messages.len() - 1].to_vec();
    store
        .fork_child_messages(&main, &child_source, &child_target, Some(&active_call_ids))
        .await
        .expect("fork matching active batch");
    assert_eq!(
        store.load_messages(&main, &child_target).await.expect("load child prefix"),
        target_exact
    );
    assert_eq!(
        target_exact[2].extra[PROVIDER_CONTINUATION_KEY],
        json!({"version": 93, "opaque_native": {"items": [3, {"future": true}]}})
    );
    assert_eq!(
        target_exact[3].extra[TOOL_RESULT_OUTCOME_KEY],
        json!(TOOL_RESULT_OUTCOME_UNKNOWN)
    );
    assert_eq!(
        target_exact[3].extra["historical_result_metadata"],
        json!({"opaque_result": {"reason": "retained"}})
    );

    let mismatched_order =
        vec![active_call_ids[1].clone(), active_call_ids[0].clone()];
    assert!(store
        .fork_child_messages(&main, &child_source, &child_target, Some(&mismatched_order))
        .await
        .is_err());
    assert_eq!(
        store.load_messages(&main, &child_target).await.expect("target after order mismatch"),
        target_exact
    );
    assert!(store
        .fork_child_messages(&main, &child_source, &child_target, None)
        .await
        .is_err());
    assert_eq!(
        store.load_messages(&main, &child_target).await.expect("target after invalid full fork"),
        target_exact
    );
    store
        .fork_messages(&main, &child_source, &exact_malformed_target)
        .await
        .expect("ordinary fork preserves malformed source history");
    assert_eq!(
        store.load_messages(&main, &exact_malformed_target).await.expect("exact malformed fork"),
        child_source_messages
    );
    assert_external_session_error(
        store
            .fork_child_messages(&main, &child_source, &child_source, Some(&active_call_ids))
            .await,
        "child fork onto its source",
    );
    assert_eq!(
        store.load_messages(&main, &child_source).await.expect("self-fork source unchanged"),
        child_source_messages
    );
    store
        .fork_messages(&main, &child_source, &child_source)
        .await
        .expect("same-agent exact fork is a no-op");
    assert_eq!(
        store.load_messages(&main, &child_source).await.expect("same-agent fork source"),
        child_source_messages
    );
    store
        .fork_child_messages(&main, &main_agent, &validated_target, None)
        .await
        .expect("fork valid complete history");
    let validated_history = store
        .load_messages(&main, &validated_target)
        .await
        .expect("validated full history");
    assert_eq!(validated_history, messages);
    assert_tool_provider_extra(
        &validated_history,
        messages.len(),
        3,
        &tool_presentation_provider_extra(),
        "child fork tool metadata",
    );

    // Point-in-time fork, then strict divergence (`STR-ACC-03`, `STR-EXC-04`).
    store
        .fork_messages(&main, &main_agent, &child_agent)
        .await
        .expect("fork snapshot");
    let forked_snapshot = store.load_messages(&main, &child_agent).await.expect("child snapshot");
    assert_eq!(forked_snapshot, messages);
    assert_tool_provider_extra(
        &forked_snapshot,
        messages.len(),
        3,
        &tool_presentation_provider_extra(),
        "fork snapshot tool metadata",
    );
    let parent_next = DialogMessage::user("parent next", 14);
    let child_next = DialogMessage::user("child next", 15);
    store
        .append_message(&main, &main_agent, parent_next.clone())
        .await
        .expect("append parent");
    store
        .append_message(&main, &child_agent, child_next.clone())
        .await
        .expect("append child");
    let parent_history = store.load_messages(&main, &main_agent).await.expect("parent history");
    let child_history = store.load_messages(&main, &child_agent).await.expect("child history");
    assert_eq!(parent_history.len(), 5);
    assert_eq!(parent_history[4], parent_next);
    assert_eq!(child_history.len(), 5);
    assert_eq!(child_history[4], child_next);
    assert!(parent_history.iter().all(|message| message.content != "child next"));
    assert!(child_history.iter().all(|message| message.content != "parent next"));

    // A later fork snapshots the parent state at that instant, including `parent_next`.
    store
        .fork_messages(&main, &main_agent, &second_child)
        .await
        .expect("second fork");
    let second_history =
        store.load_messages(&main, &second_child).await.expect("second child history");
    assert_eq!(second_history, parent_history);

    // Duplicate creates fail without overwriting metadata or history (`PROTO-API-06`).
    match store.create_session(rich_meta(&main, 999)).await {
        Err(CoreError::External { extension, .. }) => assert_eq!(extension, "session_store"),
        other => panic!("duplicate create: expected External, got {other:?}"),
    }
    assert_eq!(
        store.list_sessions().await.expect("metadata intact"),
        vec![main_meta.clone(), unrelated_meta.clone()]
    );
    assert_eq!(
        store.load_messages(&main, &main_agent).await.expect("parent history intact"),
        parent_history
    );
    assert_eq!(
        store.load_messages(&main, &child_agent).await.expect("child history intact"),
        child_history
    );

    // Metadata patches merge into the latest record, preserving omitted keys, unrelated
    // metadata, and every history (`STR-ACC-17`).
    let updated_metadata = BTreeMap::from([
        (
            "model".to_string(),
            Some("test-provider/test-model:default".to_string()),
        ),
        (
            "model_fallbacks".to_string(),
            Some("fallback-provider/fallback-model:default".to_string()),
        ),
    ]);
    let mut updated_main_meta = main_meta.clone();
    updated_main_meta
        .metadata
        .insert("model".to_string(), "test-provider/test-model:default".to_string());
    updated_main_meta.metadata.insert(
        "model_fallbacks".to_string(),
        "fallback-provider/fallback-model:default".to_string(),
    );
    let updated = store
        .update_session_metadata(&main, updated_metadata)
        .await
        .expect("update main metadata");
    assert_eq!(updated, updated_main_meta);
    assert_eq!(
        store.load_session(&main).await.expect("load updated metadata"),
        updated_main_meta
    );
    main_meta = updated_main_meta;

    let removal_patch = BTreeMap::from([
        ("model_fallbacks".to_string(), None),
        ("empty_key".to_string(), Some(String::new())),
    ]);
    main_meta.metadata.remove("model_fallbacks");
    main_meta.metadata.insert("empty_key".to_string(), String::new());
    let patched = store
        .update_session_metadata(&main, removal_patch)
        .await
        .expect("patch metadata deletion and empty value");
    assert_eq!(patched, main_meta);
    assert_eq!(
        patched.metadata.get("owner").map(String::as_str),
        Some("tester"),
        "omitted unrelated keys are retained"
    );
    assert_eq!(
        patched.metadata.get("empty_key").map(String::as_str),
        Some(""),
        "empty strings remain present"
    );
    assert!(!patched.metadata.contains_key("model_fallbacks"));
    assert_eq!(
        store.load_session(&main).await.expect("load patched metadata"),
        main_meta
    );
    assert_eq!(
        store.load_messages(&main, &main_agent).await.expect("parent history after metadata update"),
        parent_history
    );
    assert_eq!(
        store.load_messages(&main, &child_agent).await.expect("child history after metadata update"),
        child_history
    );
    assert_eq!(
        store.load_messages(&main, &second_child)
            .await
            .expect("second child history after metadata update"),
        second_history
    );
    assert!(store
        .load_messages(&main, &empty_fork)
        .await
        .expect("empty fork history after metadata update")
        .is_empty());

    // Delete removes metadata plus histories and is idempotent.
    assert_eq!(
        store.delete_session(&unrelated).await.expect("delete session"),
        StoreDeleteOutcome::Deleted
    );
    assert_eq!(store.list_sessions().await.expect("list after delete"), vec![main_meta.clone()]);
    assert_external_identity(
        must_complete(store.load_session(&unrelated)).await,
        "load deleted session",
    );
    match store.load_messages(&unrelated, &main_agent).await {
        Err(CoreError::External { extension, .. }) => assert_eq!(extension, "session_store"),
        other => panic!("load deleted session: expected External, got {other:?}"),
    }
    assert_eq!(
        store.delete_session(&unrelated).await.expect("delete missing session"),
        StoreDeleteOutcome::NotFound
    );
    let recreated = rich_meta(&unrelated, 900);
    store.create_session(recreated.clone()).await.expect("recreate session");
    assert!(store
        .load_messages(&unrelated, &main_agent)
        .await
        .expect("recreated history")
        .is_empty());

    let sessions = store.list_sessions().await.expect("final session list");
    Snapshot {
        sessions,
        histories: vec![
            (main.clone(), main_agent, parent_history),
            (main.clone(), child_agent, child_history),
            (main.clone(), second_child, second_history),
            (main.clone(), empty_fork, Vec::new()),
            (unrelated, never_used, Vec::new()),
        ],
    }
}

#[tokio::test]
async fn extension_identity_and_required_section() {
    let extension = create_extension().expect("factory");
    assert_eq!(extension.name(), "session_store");
    assert!(extension.depends_on().is_empty());
    assert_eq!(extension.after(), &["config_loader", "data_store"][..]);

    // The facade is registered during init but stays safe and inactive until validated startup.
    let scope = Scope::new_root(ConfigDocument::new());
    let extension = Arc::new(SessionStoreExtension::new());
    extension.init(&scope).await.expect("extension init");
    let store = scope.require_service::<dyn SessionStore>().expect("SessionStore facade");
    assert!(extension.runtime_handle().is_none());
    assert!(matches!(
        store.list_sessions().await,
        Err(CoreError::InvalidLifecycleState { .. })
    ));
    let error = validate_startup(&scope).await.expect_err("missing section is rejected");
    let CoreError::ConfigReloadRejected { reason } = error else {
        panic!("missing section must be rejected by startup validation");
    };
    assert_eq!(
        reason,
        ConfigDiagnostic::new(
            "session_store",
            "section",
            "missing",
            "add the required [session_store] table with backend and fsync_on_append",
        )
    );
    assert!(extension.runtime_handle().is_none());
    extension.shutdown(&scope).await.expect("rollback shutdown");
    let same_store = scope.require_service::<dyn SessionStore>().expect("facade remains visible");
    assert!(Arc::ptr_eq(&store, &same_store));

    // A required section selecting Memory activates without touching a storage directory.
    let harness = setup(memory_config()).await;
    assert!(harness.scope.service::<dyn SessionStore>().is_some());
}

#[tokio::test]
async fn required_fields_and_optional_defaults() {
    // `backend`, `fsync_on_append`, and a recognized backend tag are checked during startup
    // validation, before post-init can create or open the backend.
    for (section, expected) in [
        (
            json!({"fsync_on_append": false}),
            ConfigDiagnostic::new(
                "session_store",
                "backend",
                "missing",
                "set backend to \"memory\" or \"jsonl\"",
            ),
        ),
        (
            json!({"backend": "memory"}),
            ConfigDiagnostic::new(
                "session_store",
                "fsync_on_append",
                "missing",
                "set fsync_on_append to true or false",
            ),
        ),
        (
            json!({"backend": "sqlite", "fsync_on_append": false}),
            ConfigDiagnostic::new(
                "session_store",
                "backend",
                "invalid_value",
                "use \"memory\" or \"jsonl\"",
            ),
        ),
    ] {
        let scope = Scope::new_root(raw_document(section));
        let extension = SessionStoreExtension::new();
        let error = start_extension(&extension, &scope)
            .await
            .expect_err("invalid required fields must fail startup validation");
        let CoreError::ConfigReloadRejected { reason } = error else {
            panic!("invalid required fields must be rejected by startup validation");
        };
        assert_eq!(reason, expected);
        assert!(extension.runtime_handle().is_none());
    }

    // `data_dir` may be omitted for Memory.
    let scope = Scope::new_root(raw_document(
        json!({"backend": "memory", "fsync_on_append": false}),
    ));
    let extension = SessionStoreExtension::new();
    start_extension(&extension, &scope).await.expect("memory with optional fields omitted");
    let store = scope.require_service::<dyn SessionStore>().expect("service");
    let session = SessionId::new("optional-fields");
    let agent = AgentId::new("main");
    store.create_session(rich_meta(&session, 1)).await.expect("create");
    store
        .append_message(&session, &agent, DialogMessage::user("hi", 2))
        .await
        .expect("append");
    assert_eq!(store.load_messages(&session, &agent).await.expect("load").len(), 1);

    // The same omission for JSONL uses the registered workspace storage service.
    let home = tempfile::tempdir().expect("home temp dir");
    let scope = Scope::new_root(raw_document(
        json!({"backend": "jsonl", "fsync_on_append": false}),
    ));
    let workspace: Arc<dyn WorkspaceStorage> = Arc::new(WorkspaceFixture::new(home.path().join("root")));
    scope.register_service::<dyn WorkspaceStorage>(workspace.clone()).expect("workspace service");
    let extension = SessionStoreExtension::with_home_reader(home_reader(home.path()));
    start_extension(&extension, &scope).await.expect("jsonl workspace default");
    let store = scope.require_service::<dyn SessionStore>().expect("service");
    let session = SessionId::new("home-required-fields");
    let agent = AgentId::new("main");
    let directory = std::fs::canonicalize(home.path()).expect("canonical workspace");
    let mut meta = rich_meta(&session, 1);
    meta.directory = Some(directory.clone());
    store.create_session(meta).await.expect("create");
    store
        .append_message(&session, &agent, DialogMessage::user("hi", 2))
        .await
        .expect("append");
    let entry = workspace.lookup(&directory).await.expect("lookup").expect("workspace");
    let agent_path = entry.root.join("sessions").join(&session.0).join("agents").join("main.jsonl");
    assert!(tokio::fs::metadata(&agent_path).await.is_ok(), "workspace default layout not used");
}

#[tokio::test]
async fn config_contract_preserves_required_defaults_safe_evidence_and_restart_comparators() {
    let harness = setup_document(raw_document(json!({
        "backend": "memory",
        "fsync_on_append": false
    })))
    .await;
    let scope = &harness.scope;
    let registry = scope
        .require_service::<BindingRegistry>()
        .expect("shared binding registry");
    let graph = registry.verify().expect("verified owner graph");
    let metadata = registry.presentation_metadata().expect("safe presentation metadata");
    let names = metadata.iter().map(|item| item.key().name()).collect::<BTreeSet<_>>();
    assert_eq!(
        names,
        [
            "session_store.backend",
            "session_store.data_dir",
            "session_store.fsync_on_append",
        ]
        .into_iter()
        .collect()
    );
    let syntax_for = |name: &str| {
        metadata
            .iter()
            .find(|item| item.key().name() == name)
            .expect("presentation metadata")
            .syntax()
    };
    for name in [
        "session_store.backend",
        "session_store.data_dir",
        "session_store.fsync_on_append",
    ] {
        let guide = metadata
            .iter()
            .find(|item| item.key().name() == name)
            .expect("presentation metadata")
            .guide()
            .expect("recommended key has a usage guide");
        assert!(!guide.trim().is_empty());
        assert!(guide.chars().count() <= 8_000);
        assert!(guide
            .chars()
            .all(|character| !character.is_control() || character == '\n' || character == '\t'));
        assert!(guide.contains("```toml"));
    }
    assert_eq!(
        syntax_for("session_store.backend"),
        Some(InputSyntax::Enum(&["memory", "jsonl"]))
    );
    assert_eq!(
        syntax_for("session_store.data_dir"),
        Some(InputSyntax::SuggestedString {
            rule: "directory path; expands home",
            completion: rcode_config_contract::ValueCompletion::DirectoryPaths,
        })
    );
    assert_eq!(
        syntax_for("session_store.fsync_on_append"),
        Some(InputSyntax::Bool)
    );

    let backend_path = ConfigPath::new([CONFIG_NAMESPACE, "backend"]).expect("backend path");
    let data_dir_path = ConfigPath::new([CONFIG_NAMESPACE, "data_dir"]).expect("data_dir path");
    assert!(
        graph.select_protected_entries(&[]).is_empty(),
        "data_dir is an owner-projected public path"
    );
    let backend_restart = graph
        .restart_declaration_for_path(&backend_path)
        .expect("backend restart comparator");
    let data_dir_restart = graph
        .restart_declaration_for_path(&data_dir_path)
        .expect("data_dir restart comparator");
    assert_eq!(backend_restart.comparator_id, BACKEND_COMPARATOR_ID);
    assert_eq!(data_dir_restart.comparator_id, DATA_DIR_COMPARATOR_ID);

    let active = raw_document(json!({
        "backend": "memory",
        "fsync_on_append": false
    }));
    let same_backend = raw_document(json!({
        "backend": "memory",
        "fsync_on_append": false
    }));
    let switched_backend = raw_document(json!({
        "backend": "jsonl",
        "fsync_on_append": false
    }));
    assert!(
        (backend_restart.comparator)(&active, &same_backend, &backend_path)
            .expect("same backend equivalence")
    );
    assert!(
        !(backend_restart.comparator)(&active, &switched_backend, &backend_path)
            .expect("backend change comparison")
    );

    let omitted_data_dir = raw_document(json!({
        "backend": "memory",
        "fsync_on_append": false
    }));
    let null_data_dir = raw_document(json!({
        "backend": "memory",
        "fsync_on_append": false,
        "data_dir": null
    }));
    let trailing_data_dir = raw_document(json!({
        "backend": "jsonl",
        "fsync_on_append": false,
        "data_dir": "/tmp/session-store/"
    }));
    let plain_data_dir = raw_document(json!({
        "backend": "jsonl",
        "fsync_on_append": false,
        "data_dir": "/tmp/session-store"
    }));
    let different_data_dir = raw_document(json!({
        "backend": "jsonl",
        "fsync_on_append": false,
        "data_dir": "/tmp/other-session-store"
    }));
    assert!(
        (data_dir_restart.comparator)(&omitted_data_dir, &null_data_dir, &data_dir_path)
            .expect("omitted and null data_dir equivalence")
    );
    assert!(
        (data_dir_restart.comparator)(&trailing_data_dir, &plain_data_dir, &data_dir_path)
            .expect("lexically equivalent path comparison")
    );
    assert!(
        !(data_dir_restart.comparator)(&plain_data_dir, &different_data_dir, &data_dir_path)
            .expect("different path comparison")
    );

    assert_eq!(
        registry
            .persistence_sensitivity(&data_dir_path)
            .expect("data_dir sensitivity"),
        Some(PersistenceSensitivity::Sensitive)
    );
    let unknown_path = ConfigPath::new([CONFIG_NAMESPACE, "not_declared"]).expect("unknown path");
    assert_eq!(
        registry
            .persistence_sensitivity(&unknown_path)
            .expect("unknown sensitivity"),
        None
    );

    let fsync_metadata = metadata
        .iter()
        .find(|item| item.key().name() == "session_store.fsync_on_append")
        .expect("safe fsync presentation")
        .clone();
    assert_eq!(fsync_metadata.field_closure().len(), 1);
    assert_eq!(
        fsync_metadata.field_closure()[0].path().segments(),
        &[CONFIG_NAMESPACE, "fsync_on_append"]
    );
    let fsync_rows = make_presentation_batch(scope, &graph, fsync_metadata, true)
        .dispatch(scope)
        .await
        .expect("fsync presentation");
    let fsync_row = fsync_rows.first().expect("fsync row");
    assert!(matches!(&fsync_row.default, Disclosure::Known(None)));
    assert!(matches!(
        &fsync_row.effective,
        Disclosure::Known(value) if value.as_str() == "false"
    ));
    assert_eq!(fsync_row.apply, Disclosure::Known(ApplyTiming::NextUse));
    assert_eq!(fsync_row.pending, Disclosure::Known(None));
    assert_eq!(
        fsync_row.source,
        Disclosure::Known(SourceFlags {
            file: true,
            ..SourceFlags::default()
        })
    );
    let backend_metadata = metadata
        .iter()
        .find(|item| item.key().name() == "session_store.backend")
        .expect("safe backend presentation")
        .clone();
    let backend_rows = make_presentation_batch(scope, &graph, backend_metadata.clone(), true)
        .dispatch(scope)
        .await
        .expect("backend presentation");
    let backend_row = backend_rows.first().expect("backend row");
    assert!(matches!(&backend_row.default, Disclosure::Known(None)));
    assert!(matches!(
        &backend_row.effective,
        Disclosure::Known(value) if value.as_str() == "\"memory\""
    ));
    assert_eq!(backend_row.apply, Disclosure::Known(ApplyTiming::Restart));
    assert_eq!(backend_metadata.field_closure().len(), 1);
    assert_eq!(
        backend_metadata.field_closure()[0].path().segments(),
        &[CONFIG_NAMESPACE, "backend"]
    );
    assert_eq!(backend_row.pending, Disclosure::Known(None));
    assert_eq!(
        backend_row.source,
        Disclosure::Known(SourceFlags {
            file: true,
            ..SourceFlags::default()
        })
    );

    let data_dir_metadata = metadata
        .iter()
        .find(|item| item.key().name() == "session_store.data_dir")
        .expect("safe data_dir presentation")
        .clone();
    assert_eq!(data_dir_metadata.field_closure().len(), 1);
    assert_eq!(
        data_dir_metadata.field_closure()[0].path().segments(),
        &[CONFIG_NAMESPACE, "data_dir"]
    );
    assert_eq!(data_dir_metadata.restart_paths().len(), 1);
    assert_eq!(
        data_dir_metadata.restart_paths()[0].segments(),
        &[CONFIG_NAMESPACE, "data_dir"]
    );
    let data_dir_rows = make_presentation_batch(scope, &graph, data_dir_metadata, true)
        .dispatch(scope)
        .await
        .expect("data_dir presentation");
    let data_dir_row = data_dir_rows.first().expect("data_dir row");
    assert!(matches!(
        &data_dir_row.default,
        Disclosure::Known(Some(value)) if value.as_str() == "absent"
    ));
    assert!(matches!(
        &data_dir_row.effective,
        Disclosure::Known(value) if value.as_str() == "absent"
    ));
    assert_eq!(data_dir_row.apply, Disclosure::Known(ApplyTiming::Restart));
    assert_eq!(data_dir_row.pending, Disclosure::Known(None));
    assert_eq!(
        data_dir_row.source,
        Disclosure::Known(SourceFlags {
            file: true,
            ..SourceFlags::default()
        })
    );

    let incomplete_rows = make_presentation_batch(scope, &graph, backend_metadata, false)
        .dispatch(scope)
        .await
        .expect("incomplete evidence dispatch");
    assert!(
        incomplete_rows.is_empty(),
        "config-derived values require complete exact-view evidence"
    );
}

#[tokio::test]
async fn invalid_session_store_section_rejection_is_value_free() {
    let scope = Scope::new_root(raw_document(json!({
        "backend": "sensitive-invalid-backend",
        "fsync_on_append": false
    })));
    let extension = SessionStoreExtension::new();
    let error = start_extension(&extension, &scope)
        .await
        .expect_err("invalid section is rejected");
    let CoreError::ConfigReloadRejected { reason } = error else {
        panic!("invalid section must be rejected by startup validation");
    };
    assert_eq!(
        reason,
        ConfigDiagnostic::new(
            "session_store",
            "backend",
            "invalid_value",
            "use \"memory\" or \"jsonl\"",
        )
    );
    assert!(!reason.to_string().contains("sensitive-invalid-backend"));
    assert!(extension.runtime_handle().is_none());
}

#[tokio::test]
async fn jsonl_missing_home_is_config_error() {
    let config = home_jsonl_config();
    let scope = Scope::new_root(document(&config));
    let extension = SessionStoreExtension::with_home_reader(missing_home_reader());
    let error = start_extension(&extension, &scope)
        .await
        .expect_err("missing workspace service must fail activation");
    assert!(matches!(error, CoreError::ServiceMissing(_)));
    assert!(scope.service::<dyn SessionStore>().is_some());
    assert!(extension.runtime_handle().is_none());

    // An explicit data_dir never consults the home reader.
    let temp = tempfile::tempdir().expect("temp dir");
    let scope = Scope::new_root(document(&jsonl_config(temp.path())));
    let extension = SessionStoreExtension::with_home_reader(missing_home_reader());
    start_extension(&extension, &scope).await.expect("explicit data_dir does not require home");
    assert!(scope.service::<dyn SessionStore>().is_some());
}

#[tokio::test]
async fn explicit_tilde_data_dir_expands_with_the_injected_home() {
    let temp = tempfile::tempdir().expect("temp dir");
    let home = temp.path().join("home");
    let mut config = home_jsonl_config();
    config.data_dir = Some(PathBuf::from("~/.rcode/custom"));
    let harness = setup_with_home(config, home_reader(home.as_path())).await;

    let session = SessionId::new("tilde-explicit");
    let agent = AgentId::new("main");
    harness
        .store
        .create_session(rich_meta(&session, 1))
        .await
        .expect("create in expanded explicit data_dir");
    harness
        .store
        .append_message(&session, &agent, DialogMessage::user("hi", 2))
        .await
        .expect("append in expanded explicit data_dir");
    let expected = home
        .join(".rcode")
        .join("custom")
        .join("sessions")
        .join(session.0.as_str())
        .join("meta.json");
    assert!(
        tokio::fs::metadata(&expected).await.is_ok(),
        "explicit tilde data_dir was not expanded"
    );
}

#[tokio::test]
async fn explicit_tilde_data_dir_requires_home_but_memory_ignores_it() {
    let mut config = home_jsonl_config();
    config.data_dir = Some(PathBuf::from("~/store"));
    let scope = Scope::new_root(document(&config));
    let extension = SessionStoreExtension::with_home_reader(missing_home_reader());
    let error = start_extension(&extension, &scope)
        .await
        .expect_err("explicit tilde data_dir requires home for jsonl");
    let CoreError::ConfigReloadRejected { reason } = error else {
        panic!("missing home must be rejected by startup validation");
    };
    assert_eq!(
        reason,
        ConfigDiagnostic::new(
            "session_store",
            "data_dir",
            "missing_home",
            "provide a home directory or use an absolute path for data_dir",
        )
    );
    assert!(extension.runtime_handle().is_none());

    let mut memory = memory_config();
    memory.data_dir = Some(PathBuf::from("~/ignored"));
    let scope = Scope::new_root(document(&memory));
    let extension = SessionStoreExtension::with_home_reader(missing_home_reader());
    start_extension(&extension, &scope).await.expect("memory ignores data_dir without home");
    assert!(scope.service::<dyn SessionStore>().is_some());
}

#[tokio::test]
async fn memory_backend_contract_round_trips() {
    let harness = setup(memory_config()).await;
    let snapshot = exercise_contract(&*harness.store).await;
    assert_eq!(harness.store.list_sessions().await.expect("relist"), snapshot.sessions);
    for (session, agent, history) in snapshot.histories {
        assert_eq!(
            harness.store.load_messages(&session, &agent).await.expect("reload history"),
            history
        );
    }
}

#[tokio::test]
async fn jsonl_explicit_layout_contract_survives_reopen() {
    let temp = tempfile::tempdir().expect("temp dir");
    let config = jsonl_config(temp.path());
    let harness = setup(config.clone()).await;
    let snapshot = exercise_contract(&*harness.store).await;

    let session_dir = temp.path().join("sessions").join("s1-main");
    assert!(tokio::fs::metadata(session_dir.join("meta.json")).await.is_ok());
    assert!(tokio::fs::metadata(session_dir.join("agents").join("main.jsonl")).await.is_ok());

    harness.extension.shutdown(&harness.scope).await.expect("flush");
    drop(harness);

    let reopened = setup(config).await;
    assert_eq!(reopened.store.list_sessions().await.expect("relist"), snapshot.sessions);
    for (session, agent, history) in snapshot.histories {
        assert_eq!(
            reopened.store.load_messages(&session, &agent).await.expect("reload history"),
            history
        );
    }
    let reopened_main = reopened
        .store
        .load_messages(&SessionId::new("s1-main"), &AgentId::new("main"))
        .await
        .expect("reload reopened main history");
    assert_tool_provider_extra(
        &reopened_main,
        5,
        3,
        &tool_presentation_provider_extra(),
        "jsonl reopen tool metadata",
    );
}

#[tokio::test]
async fn str_acc_nonblocking_memory_lease_reports_busy_and_releases() {
    let store = Arc::new(MemorySessionStore::new());
    let session = SessionId::new("try-lease");
    store.create_session(rich_meta(&session, 1)).await.unwrap();
    let held = store.lease_session(&session).await.unwrap();
    assert!(matches!(store.try_lease_session(&session).await, Err(CoreError::External { extension, message }) if extension == "session_store" && message == "session is busy"));
    held.release().await.unwrap();
    let next = store.try_lease_session(&session).await.unwrap();
    next.release().await.unwrap();
    assert!(store.try_lease_session(&SessionId::new("missing")).await.is_err());
}

#[tokio::test]
async fn str_acc_nonblocking_jsonl_lease_reports_busy_and_creates_no_lock_file() {
    let temp = tempfile::tempdir().expect("temp dir");
    let store = Arc::new(direct_jsonl_store(temp.path()).await);
    let session = SessionId::new("jsonl-try-lease");
    store.create_session(rich_meta(&session, 1)).await.unwrap();
    let held = store.lease_session(&session).await.unwrap();
    assert!(matches!(
        store.try_lease_session(&session).await,
        Err(CoreError::External { extension, message })
            if extension == "session_store" && message == "session is busy"
    ));
    assert!(store
        .try_lease_session(&SessionId::new("jsonl-try-missing"))
        .await
        .is_err());
    assert!(!temp.path().join("sessions/jsonl-try-lease.lock").exists());
    held.release().await.unwrap();
    let next = store.try_lease_session(&session).await.unwrap();
    next.release().await.unwrap();
}

#[tokio::test]
async fn str_acc_session_data_isolated_conditional_and_deleted() {
    use rcode_protocol::{DataApplied, DataExpectation, DataMutationOutcome, DataNamespace, SessionDataOwner};
    let store = Arc::new(MemorySessionStore::new());
    let session = SessionId::new("small-data");
    let parent = AgentId::new("parent");
    let child = AgentId::new("child");
    let namespace = DataNamespace::new("sample", "notes").unwrap();
    let owner = SessionDataOwner::Agent(parent.clone());
    store.create_session(rich_meta(&session, 1)).await.unwrap();
    let lease = store.existing_lease(&session).await.unwrap();
    assert!(matches!(lease.data_set(&owner, &namespace, "z", DataExpectation::Absent, Value::Null).await.unwrap(), DataMutationOutcome::Applied(_)));
    assert!(matches!(lease.data_set(&owner, &namespace, "z", DataExpectation::Absent, json!(2)).await.unwrap(), DataMutationOutcome::Conflict { current: Some(_) }));
    assert_eq!(lease.data_get(&owner, &namespace, "z").await.unwrap().unwrap().value, Value::Null);
    assert!(matches!(lease.data_set(&owner, &namespace, "a", DataExpectation::Any, json!(1)).await.unwrap(), DataMutationOutcome::Applied(_)));
    assert_eq!(lease.data_keys(&owner, &namespace).await.unwrap(), vec!["a", "z"]);
    lease.fork_child_messages(&parent, &child, None).await.unwrap();
    assert!(!lease.data_contains(&SessionDataOwner::Agent(child), &namespace, "z").await.unwrap());
    assert!(matches!(lease.data_remove(&owner, &namespace, "z", DataExpectation::Revision(2)).await.unwrap(), DataMutationOutcome::Conflict { current: Some(_) }));
    assert!(matches!(lease.data_clear(&owner, &namespace).await.unwrap(), DataMutationOutcome::Applied(commit) if matches!(commit.applied, DataApplied::Cleared { removed: 2 })));
    assert!(matches!(lease.data_clear(&owner, &namespace).await.unwrap(), DataMutationOutcome::Unchanged));
    assert!(lease.data_set(&owner, &namespace, "", DataExpectation::Any, Value::Null).await.is_err());
    assert!(lease.data_set(&owner, &namespace, "x", DataExpectation::Any, json!("x".repeat(1024 * 1024))).await.is_err());
    assert!(matches!(lease.data_set(&owner, &namespace, "persisted", DataExpectation::Absent, json!(3)).await.unwrap(), DataMutationOutcome::Applied(_)));
    lease.release().await.unwrap();
    assert!(lease.data_get(&owner, &namespace, "z").await.is_err());
    store.delete_session(&session).await.unwrap();
    store.create_session(rich_meta(&session, 2)).await.unwrap();
    let lease = store.existing_lease(&session).await.unwrap();
    assert!(lease.data_keys(&owner, &namespace).await.unwrap().is_empty());
    lease.release().await.unwrap();
}

fn private_tool_result(id: &str, agent: &str, text: &str, complete: bool) -> PrivateToolResult {
    PrivateToolResult {
        id: id.to_string(),
        agent_id: AgentId::new(agent),
        execution_id: None,
        tool: "shell".to_string(),
        text: text.to_string(),
        complete,
    }
}

#[tokio::test]
async fn memory_private_results_are_session_local_collision_safe_and_release_fenced() {
    let store = Arc::new(MemorySessionStore::new());
    let session = SessionId::new("private-results");
    let other_session = SessionId::new("private-results-other");
    store.create_session(rich_meta(&session, 1)).await.unwrap();
    store.create_session(rich_meta(&other_session, 1)).await.unwrap();

    let lease = store.existing_lease(&session).await.unwrap();
    let first = private_tool_result("amber-fox-glow", "root", "retained payload", true);
    assert_eq!(lease.get_private_result("amber-fox-glow").await.unwrap(), None);
    assert!(lease.put_private_result(&first).await.unwrap());
    assert_eq!(
        lease.get_private_result("amber-fox-glow").await.unwrap(),
        Some(first.clone())
    );
    let mut collision = first.clone();
    collision.text = "replacement payload".to_string();
    assert!(!lease.put_private_result(&collision).await.unwrap());
    assert_eq!(
        lease.get_private_result("amber-fox-glow").await.unwrap(),
        Some(first.clone())
    );
    let invalid = private_tool_result("Invalid ID", "root", "invalid payload", true);
    assert!(lease.put_private_result(&invalid).await.is_err());

    lease
        .append_message(&AgentId::new("root"), DialogMessage::user("history", 1))
        .await
        .unwrap();
    lease
        .fork_messages(&AgentId::new("root"), &AgentId::new("child"))
        .await
        .unwrap();
    assert_eq!(
        lease.get_private_result("amber-fox-glow").await.unwrap(),
        Some(first.clone())
    );

    let other = store.existing_lease(&other_session).await.unwrap();
    assert_eq!(other.get_private_result("amber-fox-glow").await.unwrap(), None);
    other.release().await.unwrap();

    lease.release().await.unwrap();
    assert!(lease.get_private_result("amber-fox-glow").await.is_err());
    assert!(lease.put_private_result(&first).await.is_err());

    store.delete_session(&session).await.unwrap();
    store.create_session(rich_meta(&session, 2)).await.unwrap();
    let recreated = store.existing_lease(&session).await.unwrap();
    assert_eq!(recreated.get_private_result("amber-fox-glow").await.unwrap(), None);
    recreated.release().await.unwrap();
}

#[test]
fn str_acc_agent_blob_revision_overflow_is_rejected() {
    let current = rcode_protocol::AgentBlob { version: 1, revision: u64::MAX, payload: vec![] };
    let replacement = rcode_protocol::AgentBlob { version: 1, revision: 0, payload: vec![] };
    assert!(crate::common::validate_blob_update(Some(&current), Some(u64::MAX), &replacement).is_err());
}

#[tokio::test]
async fn str_acc_opaque_memory_blob_cas_fork_and_delete() {
    use rcode_protocol::AgentBlob;

    let store = Arc::new(MemorySessionStore::new());
    let session = SessionId::new("blob-session");
    let other_session = SessionId::new("blob-other");
    let parent = AgentId::new("parent");
    let child = AgentId::new("child");
    let sibling = AgentId::new("sibling");
    store.create_session(rich_meta(&session, 1)).await.unwrap();
    store.create_session(rich_meta(&other_session, 1)).await.unwrap();
    let lease = store.existing_lease(&session).await.unwrap();
    let first = AgentBlob { version: 0, revision: 1, payload: vec![0, 255, 1] };
    let second = AgentBlob { version: 42, revision: 2, payload: vec![2, 0] };
    assert!(lease.save_agent_blob(&parent, "ns/opaque", None, &first).await.unwrap());
    assert!(lease.save_agent_blob(&parent, "ns/opaque", None, &first).await.is_err());
    assert!(lease.save_agent_blob(&parent, "ns/opaque", Some(1), &first).await.is_err());
    assert_eq!(lease.load_agent_blob(&parent, "ns/opaque").await.unwrap(), Some(first.clone()));
    assert!(lease.save_agent_blob(&parent, "ns/opaque", Some(1), &second).await.unwrap());
    lease.append_message(&parent, DialogMessage::user("source", 1)).await.unwrap();
    lease.fork_child_messages(&parent, &child, None).await.unwrap();
    assert_eq!(lease.load_agent_blob(&child, "ns/opaque").await.unwrap(), Some(second.clone()));
    assert_eq!(lease.load_agent_blob(&sibling, "ns/opaque").await.unwrap(), None);
    lease.append_message(&parent, DialogMessage::assistant(
        "", vec![ToolCallRequest { id: "active".to_string(), name: "tool".to_string(), arguments: Map::new() }], 2,
    )).await.unwrap();
    lease.fork_child_messages(&parent, &sibling, Some(Arc::from(["active".to_string()]))).await.unwrap();
    assert_eq!(lease.load_agent_blob(&sibling, "ns/opaque").await.unwrap(), Some(second.clone()));
    assert_eq!(lease.load_messages(&sibling).await.unwrap(), vec![DialogMessage::user("source", 1)]);
    assert!(lease.fork_child_messages(&parent, &child, Some(Arc::from(["missing".to_string()]))).await.is_err());
    assert_eq!(lease.load_agent_blob(&child, "ns/opaque").await.unwrap(), Some(second.clone()));
    lease.release().await.unwrap();
    let other = store.existing_lease(&other_session).await.unwrap();
    assert_eq!(other.load_agent_blob(&parent, "ns/opaque").await.unwrap(), None);
    other.release().await.unwrap();
    assert_eq!(store.delete_session(&session).await.unwrap(), StoreDeleteOutcome::Deleted);
    store.create_session(rich_meta(&session, 2)).await.unwrap();
    let recreated = store.existing_lease(&session).await.unwrap();
    assert_eq!(recreated.load_agent_blob(&parent, "ns/opaque").await.unwrap(), None);
    recreated.release().await.unwrap();
}

#[tokio::test]
async fn str_acc_14_context_blob_jsonl_reopen_release_and_corrupt_envelope() {
    use rcode_protocol::AgentBlob;

    let temp = tempfile::tempdir().unwrap();
    let config = jsonl_config(temp.path());
    let harness = setup(config.clone()).await;
    let session = SessionId::new("blob-reopen");
    let parent = AgentId::new("parent");
    let child = AgentId::new("child");
    harness.store.create_session(rich_meta(&session, 1)).await.unwrap();
    let lease = harness.store.lease_session(&session).await.unwrap();
    let old = AgentBlob { version: 1, revision: 1, payload: vec![0, 255, 1] };
    let new = AgentBlob { version: 2, revision: 2, payload: vec![2, 0, 3] };
    assert!(lease.save_agent_blob(&parent, "context", None, &old).await.unwrap());
    lease.append_message(&parent, DialogMessage::user("source", 1)).await.unwrap();
    lease.fork_child_messages(&parent, &child, None).await.unwrap();
    lease.release().await.unwrap();
    assert!(lease.load_agent_blob(&parent, "context").await.is_err());
    assert!(lease.save_agent_blob(&parent, "context", Some(1), &new).await.is_err());
    drop(lease);
    drop(harness);

    let agents = temp.path().join("sessions").join(&session.0).join("agents");
    let path = agents.join("parent.blobs.json");
    let staged = serde_json::to_vec(&json!({
        "agent_id": &parent,
        "blobs": { "context": &new }
    })).unwrap();
    std::fs::write(agents.join("parent.blobs.json.tmp.900000001"), &staged).unwrap();
    std::fs::write(agents.join("parent.blobs.json.tmp.900000002"), &staged[..staged.len() / 2]).unwrap();
    let reopened = setup(config.clone()).await;
    let lease = reopened.store.lease_session(&session).await.unwrap();
    assert_eq!(lease.load_agent_blob(&parent, "context").await.unwrap(), Some(old.clone()));
    assert_eq!(lease.load_agent_blob(&child, "context").await.unwrap(), Some(old));
    assert!(lease.save_agent_blob(&parent, "context", Some(1), &new).await.unwrap());
    assert!(lease.save_agent_blob(&parent, "context", Some(1), &new).await.is_err());
    lease.release().await.unwrap();
    let rejected = AgentBlob { version: 3, revision: 3, payload: vec![9] };
    assert!(lease.save_agent_blob(&parent, "context", Some(2), &rejected).await.is_err());
    drop(lease);
    drop(reopened);

    let reopened = setup(config.clone()).await;
    let lease = reopened.store.lease_session(&session).await.unwrap();
    assert_eq!(lease.load_agent_blob(&parent, "context").await.unwrap(), Some(new));
    lease.release().await.unwrap();
    drop(lease);
    drop(reopened);

    for corrupt in [
        &br#"{"agent_id":"parent","blobs":{"context":"#[..],
        &br#"{"agent_id":"wrong","blobs":{}}"#[..],
    ] {
        std::fs::write(&path, corrupt).unwrap();
        let reopened = setup(config.clone()).await;
        let lease = reopened.store.lease_session(&session).await.unwrap();
        assert!(lease.load_agent_blob(&parent, "context").await.is_err());
        assert!(lease.save_agent_blob(&parent, "context", None, &AgentBlob {
            version: 1, revision: 1, payload: vec![9],
        }).await.is_err());
        assert_eq!(std::fs::read(&path).unwrap(), corrupt);
        lease.release().await.unwrap();
    }
}

#[tokio::test]
async fn memory_prompt_cache_is_process_local() {
    let memory = Arc::new(MemorySessionStore::new());
    let session = SessionId::new("memory-prompt-cache");
    let source = AgentId::new("CacheAgent");
    let alias = AgentId::new("cacheagent");
    let target = AgentId::new("cache-child");
    memory.create_session(rich_meta(&session, 1)).await.expect("create session");

    let lease = memory.existing_lease(&session).await.expect("lease session");
    let record = prompt_cache_record(1);
    assert!(lease.load_prompt_cache(&source).await.expect("empty cache").is_empty());
    assert!(lease
        .store_prompt_cache(&source, std::slice::from_ref(&record))
        .await
        .expect("store cache"));
    assert_eq!(lease.load_prompt_cache(&source).await.expect("load cache"), vec![record]);
    assert!(lease.load_prompt_cache(&alias).await.expect("case alias is a miss").is_empty());
    lease
        .fork_messages(&source, &target)
        .await
        .expect("fork history without cache metadata");
    assert!(lease.load_prompt_cache(&target).await.expect("forked agent cache").is_empty());

    lease.release().await.expect("release cache lease");

    assert_eq!(
        memory.delete_session(&session).await.expect("delete cache session"),
        StoreDeleteOutcome::Deleted
    );
    memory.create_session(rich_meta(&session, 2)).await.expect("recreate cache session");
    let recreated = memory.existing_lease(&session).await.expect("lease recreated session");
    assert!(recreated
        .load_prompt_cache(&source)
        .await
        .expect("deleted cache is not restored")
        .is_empty());
    recreated.release().await.expect("release recreated lease");
}

#[tokio::test]
async fn jsonl_prompt_cache_reopens_and_isolation_survives_fork_and_delete() {
    let temp = tempfile::tempdir().expect("temp dir");
    let mut config = jsonl_config(temp.path());
    config.fsync_on_append = true;
    let harness = setup(config.clone()).await;
    let session = SessionId::new("jsonl-prompt-cache");
    let source = AgentId::new("prompt-source");
    let target = AgentId::new("prompt-child");
    harness.store.create_session(rich_meta(&session, 1)).await.expect("create session");
    let cache_path = temp
        .path()
        .join("sessions")
        .join(&session.0)
        .join("prompt-cache.json");
    let lease = harness.store.lease_session(&session).await.expect("lease session");

    assert!(lease.load_prompt_cache(&source).await.expect("empty cache").is_empty());
    assert!(!cache_path.exists(), "an absent read does not create the sidecar");
    assert!(lease.store_prompt_cache(&source, &[]).await.expect("empty update is supported"));
    assert!(!cache_path.exists(), "an empty update does not create the sidecar");

    let first = prompt_cache_record(1);
    let second = prompt_cache_record(2);
    assert!(lease
        .store_prompt_cache(&source, &[second.clone(), first.clone()])
        .await
        .expect("store records"));
    assert_eq!(
        lease.load_prompt_cache(&source).await.expect("load records"),
        vec![first.clone(), second.clone()],
        "batch writes receive deterministic binding order"
    );
    let updated = prompt_cache_record_with_usage(1, 17);
    assert!(lease
        .store_prompt_cache(&source, std::slice::from_ref(&updated))
        .await
        .expect("upsert record"));
    let expected = vec![second, updated.clone()];
    assert_eq!(lease.load_prompt_cache(&source).await.expect("load upsert"), expected);
    let persisted = std::fs::read(&cache_path).expect("read sidecar");
    assert!(lease
        .store_prompt_cache(&source, std::slice::from_ref(&updated))
        .await
        .expect("identical update remains supported"));
    assert_ne!(
        std::fs::read(&cache_path).expect("reread recency-updated sidecar"),
        persisted,
        "identical nonempty upserts advance recency"
    );
    assert_eq!(
        lease.load_prompt_cache(&source).await.expect("load recency update"),
        expected
    );

    lease
        .append_message(&source, DialogMessage::user("history", 2))
        .await
        .expect("append source history");
    lease.fork_messages(&source, &target).await.expect("fork source history");
    assert!(lease.load_prompt_cache(&target).await.expect("fork target cache").is_empty());
    lease.release().await.expect("release lease");
    drop(harness);

    let reopened = setup(config).await;
    let lease = reopened.store.lease_session(&session).await.expect("lease reopened session");
    assert_eq!(lease.load_prompt_cache(&source).await.expect("reopened cache"), expected);
    assert!(lease.load_prompt_cache(&target).await.expect("reopened fork cache").is_empty());
    lease.release().await.expect("release reopened lease");
    assert_eq!(
        reopened.store.delete_session(&session).await.expect("delete cache session"),
        StoreDeleteOutcome::Deleted
    );
    assert!(!cache_path.exists(), "session deletion removes the cache sidecar");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn jsonl_prompt_cache_concurrent_case_alias_updates_preserve_exact_keys() {
    let temp = tempfile::tempdir().expect("temp dir");
    let harness = setup(jsonl_config(temp.path())).await;
    let session = SessionId::new("jsonl-prompt-cache-concurrent");
    let first_agent = AgentId::new("CacheAgent");
    let second_agent = AgentId::new("cacheagent");
    harness.store.create_session(rich_meta(&session, 1)).await.expect("create session");
    let lease = harness.store.lease_session(&session).await.expect("lease session");
    let barrier = Arc::new(tokio::sync::Barrier::new(3));
    let writers = [
        (first_agent.clone(), prompt_cache_record(11)),
        (second_agent.clone(), prompt_cache_record(22)),
    ]
    .into_iter()
    .map(|(agent, record)| {
        let lease = Arc::clone(&lease);
        let barrier = Arc::clone(&barrier);
        tokio::spawn(async move {
            barrier.wait().await;
            lease.store_prompt_cache(&agent, std::slice::from_ref(&record)).await
        })
    })
    .collect::<Vec<_>>();
    barrier.wait().await;
    for writer in writers {
        assert!(must_complete(writer).await.expect("join cache writer").expect("store cache"));
    }
    assert_eq!(
        lease.load_prompt_cache(&first_agent).await.expect("load first alias"),
        vec![prompt_cache_record(11)]
    );
    assert_eq!(
        lease.load_prompt_cache(&second_agent).await.expect("load second alias"),
        vec![prompt_cache_record(22)]
    );
    lease.release().await.expect("release lease");
}

#[tokio::test]
async fn jsonl_prompt_cache_corruption_is_cache_local_and_bounded() {
    let temp = tempfile::tempdir().expect("temp dir");
    let harness = setup(jsonl_config(temp.path())).await;
    let session = SessionId::new("jsonl-prompt-cache-invalid");
    let agent = AgentId::new("cache-agent");
    harness.store.create_session(rich_meta(&session, 1)).await.expect("create session");
    let lease = harness.store.lease_session(&session).await.expect("lease session");
    let cache_path = temp
        .path()
        .join("sessions")
        .join(&session.0)
        .join("prompt-cache.json");

    let mut invalid = prompt_cache_record(1);
    invalid.binding.digest = "not-a-digest".to_string();
    assert!(lease.store_prompt_cache(&agent, &[invalid]).await.is_err());
    assert!(!cache_path.exists(), "invalid input does not create the sidecar");
    assert!(lease.load_prompt_cache(&agent).await.expect("missing cache").is_empty());

    let valid = prompt_cache_record(2);
    lease
        .store_prompt_cache(&agent, std::slice::from_ref(&valid))
        .await
        .expect("store valid cache");
    let valid_bytes = std::fs::read(&cache_path).expect("read valid cache");
    let malformed = b"{invalid".to_vec();
    std::fs::write(&cache_path, &malformed).expect("corrupt cache sidecar");
    assert!(lease.load_prompt_cache(&agent).await.is_err());
    assert!(lease
        .store_prompt_cache(&agent, std::slice::from_ref(&prompt_cache_record(3)))
        .await
        .is_err());
    assert_eq!(std::fs::read(&cache_path).expect("reread malformed cache"), malformed);

    let mut unknown_version: Value =
        serde_json::from_slice(&valid_bytes).expect("decode valid cache document");
    unknown_version["version"] = json!(2);
    let unsupported = serde_json::to_vec(&unknown_version).expect("encode unknown version");
    std::fs::write(&cache_path, &unsupported).expect("install unsupported cache");
    assert!(lease.load_prompt_cache(&agent).await.is_err());
    assert_eq!(std::fs::read(&cache_path).expect("reread unsupported cache"), unsupported);

    let oversized = vec![b' '; MAX_PROMPT_CACHE_BYTES + 1];
    std::fs::write(&cache_path, &oversized).expect("install oversized cache");
    assert!(lease.load_prompt_cache(&agent).await.is_err());
    assert_eq!(std::fs::read(&cache_path).expect("reread oversized cache"), oversized);

    let mut overflow_document: Value =
        serde_json::from_slice(&valid_bytes).expect("decode valid cache document");
    overflow_document["entries"][0]["write_ordinal"] = json!(u64::MAX);
    let overflow =
        serde_json::to_vec(&overflow_document).expect("encode ordinal-overflow cache");
    std::fs::write(&cache_path, &overflow).expect("install ordinal-overflow cache");
    assert!(lease
        .store_prompt_cache(&agent, std::slice::from_ref(&prompt_cache_record(6)))
        .await
        .is_err());
    assert_eq!(std::fs::read(&cache_path).expect("reread overflow cache"), overflow);

    let mut invalid_agent_document: Value =
        serde_json::from_slice(&valid_bytes).expect("decode valid cache document");
    invalid_agent_document["entries"][0]["agent_id"] = json!("invalid/agent");
    let invalid_agent =
        serde_json::to_vec(&invalid_agent_document).expect("encode invalid-agent cache");
    std::fs::write(&cache_path, &invalid_agent).expect("install invalid-agent cache");
    assert!(lease.load_prompt_cache(&agent).await.is_err());
    assert!(lease
        .store_prompt_cache(&agent, std::slice::from_ref(&prompt_cache_record(4)))
        .await
        .is_err());
    assert_eq!(std::fs::read(&cache_path).expect("reread invalid-agent cache"), invalid_agent);

    std::fs::remove_file(&cache_path).expect("remove invalid-agent cache");
    std::fs::create_dir(&cache_path).expect("create nonregular sidecar directory");
    assert!(lease.load_prompt_cache(&agent).await.is_err());
    assert!(lease
        .store_prompt_cache(&agent, std::slice::from_ref(&prompt_cache_record(5)))
        .await
        .is_err());
    std::fs::remove_dir(&cache_path).expect("remove nonregular sidecar directory");

    lease
        .append_message(&agent, DialogMessage::user("still available", 2))
        .await
        .expect("cache corruption does not block history writes");
    assert_eq!(
        lease.load_messages(&agent).await.expect("cache corruption does not block history reads"),
        vec![DialogMessage::user("still available", 2)]
    );
    lease.release().await.expect("release lease");
}

#[tokio::test]
async fn jsonl_prompt_cache_rejects_mismatched_session_metadata() {
    let temp = tempfile::tempdir().expect("temp dir");
    let session = SessionId::new("jsonl-prompt-cache-alias");
    let agent = AgentId::new("cache-agent");
    let store = Arc::new(direct_jsonl_store(temp.path()).await);
    store.create_session(rich_meta(&session, 1)).await.expect("create session");
    let lease = store.existing_lease(&session).await.expect("lease session");
    lease
        .append_message(&agent, DialogMessage::user("history remains available", 1))
        .await
        .expect("append history");
    lease
        .store_prompt_cache(&agent, std::slice::from_ref(&prompt_cache_record(1)))
        .await
        .expect("store cache");
    lease.release().await.expect("release lease");

    let session_dir = temp.path().join("sessions").join(&session.0);
    let cache_path = session_dir.join("prompt-cache.json");
    let original_cache = std::fs::read(&cache_path).expect("read cache");
    let history_path = session_dir.join("agents").join(format!("{}.jsonl", agent.0));
    let original_history = std::fs::read(&history_path).expect("read history");
    let meta_path = session_dir.join("meta.json");
    let case_variant = SessionId::new(session.0.to_ascii_uppercase());
    std::fs::write(
        &meta_path,
        serde_json::to_vec_pretty(&rich_meta(&case_variant, 999))
            .expect("encode metadata alias"),
    )
    .expect("install aliased metadata");

    assert_external_identity(
        store.lease_session(&session).await,
        "lease admission rejects aliased metadata before cache/history access",
    );
    assert_eq!(std::fs::read(&cache_path).expect("reread cache"), original_cache);
    assert_eq!(std::fs::read(&history_path).expect("reread history"), original_history);
    assert_eq!(
        std::fs::read(&meta_path).expect("reread mismatched metadata"),
        serde_json::to_vec_pretty(&rich_meta(&case_variant, 999))
            .expect("encode expected metadata alias")
    );
}

#[tokio::test]
async fn jsonl_prompt_cache_enforces_binding_and_session_limits() {
    let temp = tempfile::tempdir().expect("temp dir");
    let harness = setup(jsonl_config(temp.path())).await;
    let session = SessionId::new("jsonl-prompt-cache-limits");
    let primary = AgentId::new("cache-primary");
    harness.store.create_session(rich_meta(&session, 1)).await.expect("create session");
    let lease = harness.store.lease_session(&session).await.expect("lease session");

    let incoming = (0..9).rev().map(prompt_cache_record).collect::<Vec<_>>();
    lease.store_prompt_cache(&primary, &incoming).await.expect("store binding batch");
    assert_eq!(
        lease.load_prompt_cache(&primary).await.expect("load bounded bindings"),
        (1..=8).map(prompt_cache_record).collect::<Vec<_>>(),
        "oldest binding is evicted and records follow stable binding order"
    );
    let refreshed = prompt_cache_record_with_usage(1, 29);
    lease
        .store_prompt_cache(&primary, std::slice::from_ref(&refreshed))
        .await
        .expect("refresh existing binding");
    assert_eq!(
        lease.load_prompt_cache(&primary).await.expect("load refreshed bindings"),
        (2..=8)
            .map(prompt_cache_record)
            .chain(std::iter::once(refreshed))
            .collect::<Vec<_>>(),
        "upserting a binding advances its write ordinal"
    );

    let mut agents = vec![primary.clone()];
    for agent_number in 1..=8 {
        let agent = AgentId::new(format!("cache-agent-{agent_number}"));
        let records = (1..=8).map(prompt_cache_record).collect::<Vec<_>>();
        lease.store_prompt_cache(&agent, &records).await.expect("store session bindings");
        agents.push(agent);
    }
    let mut total = 0;
    for agent in &agents {
        total += lease.load_prompt_cache(agent).await.expect("load bounded session records").len();
    }
    assert_eq!(total, 64, "session-wide capacity is deterministic");
    assert!(
        lease.load_prompt_cache(&primary).await.expect("load oldest agent").is_empty(),
        "oldest records are evicted first across agents"
    );
    let wide_agent = AgentId::new("cache-wide-batch");
    let wide_batch = (1..=65).map(prompt_cache_record).collect::<Vec<_>>();
    lease
        .store_prompt_cache(&wide_agent, &wide_batch)
        .await
        .expect("accept a batch larger than session capacity");
    assert_eq!(
        lease.load_prompt_cache(&wide_agent).await.expect("load retained batch"),
        (58..=65).map(prompt_cache_record).collect::<Vec<_>>(),
        "the oldest batch records are evicted to the per-agent limit"
    );

    lease.release().await.expect("release lease");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_prompt_cache_pre_rename_failure_preserves_previous_bytes() {
    let temp = tempfile::tempdir().expect("temp dir");
    let session = SessionId::new("jsonl-prompt-cache-atomic");
    let agent = AgentId::new("cache-agent");
    let mut store = Arc::new(direct_jsonl_store(temp.path()).await);
    store.create_session(rich_meta(&session, 1)).await.expect("create session");
    let lease = store.lease_session(&session).await.expect("lease session");
    let initial = prompt_cache_record(1);
    lease
        .store_prompt_cache(&agent, std::slice::from_ref(&initial))
        .await
        .expect("write initial cache");
    lease.release().await.expect("release initial lease");
    drop(lease);
    let cache_path = temp
        .path()
        .join("sessions")
        .join(&session.0)
        .join("prompt-cache.json");
    let original = std::fs::read(&cache_path).expect("read original sidecar");

    let gate = Arc::new(TransactionGate::new());
    attach_test_gate(&mut store, &gate);
    let lease = store.lease_session(&session).await.expect("lease update session");
    let update_lease = Arc::clone(&lease);
    let update_record = prompt_cache_record(2);
    let update = tokio::spawn(async move {
        update_lease
            .store_prompt_cache(&agent, std::slice::from_ref(&update_record))
            .await
    });
    must_complete(gate.wait_entered()).await;
    let session_dir = cache_path.parent().expect("session directory");
    let temporary = std::fs::read_dir(session_dir).ok().and_then(|entries| {
        entries.filter_map(Result::ok).find(|entry| {
            entry.file_name().to_string_lossy().starts_with("prompt-cache.json.tmp.")
        })
    });
    let Some(temporary) = temporary else {
        gate.release();
        panic!("atomic cache temporary file was not installed");
    };
    let removed = std::fs::remove_file(temporary.path());
    gate.release();
    removed.expect("remove temporary before rename");
    assert!(must_complete(update).await.expect("join cache update").is_err());
    assert_eq!(
        std::fs::read(&cache_path).expect("read sidecar after failure"),
        original,
        "a pre-rename failure leaves the old sidecar byte-identical"
    );
    lease.release().await.expect("release update lease");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_failed_initial_create_does_not_strand_session_id() {
    let temp = tempfile::tempdir().expect("temp dir");
    let session = SessionId::new("jsonl-failed-initial-create");
    let mut store = Arc::new(direct_jsonl_store(temp.path()).await);
    let gate = Arc::new(TransactionGate::new());
    attach_test_gate(&mut store, &gate);

    let create_store = Arc::clone(&store);
    let create_session_id = session.clone();
    let create = tokio::spawn(async move {
        create_store
            .create_session(rich_meta(&create_session_id, 1))
            .await
    });
    must_complete(gate.wait_entered()).await;

    let session_root = temp.path().join("sessions").join(&session.0);
    let meta_path = session_root.join("meta.json");
    let temporary = std::fs::read_dir(&session_root)
        .ok()
        .and_then(|entries| {
            entries.filter_map(Result::ok).find(|entry| {
                entry.file_name().to_string_lossy().starts_with("meta.json.tmp.")
            })
        });
    let Some(temporary) = temporary else {
        gate.release();
        panic!("initial session metadata temporary file was not installed");
    };
    let removed = std::fs::remove_file(temporary.path());
    gate.release();
    removed.expect("remove temporary before metadata rename");

    assert!(must_complete(create).await.expect("join failed create").is_err());
    assert!(
        !session_root.exists(),
        "failed initial creation must remove only its newly-created empty session directories"
    );
    assert!(!meta_path.exists(), "failed initial creation must not commit metadata");

    store
        .create_session(rich_meta(&session, 2))
        .await
        .expect("retry after a pre-rename failure");
    assert_eq!(
        store.load_session(&session).await.expect("load retried session").session_id,
        session
    );

    let corrupt_session = SessionId::new("jsonl-preexisting-corrupt-create");
    let corrupt_root = temp.path().join("sessions").join(&corrupt_session.0);
    let corrupt_meta_path = corrupt_root.join("meta.json");
    let corrupt_history_path = corrupt_root.join("agents").join("existing.jsonl");
    std::fs::create_dir_all(corrupt_history_path.parent().expect("history parent"))
        .expect("create pre-existing corrupt session data");
    let corrupt_metadata = b"{invalid".to_vec();
    let corrupt_history = b"existing data".to_vec();
    std::fs::write(&corrupt_meta_path, &corrupt_metadata).expect("write corrupt metadata");
    std::fs::write(&corrupt_history_path, &corrupt_history).expect("write existing history");

    assert!(
        store.create_session(rich_meta(&corrupt_session, 3)).await.is_err(),
        "create must refuse a pre-existing corrupt session directory"
    );
    assert!(corrupt_root.is_dir(), "corrupt session directory must remain");
    assert_eq!(
        std::fs::read(&corrupt_meta_path).expect("read preserved corrupt metadata"),
        corrupt_metadata
    );
    assert_eq!(
        std::fs::read(&corrupt_history_path).expect("read preserved existing history"),
        corrupt_history
    );
}
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_prompt_cache_post_rename_sync_failure_is_committed() {
    let temp = tempfile::tempdir().expect("temp dir");
    let session = SessionId::new("jsonl-prompt-cache-post-rename");
    let agent = AgentId::new("cache-agent");
    let mut store = Arc::new(direct_jsonl_store_with_fsync(temp.path()).await);
    store.create_session(rich_meta(&session, 1)).await.expect("create session");
    let lease = store.lease_session(&session).await.expect("lease session");
    let initial = prompt_cache_record(1);
    lease
        .store_prompt_cache(&agent, std::slice::from_ref(&initial))
        .await
        .expect("write initial cache");
    lease.release().await.expect("release initial lease");
    drop(lease);

    let gate = Arc::new(TransactionGate::new());
    gate.fail_next_directory_sync();
    attach_test_gate(&mut store, &gate);
    let lease = store.lease_session(&session).await.expect("lease update session");
    let update_record = prompt_cache_record(2);
    let update_lease = Arc::clone(&lease);
    let update_agent = agent.clone();
    let update_record_for_task = update_record.clone();
    let update = tokio::spawn(async move {
        update_lease
            .store_prompt_cache(&update_agent, std::slice::from_ref(&update_record_for_task))
            .await
    });
    must_complete(gate.wait_entered()).await;
    gate.release();
    assert!(
        must_complete(update)
            .await
            .expect("join cache update")
            .expect("post-rename sync failure is committed")
    );
    assert_eq!(
        lease.load_prompt_cache(&agent).await.expect("read committed cache"),
        vec![initial, update_record]
    );
    lease.release().await.expect("release update lease");
}

#[tokio::test]
async fn memory_prompt_cache_validates_and_evicts_per_agent() {
    let harness = setup(memory_config()).await;
    let session = SessionId::new("memory-prompt-cache-limits");
    let agent = AgentId::new("cache-agent");
    harness.store.create_session(rich_meta(&session, 1)).await.expect("create session");
    let lease = harness.store.lease_session(&session).await.expect("lease session");

    let mut invalid = prompt_cache_record(1);
    invalid.binding.digest = "invalid".to_string();
    assert!(lease.store_prompt_cache(&agent, &[invalid]).await.is_err());
    assert!(lease.load_prompt_cache(&agent).await.expect("read cache after invalid input").is_empty());

    let incoming = (0..9).rev().map(prompt_cache_record).collect::<Vec<_>>();
    lease.store_prompt_cache(&agent, &incoming).await.expect("store binding batch");
    assert_eq!(
        lease.load_prompt_cache(&agent).await.expect("load bounded bindings"),
        (1..=8).map(prompt_cache_record).collect::<Vec<_>>()
    );
    let refreshed = prompt_cache_record_with_usage(1, 31);
    lease
        .store_prompt_cache(&agent, std::slice::from_ref(&refreshed))
        .await
        .expect("refresh existing binding");
    assert_eq!(
        lease.load_prompt_cache(&agent).await.expect("load refreshed bindings"),
        (2..=8)
            .map(prompt_cache_record)
            .chain(std::iter::once(refreshed))
            .collect::<Vec<_>>()
    );
    let wide_agent = AgentId::new("cache-wide-batch");
    let wide_batch = (1..=65).map(prompt_cache_record).collect::<Vec<_>>();
    lease
        .store_prompt_cache(&wide_agent, &wide_batch)
        .await
        .expect("accept a batch larger than session capacity");
    assert_eq!(
        lease.load_prompt_cache(&wide_agent).await.expect("load retained batch"),
        (58..=65).map(prompt_cache_record).collect::<Vec<_>>()
    );

    lease.release().await.expect("release lease");
}


#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_prompt_cache_cancelled_update_keeps_release_waiting() {
    let temp = tempfile::tempdir().expect("temp dir");
    let session = SessionId::new("jsonl-prompt-cache-release");
    let agent = AgentId::new("cache-agent");
    let mut store = Arc::new(direct_jsonl_store(temp.path()).await);
    store.create_session(rich_meta(&session, 1)).await.expect("create session");
    let lease = store.lease_session(&session).await.expect("lease session");
    let initial = prompt_cache_record(1);
    lease
        .store_prompt_cache(&agent, std::slice::from_ref(&initial))
        .await
        .expect("write initial cache");
    lease.release().await.expect("release initial lease");
    drop(lease);

    let gate = Arc::new(TransactionGate::new());
    attach_test_gate(&mut store, &gate);
    let lease = store.lease_session(&session).await.expect("lease update session");
    let update_lease = Arc::clone(&lease);
    let update_record = prompt_cache_record(2);
    let expected = vec![initial, update_record.clone()];
    let update_record_for_task = update_record.clone();
    let update = tokio::spawn(async move {
        update_lease
            .store_prompt_cache(&agent, std::slice::from_ref(&update_record_for_task))
            .await
    });
    must_complete(gate.wait_entered()).await;
    update.abort();
    assert!(
        update.await.expect_err("cache update caller is cancelled").is_cancelled(),
        "cache operation caller must be cancelled"
    );

    let mut release = Box::pin(lease.release());
    assert_pending(&mut release, "release during prompt cache replacement").await;
    gate.release();
    must_complete(release).await.expect("release after replacement");
    let confirmed = store.lease_session(&session).await.expect("lease committed cache");
    assert_eq!(
        confirmed.load_prompt_cache(&AgentId::new("cache-agent")).await.expect("load committed cache"),
        expected
    );
    confirmed.release().await.expect("release confirmed lease");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_prompt_cache_cancelled_queued_update_keeps_release_waiting() {
    let temp = tempfile::tempdir().expect("temp dir");
    let session = SessionId::new("jsonl-prompt-cache-queued-release");
    let agent = AgentId::new("cache-agent");
    let mut store = Arc::new(direct_jsonl_store(temp.path()).await);
    store.create_session(rich_meta(&session, 1)).await.expect("create session");
    let lease = store.lease_session(&session).await.expect("lease session");
    let initial = prompt_cache_record(1);
    lease
        .store_prompt_cache(&agent, std::slice::from_ref(&initial))
        .await
        .expect("write initial cache");
    lease.release().await.expect("release initial lease");
    drop(lease);

    let gate = Arc::new(TransactionGate::new());
    attach_test_gate(&mut store, &gate);
    let lease = Arc::new(store.existing_lease(&session).await.expect("lease update session"));
    let first_record = prompt_cache_record(2);
    let first_lease = Arc::clone(&lease);
    let first_agent = agent.clone();
    let first_record_for_task = first_record.clone();
    let first_update = tokio::spawn(async move {
        first_lease
            .store_prompt_cache(&first_agent, std::slice::from_ref(&first_record_for_task))
            .await
    });
    must_complete(gate.wait_entered()).await;

    let waiting = Arc::new(tokio::sync::Notify::new());
    lease.set_cache_lock_waiting(Arc::clone(&waiting));
    let second_record = prompt_cache_record(3);
    let second_lease = Arc::clone(&lease);
    let second_agent = agent.clone();
    let second_record_for_task = second_record.clone();
    let second_update = tokio::spawn(async move {
        second_lease
            .store_prompt_cache(&second_agent, std::slice::from_ref(&second_record_for_task))
            .await
    });
    must_complete(waiting.notified()).await;
    second_update.abort();
    assert!(
        second_update.await.expect_err("queued cache caller is cancelled").is_cancelled(),
        "queued cache operation caller must be cancelled"
    );

    let mut release = Box::pin(lease.release());
    assert_pending(&mut release, "release while cache update is queued").await;
    gate.release();
    must_complete(first_update)
        .await
        .expect("join first cache update")
        .expect("first cache update");
    must_complete(release).await.expect("release after queued update");

    let confirmed = store.lease_session(&session).await.expect("lease committed cache");
    assert_eq!(
        confirmed.load_prompt_cache(&agent).await.expect("load committed cache"),
        vec![initial, first_record, second_record]
    );
    confirmed.release().await.expect("release confirmed lease");
}

#[tokio::test]
async fn jsonl_case_variant_forks_reject_absent_histories_without_creating_files() {
    let temp = tempfile::tempdir().expect("temp dir");
    let store = Arc::new(direct_jsonl_store(temp.path()).await);
    let session = SessionId::new("case-variant-absent");
    let source = AgentId::new("AbsentAgent");
    let target = AgentId::new("aBSENTaGENT");
    store.create_session(rich_meta(&session, 1)).await.expect("create session");

    let agents_dir =
        temp.path().join("sessions").join(session.0.as_str()).join("agents");
    let source_path = agents_dir.join(format!("{}.jsonl", source.0));
    let target_path = agents_dir.join(format!("{}.jsonl", target.0));
    let lease = store.lease_session(&session).await.expect("lease session");

    assert!(lease.fork_messages(&source, &target).await.is_err());
    assert!(lease.fork_child_messages(&source, &target, None).await.is_err());
    assert!(!source_path.exists(), "absent source history must stay absent");
    assert!(!target_path.exists(), "absent target history must stay absent");
    assert!(
        std::fs::read_dir(&agents_dir).expect("agents directory").next().is_none(),
        "case-variant both-absent forks must not create history, marker, or probe files"
    );

    lease.release().await.expect("release lease");
}

#[tokio::test]
async fn jsonl_case_variant_forks_check_markers_and_respect_observed_path_identity() {
    let temp = tempfile::tempdir().expect("temp dir");
    let store = Arc::new(direct_jsonl_store(temp.path()).await);
    let session = SessionId::new("case-variant-identity");
    let source = AgentId::new("CaseAlias");
    let target = AgentId::new("cASEaLIAS");
    store.create_session(rich_meta(&session, 1)).await.expect("create session");

    let agents_dir =
        temp.path().join("sessions").join(session.0.as_str()).join("agents");
    let source_path = agents_dir.join(format!("{}.jsonl", source.0));
    let target_path = agents_dir.join(format!("{}.jsonl", target.0));
    let pending_path = |path: &Path| {
        let mut marker = path.as_os_str().to_os_string();
        marker.push(".pending");
        PathBuf::from(marker)
    };
    let lease = store.lease_session(&session).await.expect("lease session");
    let source_history = vec![DialogMessage::user("source", 2)];
    lease
        .append_message(&source, source_history[0].clone())
        .await
        .expect("append source history");
    let source_bytes = std::fs::read(&source_path).expect("read source bytes");

    // The target spelling addresses the same entry on a case-insensitive directory and a
    // different, absent entry on a case-sensitive directory.
    let aliases_same_entry = target_path.exists();

    let target_marker = pending_path(&target_path);
    std::fs::write(&target_marker, b"").expect("create target pending marker");
    assert!(lease.fork_messages(&source, &target).await.is_err());
    assert!(lease.fork_child_messages(&source, &target, None).await.is_err());
    assert_eq!(std::fs::read(&source_path).expect("source after target marker"), source_bytes);
    assert!(target_marker.exists(), "forks must not clear a pending marker");
    if !aliases_same_entry {
        assert!(!target_path.exists(), "a pending target marker must not create its history");
    }
    std::fs::remove_file(&target_marker).expect("remove test target marker");

    let source_marker = pending_path(&source_path);
    std::fs::write(&source_marker, b"").expect("create source pending marker");
    assert!(lease.fork_messages(&source, &target).await.is_err());
    assert!(lease.fork_child_messages(&source, &target, None).await.is_err());
    assert_eq!(std::fs::read(&source_path).expect("source after source marker"), source_bytes);
    assert!(source_marker.exists(), "forks must not clear a pending marker");
    std::fs::remove_file(&source_marker).expect("remove test source marker");

    if aliases_same_entry {
        assert!(lease.fork_messages(&source, &target).await.is_ok());
        assert_eq!(std::fs::read(&source_path).expect("source after alias no-op"), source_bytes);
        assert!(lease.fork_child_messages(&source, &target, None).await.is_err());
        assert_eq!(
            std::fs::read(&source_path).expect("source after rejected child alias"),
            source_bytes
        );
    } else {
        assert!(lease.fork_messages(&source, &target).await.is_ok());
        assert_eq!(std::fs::read(&source_path).expect("source after fork"), source_bytes);
        assert!(target_path.exists(), "a distinct case-variant target must be created");
        assert_eq!(
            lease.load_messages(&target).await.expect("load ordinary fork"),
            source_history
        );
        lease
            .fork_child_messages(&source, &target, None)
            .await
            .expect("distinct case-variant histories remain forkable");
        assert_eq!(std::fs::read(&source_path).expect("source after child fork"), source_bytes);
        assert_eq!(
            lease.load_messages(&target).await.expect("load child fork"),
            source_history
        );
    }

    lease.release().await.expect("release lease");
}

/// Opaque native assistant state and tool-result errors remain exact through JSONL append/load,
/// fork, and close/reopen (`STR-API-03`).
#[tokio::test]
async fn jsonl_native_continuation_and_tool_error_survive_fork_and_reopen() {
    let temp = tempfile::tempdir().expect("temp dir");
    let session = SessionId::new("native-reopen");
    let source_agent = AgentId::new("source");
    let fork_agent = AgentId::new("fork");

    let continuation = ProviderContinuation {
        version: 1,
        provider: "anthropic".to_string(),
        model: "claude-sonnet-4-5-20250929".to_string(),
        dialect: NativeContinuationDialect::AnthropicMessages,
        scope: "tenant-account-7".to_string(),
        payload: json!({
            "id": "msg_fixture_01",
            "type": "message",
            "role": "assistant",
            "model": "claude-sonnet-4-5-20250929",
            "content": [
                {
                    "type": "thinking",
                    "thinking": "I should inspect the requested source file.",
                    "signature": "MEQCIFIXTURE_SIGNED_THINKING_SIGNATURE=="
                },
                {
                    "type": "redacted_thinking",
                    "data": "Q29uZmlkZW50aWFsIGZpeHR1cmUgYmxvY2s="
                },
                { "type": "text", "text": "I will inspect the source file." },
                {
                    "type": "tool_use",
                    "id": "call-read-library",
                    "name": "read_file",
                    "input": { "path": "src/lib.rs" }
                }
            ],
            "stop_reason": "tool_use",
            "stop_sequence": null,
            "usage": { "input_tokens": 128, "output_tokens": 37 }
        }),
        prefix: "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
            .to_string(),
    };
    let continuation_value =
        serde_json::to_value(&continuation).expect("serialize provider continuation");

    let tool_call = ToolCallRequest {
        id: "call-read-library".to_string(),
        name: "read_file".to_string(),
        arguments: json_map(&[("path", json!("src/lib.rs"))]),
    };
    let mut assistant =
        DialogMessage::assistant("I will inspect the source file.", vec![tool_call.clone()], 1_001);
    assistant
        .extra
        .insert(PROVIDER_CONTINUATION_KEY.to_string(), continuation_value.clone());

    let failed_result = ToolCallResult {
        call_id: "call-read-library".to_string(),
        name: "read_file".to_string(),
        output: "permission denied: src/lib.rs".to_string(),
        is_error: true,
        truncated: false,
        images: Vec::new(),
    };
    let provider_extra = tool_presentation_provider_extra();
    let mut tool_message = DialogMessage::tool_result(&failed_result, 1_002);
    attach_tool_presentation_provider_extra(
        &mut tool_message,
        &session,
        &source_agent,
        &tool_call,
        &failed_result,
        &provider_extra,
    );
    let messages = vec![
        DialogMessage::user("Summarize src/lib.rs.", 1_000),
        assistant,
        tool_message,
        DialogMessage::assistant(
            "I could not read the file because access was denied.",
            Vec::new(),
            1_003,
        ),
    ];

    let store = Arc::new(direct_jsonl_store(temp.path()).await);
    store.create_session(rich_meta(&session, 1)).await.expect("create session");
    let lease = store.lease_session(&session).await.expect("acquire lease");
    for message in &messages {
        lease
            .append_message(&source_agent, message.clone())
            .await
            .expect("append message");
    }
    lease
        .fork_messages(&source_agent, &fork_agent)
        .await
        .expect("fork history");
    let source_before_reopen = lease.load_messages(&source_agent).await.expect("load source");
    let fork_before_reopen = lease.load_messages(&fork_agent).await.expect("load fork");
    assert_eq!(source_before_reopen, messages);
    assert_eq!(fork_before_reopen, messages);
    assert_tool_provider_extra(
        &source_before_reopen,
        messages.len(),
        2,
        &provider_extra,
        "source before reopen",
    );
    assert_tool_provider_extra(
        &fork_before_reopen,
        messages.len(),
        2,
        &provider_extra,
        "fork before reopen",
    );
    lease.release().await.expect("release lease");
    drop(lease);
    drop(store);

    let reopened = Arc::new(direct_jsonl_store(temp.path()).await);
    let reopened_lease = reopened.lease_session(&session).await.expect("reopen lease");
    let source_history = reopened_lease
        .load_messages(&source_agent)
        .await
        .expect("reload source history");
    let fork_history = reopened_lease
        .load_messages(&fork_agent)
        .await
        .expect("reload fork history");
    assert_eq!(source_history, messages, "source history must keep its exact order");
    assert_eq!(fork_history, messages, "fork history must keep its exact order");
    assert_tool_provider_extra(
        &source_history,
        messages.len(),
        2,
        &provider_extra,
        "source reopen",
    );
    assert_tool_provider_extra(
        &fork_history,
        messages.len(),
        2,
        &provider_extra,
        "fork reopen",
    );
    assert_eq!(
        source_history[1].extra.get(PROVIDER_CONTINUATION_KEY),
        Some(&continuation_value),
        "the complete native continuation envelope must survive reopen"
    );
    assert_eq!(
        source_history[1].extra[PROVIDER_CONTINUATION_KEY]["payload"]["content"][0]["signature"],
        json!("MEQCIFIXTURE_SIGNED_THINKING_SIGNATURE=="),
        "the opaque signed field must survive reopen"
    );
    assert_eq!(
        source_history[1].extra[PROVIDER_CONTINUATION_KEY]["payload"]["content"][1]["data"],
        json!("Q29uZmlkZW50aWFsIGZpeHR1cmUgYmxvY2s="),
        "the opaque redacted field must survive reopen"
    );
    assert_eq!(
        source_history[2].extra.get(TOOL_RESULT_IS_ERROR_KEY),
        Some(&Value::Bool(true)),
        "the tool error marker must survive reopen"
    );
    reopened_lease.release().await.expect("release reopened lease");
    drop(reopened_lease);
    drop(reopened);
}

#[tokio::test]
async fn jsonl_home_default_layout_round_trips() {
    let temp = tempfile::tempdir().expect("temp dir");
    let directory = std::fs::canonicalize(temp.path()).expect("canonical workspace");
    let workspace: Arc<dyn WorkspaceStorage> = Arc::new(WorkspaceFixture::new(temp.path().join("root")));
    let harness = ws02_setup(workspace.clone(), missing_home_reader()).await;
    assert!(workspace.list().await.expect("list").is_empty());
    let session = SessionId::new("workspace-session");
    let agent = AgentId::new("main");
    assert!(harness.store.create_session(rich_meta(&session, 1)).await.is_err());
    let mut meta = rich_meta(&session, 1);
    meta.directory = Some(directory.clone());
    harness.store.create_session(meta.clone()).await.expect("create");
    harness.store.append_message(&session, &agent, DialogMessage::user("hi", 2)).await.expect("append");
    let entry = workspace.lookup(&directory).await.expect("lookup").expect("workspace");
    let session_dir = entry.root.join("sessions").join(&session.0);
    assert!(session_dir.join("meta.json").exists());
    assert!(session_dir.join("agents").join("main.jsonl").exists());
    assert!(!temp.path().join("root/local/sessions").exists());
    let mut stored: Value = serde_json::from_slice(&std::fs::read(session_dir.join("meta.json")).expect("metadata bytes")).expect("metadata json");
    stored["directory"] = json!("/not-the-workspace");
    std::fs::write(session_dir.join("meta.json"), serde_json::to_vec(&stored).expect("metadata encoding")).expect("write stale directory");
    assert_eq!(harness.store.load_session(&session).await.expect("load"), meta);
    harness.extension.shutdown(&harness.scope).await.expect("shutdown");
    drop(harness);
    let reopened = ws02_setup(workspace, missing_home_reader()).await;
    assert_eq!(reopened.store.load_session(&session).await.expect("reopen"), meta);
    assert_eq!(reopened.store.load_messages(&session, &agent).await.expect("history")[0].content, "hi");
}

#[tokio::test]
async fn ws02_offline_move_projects_directory_and_rejects_duplicate_identity() {
    let temp = tempfile::tempdir().expect("temp dir");
    let first = temp.path().join("first");
    let second = temp.path().join("second");
    std::fs::create_dir_all(&first).expect("first directory");
    std::fs::create_dir_all(&second).expect("second directory");
    let first = std::fs::canonicalize(first).expect("canonical first");
    let second = std::fs::canonicalize(second).expect("canonical second");
    let workspace: Arc<dyn WorkspaceStorage> = Arc::new(WorkspaceFixture::new(temp.path().join("root")));
    let harness = ws02_setup(workspace.clone(), missing_home_reader()).await;
    let session = SessionId::new("offline");
    let mut meta = rich_meta(&session, 1);
    meta.directory = Some(first.clone());
    harness.store.create_session(meta).await.expect("create");
    let source = workspace.lookup(&first).await.expect("lookup").expect("source");
    let target = workspace.ensure(&second).await.expect("target");
    std::fs::create_dir_all(target.root.join("sessions")).expect("sessions");
    let source_session = source.root.join("sessions").join(&session.0);
    let target_session = target.root.join("sessions").join(&session.0);
    std::fs::rename(&source_session, &target_session).expect("offline move");
    assert_eq!(harness.store.load_session(&session).await.expect("load").directory, Some(second.clone()));
    assert_eq!(harness.store.list_sessions().await.expect("list")[0].directory, Some(second.clone()));
    let lease = harness.store.lease_session(&session).await.expect("lease after move");
    lease.release().await.expect("release");
    std::fs::create_dir_all(&source_session).expect("duplicate");
    std::fs::copy(target_session.join("meta.json"), source_session.join("meta.json")).expect("copy metadata");
    assert!(harness.store.load_session(&session).await.is_err());
    assert!(harness.store.list_sessions().await.is_err());
}

#[tokio::test]
async fn ws02_moves_fence_leases_and_preserve_history() {
    let temp = tempfile::tempdir().expect("temp dir");
    let first = temp.path().join("first");
    let second = temp.path().join("second");
    let third = temp.path().join("third");
    for directory in [&first, &second, &third] {
        std::fs::create_dir_all(directory).expect("workspace directory");
    }
    let first = std::fs::canonicalize(first).expect("canonical first");
    let second = std::fs::canonicalize(second).expect("canonical second");
    let third = std::fs::canonicalize(third).expect("canonical third");
    let workspace: Arc<dyn WorkspaceStorage> = Arc::new(WorkspaceFixture::new(temp.path().join("root")));
    let harness = ws02_setup(workspace.clone(), missing_home_reader()).await;
    let session = SessionId::new("movable");
    let agent = AgentId::new("main");
    let mut meta = rich_meta(&session, 1);
    meta.directory = Some(first.clone());
    harness.store.create_session(meta).await.expect("create");
    harness.store.append_message(&session, &agent, DialogMessage::user("preserved", 2)).await.expect("append");
    let lease = harness.store.lease_session(&session).await.expect("lease");
    let cache = prompt_cache_record(1);
    assert!(lease.store_prompt_cache(&agent, std::slice::from_ref(&cache)).await.expect("store cache"));
    let namespace = rcode_protocol::DataNamespace::parse("mcp.servers").expect("namespace");
    lease.data_set(&rcode_protocol::SessionDataOwner::Session, &namespace, "server", rcode_protocol::DataExpectation::Absent, json!({"command": "srv"})).await.expect("namespace data");
    assert!(must_complete(harness.store.move_session(&session, &second)).await.is_err());
    assert!(must_complete(harness.store.relocate_workspace(&first, &third)).await.is_err());
    assert_eq!(harness.store.list_sessions().await.expect("list")[0].directory, Some(first.clone()));
    lease.release().await.expect("release");
    let source_entry = workspace.lookup(&first).await.expect("lookup").expect("source workspace");
    let cache_path = source_entry.root.join("sessions").join(&session.0).join("prompt-cache.json");
    let data_path = source_entry.root.join("sessions").join(&session.0).join("session_data.jsonl");
    let cache_before = std::fs::read(&cache_path).expect("cache bytes");
    let data_before = std::fs::read(&data_path).expect("data bytes");
    let same = harness.store.move_session(&session, &first).await.expect("same workspace");
    assert!(!same.durability_warning);
    assert_eq!(std::fs::read(&cache_path).expect("cache after no-op"), cache_before);
    let lease = harness.store.lease_session(&session).await.expect("lease after no-op");
    assert_eq!(lease.load_prompt_cache(&agent).await.expect("cache after no-op"), vec![cache.clone()]);
    lease.release().await.expect("release");
    let relocated = harness.store.relocate_workspace(&first, &third).await.expect("relocate");
    assert!(!relocated.durability_warning);
    assert_eq!(relocated.value.id, source_entry.id);
    assert_eq!(relocated.value.root, source_entry.root);
    assert_eq!(relocated.value.directory, third.clone());
    assert_eq!(std::fs::read(&cache_path).expect("cache after relocate"), cache_before);
    assert_eq!(std::fs::read(&data_path).expect("data after relocate"), data_before);
    let lease = harness.store.lease_session(&session).await.expect("lease after relocate");
    assert_eq!(lease.load_prompt_cache(&agent).await.expect("warm cache after relocate"), vec![cache]);
    assert_eq!(lease.data_get(&rcode_protocol::SessionDataOwner::Session, &namespace, "server").await.expect("namespace after relocate").expect("entry").value, json!({"command": "srv"}));
    lease.release().await.expect("release");
    let moved = harness.store.move_session(&session, &second).await.expect("move");
    assert!(!moved.durability_warning);
    assert_eq!(moved.value.directory, Some(second.clone()));
    assert!(!source_entry.root.join("sessions").join(&session.0).exists());
    let lease = harness.store.lease_session(&session).await.expect("lease after move");
    assert!(lease.load_prompt_cache(&agent).await.expect("cache after move").is_empty());
    assert_eq!(lease.data_get(&rcode_protocol::SessionDataOwner::Session, &namespace, "server").await.expect("namespace after move").expect("entry").value, json!({"command": "srv"}));
    lease.release().await.expect("release");
    assert_eq!(harness.store.load_messages(&session, &agent).await.expect("history")[0].content, "preserved");
}

#[tokio::test]
async fn ws02_legacy_layout_is_inert_and_custom_backends_do_not_move() {
    let temp = tempfile::tempdir().expect("temp dir");
    let legacy = temp.path().join("root/local/sessions/legacy/data");
    std::fs::create_dir_all(&legacy).expect("legacy directory");
    std::fs::write(legacy.join("meta.json"), b"legacy bytes").expect("legacy metadata");
    let workspace: Arc<dyn WorkspaceStorage> = Arc::new(WorkspaceFixture::new(temp.path().join("root")));
    let harness = ws02_setup(workspace.clone(), missing_home_reader()).await;
    assert!(harness.store.list_sessions().await.expect("list").is_empty());
    assert!(harness.store.load_session(&SessionId::new("legacy")).await.is_err());
    assert_eq!(std::fs::read(legacy.join("meta.json")).expect("legacy bytes"), b"legacy bytes");
    let directory = std::fs::canonicalize(temp.path()).expect("canonical workspace");
    let memory = setup(memory_config()).await;
    let custom = setup(jsonl_config(&temp.path().join("custom"))).await;
    for store in [&memory.store, &custom.store] {
        let session = SessionId::new("independent");
        let mut meta = rich_meta(&session, 1);
        meta.directory = Some(directory.clone());
        store.create_session(meta.clone()).await.expect("create");
        assert!(store.move_session(&session, &directory).await.is_err());
        assert!(store.relocate_workspace(&directory, &directory).await.is_err());
        assert_eq!(store.load_session(&session).await.expect("load"), meta);
    }
    assert!(workspace.list().await.expect("list").is_empty());
}

#[tokio::test]
async fn ws02_pending_create_blocks_relocation_and_colliding_transfer() {
    let temp = tempfile::tempdir().expect("temp dir");
    let first = temp.path().join("first");
    let second = temp.path().join("second");
    std::fs::create_dir_all(&first).expect("first");
    std::fs::create_dir_all(&second).expect("second");
    let first = std::fs::canonicalize(first).expect("canonical first");
    let second = std::fs::canonicalize(second).expect("canonical second");
    let workspace: Arc<dyn WorkspaceStorage> = Arc::new(WorkspaceFixture::new(temp.path().join("root")));
    let harness = ws02_setup(workspace.clone(), missing_home_reader()).await;
    let session = SessionId::new("pending-create");
    let mut meta = rich_meta(&session, 1);
    meta.directory = Some(first.clone());
    harness.store.create_session(meta).await.expect("create");
    let registry = crate::locks::pending_creates(&workspace);
    registry.lock().expect("pending registry").push(crate::locks::PendingCreate { id: session.clone(), directory: first.clone() });
    assert!(must_complete(harness.store.relocate_workspace(&first, &second)).await.is_err());
    assert_eq!(workspace.lookup(&first).await.expect("lookup").expect("entry").directory, first);
    assert!(must_complete(harness.store.move_session(&session, &second)).await.is_err());
    registry.lock().expect("pending registry").clear();
    assert_eq!(harness.store.load_session(&session).await.expect("load").directory, Some(first));
}

#[tokio::test]
async fn ws02_inflight_create_blocks_relocation_and_cancellation_cleans_registry() {
    let temp = tempfile::tempdir().expect("temp dir");
    let first = temp.path().join("first");
    let second = temp.path().join("second");
    std::fs::create_dir_all(&first).expect("first");
    std::fs::create_dir_all(&second).expect("second");
    let first = std::fs::canonicalize(first).expect("canonical first");
    let second = std::fs::canonicalize(second).expect("canonical second");
    let workspace: Arc<dyn WorkspaceStorage> = Arc::new(WorkspaceFixture::new(temp.path().join("root")));
    workspace.ensure(&first).await.expect("pre-create binding");
    let store = crate::jsonl::JsonlSessionStore::open_workspace_for_test(workspace.clone()).await.expect("workspace store");
    let gate = Arc::new(crate::jsonl::CreationPauseGate::new());
    store.install_creation_pause(Arc::clone(&gate));


    let cancelled_id = SessionId::new("cancelled-create");
    let mut cancelled_meta = rich_meta(&cancelled_id, 1);
    cancelled_meta.directory = Some(first.clone());
    let creating_store = Arc::clone(&store);
    let cancelled_task = tokio::spawn(async move { creating_store.create_session(cancelled_meta).await });
    gate.wait_entered().await;
    assert!(crate::locks::lock_or_recover(&crate::locks::pending_creates(&workspace)).iter().any(|entry| entry.id == cancelled_id));
    assert!(must_complete(store.relocate_workspace_storage(&first, &second)).await.is_err());
    assert_eq!(workspace.lookup(&first).await.expect("lookup").expect("entry").directory, first);
    cancelled_task.abort();
    assert!(cancelled_task.await.is_err());
    must_complete(store.wait_pending_create_removed(&cancelled_id)).await;
    assert!(must_complete(store.relocate_workspace_storage(&first, &second)).await.is_ok());
    assert!(must_complete(store.relocate_workspace_storage(&second, &first)).await.is_ok());

    let committed_id = SessionId::new("committed-create");
    let second_gate = Arc::new(crate::jsonl::CreationPauseGate::new());
    store.install_creation_pause(Arc::clone(&second_gate));
    let mut committed_meta = rich_meta(&committed_id, 1);
    committed_meta.directory = Some(first.clone());
    let creating_store = Arc::clone(&store);
    let committed_task = tokio::spawn(async move { creating_store.create_session(committed_meta).await });
    second_gate.wait_entered().await;
    assert!(must_complete(store.relocate_workspace_storage(&first, &second)).await.is_err());
    assert!(must_complete(store.move_session_workspace(&committed_id, &second)).await.is_err());
    second_gate.release();
    committed_task.await.expect("join").expect("committed create");
    must_complete(store.wait_pending_create_removed(&committed_id)).await;
    assert_eq!(store.load_session(&committed_id).await.expect("load").directory, Some(first));
}

#[tokio::test]
async fn explicit_data_dir_takes_precedence_over_registered_data_root() {
    let temp = tempfile::tempdir().expect("temp dir");
    let explicit = temp.path().join("explicit-store");
    let root_path = temp.path().join("service-root");
    let root = DataRoot::new(root_path.clone()).expect("absolute data root");
    let config = jsonl_config(&explicit);

    let harness =
        setup_with_data_root_inputs(config, missing_home_reader(), Some(root)).await;
    let session = SessionId::new("explicit-wins");
    let agent = AgentId::new("main");
    harness.store.create_session(rich_meta(&session, 1)).await.expect("create");
    harness
        .store
        .append_message(&session, &agent, DialogMessage::user("hi", 2))
        .await
        .expect("append");

    let sessions_root = explicit.join("sessions");
    assert!(
        tokio::fs::metadata(sessions_root.join(session.0.as_str()).join("meta.json"))
            .await
            .is_ok(),
        "explicit data_dir layout must be preserved"
    );
    assert!(
        tokio::fs::metadata(sessions_root.join(format!("{}.lock", session.0))).await.is_err(),
        "explicit layout creates no sibling lock file"
    );
    assert!(
        !root_path.join("local").exists(),
        "registered DataRoot must not override explicit data_dir"
    );
}

#[tokio::test]
async fn memory_backend_ignores_registered_data_root_and_fallback_inputs() {
    let temp = tempfile::tempdir().expect("temp dir");
    let root_path = temp.path().join("unused-root");
    let root = DataRoot::new(root_path.clone()).expect("absolute data root");
    let harness =
        setup_with_data_root_inputs(memory_config(), missing_home_reader(), Some(root)).await;
    let session = SessionId::new("memory-root");
    let agent = AgentId::new("main");
    harness.store.create_session(rich_meta(&session, 1)).await.expect("create");
    harness
        .store
        .append_message(&session, &agent, DialogMessage::user("hi", 2))
        .await
        .expect("append");
    assert_eq!(harness.store.load_messages(&session, &agent).await.expect("load").len(), 1);
    assert!(
        !root_path.exists(),
        "Memory must not resolve or create a DataRoot layout"
    );
}

#[tokio::test]
async fn memory_turn_journal_survives_message_appends_and_is_deleted_with_session() {
    let harness = setup(memory_config()).await;
    let session = SessionId::new("memory-turn-journal");
    let expected = exercise_turn_journal(&*harness.store, &session).await;

    let lease = harness.store.lease_session(&session).await.expect("reacquire metrics lease");
    assert_eq!(
        lease.summarize_turn_metrics().await.expect("reloaded summary"),
        Some(expected)
    );
    lease.release().await.expect("release metrics lease");
    assert_eq!(
        harness.store.delete_session(&session).await.expect("delete metrics session"),
        StoreDeleteOutcome::Deleted
    );
    harness
        .store
        .create_session(rich_meta(&session, 200))
        .await
        .expect("recreate metrics session");
    let lease = harness.store.lease_session(&session).await.expect("lease recreated session");
    assert_eq!(
        lease.summarize_turn_metrics().await.expect("empty recreated summary"),
        Some(TurnMetricsSummary {
            subagent_totals: Some(TurnMetricsTotals::default()),
            ..TurnMetricsSummary::default()
        })
    );
    lease.release().await.expect("release recreated lease");
}

#[tokio::test]
async fn jsonl_turn_journal_round_trips_and_is_deleted_with_session() {
    let temp = tempfile::tempdir().expect("temp dir");
    let mut config = jsonl_config(temp.path());
    config.fsync_on_append = true;
    let harness = setup(config.clone()).await;
    let session = SessionId::new("jsonl-turn-journal");
    let expected = exercise_turn_journal(&*harness.store, &session).await;
    let child = ChildConversation {
        child_agent_id: AgentId::new("metrics-child"),
        parent_agent_id: AgentId::new("metrics-root"),
        role: Some("worker".to_string()),
        title: Some("Metrics child".to_string()),
        context_mode: ContextMode::SharedWorkspace,
        created_at: None,
        resumed_at: None,
    };
    let lease = harness.store.lease_session(&session).await.expect("metrics child lease");
    assert!(lease.register_child_conversation(&child).await.expect("register child"));
    lease.release().await.expect("release metrics child lease");
    let journal_path = temp
        .path()
        .join("sessions")
        .join(&session.0)
        .join("turns.jsonl");
    let journal = std::fs::read_to_string(&journal_path).expect("read durable turn journal");
    assert_eq!(journal.lines().count(), 4);
    let mut record_ids: Vec<String> = journal
        .lines()
        .map(|line| {
            serde_json::from_str::<TurnMetricsRecord>(line)
                .expect("parse durable journal record")
                .record_id
        })
        .collect();
    record_ids.sort();
    assert_eq!(
        record_ids,
        vec![
            "child-record".to_string(),
            "root-record".to_string(),
            "sibling-a".to_string(),
            "sibling-b".to_string(),
        ],
        "the duplicate execution is not appended"
    );
    assert!(!journal_path.with_file_name(".turns.jsonl.pending").exists());
    drop(harness);

    let reopened = setup(config).await;
    let lease = reopened.store.lease_session(&session).await.expect("reopen metrics lease");
    let summary = lease
        .summarize_turn_metrics()
        .await
        .expect("reopened summary")
        .expect("official store supports turn metrics");
    assert_eq!(summary, expected);
    let summary_cache = summary
        .totals
        .cache_usage
        .as_ref()
        .expect("reopened paired cache usage");
    assert_eq!(summary_cache.input_tokens, 40);
    assert_eq!(summary_cache.cache_read_input_tokens, 8);
    assert_eq!(summary_cache.reported_responses, 4);
    assert!(!summary_cache.overflowed);
    let subagent_cache = summary
        .subagent_totals
        .as_ref()
        .expect("new summaries record child totals")
        .cache_usage
        .as_ref()
        .expect("reopened child paired cache usage");
    assert_eq!(subagent_cache.input_tokens, 30);
    assert_eq!(subagent_cache.cache_read_input_tokens, 6);
    assert_eq!(subagent_cache.reported_responses, 3);
    assert!(!subagent_cache.overflowed);
    assert_eq!(
        lease
            .load_messages(&AgentId::new("metrics-root"))
            .await
            .expect("reopened complete history"),
        vec![DialogMessage::user("old", 1), DialogMessage::user("new", 2)]
    );
    assert_eq!(
        lease
            .load_child_conversation(&child.child_agent_id)
            .await
            .expect("reopened child registration"),
        Some(child)
    );
    lease.release().await.expect("release reopened lease");
    let unterminated = journal.strip_suffix('\n').expect("journal terminator").to_string();
    std::fs::write(&journal_path, unterminated.as_bytes())
        .expect("remove final record terminator");
    let lease = reopened.store.lease_session(&session).await.expect("lease unterminated journal");
    assert!(
        lease.summarize_turn_metrics().await.is_err(),
        "a parseable record without its JSONL boundary is rejected"
    );
    assert!(
        lease
            .record_turn_metrics(&turn_metrics_record(
                "rejected-after-unterminated",
                None,
                &AgentId::new("metrics-root"),
            ))
            .await
            .is_err(),
        "append does not repair an unterminated tail"
    );
    lease.release().await.expect("release unterminated journal lease");
    assert_eq!(
        std::fs::read(&journal_path).expect("reread unterminated journal"),
        unterminated.as_bytes(),
        "the unterminated tail remains byte-identical"
    );
    std::fs::write(&journal_path, journal.as_bytes()).expect("restore terminated journal");
    let mut corrupt = journal.as_bytes().to_vec();
    corrupt.extend_from_slice(b"{\"record_id\":");
    std::fs::write(&journal_path, &corrupt).expect("write invalid trailing record");
    let lease = reopened.store.lease_session(&session).await.expect("lease corrupt journal");
    assert!(
        lease.summarize_turn_metrics().await.is_err(),
        "an invalid trailing record is never silently counted"
    );
    assert!(
        lease
            .record_turn_metrics(&turn_metrics_record(
                "rejected-after-corruption",
                None,
                &AgentId::new("metrics-root"),
            ))
            .await
            .is_err(),
        "an append never hides an invalid trailing record"
    );
    lease.release().await.expect("release corrupt journal lease");
    assert_eq!(
        std::fs::read(&journal_path).expect("reread corrupt journal"),
        corrupt,
        "invalid journal operations do not repair or truncate bytes"
    );
    std::fs::write(&journal_path, journal.as_bytes()).expect("restore valid journal bytes");
    assert_eq!(
        reopened.store.delete_session(&session).await.expect("delete metrics session"),
        StoreDeleteOutcome::Deleted
    );
    assert!(!journal_path.exists(), "session deletion removes its turn journal");
    reopened
        .store
        .create_session(rich_meta(&session, 200))
        .await
        .expect("recreate metrics session");
    let lease = reopened.store.lease_session(&session).await.expect("lease recreated session");
    assert_eq!(
        lease.summarize_turn_metrics().await.expect("empty recreated summary"),
        Some(TurnMetricsSummary {
            subagent_totals: Some(TurnMetricsTotals::default()),
            ..TurnMetricsSummary::default()
        })
    );
    lease.release().await.expect("release recreated lease");
}

#[tokio::test]
async fn jsonl_turn_journal_persists_ordered_intervals_without_second_journal() {
    let temp = tempfile::tempdir().expect("temp dir");
    let config = jsonl_config(temp.path());
    let harness = setup(config.clone()).await;
    let session = SessionId::new("jsonl-turn-intervals");
    harness
        .store
        .create_session(rich_meta(&session, 100))
        .await
        .expect("create interval metrics session");
    let root_agent = AgentId::new("interval-root");
    let lease = harness.store.lease_session(&session).await.expect("interval metrics lease");
    let mut record = turn_metrics_record("interval-record", None, &root_agent);
    record.intervals = vec![
        TurnInterval {
            record_id: "interval-record".to_string(),
            index: 0,
            tool_execution_id: Some("tool-exec-1".to_string()),
            duration_ms: 7,
            completed_at_ms: 90,
            totals: TurnMetricsTotals {
                completed_responses: 1,
                tool_successes: 1,
                ..TurnMetricsTotals::default()
            },
        },
        TurnInterval {
            record_id: "interval-record".to_string(),
            index: 1,
            tool_execution_id: None,
            duration_ms: 18,
            completed_at_ms: 100,
            totals: TurnMetricsTotals::default(),
        },
    ];
    assert!(lease.record_turn_metrics(&record).await.expect("record interval metrics"));

    let mut out_of_order = record.clone();
    out_of_order.intervals.swap(0, 1);
    assert!(
        lease.record_turn_metrics(&out_of_order).await.is_err(),
        "intervals must remain in contiguous zero-based order"
    );
    let mut wrong_identity = record.clone();
    wrong_identity.record_id = "another-record".to_string();
    assert!(
        lease.record_turn_metrics(&wrong_identity).await.is_err(),
        "intervals must bind their enclosing execution record ID"
    );
    lease.release().await.expect("release interval metrics lease");

    let session_dir = temp.path().join("sessions").join(session.0.as_str());
    let journal_path = session_dir.join("turns.jsonl");
    let journal = std::fs::read_to_string(&journal_path).expect("read interval journal");
    assert_eq!(journal.lines().count(), 1, "rejected intervals are never appended");
    let mut entries = std::fs::read_dir(&session_dir)
        .expect("read session directory")
        .map(|entry| {
            entry
                .expect("read session directory entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .filter(|name| name.as_str() != "agents")
        .collect::<Vec<_>>();
    entries.sort();
    assert_eq!(
        entries,
        vec!["meta.json".to_string(), "turns.jsonl".to_string()],
        "intervals are stored only in the sole execution journal"
    );
    drop(harness);

    let reopened = setup(config).await;
    let lease = reopened.store.lease_session(&session).await.expect("reopen interval lease");
    let summary = lease
        .summarize_turn_metrics()
        .await
        .expect("summarize reopened interval metrics")
        .expect("official store supports turn metrics");
    let stored = summary.last_root_turn.expect("reopened root turn");
    assert_eq!(stored.intervals, record.intervals);

    let page = lease
        .load_turn_metrics_page(None, 64)
        .await
        .expect("read reopened interval page")
        .expect("official store supports metrics pages");
    assert_eq!(page.records.len(), 1);
    assert_eq!(page.records[0].record.intervals, record.intervals);
    assert_eq!(page.records[0].total_tokens, Some(14));

    let exact = lease
        .load_turn_metrics_by_record_ids(&["interval-record".to_string()])
        .await
        .expect("read reopened exact interval metrics")
        .expect("official store supports exact metric batches");
    assert_eq!(exact.len(), 1);
    assert_eq!(exact[0].record.intervals, record.intervals);
    lease.release().await.expect("release reopened interval lease");
}

#[tokio::test]
async fn memory_child_conversation_registry_is_session_scoped_and_deleted() {
    let harness = setup(memory_config()).await;
    let session = SessionId::new("memory-child-registry");
    let other_session = SessionId::new("memory-child-registry-other");
    let (conversation, other_conversation) =
        exercise_child_registry(&*harness.store, &session, &other_session).await;

    assert_eq!(
        harness.store.delete_session(&session).await.expect("delete child registry session"),
        StoreDeleteOutcome::Deleted
    );
    harness
        .store
        .create_session(rich_meta(&session, 300))
        .await
        .expect("recreate child registry session");
    let lease = harness.store.lease_session(&session).await.expect("lease recreated session");
    assert_eq!(
        lease
            .load_child_conversation(&conversation.child_agent_id)
            .await
            .expect("load after registry deletion"),
        None
    );
    lease.release().await.expect("release recreated registry lease");

    let lease = harness.store.lease_session(&other_session).await.expect("lease other session");
    assert_eq!(
        lease
            .load_child_conversation(&other_conversation.child_agent_id)
            .await
            .expect("load untouched other session registration"),
        Some(other_conversation)
    );
    lease.release().await.expect("release other registry lease");
}

#[tokio::test]
async fn jsonl_child_conversation_registry_is_durable_and_fail_closed() {
    let temp = tempfile::tempdir().expect("temp dir");
    let mut config = jsonl_config(temp.path());
    config.fsync_on_append = true;
    let harness = setup(config.clone()).await;
    let session = SessionId::new("jsonl-child-registry");
    let other_session = SessionId::new("jsonl-child-registry-other");
    let (conversation, other_conversation) =
        exercise_child_registry(&*harness.store, &session, &other_session).await;
    let conflicting = ChildConversation {
        title: Some("Renamed child".to_string()),
        ..conversation.clone()
    };

    let registry_path = temp
        .path()
        .join("sessions")
        .join(&session.0)
        .join("children.jsonl");
    let original = std::fs::read(&registry_path).expect("read durable child registry");
    assert!(original.ends_with(b"\n"), "registry records are newline terminated");
    assert_eq!(std::str::from_utf8(&original).unwrap().lines().count(), 1);

    let reopened = setup(config).await;
    let lease = reopened
        .store
        .lease_session(&session)
        .await
        .expect("lease reopened registry session");
    assert_eq!(
        lease
            .load_child_conversation(&conversation.child_agent_id)
            .await
            .expect("load reopened child registration"),
        Some(conversation.clone())
    );
    lease.release().await.expect("release reopened registry lease");
    let mut legacy_record: Value = serde_json::from_slice(&original[..original.len() - 1])
        .expect("parse child registration");
    legacy_record
        .as_object_mut()
        .expect("child registration object")
        .remove("title");
    let mut legacy_bytes = serde_json::to_vec(&legacy_record).expect("encode legacy registration");
    legacy_bytes.push(b'\n');
    std::fs::write(&registry_path, &legacy_bytes).expect("write legacy registration");
    let mut legacy_conversation = conversation.clone();
    legacy_conversation.title = None;
    let lease = reopened
        .store
        .lease_session(&session)
        .await
        .expect("lease legacy registry session");
    assert_eq!(
        lease
            .load_child_conversation(&conversation.child_agent_id)
            .await
            .expect("load legacy child registration"),
        Some(legacy_conversation)
    );
    assert!(
        lease.register_child_conversation(&conversation).await.is_err(),
        "a legacy registration without a title cannot be renamed"
    );
    lease.release().await.expect("release legacy registry lease");
    assert_eq!(
        std::fs::read(&registry_path).expect("reread legacy registry"),
        legacy_bytes,
        "legacy registration reads and rejected renames preserve the original bytes"
    );
    std::fs::write(&registry_path, &original).expect("restore titled registration");

    let lease = reopened
        .store
        .lease_session(&other_session)
        .await
        .expect("lease other registry session");
    assert_eq!(
        lease
            .load_child_conversation(&other_conversation.child_agent_id)
            .await
            .expect("load other session child after reopen"),
        Some(other_conversation)
    );
    lease.release().await.expect("release other registry lease");

    let unterminated = original[..original.len() - 1].to_vec();
    std::fs::write(&registry_path, &unterminated).expect("remove registry record terminator");
    let lease = reopened
        .store
        .lease_session(&session)
        .await
        .expect("lease unterminated registry");
    assert!(
        lease
            .load_child_conversation(&AgentId::new("child-agent"))
            .await
            .is_err(),
        "an incomplete child record is rejected"
    );
    assert!(
        lease.register_child_conversation(&conflicting).await.is_err(),
        "registration never repairs an incomplete child record"
    );
    lease.release().await.expect("release unterminated registry lease");
    assert_eq!(
        std::fs::read(&registry_path).expect("reread unterminated registry"),
        unterminated,
        "invalid registry operations preserve existing bytes"
    );

    let mut conflicting_records = original.clone();
    conflicting_records.extend_from_slice(
        &serde_json::to_vec(&conflicting).expect("encode conflicting registry record"),
    );
    conflicting_records.push(b'\n');
    for (invalid_records, context) in [
        (b"{invalid}\n".to_vec(), "invalid JSON record"),
        (conflicting_records, "conflicting persisted child identity"),
    ] {
        std::fs::write(&registry_path, &invalid_records).expect("write invalid registry records");
        let lease = reopened
            .store
            .lease_session(&session)
            .await
            .expect("lease invalid child registry");
        assert!(
            lease
                .load_child_conversation(&AgentId::new("child-agent"))
                .await
                .is_err(),
            "{context} is rejected"
        );
        assert!(
            lease.register_child_conversation(&conflicting).await.is_err(),
            "{context} is not overwritten by registration"
        );
        lease.release().await.expect("release invalid child registry lease");
        assert_eq!(
            std::fs::read(&registry_path).expect("reread invalid registry"),
            invalid_records,
            "{context} remains byte-intact"
        );
    }

    std::fs::write(&registry_path, &original).expect("restore valid child registry");
    assert_eq!(
        reopened
            .store
            .delete_session(&session)
            .await
            .expect("delete child registry session"),
        StoreDeleteOutcome::Deleted
    );
    assert!(!registry_path.exists(), "session deletion removes child registrations");
    reopened
        .store
        .create_session(rich_meta(&session, 300))
        .await
        .expect("recreate deleted registry session");
    assert!(!registry_path.exists(), "recreated session has no registry file");
    let lease = reopened
        .store
        .lease_session(&session)
        .await
        .expect("lease recreated registry session");
    assert_eq!(
        lease
            .load_child_conversation(&AgentId::new("child-agent"))
            .await
            .expect("load child registry after deletion"),
        None
    );
    lease.release().await.expect("release recreated registry lease");
}

#[tokio::test]
async fn path_traversal_ids_are_rejected_with_config_errors() {
    let temp = tempfile::tempdir().expect("temp dir");
    let memory = setup(memory_config()).await;
    let jsonl = setup(jsonl_config(temp.path())).await;
    let safe_session = SessionId::new("safe-session");
    let safe_agent = AgentId::new("main");

    for store in [&memory.store, &jsonl.store] {
        store
            .create_session(rich_meta(&safe_session, 1))
            .await
            .expect("create safe session");
        for illegal in [
            "../escape",
            "..",
            ".",
            "",
            "nested/agent",
            "agent with space",
            "back\\slash",
            "line\nbreak",
        ] {
            let session = SessionId::new(illegal);
            let agent = AgentId::new(illegal);
            assert!(
                matches!(
                    store.create_session(rich_meta(&session, 2)).await,
                    Err(CoreError::Config(_))
                ),
                "create_session accepted {illegal:?}"
            );
            assert!(
                matches!(store.delete_session(&session).await, Err(CoreError::Config(_))),
                "delete_session accepted {illegal:?}"
            );
            assert!(
                matches!(
                    store.append_message(&session, &safe_agent, DialogMessage::user("x", 0)).await,
                    Err(CoreError::Config(_))
                ),
                "append_message accepted session {illegal:?}"
            );
            assert!(
                matches!(
                    store.append_message(&safe_session, &agent, DialogMessage::user("x", 0)).await,
                    Err(CoreError::Config(_))
                ),
                "append_message accepted agent {illegal:?}"
            );
            assert!(
                matches!(
                    store.load_messages(&session, &safe_agent).await,
                    Err(CoreError::Config(_))
                ),
                "load_messages accepted session {illegal:?}"
            );
            assert!(
                matches!(
                    store.load_messages(&safe_session, &agent).await,
                    Err(CoreError::Config(_))
                ),
                "load_messages accepted agent {illegal:?}"
            );
            assert!(
                matches!(
                    store.fork_messages(&session, &safe_agent, &safe_agent).await,
                    Err(CoreError::Config(_))
                ),
                "fork_messages accepted session {illegal:?}"
            );
            assert!(
                matches!(
                    store.fork_messages(&safe_session, &agent, &safe_agent).await,
                    Err(CoreError::Config(_))
                ),
                "fork_messages accepted source agent {illegal:?}"
            );
            assert!(
                matches!(
                    store.fork_messages(&safe_session, &safe_agent, &agent).await,
                    Err(CoreError::Config(_))
                ),
                "fork_messages accepted target agent {illegal:?}"
            );
        }
        assert_eq!(store.list_sessions().await.expect("safe list").len(), 1);
    }

    // Nothing escaped the data directory and no illegal session directory was created.
    let sessions_root = temp.path().join("sessions");
    for escaped in ["escape", "nested", "agent with space"] {
        assert!(
            !temp.path().join(escaped).exists(),
            "path traversal created {escaped:?}"
        );
        assert!(
            !sessions_root.join(escaped).exists(),
            "illegal id created a session directory {escaped:?}"
        );
    }
    let mut entries = tokio::fs::read_dir(&sessions_root).await.expect("sessions dir");
    let mut names = Vec::new();
    while let Some(entry) = entries.next_entry().await.expect("dir entry") {
        names.push(entry.file_name());
    }
    names.sort();
    assert_eq!(
        names,
        vec![std::ffi::OsString::from("safe-session")],
        "only the safe session directory may exist and no lock file is created"
    );
}

fn spawn_appenders(
    store: &Arc<dyn SessionStore>,
    sessions: &'static [&'static str],
    agents: &'static [&'static str],
    per_agent: usize,
) -> Vec<tokio::task::JoinHandle<()>> {
    let barrier = Arc::new(tokio::sync::Barrier::new(sessions.len() * agents.len()));
    let mut tasks = Vec::with_capacity(sessions.len() * agents.len());
    for session in sessions {
        for agent in agents {
            let store = Arc::clone(store);
            let barrier = Arc::clone(&barrier);
            tasks.push(tokio::spawn(async move {
                let _ = barrier.wait().await;
                for index in 0..per_agent {
                    let message =
                        DialogMessage::user(format!("{session}/{agent}/{index}"), index as u64);
                    store
                        .append_message(&SessionId::new(*session), &AgentId::new(*agent), message)
                        .await
                        .expect("concurrent append");
                }
            }));
        }
    }
    tasks
}

async fn assert_per_agent_order(
    store: &dyn SessionStore,
    sessions: &[&str],
    agents: &[&str],
    per_agent: usize,
) {
    for session in sessions {
        for agent in agents {
            let messages = store
                .load_messages(&SessionId::new(*session), &AgentId::new(*agent))
                .await
                .expect("load concurrent history");
            assert_eq!(messages.len(), per_agent, "unexpected count for {session}/{agent}");
            for (index, message) in messages.iter().enumerate() {
                assert_eq!(message.content, format!("{session}/{agent}/{index}"));
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_concurrent_appends_stay_ordered_per_agent() {
    const SESSIONS: &[&str] = &["m-a", "m-b"];
    const AGENTS: &[&str] = &["main", "worker"];
    const PER_AGENT: usize = 16;

    let harness = setup(memory_config()).await;
    for session in SESSIONS {
        harness
            .store
            .create_session(rich_meta(&SessionId::new(*session), 1))
            .await
            .expect("create");
    }
    for task in spawn_appenders(&harness.store, SESSIONS, AGENTS, PER_AGENT) {
        task.await.expect("append task");
    }
    assert_per_agent_order(&*harness.store, SESSIONS, AGENTS, PER_AGENT).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn jsonl_concurrent_appends_persist_without_corruption() {
    const SESSIONS: &[&str] = &["session-a", "session-b", "session-c"];
    const AGENTS: &[&str] = &["main", "researcher"];
    const PER_AGENT: usize = 20;

    let temp = tempfile::tempdir().expect("temp dir");
    let config = jsonl_config(temp.path());
    let harness = setup(config.clone()).await;
    for session in SESSIONS {
        harness
            .store
            .create_session(rich_meta(&SessionId::new(*session), 10))
            .await
            .expect("create");
    }
    for task in spawn_appenders(&harness.store, SESSIONS, AGENTS, PER_AGENT) {
        task.await.expect("append task");
    }
    assert_per_agent_order(&*harness.store, SESSIONS, AGENTS, PER_AGENT).await;

    // Every raw line is one complete JSON record in per-agent append order.
    for session in SESSIONS {
        for agent in AGENTS {
            let path = temp
                .path()
                .join("sessions")
                .join(session)
                .join("agents")
                .join(format!("{agent}.jsonl"));
            let encoded = tokio::fs::read(&path).await.expect("read jsonl");
            assert_eq!(encoded.last(), Some(&b'\n'), "missing newline in {}", path.display());
            let text = std::str::from_utf8(&encoded).expect("utf-8 jsonl");
            let lines = text.lines().collect::<Vec<_>>();
            assert_eq!(lines.len(), PER_AGENT);
            for (index, line) in lines.iter().enumerate() {
                let message: DialogMessage =
                    serde_json::from_str(line).expect("complete json line");
                assert_eq!(message.content, format!("{session}/{agent}/{index}"));
            }
        }
    }

    // Reopening from the explicit `data_dir` reproduces the histories exactly.
    harness.extension.shutdown(&harness.scope).await.expect("flush");
    drop(harness);
    let reopened = setup(config).await;
    assert_eq!(
        reopened.store.list_sessions().await.expect("list").len(),
        SESSIONS.len()
    );
    assert_per_agent_order(&*reopened.store, SESSIONS, AGENTS, PER_AGENT).await;
}

/// Exercises concurrent duplicate `create_session` calls: exactly one wins, the rest fail as
/// `External` duplicates, and the winning metadata plus later history remain intact.
async fn assert_concurrent_duplicate_creates(harness: &Harness) {
    const TASKS: u64 = 6;
    let session = SessionId::new("contended");
    let barrier = Arc::new(tokio::sync::Barrier::new(TASKS as usize));
    let mut tasks = Vec::with_capacity(TASKS as usize);
    for candidate in 0..TASKS {
        let store = Arc::clone(&harness.store);
        let barrier = Arc::clone(&barrier);
        let session = session.clone();
        let created_at = 1_000 + candidate;
        tasks.push(tokio::spawn(async move {
            let _ = barrier.wait().await;
            match store.create_session(rich_meta(&session, created_at)).await {
                Ok(()) => Some(created_at),
                Err(CoreError::External { extension, .. }) => {
                    assert_eq!(extension, "session_store");
                    None
                }
                Err(other) => panic!("unexpected duplicate-create error: {other:?}"),
            }
        }));
    }
    let mut winners = Vec::new();
    for task in tasks {
        if let Some(created_at) = task.await.expect("create task") {
            winners.push(created_at);
        }
    }
    assert_eq!(winners.len(), 1, "exactly one concurrent create may win");

    let sessions = harness.store.list_sessions().await.expect("list sessions");
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].created_at_ms, winners[0]);

    let agent = AgentId::new("main");
    harness
        .store
        .append_message(&session, &agent, DialogMessage::user("after", 1))
        .await
        .expect("append after duplicate rejects");
    assert_eq!(
        harness.store.load_messages(&session, &agent).await.expect("history").len(),
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_concurrent_duplicate_creates_accept_one() {
    let harness = setup(memory_config()).await;
    assert_concurrent_duplicate_creates(&harness).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_concurrent_duplicate_creates_accept_one() {
    let temp = tempfile::tempdir().expect("temp dir");
    let harness = setup(jsonl_config(temp.path())).await;
    assert_concurrent_duplicate_creates(&harness).await;

    // No temporary artifacts survive the winning metadata commit.
    let session_dir = temp.path().join("sessions").join("contended");
    let mut entries = tokio::fs::read_dir(&session_dir).await.expect("session dir");
    while let Some(entry) = entries.next_entry().await.expect("entry") {
        assert!(
            !entry.file_name().to_string_lossy().contains(".tmp."),
            "leftover temporary file in session dir"
        );
    }
}

#[tokio::test]
async fn jsonl_normal_appends_are_append_only() {
    let temp = tempfile::tempdir().expect("temp dir");
    let harness = setup(jsonl_config(temp.path())).await;
    let session = SessionId::new("append-only");
    let agent = AgentId::new("main");
    harness.store.create_session(rich_meta(&session, 1)).await.expect("create");

    harness
        .store
        .append_message(&session, &agent, DialogMessage::user("first", 1))
        .await
        .expect("append first");
    let path = temp
        .path()
        .join("sessions")
        .join("append-only")
        .join("agents")
        .join("main.jsonl");
    let first = tokio::fs::read(&path).await.expect("first bytes");

    harness
        .store
        .append_message(&session, &agent, DialogMessage::user("second", 2))
        .await
        .expect("append second");
    let second = tokio::fs::read(&path).await.expect("second bytes");

    assert!(second.starts_with(&first), "normal append rewrote earlier records");
    assert!(second.len() > first.len());
    assert_eq!(second.last(), Some(&b'\n'), "record is not newline-terminated");
    assert_eq!(
        harness.store.load_messages(&session, &agent).await.expect("history").len(),
        2
    );
}

#[tokio::test]
async fn jsonl_appends_preserve_complete_history_without_compaction() {
    let temp = tempfile::tempdir().expect("temp dir");
    let config = jsonl_config(temp.path());
    let harness = setup(config.clone()).await;
    let session = SessionId::new("complete-history");
    let agent = AgentId::new("main");
    harness.store.create_session(rich_meta(&session, 1)).await.expect("create");
    harness
        .store
        .append_message(&session, &agent, DialogMessage::system("system", 0))
        .await
        .expect("append system");
    for index in 0..6u64 {
        harness
            .store
            .append_message(
                &session,
                &agent,
                DialogMessage::user(format!("user-{index}"), index + 1),
            )
            .await
            .expect("append user");
    }

    let path = temp
        .path()
        .join("sessions")
        .join("complete-history")
        .join("agents")
        .join("main.jsonl");
    let encoded = tokio::fs::read(&path).await.expect("complete history file");
    assert_eq!(encoded.last(), Some(&b'\n'));
    let text = std::str::from_utf8(&encoded).expect("utf-8 jsonl");
    let lines = text.lines().collect::<Vec<_>>();
    assert_eq!(lines.len(), 7, "complete history must not be compacted");
    for line in &lines {
        serde_json::from_str::<DialogMessage>(line).expect("valid history record");
    }
    let history = harness.store.load_messages(&session, &agent).await.expect("history");
    assert_eq!(history.len(), 7);
    assert_eq!(history[0].role, Role::System);
    assert_eq!(history[6].content, "user-5");

    // Appends leave no temporary artifact behind.
    let mut entries = tokio::fs::read_dir(path.parent().expect("agents dir"))
        .await
        .expect("agents dir");
    while let Some(entry) = entries.next_entry().await.expect("entry") {
        assert!(
            !entry.file_name().to_string_lossy().contains(".tmp."),
            "append left a temporary file"
        );
    }

    harness
        .store
        .append_message(&session, &agent, DialogMessage::user("user-6", 7))
        .await
        .expect("append after complete history");
    let final_history = harness.store.load_messages(&session, &agent).await.expect("final history");
    assert_eq!(final_history.len(), 8);
    assert_eq!(final_history[6].content, "user-5");
    assert_eq!(final_history[7].content, "user-6");

    harness.extension.shutdown(&harness.scope).await.expect("flush");
    drop(harness);
    let reopened = setup(config).await;
    assert_eq!(
        reopened.store.load_messages(&session, &agent).await.expect("reloaded history"),
        final_history
    );
}

#[tokio::test]
async fn append_receipts_report_no_removals_and_preserve_complete_history() {
    let temp = tempfile::tempdir().expect("temp dir");
    let memory = setup(memory_config()).await;
    let jsonl = setup(jsonl_config(temp.path())).await;

    for (label, store) in [("memory", &memory.store), ("jsonl", &jsonl.store)] {
        let session = SessionId::new(format!("append-receipt-{label}"));
        store.create_session(rich_meta(&session, 1)).await.expect("create session");
        let lease = store.lease_session(&session).await.expect("lease session");

        let systems = AgentId::new("systems");
        for index in 0..3u64 {
            let receipt = lease
                .append_message_with_receipt(
                    &systems,
                    DialogMessage::system(format!("system-{index}"), index),
                )
                .await
                .expect("append system");
            assert_eq!(
                receipt.removed_positions,
                Vec::<usize>::new(),
                "{label}: official stores report no removals"
            );
        }
        let receipt = lease
            .append_message_with_receipt(&systems, DialogMessage::user("new-entry", 10))
            .await
            .expect("append removable new message");
        assert!(receipt.removed_positions.is_empty());
        let history = lease.load_messages(&systems).await.expect("systems history");
        assert_eq!(history.len(), 4, "{label}: complete history is preserved");
        assert_eq!(history[3].content, "new-entry");

        let main = AgentId::new("main");
        for message in [
            DialogMessage::system("system", 20),
            DialogMessage::user("user-0", 21),
            DialogMessage::user("user-1", 22),
            DialogMessage::user("user-2", 23),
        ] {
            let receipt = lease
                .append_message_with_receipt(&main, message)
                .await
                .expect("append with receipt");
            assert!(receipt.removed_positions.is_empty());
        }
        lease
            .append_message(&main, DialogMessage::user("user-3", 24))
            .await
            .expect("ordinary append");
        let history = lease.load_messages(&main).await.expect("main history");
        assert_eq!(history.len(), 5);
        assert_eq!(history[0].role, Role::System);
        assert_eq!(history[1].content, "user-0");
        assert_eq!(history[4].content, "user-3");
        lease.release().await.expect("release lease");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn jsonl_concurrent_appends_keep_valid_complete_records() {
    let temp = tempfile::tempdir().expect("temp dir");
    let harness = setup(jsonl_config(temp.path())).await;
    const SESSIONS: &[&str] = &["c-a", "c-b"];
    const AGENTS: &[&str] = &["main", "worker"];

    for session in SESSIONS {
        harness
            .store
            .create_session(rich_meta(&SessionId::new(*session), 1))
            .await
            .expect("create");
    }

    // One deterministic appender per context; contexts append concurrently.
    let barrier = Arc::new(tokio::sync::Barrier::new(SESSIONS.len() * AGENTS.len()));
    let mut tasks = Vec::new();
    for session in SESSIONS {
        for agent in AGENTS {
            let store = Arc::clone(&harness.store);
            let barrier = Arc::clone(&barrier);
            tasks.push(tokio::spawn(async move {
                let _ = barrier.wait().await;
                let session = SessionId::new(*session);
                let agent = AgentId::new(*agent);
                store
                    .append_message(&session, &agent, DialogMessage::system("system", 0))
                    .await
                    .expect("append system");
                for index in 0..6u64 {
                    store
                        .append_message(
                            &session,
                            &agent,
                            DialogMessage::user(format!("user-{index}"), index + 1),
                        )
                        .await
                        .expect("append user");
                }
            }));
        }
    }
    for task in tasks {
        task.await.expect("append task");
    }
    for session in SESSIONS {
        for agent in AGENTS {
            let session_id = SessionId::new(*session);
            let agent_id = AgentId::new(*agent);
            let history = harness
                .store
                .load_messages(&session_id, &agent_id)
                .await
                .expect("complete history");
            assert_eq!(history.len(), 7);
            assert_eq!(history[0].role, Role::System);
            assert_eq!(history[1].content, "user-0");
            assert_eq!(history[6].content, "user-5");
            let path = temp
                .path()
                .join("sessions")
                .join(session)
                .join("agents")
                .join(format!("{agent}.jsonl"));
            let encoded = tokio::fs::read(&path).await.expect("history file");
            let text = std::str::from_utf8(&encoded).expect("utf-8 jsonl");
            let lines = text.lines().collect::<Vec<_>>();
            assert_eq!(lines.len(), 7);
            for line in lines {
                serde_json::from_str::<DialogMessage>(line).expect("valid history record");
            }
        }
    }

    // Same-agent concurrent appends never duplicate or corrupt complete records.
    let shared_session = SessionId::new("c-a");
    let shared_agent = AgentId::new("shared");
    let barrier = Arc::new(tokio::sync::Barrier::new(4));
    let mut tasks = Vec::new();
    for worker in 0..4u64 {
        let store = Arc::clone(&harness.store);
        let barrier = Arc::clone(&barrier);
        let session = shared_session.clone();
        let agent = shared_agent.clone();
        tasks.push(tokio::spawn(async move {
            let _ = barrier.wait().await;
            for index in 0..4u64 {
                store
                    .append_message(
                        &session,
                        &agent,
                        DialogMessage::user(format!("shared-{worker}-{index}"), worker * 10 + index),
                    )
                    .await
                    .expect("shared append");
            }
        }));
    }
    for task in tasks {
        task.await.expect("shared append task");
    }
    let history = harness
        .store
        .load_messages(&shared_session, &shared_agent)
        .await
        .expect("shared history");
    assert_eq!(history.len(), 16);
    let mut contents = history.iter().map(|message| message.content.clone()).collect::<Vec<_>>();
    contents.sort();
    contents.dedup();
    assert_eq!(contents.len(), 16, "all appended records must be unique");
    assert!(history.iter().all(|message| message.content.starts_with("shared-")));

    let path = temp
        .path()
        .join("sessions")
        .join("c-a")
        .join("agents")
        .join("shared.jsonl");
    let encoded = tokio::fs::read(&path).await.expect("shared history file");
    let text = std::str::from_utf8(&encoded).expect("utf-8 jsonl");
    let lines = text.lines().collect::<Vec<_>>();
    assert_eq!(lines.len(), 16);
    for line in lines {
        serde_json::from_str::<DialogMessage>(line).expect("valid history record");
    }
}

#[tokio::test]
async fn jsonl_valid_unterminated_record_loads_and_appends() {
    let temp = tempfile::tempdir().expect("temp dir");
    let harness = setup(jsonl_config(temp.path())).await;
    let session = SessionId::new("unterminated");
    let agent = AgentId::new("imported");
    harness.store.create_session(rich_meta(&session, 1)).await.expect("create");
    let path = temp
        .path()
        .join("sessions")
        .join("unterminated")
        .join("agents")
        .join("imported.jsonl");

    let first = DialogMessage::user("kept", 7);
    let original = serde_json::to_vec(&first).expect("encode valid record");
    assert!(!original.ends_with(b"\n"));
    tokio::fs::write(&path, &original).await.expect("write unterminated record");

    // A complete final JSON value without a newline is valid JSON Lines and is preserved.
    assert_eq!(
        harness.store.load_messages(&session, &agent).await.expect("load unterminated"),
        vec![first.clone()]
    );
    assert_eq!(
        tokio::fs::read(&path).await.expect("bytes after load"),
        original,
        "loading must not add a newline"
    );

    // The next append inserts exactly one separator before the new record and never rewrites
    // the stored bytes.
    let second = DialogMessage::user("appended", 8);
    harness
        .store
        .append_message(&session, &agent, second.clone())
        .await
        .expect("append after unterminated record");
    let appended = tokio::fs::read(&path).await.expect("bytes after append");
    assert!(appended.starts_with(&original), "append rewrote the stored record");
    assert_eq!(appended.get(original.len()), Some(&b'\n'), "missing separator newline");

    let text = std::str::from_utf8(&appended).expect("utf-8 jsonl");
    let lines = text.lines().collect::<Vec<_>>();
    assert_eq!(lines.len(), 2);
    let decoded = lines
        .iter()
        .map(|line| serde_json::from_str::<DialogMessage>(line).expect("valid record"))
        .collect::<Vec<_>>();
    assert_eq!(decoded, vec![first, second]);
    assert_eq!(
        harness.store.load_messages(&session, &agent).await.expect("reload"),
        decoded
    );
}

#[tokio::test]
async fn jsonl_corrupt_tail_errors_and_preserves_bytes() {
    let temp = tempfile::tempdir().expect("temp dir");
    let harness = setup(jsonl_config(temp.path())).await;
    let session = SessionId::new("torn");
    harness.store.create_session(rich_meta(&session, 1)).await.expect("create");
    let agents_dir = temp.path().join("sessions").join("torn").join("agents");
    let system = serde_json::to_vec(&DialogMessage::system("system", 0)).expect("encode system");
    let next = DialogMessage::user("next", 3);

    // Unparseable, unterminated trailing record.
    let torn_agent = AgentId::new("torn");
    let torn_path = agents_dir.join("torn.jsonl");
    let mut torn = system.clone();
    torn.push(b'\n');
    torn.extend_from_slice(br#"{"role":"user","content":"torn"#);
    tokio::fs::write(&torn_path, &torn).await.expect("write torn tail");
    match harness.store.load_messages(&session, &torn_agent).await {
        Err(CoreError::External { extension, .. }) => assert_eq!(extension, "session_store"),
        other => panic!("expected corrupt-tail error, got {other:?}"),
    }
    assert_eq!(
        tokio::fs::read(&torn_path).await.expect("bytes after load"),
        torn,
        "loading must not modify the corrupt file"
    );
    assert_external_session_error(
        harness
            .store
            .append_message(&session, &torn_agent, next.clone())
            .await,
        "append after unparseable tail",
    );
    assert_eq!(
        tokio::fs::read(&torn_path).await.expect("bytes after append"),
        torn,
        "append must not modify the corrupt file"
    );

    // Invalid but newline-terminated trailing record.
    let bad_agent = AgentId::new("bad-tail");
    let bad_path = agents_dir.join("bad-tail.jsonl");
    let mut bad = system;
    bad.push(b'\n');
    bad.extend_from_slice(b"not-json\n");
    tokio::fs::write(&bad_path, &bad).await.expect("write invalid tail");
    assert!(harness.store.load_messages(&session, &bad_agent).await.is_err());
    assert_eq!(tokio::fs::read(&bad_path).await.expect("bytes after load"), bad);
    assert_external_session_error(
        harness.store.append_message(&session, &bad_agent, next).await,
        "append after invalid tail",
    );
    assert_eq!(
        tokio::fs::read(&bad_path).await.expect("bytes after append"),
        bad,
        "append must not modify the corrupt file"
    );

    // Flush/shutdown must not truncate, repair, or rewrite corrupt bytes.
    harness.extension.shutdown(&harness.scope).await.expect("flush");
    assert_eq!(tokio::fs::read(&torn_path).await.expect("torn bytes after shutdown"), torn);
    assert_eq!(tokio::fs::read(&bad_path).await.expect("bad bytes after shutdown"), bad);

    let mut entries = tokio::fs::read_dir(&agents_dir).await.expect("agents dir");
    while let Some(entry) = entries.next_entry().await.expect("entry") {
        assert!(
            !entry.file_name().to_string_lossy().contains(".tmp."),
            "loading, appending, or flush created a repair temporary file"
        );
    }
}

#[tokio::test]
async fn config_validation_requires_section_and_fields_and_defers_topology_changes() {
    let harness = setup(memory_config()).await;
    let scope = harness.scope.clone();

    // init declares exactly the two topology paths (`STR-API-04`).
    assert_eq!(scope.config_store().restart_required_paths(), restart_paths());
    assert!(scope.config_store().pending_restart_paths().is_empty());

    // A missing section is rejected by the hook (`STR-ACC-04`).
    let error = harness
        .authority
        .propose_reload(&scope, ConfigDocument::new())
        .await
        .expect_err("missing section rejected");
    let CoreError::ConfigReloadRejected { reason } = error else {
        panic!("missing section must be rejected by reload validation");
    };
    assert_eq!(
        reason,
        ConfigDiagnostic::new(
            "session_store",
            "section",
            "missing",
            "add the required [session_store] table with backend and fsync_on_append",
        )
    );

    // Missing required fields, unknown backend tags, and a non-path data_dir are rejected.
    for (section, expected) in [
        (
            json!({"fsync_on_append": false}),
            ConfigDiagnostic::new(
                "session_store",
                "backend",
                "missing",
                "set backend to \"memory\" or \"jsonl\"",
            ),
        ),
        (
            json!({"backend": "memory"}),
            ConfigDiagnostic::new(
                "session_store",
                "fsync_on_append",
                "missing",
                "set fsync_on_append to true or false",
            ),
        ),
        (
            json!({"backend": "sqlite", "fsync_on_append": false}),
            ConfigDiagnostic::new(
                "session_store",
                "backend",
                "invalid_value",
                "use \"memory\" or \"jsonl\"",
            ),
        ),
        (
            json!({"backend": "memory", "fsync_on_append": false, "data_dir": {"bad": true}}),
            ConfigDiagnostic::new(
                "session_store",
                "data_dir",
                "type",
                "use a path string or null",
            ),
        ),
    ] {
        let error = harness
            .authority
            .propose_reload(&scope, raw_document(section))
            .await
            .expect_err("invalid section rejected");
        let CoreError::ConfigReloadRejected { reason } = error else {
            panic!("invalid section must be rejected by reload validation");
        };
        assert_eq!(reason, expected);
    }
    assert_eq!(scope.config().version(), 1);
    assert!(scope.config_store().pending_restart_paths().is_empty());

    // A valid topology change is accepted as pending, not rejected (`STR-ACC-05`).
    let mut switched = memory_config();
    switched.backend = StoreBackend::Jsonl;
    switched.data_dir = Some(PathBuf::from("deferred-jsonl"));
    let outcome = harness
        .authority
        .propose_reload(&scope, document(&switched))
        .await
        .expect("valid topology change is pending");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, 1);
    assert_eq!(outcome.pending_paths, restart_paths());
    assert_eq!(scope.config_store().pending_restart_paths(), restart_paths());

    // A data_dir-only change with the active Memory backend is pending as well.
    let mut moved = memory_config();
    moved.data_dir = Some(PathBuf::from("deferred-data-dir"));
    let outcome = harness
        .authority
        .propose_reload(&scope, document(&moved))
        .await
        .expect("valid data_dir change is pending");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, 1);
    assert_eq!(outcome.pending_paths, vec![data_dir_path()]);
    assert_eq!(scope.config_store().pending_restart_paths(), vec![data_dir_path()]);

    let registry = scope
        .require_service::<BindingRegistry>()
        .expect("shared binding registry");
    let graph = registry.verify().expect("verified owner graph");
    let data_dir_metadata = registry
        .presentation_metadata()
        .expect("safe presentation metadata")
        .into_iter()
        .find(|item| item.key().name() == "session_store.data_dir")
        .expect("data_dir presentation");
    let selected_snapshot = scope.config();
    let desired_snapshot = Scope::new_root(document(&moved)).config();
    let field_sources = data_dir_metadata
        .field_closure()
        .iter()
        .map(|field| FieldSourceEvidence {
            path: *field.path(),
            source: SourceFlags {
                file: true,
                ..SourceFlags::default()
            },
        })
        .collect::<Vec<_>>();
    let evidence = PresentationEvidence::from_exact_view(
        Arc::clone(&selected_snapshot),
        EvidenceSet::new(
            field_sources.clone(),
            Some(PendingObservation::from_core_admission(
                Arc::clone(&selected_snapshot),
                vec![data_dir_path()],
            )),
        ),
    );
    let input = PresentationInput::from_selected_view(
        PresentationView::Effective,
        Arc::clone(&selected_snapshot),
        evidence,
    )
    .with_auxiliary(
        AuxiliaryRole::Pending,
        AuxiliaryInput::from_field_sources(Arc::clone(&desired_snapshot), field_sources),
    );
    let request = PresentationRequest {
        view: PresentationView::Effective,
        metadata: data_dir_metadata,
    };
    let rows = PresentationBatch::new(vec![(request, input)], graph)
        .expect("pending data_dir presentation binds")
        .dispatch(&scope)
        .await
        .expect("pending data_dir presentation projects");
    let row = rows.first().expect("pending data_dir row");
    assert!(matches!(
        &row.default,
        Disclosure::Known(Some(value)) if value.as_str() == "absent"
    ));
    assert!(matches!(
        &row.effective,
        Disclosure::Known(value) if value.as_str() == "absent"
    ));
    assert_eq!(row.apply, Disclosure::Known(ApplyTiming::Restart));
    assert!(matches!(
        &row.pending,
        Disclosure::Known(Some(value)) if value.as_str() == "\"deferred-data-dir\""
    ));

    // Effective active values still use the original Memory backend and no data_dir.
    let active = scope
        .config()
        .section::<SessionStoreConfig>(CONFIG_NAMESPACE)
        .expect("active section deserializes")
        .expect("active section present");
    assert_eq!(active.backend, StoreBackend::Memory);
    assert_eq!(active.data_dir, None);

    // The active store keeps working while topology changes stay pending.
    let session = SessionId::new("after-pending");
    let agent = AgentId::new("main");
    harness
        .store
        .create_session(rich_meta(&session, 1))
        .await
        .expect("store usable");
    harness
        .store
        .append_message(&session, &agent, DialogMessage::user("ok", 2))
        .await
        .expect("append");

    // Reverting the topology to the active values clears pending paths; the hot field applies.
    let mut hot = memory_config();
    hot.fsync_on_append = true;
    let outcome = harness
        .authority
        .propose_reload(&scope, document(&hot))
        .await
        .expect("valid hot reload");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());
    assert!(scope.config_store().pending_restart_paths().is_empty());
    assert_eq!(scope.config().version(), 2);
}

#[tokio::test]
async fn partial_reload_keeps_effective_store_and_applies_hot_fields() {
    let harness = setup(memory_config()).await;
    let scope = harness.scope.clone();
    let runtime = harness.extension.runtime_handle().expect("runtime initialized");
    let settings = runtime.watch();
    let run = spawn_run(&harness.extension, &scope);
    let mut reloaded = scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("observe config.reloaded");
    let mut restart = scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RESTART_REQUIRED, ScopeFilter::All)
        .expect("observe config.restart_required");

    let temp = tempfile::tempdir().expect("temp dir");
    let pending_data_dir = temp.path().join("pending-jsonl");
    let mut topology = memory_config();
    topology.backend = StoreBackend::Jsonl;
    topology.data_dir = Some(pending_data_dir.clone());

    // Pending-only reload: no effective change, no version bump, no JSONL initialization.
    let outcome = harness
        .authority
        .propose_reload(&scope, document(&topology))
        .await
        .expect("valid topology change is pending");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, 1);
    assert_eq!(outcome.pending_paths, restart_paths());
    assert_eq!(scope.config().version(), 1);
    assert!(!pending_data_dir.exists(), "pending backend must create no JSONL directories");

    let event = try_recv(&mut restart).await.expect("config.restart_required");
    assert_eq!(event.payload.version, 1);
    assert_eq!(event.payload.pending_paths, restart_paths());
    assert!(
        !format!("{:?}", event.payload).contains("pending-jsonl"),
        "restart events must not expose data_dir values"
    );
    assert!(
        try_recv(&mut reloaded).await.is_none(),
        "a pending-only reload must not publish config.reloaded"
    );

    let effective = scope
        .config()
        .section::<SessionStoreConfig>(CONFIG_NAMESPACE)
        .expect("effective section deserializes")
        .expect("effective section present");
    assert_eq!(effective.backend, StoreBackend::Memory);
    assert_eq!(effective.data_dir, None);

    // The active Memory store keeps serving sessions created after the pending reload.
    let session = SessionId::new("after-pending-reload");
    let agent = AgentId::new("main");
    harness
        .store
        .create_session(rich_meta(&session, 1))
        .await
        .expect("create after reload");
    harness
        .store
        .append_message(&session, &agent, DialogMessage::user("kept", 2))
        .await
        .expect("append after reload");
    assert_eq!(
        harness.store.load_messages(&session, &agent).await.expect("history").len(),
        1
    );
    assert!(!pending_data_dir.exists(), "active Memory store must stay zero-I/O");

    // A valid hot change alongside the pending topology applies to the effective snapshot.
    let mut hot = topology.clone();
    hot.fsync_on_append = true;
    let outcome = harness
        .authority
        .propose_reload(&scope, document(&hot))
        .await
        .expect("desired schema with changed topology and hot field is valid");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, 2);
    assert_eq!(outcome.pending_paths, restart_paths());

    let event = try_recv(&mut reloaded).await.expect("config.reloaded");
    assert_eq!(event.payload.previous_version, 1);
    assert_eq!(event.payload.new_version, 2);
    assert_eq!(event.payload.changed_sections, vec![CONFIG_NAMESPACE.to_string()]);
    assert!(
        try_recv(&mut restart).await.is_none(),
        "an unchanged pending path set must not republish config.restart_required"
    );
    wait_for_settings(settings, true).await;

    let effective = scope
        .config()
        .section::<SessionStoreConfig>(CONFIG_NAMESPACE)
        .expect("effective section deserializes")
        .expect("effective section present");
    assert_eq!(effective.backend, StoreBackend::Memory);
    assert_eq!(effective.data_dir, None);
    assert!(effective.fsync_on_append);

    // The committed hot setting applies to the still-active Memory store without initializing
    // the pending backend, and subsequent appends preserve complete history.
    let complete = SessionId::new("pending-hot-fsync");
    harness
        .store
        .create_session(rich_meta(&complete, 3))
        .await
        .expect("create hot session");
    harness
        .store
        .append_message(&complete, &agent, DialogMessage::system("system", 0))
        .await
        .expect("append system");
    for index in 0..4u64 {
        harness
            .store
            .append_message(
                &complete,
                &agent,
                DialogMessage::user(format!("user-{index}"), index + 1),
            )
            .await
            .expect("append hot user");
    }
    let history = harness.store.load_messages(&complete, &agent).await.expect("complete history");
    assert_eq!(history.len(), 5);
    assert_eq!(history[0].role, Role::System);
    assert_eq!(history[4].content, "user-3");
    assert!(!pending_data_dir.exists(), "hot reload must not initialize the pending backend");

    // Reverting topology to the active values clears pending paths without a version bump.
    let mut reverted = memory_config();
    reverted.fsync_on_append = true;
    let outcome = harness
        .authority
        .propose_reload(&scope, document(&reverted))
        .await
        .expect("reverting pending topology");
    assert_eq!(outcome.status, ConfigReloadStatus::Unchanged);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());
    assert!(scope.config_store().pending_restart_paths().is_empty());
    assert_eq!(scope.config().version(), 2);

    let event = try_recv(&mut restart).await.expect("empty config.restart_required");
    assert_eq!(event.payload.version, 2);
    assert!(event.payload.pending_paths.is_empty());
    assert!(
        try_recv(&mut reloaded).await.is_none(),
        "a pending clear with unchanged effective config must not publish config.reloaded"
    );

    harness.extension.shutdown(&scope).await.expect("flush");
    drop(harness);
    scope.cancel();
    run.await.expect("run task").expect("run result");
}

#[tokio::test]
async fn jsonl_data_dir_change_is_pending_restart() {
    let temp = tempfile::tempdir().expect("temp dir");
    let initial = jsonl_config(temp.path());
    let harness = setup(initial.clone()).await;
    let scope = harness.scope.clone();

    let elsewhere = temp.path().join("elsewhere");
    let mut moved = initial.clone();
    moved.data_dir = Some(elsewhere.clone());
    let outcome = harness
        .authority
        .propose_reload(&scope, document(&moved))
        .await
        .expect("valid data_dir change is pending");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, 1);
    assert_eq!(outcome.pending_paths, vec![data_dir_path()]);
    assert_eq!(scope.config_store().pending_restart_paths(), vec![data_dir_path()]);

    // The committed effective snapshot and the active files keep using the init path.
    let active = scope
        .config()
        .section::<SessionStoreConfig>(CONFIG_NAMESPACE)
        .expect("active section deserializes")
        .expect("active section present");
    assert_eq!(active.data_dir, initial.data_dir);
    assert!(!elsewhere.exists(), "pending data_dir must not be initialized");

    let session = SessionId::new("still-works");
    harness
        .store
        .create_session(rich_meta(&session, 1))
        .await
        .expect("store usable after pending move");
    let old_meta = temp.path().join("sessions").join("still-works").join("meta.json");
    assert!(tokio::fs::metadata(old_meta).await.is_ok(), "active layout must remain in use");
    assert!(!elsewhere.exists(), "pending layout must stay untouched");
}

#[tokio::test]
async fn normalized_restart_comparators_apply_representation_only_changes() {
    // Active `session_store` section without a `data_dir` key (`STR-ACC-07`).
    let mut section = match document(&memory_config()).remove(CONFIG_NAMESPACE) {
        Some(Value::Object(section)) => section,
        _ => panic!("session_store section must be an object"),
    };
    assert!(section.remove("data_dir").is_some(), "fixture must omit data_dir");
    let harness = setup_document(raw_document(Value::Object(section.clone()))).await;
    let scope = harness.scope.clone();
    assert_eq!(scope.config_store().restart_required_paths(), restart_paths());
    assert!(scope.config_store().pending_restart_paths().is_empty());

    let mut reloaded = scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("observe config.reloaded");
    let mut restart = scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RESTART_REQUIRED, ScopeFilter::All)
        .expect("observe config.restart_required");

    // Omitted `data_dir` and explicit `null` normalize to the same `None`.
    let mut explicit_null = section.clone();
    explicit_null.insert("data_dir".to_string(), Value::Null);
    let outcome = harness
        .authority
        .propose_reload(&scope, raw_document(Value::Object(explicit_null)))
        .await
        .expect("explicit null data_dir is representation-only");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());
    assert!(scope.config_store().pending_restart_paths().is_empty());
    let event = try_recv(&mut reloaded).await.expect("config.reloaded");
    assert_eq!(event.payload.changed_sections, vec![CONFIG_NAMESPACE.to_string()]);
    assert!(try_recv(&mut restart).await.is_none(), "equivalent paths must not be pending");

    // Removing the explicit `null` applies again as a representation-only change.
    let outcome = harness
        .authority
        .propose_reload(&scope, raw_document(Value::Object(section.clone())))
        .await
        .expect("removing explicit null is representation-only");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 3);
    assert!(outcome.pending_paths.is_empty());
    assert!(scope.config_store().pending_restart_paths().is_empty());
    assert!(try_recv(&mut restart).await.is_none(), "no restart path is pending");

    // Unknown-key-only changes that leave backend/data_dir normalized-equal also apply.
    let mut extended = section.clone();
    extended.insert("future_option".to_string(), json!({"nested": [1, 2, 3]}));
    let outcome = harness
        .authority
        .propose_reload(&scope, raw_document(Value::Object(extended)))
        .await
        .expect("unknown key is representation-only");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 4);
    assert!(outcome.pending_paths.is_empty());
    assert!(scope.config_store().pending_restart_paths().is_empty());
    assert!(try_recv(&mut restart).await.is_none(), "no restart path is pending");

    // The active backend and omitted data_dir are unchanged throughout.
    let active = scope
        .config()
        .section::<SessionStoreConfig>(CONFIG_NAMESPACE)
        .expect("active section deserializes")
        .expect("active section present");
    assert_eq!(active.backend, StoreBackend::Memory);
    assert_eq!(active.data_dir, None);
}

#[tokio::test]
async fn data_dir_comparator_is_lexical_and_performs_no_io() {
    let temp = tempfile::tempdir().expect("temp dir");
    let data_dir = temp.path().join("store");
    let harness = setup(jsonl_config(&data_dir)).await;
    let scope = harness.scope.clone();
    let session = SessionId::new("lexical-dir");
    let agent = AgentId::new("main");
    harness.store.create_session(rich_meta(&session, 1)).await.expect("create");

    let mut reloaded = scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("observe config.reloaded");
    let mut restart = scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RESTART_REQUIRED, ScopeFilter::All)
        .expect("observe config.restart_required");

    // A trailing separator is lexically equal, so it applies without a pending path.
    let mut version = 1;
    let trailing = PathBuf::from(format!("{}{}", data_dir.display(), std::path::MAIN_SEPARATOR));
    let outcome = harness
        .authority
        .propose_reload(&scope, document(&jsonl_config(&trailing)))
        .await
        .expect("trailing separator is representation-only");
    version += 1;
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, version);
    assert!(outcome.pending_paths.is_empty());
    let event = try_recv(&mut reloaded).await.expect("config.reloaded");
    assert_eq!(event.payload.new_version, version);
    assert!(try_recv(&mut restart).await.is_none(), "trailing separator is not pending");

    // The active layout keeps serving after the representation-only change.
    harness
        .store
        .append_message(&session, &agent, DialogMessage::user("after-trailing", 2))
        .await
        .expect("append after applied alias");
    assert_eq!(harness.store.load_messages(&session, &agent).await.expect("history").len(), 1);
    let active_agent = data_dir
        .join("sessions")
        .join("lexical-dir")
        .join("agents")
        .join("main.jsonl");
    assert!(tokio::fs::metadata(&active_agent).await.is_ok(), "active layout remains in use");

    // Redundant separators are lexically equal as well.
    #[cfg(unix)]
    {
        let raw = data_dir.to_string_lossy().into_owned();
        let separator = std::path::MAIN_SEPARATOR;
        let (prefix, name) = raw.rsplit_once(separator).expect("data_dir has a parent");
        let redundant = PathBuf::from(format!("{prefix}{separator}{separator}{name}"));
        let outcome = harness
            .authority
            .propose_reload(&scope, document(&jsonl_config(&redundant)))
            .await
            .expect("redundant separators are representation-only");
        version += 1;
        assert_eq!(outcome.status, ConfigReloadStatus::Applied);
        assert_eq!(outcome.version, version);
        assert!(outcome.pending_paths.is_empty());
        assert!(try_recv(&mut reloaded).await.is_some(), "raw change is committed");
        assert!(try_recv(&mut restart).await.is_none(), "equivalent spelling is not pending");
    }

    // A symlink alias resolves to the active directory but is lexically different, proving the
    // comparison never resolves symlinks.
    #[cfg(unix)]
    {
        let alias = temp.path().join("alias-store");
        std::os::unix::fs::symlink(&data_dir, &alias).expect("symlink alias");
        let outcome = harness
            .authority
            .propose_reload(&scope, document(&jsonl_config(&alias)))
            .await
            .expect("symlink alias is a lexical difference");
        assert_eq!(outcome.status, ConfigReloadStatus::Partial);
        assert_eq!(outcome.version, version);
        assert_eq!(outcome.pending_paths, vec![data_dir_path()]);
        assert!(
            try_recv(&mut reloaded).await.is_none(),
            "pending-only reload must not publish config.reloaded"
        );
        let event = try_recv(&mut restart).await.expect("config.restart_required");
        assert_eq!(event.payload.pending_paths, vec![data_dir_path()]);
        assert!(try_recv(&mut restart).await.is_none(), "unchanged pending set is not republished");
    }

    // A nonexistent lexically different path is pending: canonicalization or stat would fail.
    let missing = data_dir.join("..").join("nonexistent-store");
    let outcome = harness
        .authority
        .propose_reload(&scope, document(&jsonl_config(&missing)))
        .await
        .expect("nonexistent paths compare without filesystem I/O");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, version);
    assert_eq!(outcome.pending_paths, vec![data_dir_path()]);
    assert!(
        try_recv(&mut reloaded).await.is_none(),
        "pending-only reload must not publish config.reloaded"
    );
    #[cfg(not(unix))]
    {
        let event = try_recv(&mut restart).await.expect("config.restart_required");
        assert_eq!(event.payload.pending_paths, vec![data_dir_path()]);
    }
    #[cfg(unix)]
    assert!(try_recv(&mut restart).await.is_none(), "unchanged pending set is not republished");
    assert!(
        !temp.path().join("nonexistent-store").exists(),
        "pending data_dir must not be created or resolved"
    );

    // A comparator-equivalent spelling clears the pending path while the store keeps serving.
    let outcome = harness
        .authority
        .propose_reload(&scope, document(&jsonl_config(&data_dir)))
        .await
        .expect("reverting to a comparator-equivalent spelling");
    version += 1;
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, version);
    assert!(outcome.pending_paths.is_empty());
    assert!(scope.config_store().pending_restart_paths().is_empty());
    let event = try_recv(&mut reloaded).await.expect("config.reloaded for the raw change");
    assert_eq!(event.payload.new_version, version);
    let event = try_recv(&mut restart).await.expect("pending set cleared");
    assert!(event.payload.pending_paths.is_empty());

    harness
        .store
        .append_message(&session, &agent, DialogMessage::user("after-pending", 3))
        .await
        .expect("active store still serving");
    assert_eq!(harness.store.load_messages(&session, &agent).await.expect("history").len(), 2);
    assert!(tokio::fs::metadata(&active_agent).await.is_ok(), "active layout remains in use");
    assert!(!temp.path().join("nonexistent-store").exists(), "no pending directory was created");
}

#[tokio::test]
async fn home_availability_does_not_block_hot_reload() {
    let home = tempfile::tempdir().expect("home temp dir");
    let available = Arc::new(AtomicBool::new(true));
    let root = home.path().to_path_buf();
    let flag = Arc::clone(&available);
    let reader: HomeReader =
        Arc::new(move || if flag.load(Ordering::SeqCst) { Some(root.clone()) } else { None });

    let config = home_jsonl_config();
    let workspace: Arc<dyn WorkspaceStorage> = Arc::new(WorkspaceFixture::new(home.path().join("root")));
    let harness = ws02_setup(workspace.clone(), reader).await;
    let scope = harness.scope.clone();
    let session = SessionId::new("home-reload");
    let agent = AgentId::new("main");
    let directory = std::fs::canonicalize(home.path()).expect("canonical workspace");
    let mut meta = rich_meta(&session, 1);
    meta.directory = Some(directory.clone());
    harness.store.create_session(meta).await.expect("create");
    harness
        .store
        .append_message(&session, &agent, DialogMessage::user("before", 2))
        .await
        .expect("append before");

    // The home was resolved once at init; a later environment change must not make the
    // schema-valid hot candidate fail, and the active layout keeps serving (`STR-API-04`).
    available.store(false, Ordering::SeqCst);
    let mut hot = config;
    hot.fsync_on_append = true;
    let outcome = harness
        .authority
        .propose_reload(&scope, document(&hot))
        .await
        .expect("hot reload does not re-resolve home");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());

    harness
        .store
        .append_message(&session, &agent, DialogMessage::user("after", 3))
        .await
        .expect("append after reload");
    assert_eq!(
        harness.store.load_messages(&session, &agent).await.expect("history").len(),
        2
    );
    let entry = workspace.lookup(&directory).await.expect("lookup").expect("workspace");
    assert!(entry.root.join("sessions/home-reload/agents/main.jsonl").exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_hot_reload_applies_fsync_and_preserves_history() {
    let temp = tempfile::tempdir().expect("temp dir");
    let initial = jsonl_config(temp.path());
    let harness = setup(initial.clone()).await;
    let scope = harness.scope.clone();
    let runtime = harness.extension.runtime_handle().expect("runtime initialized");
    let settings = runtime.watch();
    let run = spawn_run(&harness.extension, &scope);

    let mut hot = initial;
    hot.fsync_on_append = true;
    let outcome = harness
        .authority
        .propose_reload(&scope, document(&hot))
        .await
        .expect("valid hot reload");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());
    wait_for_settings(settings, true).await;

    let session = SessionId::new("jsonl-hot-fsync");
    let agent = AgentId::new("main");
    harness
        .store
        .create_session(rich_meta(&session, 1))
        .await
        .expect("create");
    harness
        .store
        .append_message(&session, &agent, DialogMessage::system("system", 0))
        .await
        .expect("append system");
    for index in 0..4u64 {
        harness
            .store
            .append_message(
                &session,
                &agent,
                DialogMessage::user(format!("user-{index}"), index + 1),
            )
            .await
            .expect("append user");
    }
    let history = harness.store.load_messages(&session, &agent).await.expect("complete history");
    assert_eq!(history.len(), 5);
    assert_eq!(history[0].role, Role::System);
    assert_eq!(history[1].content, "user-0");
    assert_eq!(history[4].content, "user-3");

    harness.extension.shutdown(&scope).await.expect("flush");
    drop(harness);
    scope.cancel();
    run.await.expect("run task").expect("run result");

    let reopened = setup(hot).await;
    let history = reopened.store.load_messages(&session, &agent).await.expect("reloaded history");
    assert_eq!(history.len(), 5);
    assert_eq!(history[0].role, Role::System);
    assert_eq!(history[4].content, "user-3");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_hot_reload_applies_fsync_without_pruning() {
    let harness = setup(memory_config()).await;
    let scope = harness.scope.clone();
    let runtime = harness.extension.runtime_handle().expect("runtime initialized");
    let settings = runtime.watch();
    let run = spawn_run(&harness.extension, &scope);

    let mut hot = memory_config();
    hot.fsync_on_append = true;
    let outcome = harness
        .authority
        .propose_reload(&scope, document(&hot))
        .await
        .expect("valid hot reload");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());
    wait_for_settings(settings, true).await;

    let session = SessionId::new("memory-complete");
    let agent = AgentId::new("main");
    harness
        .store
        .create_session(rich_meta(&session, 1))
        .await
        .expect("create");
    harness
        .store
        .append_message(&session, &agent, DialogMessage::system("system", 0))
        .await
        .expect("append system");
    for index in 0..5u64 {
        harness
            .store
            .append_message(
                &session,
                &agent,
                DialogMessage::user(format!("user-{index}"), index + 1),
            )
            .await
            .expect("append user");
    }
    let history = harness.store.load_messages(&session, &agent).await.expect("complete history");
    assert_eq!(history.len(), 6);
    assert_eq!(history[0].role, Role::System);
    assert_eq!(history[5].content, "user-4");

    scope.cancel();
    run.await.expect("run task").expect("run result");
}

#[cfg(unix)]
fn file_inode(path: &Path) -> u64 {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(path).expect("lock file metadata").ino()
}

/// `release` is idempotent, released handles reject every message operation with the store
/// identity error without writing, and a missing session cannot be leased (`STR-ACC-09`).
#[tokio::test]
async fn lease_release_is_idempotent_and_rejects_released_operations() {
    let temp = tempfile::tempdir().expect("temp dir");
    let memory = setup(memory_config()).await;
    let jsonl = setup(jsonl_config(temp.path())).await;

    for store in [&memory.store, &jsonl.store] {
        let session = SessionId::new("released-lease");
        let agent = AgentId::new("main");
        store.create_session(rich_meta(&session, 1)).await.expect("create");

        let lease = must_complete(store.lease_session(&session)).await.expect("lease");
        assert_eq!(lease.session_id(), &session);
        lease
            .append_message(&agent, DialogMessage::user("kept", 2))
            .await
            .expect("append under lease");
        must_complete(lease.release()).await.expect("release");
        must_complete(lease.release()).await.expect("release is idempotent");
        assert_eq!(lease.session_id(), &session, "released handle keeps its binding");

        assert_external_session_error(
            lease.append_message(&agent, DialogMessage::user("rejected", 3)).await,
            "append after release",
        );
        assert_external_identity(lease.load_messages(&agent).await, "load after release");
        assert_external_session_error(
            lease.fork_messages(&agent, &agent).await,
            "fork after release",
        );

        let fresh = must_complete(store.lease_session(&session)).await.expect("fresh lease");
        let history = fresh.load_messages(&agent).await.expect("history");
        assert_eq!(history.len(), 1, "released operations must not write");
        assert_eq!(history[0].content, "kept");
        must_complete(fresh.release()).await.expect("release fresh lease");

        assert_external_identity(
            must_complete(store.lease_session(&SessionId::new("missing-lease"))).await,
            "lease missing session",
        );
    }
}

/// Memory leases are process-local exclusive handles; dropping the last handle releases the
/// gate synchronously (`STR-API-05`, `STR-ACC-09`).
#[tokio::test]
async fn memory_lease_is_exclusive_and_drop_releases_it() {
    let harness = setup(memory_config()).await;
    let session = SessionId::new("memory-lease");
    let agent = AgentId::new("main");
    harness.store.create_session(rich_meta(&session, 1)).await.expect("create");

    let first = must_complete(harness.store.lease_session(&session)).await.expect("first lease");
    let mut second = Box::pin(harness.store.lease_session(&session));
    assert_pending(&mut second, "second memory lease").await;
    first
        .append_message(&agent, DialogMessage::user("during", 2))
        .await
        .expect("append while queued lease waits");

    must_complete(first.release()).await.expect("release first");
    let second = must_complete(second).await.expect("second lease after release");
    assert_eq!(second.session_id(), &session);
    must_complete(second.release()).await.expect("release second");

    let dropped = must_complete(harness.store.lease_session(&session)).await.expect("third lease");
    drop(dropped);
    let fourth = must_complete(harness.store.lease_session(&session))
        .await
        .expect("dropping the last handle releases the gate");
    must_complete(fourth.release()).await.expect("release fourth");
    assert_eq!(
        harness.store.load_messages(&session, &agent).await.expect("history").len(),
        1
    );
}

/// Two independent JSONL stores over one data directory serialize the same session, keep
/// distinct sessions parallel, and make standalone `load_session`/duplicate
/// `create_session` wait for the holder (`STR-ACC-08`).
#[tokio::test]
async fn jsonl_two_instances_serialize_same_session_and_parallelize_distinct() {
    let temp = tempfile::tempdir().expect("temp dir");
    let config = jsonl_config(temp.path());
    let first = setup(config.clone()).await;
    let second = setup(config).await;
    let held_session = SessionId::new("two-instances-a");
    let other_session = SessionId::new("two-instances-b");
    let agent = AgentId::new("main");
    first
        .store
        .create_session(rich_meta(&held_session, 1))
        .await
        .expect("create held session");
    first
        .store
        .create_session(rich_meta(&other_session, 2))
        .await
        .expect("create other session");

    let held = must_complete(first.store.lease_session(&held_session))
        .await
        .expect("first instance lease");
    let mut blocked = Box::pin(second.store.lease_session(&held_session));
    assert_pending(&mut blocked, "second instance same session").await;

    let mut load = Box::pin(first.store.load_session(&held_session));
    assert_pending(&mut load, "standalone load while leased").await;
    drop(load);
    let mut duplicate = Box::pin(second.store.create_session(rich_meta(&held_session, 50)));
    assert_pending(&mut duplicate, "duplicate create while leased").await;
    drop(duplicate);

    let other = must_complete(second.store.lease_session(&other_session))
        .await
        .expect("distinct session proceeds while the first is held");
    other
        .append_message(&agent, DialogMessage::user("other", 3))
        .await
        .expect("append distinct session");
    must_complete(other.release()).await.expect("release distinct session");

    held.append_message(&agent, DialogMessage::user("held", 4))
        .await
        .expect("append held session");
    must_complete(held.release()).await.expect("release held session");

    let acquired = must_complete(blocked).await.expect("queued lease after release");
    assert_eq!(acquired.session_id(), &held_session);
    must_complete(acquired.release()).await.expect("release acquired lease");

    let loaded = must_complete(first.store.load_session(&held_session))
        .await
        .expect("standalone load after release");
    assert_eq!(loaded.session_id, held_session);
    assert_external_session_error(
        second.store.create_session(rich_meta(&held_session, 60)).await,
        "duplicate create after release",
    );
}

/// Concurrent `delete_session` calls wait for the held lease, then report one deletion and one
/// absence; a pre-existing sibling lock file is never modified or removed (`STR-ACC-08`,
/// `STR-EXC-05`).
#[tokio::test]
async fn jsonl_delete_waits_for_lease_and_preserves_legacy_lock_file() {
    let temp = tempfile::tempdir().expect("temp dir");
    let config = jsonl_config(temp.path());
    let first = setup(config.clone()).await;
    let second = setup(config).await;
    let session = SessionId::new("stable-lock");
    let agent = AgentId::new("main");
    first.store.create_session(rich_meta(&session, 1)).await.expect("create");

    let sessions_root = temp.path().join("sessions");
    let lock_path = sessions_root.join("stable-lock.lock");
    let session_root = sessions_root.join("stable-lock");
    std::fs::write(&lock_path, b"stable-marker").expect("seed legacy lock file bytes");
    let legacy_file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&lock_path)
        .expect("open legacy lock file");
    legacy_file.try_lock().expect("hold OS lock on legacy lock file");
    #[cfg(unix)]
    let original_inode = file_inode(&lock_path);

    let lease = must_complete(first.store.lease_session(&session)).await.expect("lease");
    lease
        .append_message(&agent, DialogMessage::user("before-delete", 2))
        .await
        .expect("append under lease");
    let mut first_delete = Box::pin(first.store.delete_session(&session));
    assert_pending(&mut first_delete, "first delete while lease held").await;
    let mut second_delete = Box::pin(second.store.delete_session(&session));
    assert_pending(&mut second_delete, "second delete while lease held").await;
    must_complete(lease.release()).await.expect("release lease");
    let (first_outcome, second_outcome) =
        tokio::join!(must_complete(first_delete), must_complete(second_delete));
    let outcomes = [
        first_outcome.expect("first delete outcome"),
        second_outcome.expect("second delete outcome"),
    ];
    assert!(outcomes.contains(&StoreDeleteOutcome::Deleted));
    assert!(outcomes.contains(&StoreDeleteOutcome::NotFound));
    assert_eq!(
        second.store.delete_session(&session).await.expect("repeated delete"),
        StoreDeleteOutcome::NotFound
    );

    assert!(!session_root.exists(), "delete must remove the session directory");
    assert!(lock_path.exists(), "delete must not unlink a pre-existing lock file");
    assert!(
        first.store.list_sessions().await.expect("list after delete").is_empty(),
        "the surviving lock file must never be listed as a session"
    );
    assert_eq!(
        std::fs::read(&lock_path).expect("lock file bytes"),
        b"stable-marker".as_slice(),
        "the lock file must never be truncated or rewritten"
    );
    #[cfg(unix)]
    assert_eq!(file_inode(&lock_path), original_inode, "lock file inode must stay stable");
    drop(legacy_file);

    assert_external_identity(
        must_complete(second.store.lease_session(&session)).await,
        "lease deleted session",
    );

    second
        .store
        .create_session(rich_meta(&session, 3))
        .await
        .expect("recreate session");
    let reused = must_complete(second.store.lease_session(&session))
        .await
        .expect("re-created session uses process-local gate safely");
    reused
        .append_message(&agent, DialogMessage::user("after-recreate", 4))
        .await
        .expect("append after recreate");
    must_complete(reused.release()).await.expect("release reused lease");
    assert_eq!(
        std::fs::read(&lock_path).expect("lock file bytes"),
        b"stable-marker".as_slice()
    );
    #[cfg(unix)]
    assert_eq!(file_inode(&lock_path), original_inode);
    assert_eq!(
        first.store.load_messages(&session, &agent).await.expect("history").len(),
        1,
        "history was reset by delete and then re-created"
    );

    let fresh = SessionId::new("fresh-no-lock");
    second.store.create_session(rich_meta(&fresh, 5)).await.expect("create fresh");
    let fresh_lease = second.store.lease_session(&fresh).await.expect("lease fresh");
    must_complete(fresh_lease.release()).await.expect("release fresh");
    assert!(!sessions_root.join("fresh-no-lock.lock").exists(), "no lock file is created");
}

/// A rename performed while no lease is held is never orphaned by a writer cached from an
/// earlier lease: the next append lands in the current file (`STR-ACC-10`).
#[tokio::test]
async fn jsonl_writer_gap_appends_to_the_current_file() {
    let temp = tempfile::tempdir().expect("temp dir");
    let config = jsonl_config(temp.path());
    let first = setup(config.clone()).await;
    let second = setup(config).await;
    let session = SessionId::new("writer-gap");
    let agent = AgentId::new("main");
    let imported = AgentId::new("imported");
    first.store.create_session(rich_meta(&session, 1)).await.expect("create");

    let initial = must_complete(first.store.lease_session(&session)).await.expect("initial lease");
    initial
        .append_message(&agent, DialogMessage::user("before", 2))
        .await
        .expect("append before");
    must_complete(initial.release()).await.expect("release initial");

    let seed = must_complete(second.store.lease_session(&session)).await.expect("seed lease");
    seed.append_message(&imported, DialogMessage::user("imported-1", 3))
        .await
        .expect("append imported-1");
    seed.append_message(&imported, DialogMessage::user("imported-2", 4))
        .await
        .expect("append imported-2");
    must_complete(seed.release()).await.expect("release seed");

    // No lease is held here: this is exactly the gap in which a cooperating process may
    // atomically rename the file.
    let replacer = must_complete(second.store.lease_session(&session)).await.expect("replace lease");
    replacer
        .fork_messages(&imported, &agent)
        .await
        .expect("atomic rename over the agent file");
    must_complete(replacer.release()).await.expect("release replacer");
    let replaced = second.store.load_messages(&session, &agent).await.expect("replaced history");
    assert_eq!(
        replaced.iter().map(|message| message.content.as_str()).collect::<Vec<_>>(),
        vec!["imported-1", "imported-2"]
    );

    let reacquired = must_complete(first.store.lease_session(&session)).await.expect("reacquired");
    reacquired
        .append_message(&agent, DialogMessage::user("after", 5))
        .await
        .expect("append into the current file");
    must_complete(reacquired.release()).await.expect("release reacquired");

    let history = first.store.load_messages(&session, &agent).await.expect("final history");
    assert_eq!(
        history.iter().map(|message| message.content.as_str()).collect::<Vec<_>>(),
        vec!["imported-1", "imported-2", "after"],
        "the new record must land in the current file, not an orphaned inode"
    );

    // Dropping the last handle without `release` similarly discards writer state; the next
    // acquisition starts from the current on-disk file.
    let dropped = must_complete(first.store.lease_session(&session)).await.expect("dropped lease");
    dropped
        .append_message(&agent, DialogMessage::user("dropped-append", 6))
        .await
        .expect("append before drop");
    drop(dropped);
    let after_drop = must_complete(first.store.lease_session(&session)).await.expect("after drop");
    let history = after_drop.load_messages(&agent).await.expect("history after drop");
    assert_eq!(history.last().expect("last record").content, "dropped-append");
    must_complete(after_drop.release()).await.expect("release after drop");

    let raw_path = temp
        .path()
        .join("sessions")
        .join("writer-gap")
        .join("agents")
        .join("main.jsonl");
    let raw = tokio::fs::read(&raw_path).await.expect("current agent file");
    let text = std::str::from_utf8(&raw).expect("utf-8 jsonl");
    let decoded = text
        .lines()
        .map(|line| serde_json::from_str::<DialogMessage>(line).expect("valid record"))
        .collect::<Vec<_>>();
    assert_eq!(
        decoded.iter().map(|message| message.content.as_str()).collect::<Vec<_>>(),
        vec!["imported-1", "imported-2", "after", "dropped-append"]
    );
}

/// A queued acquisition that is dropped leaves the holder intact and releases nothing it does
/// not own; the next acquisition waits for the real holder's release (`STR-ACC-09`).
#[tokio::test]
async fn jsonl_cancelled_acquisition_never_releases_the_holder() {
    let temp = tempfile::tempdir().expect("temp dir");
    let config = jsonl_config(temp.path());
    let first = setup(config.clone()).await;
    let second = setup(config).await;
    let session = SessionId::new("cancelled-acquisition");
    let agent = AgentId::new("main");
    first.store.create_session(rich_meta(&session, 1)).await.expect("create");

    let holder = must_complete(first.store.lease_session(&session)).await.expect("holder");
    {
        let mut queued = Box::pin(second.store.lease_session(&session));
        assert_pending(&mut queued, "queued acquisition").await;
        drop(queued);
    }

    holder
        .append_message(&agent, DialogMessage::user("still-owned", 2))
        .await
        .expect("dropping the waiter must not affect the holder");

    let mut still_blocked = Box::pin(second.store.lease_session(&session));
    assert_pending(&mut still_blocked, "acquisition after cancelled waiter").await;
    drop(still_blocked);
    must_complete(holder.release()).await.expect("release holder");

    let acquired = must_complete(second.store.lease_session(&session))
        .await
        .expect("acquisition succeeds only after the holder releases");
    assert_eq!(
        acquired.load_messages(&agent).await.expect("history")[0].content,
        "still-owned"
    );
    must_complete(acquired.release()).await.expect("release acquired");
}

/// Parallel subagent tasks share the turn's single lease and only contend on their own
/// per-agent context; every line stays complete and reloads identically (`STR-API-03`,
/// `STR-API-05`, `STR-ACC-02`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn jsonl_subagents_share_one_lease_and_append_in_parallel() {
    const AGENTS: &[&str] = &["agent-a", "agent-b", "agent-c"];
    const PER_AGENT: usize = 12;

    let temp = tempfile::tempdir().expect("temp dir");
    let config = jsonl_config(temp.path());
    let harness = setup(config.clone()).await;
    let session = SessionId::new("shared-lease");
    harness.store.create_session(rich_meta(&session, 1)).await.expect("create");

    let lease = must_complete(harness.store.lease_session(&session))
        .await
        .expect("turn lease");
    let barrier = Arc::new(tokio::sync::Barrier::new(AGENTS.len()));
    let mut tasks = Vec::new();
    for name in AGENTS {
        let lease = Arc::clone(&lease);
        let barrier = Arc::clone(&barrier);
        tasks.push(tokio::spawn(async move {
            let name = *name;
            let agent = AgentId::new(name);
            let _ = barrier.wait().await;
            for index in 0..PER_AGENT {
                lease
                    .append_message(
                        &agent,
                        DialogMessage::user(format!("{name}/{index}"), index as u64),
                    )
                    .await
                    .expect("parallel subagent append");
            }
        }));
    }
    for task in tasks {
        task.await.expect("subagent task");
    }
    for name in AGENTS {
        let agent = AgentId::new(*name);
        let history = lease.load_messages(&agent).await.expect("subagent history");
        assert_eq!(history.len(), PER_AGENT);
        for (index, message) in history.iter().enumerate() {
            assert_eq!(message.content, format!("{name}/{index}"));
        }
    }
    must_complete(lease.release()).await.expect("release turn lease");
    drop(harness);

    let reopened = setup(config).await;
    for name in AGENTS {
        let agent = AgentId::new(*name);
        let history = reopened
            .store
            .load_messages(&session, &agent)
            .await
            .expect("reloaded subagent history");
        assert_eq!(history.len(), PER_AGENT);
        for (index, message) in history.iter().enumerate() {
            assert_eq!(message.content, format!("{name}/{index}"));
        }
        let path = temp
            .path()
            .join("sessions")
            .join("shared-lease")
            .join("agents")
            .join(format!("{name}.jsonl"));
        let encoded = tokio::fs::read(&path).await.expect("agent file");
        assert_eq!(encoded.last(), Some(&b'\n'));
        assert_eq!(std::str::from_utf8(&encoded).expect("utf-8").lines().count(), PER_AGENT);
    }
}

/// `list_sessions` is the passive lease-free read and ignores pre-existing `*.lock` files
/// (`STR-API-05`).
#[tokio::test]
async fn jsonl_list_sessions_is_passive_while_a_lease_is_held() {
    let temp = tempfile::tempdir().expect("temp dir");
    let config = jsonl_config(temp.path());
    let first = setup(config.clone()).await;
    let second = setup(config).await;
    let session = SessionId::new("passive-list");
    first.store.create_session(rich_meta(&session, 1)).await.expect("create");
    let legacy_lock = temp.path().join("sessions").join("passive-list.lock");
    std::fs::write(&legacy_lock, b"legacy").expect("seed legacy lock file");

    let lease = must_complete(first.store.lease_session(&session)).await.expect("lease");
    let listed = must_complete(first.store.list_sessions()).await.expect("passive list");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].session_id, session);
    let listed = must_complete(second.store.list_sessions()).await.expect("second passive list");
    assert_eq!(listed.len(), 1, "legacy lock files never appear as sessions");
    assert_eq!(std::fs::read(&legacy_lock).expect("legacy bytes"), b"legacy");
    must_complete(lease.release()).await.expect("release");
}

/// An enumerated session deleted through another store before its metadata is read is
/// skipped, while a survivor remains listed under its held lease without lease acquisition
/// or blocking (`STR-ACC-16`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_list_skips_session_deleted_after_enumeration() {
    let temp = tempfile::tempdir().expect("temp dir");
    let mut first = Arc::new(direct_jsonl_store(temp.path()).await);
    let second = Arc::new(direct_jsonl_store(temp.path()).await);
    let vanished = SessionId::new("list-a-vanish");
    let survivor = SessionId::new("list-b-survivor");
    let later = SessionId::new("list-c-survivor");
    let survivor_meta = rich_meta(&survivor, 2);
    let later_meta = rich_meta(&later, 3);

    first.create_session(rich_meta(&vanished, 1)).await.expect("create vanished");
    first.create_session(survivor_meta.clone()).await.expect("create survivor");
    first.create_session(later_meta.clone()).await.expect("create later");
    let gate = ListingGate::new(vanished.clone());
    attach_test_list_gate(&mut first, &gate);

    // The listing must complete without acquiring this lease or blocking behind it.
    let lease = first.lease_session(&survivor).await.expect("hold survivor lease");
    let list_store = Arc::clone(&first);
    let list = tokio::spawn(async move { list_store.list_sessions().await });
    must_complete(gate.wait_entered()).await;

    // The vanished entry was already enumerated; delete it through an independent store
    // while the gated listing is suspended before its file type/metadata read.
    assert_eq!(
        second.delete_session(&vanished).await.expect("delete enumerated session"),
        StoreDeleteOutcome::Deleted
    );
    gate.release();
    let listed = must_complete(list).await.expect("list task").expect("list sessions");
    assert_eq!(listed, vec![survivor_meta, later_meta]);
    must_complete(lease.release()).await.expect("release survivor");
}

/// A metadata file that disappears after its directory was enumerated is skipped as a
/// vanished entry, not reported as an error (`STR-ACC-16`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_list_skips_metadata_removed_after_enumeration() {
    let temp = tempfile::tempdir().expect("temp dir");
    let mut store = Arc::new(direct_jsonl_store(temp.path()).await);
    let session = SessionId::new("list-meta-vanish");
    store.create_session(rich_meta(&session, 1)).await.expect("create");
    let gate = ListingGate::new(session.clone());
    attach_test_list_gate(&mut store, &gate);

    let list_store = Arc::clone(&store);
    let list = tokio::spawn(async move { list_store.list_sessions().await });
    must_complete(gate.wait_entered()).await;
    let meta_path = temp.path().join("sessions").join(session.0.as_str()).join("meta.json");
    std::fs::remove_file(&meta_path).expect("remove metadata after enumeration");
    gate.release();

    let listed = must_complete(list).await.expect("list task").expect("list sessions");
    assert!(listed.is_empty(), "vanished metadata entry must be skipped");
}

/// A missing JSONL root lists as an empty snapshot and passive listing never recreates it.
#[tokio::test]
async fn jsonl_list_returns_empty_for_absent_root() {
    let temp = tempfile::tempdir().expect("temp dir");
    let store = Arc::new(direct_jsonl_store(temp.path()).await);
    let sessions_root = temp.path().join("sessions");
    std::fs::remove_dir_all(&sessions_root).expect("remove sessions root");

    let listed = store.list_sessions().await.expect("absent root is an empty listing");
    assert!(listed.is_empty());
    assert!(!sessions_root.exists(), "passive listing must not recreate the root");
}

/// `NotFound` is the only skippable per-entry error: corrupt metadata fails the listing.
#[tokio::test]
async fn jsonl_list_propagates_corrupt_metadata() {
    let temp = tempfile::tempdir().expect("temp dir");
    let store = Arc::new(direct_jsonl_store(temp.path()).await);
    let session = SessionId::new("corrupt-list");
    store.create_session(rich_meta(&session, 1)).await.expect("create");
    let meta_path = temp.path().join("sessions").join(session.0.as_str()).join("meta.json");
    std::fs::write(&meta_path, b"{ not valid session metadata").expect("corrupt metadata");

    match store.list_sessions().await {
        Err(CoreError::External { extension, message }) => {
            assert_eq!(extension, "session_store");
            assert!(message.contains("failed to decode"), "{message}");
        }
        other => panic!("corrupt metadata must fail listing, got {other:?}"),
    }
}

/// A non-`NotFound` metadata read error is propagated instead of being skipped as vanished.
#[tokio::test]
async fn jsonl_list_propagates_non_not_found_metadata_error() {
    let temp = tempfile::tempdir().expect("temp dir");
    let store = Arc::new(direct_jsonl_store(temp.path()).await);
    let session = SessionId::new("unreadable-list");
    store.create_session(rich_meta(&session, 1)).await.expect("create");
    let meta_path = temp.path().join("sessions").join(session.0.as_str()).join("meta.json");
    std::fs::remove_file(&meta_path).expect("remove metadata file");
    std::fs::create_dir(&meta_path).expect("directory at metadata path");

    let error = store.list_sessions().await.expect_err("unreadable metadata must fail listing");
    match error {
        CoreError::Io(error) => {
            assert_ne!(error.kind(), std::io::ErrorKind::NotFound);
        }
        other => panic!("expected CoreError::Io for unreadable metadata, got {other:?}"),
    }
}

/// The deterministic root agent ID and explicit safe IDs map to their JSONL path verbatim;
/// separators outside `[A-Za-z0-9._-]` are rejected rather than translated (`STR-ACC-11`).
#[tokio::test]
async fn jsonl_root_agent_id_round_trips_verbatim() {
    let temp = tempfile::tempdir().expect("temp dir");
    let harness = setup(jsonl_config(temp.path())).await;
    let session = SessionId::new("session.01234567-89ab-4cde-8f01-23456789abcd");
    let root_agent = AgentId::new(format!("{}.agent-0", session.0));
    harness.store.create_session(rich_meta(&session, 1)).await.expect("create");

    let lease = must_complete(harness.store.lease_session(&session)).await.expect("lease");
    lease
        .append_message(&root_agent, DialogMessage::user("root", 2))
        .await
        .expect("append root agent");
    let history = lease.load_messages(&root_agent).await.expect("load root agent");
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].content, "root");
    let expected = temp
        .path()
        .join("sessions")
        .join(session.0.as_str())
        .join("agents")
        .join(format!("{}.jsonl", root_agent.0));
    assert!(tokio::fs::metadata(&expected).await.is_ok(), "root agent path was rewritten");

    let invalid_agent = AgentId::new("agent:0");
    assert!(matches!(
        lease.append_message(&invalid_agent, DialogMessage::user("x", 3)).await,
        Err(CoreError::Config(_))
    ));
    assert!(matches!(
        lease.load_messages(&invalid_agent).await,
        Err(CoreError::Config(_))
    ));
    must_complete(lease.release()).await.expect("release");

    let invalid_session = SessionId::new("session:0");
    assert!(matches!(
        must_complete(harness.store.lease_session(&invalid_session)).await,
        Err(CoreError::Config(_))
    ));
    assert!(matches!(
        must_complete(harness.store.load_session(&invalid_session)).await,
        Err(CoreError::Config(_))
    ));
}

/// Opens a JSONL backend directly so a test can install a per-instance transaction gate
/// without either a global environment change or a second cooperating process.
async fn direct_jsonl_store(data_dir: &Path) -> JsonlSessionStore {
    let config = jsonl_config(data_dir);
    let home = missing_home_reader();
    let context = Arc::new(ConfigResolutionContext::new(home()));
    let runtime = Arc::new(
        StoreRuntime::new(&config, context, None).expect("jsonl store runtime"),
    );
    JsonlSessionStore::open(runtime).await.expect("open direct jsonl store")
}

#[cfg(unix)]
async fn direct_jsonl_store_with_fsync(data_dir: &Path) -> JsonlSessionStore {
    let mut config = jsonl_config(data_dir);
    config.fsync_on_append = true;
    let home = missing_home_reader();
    let context = Arc::new(ConfigResolutionContext::new(home()));
    let runtime = Arc::new(
        StoreRuntime::new(&config, context, None).expect("jsonl store runtime"),
    );
    JsonlSessionStore::open(runtime).await.expect("open direct fsync jsonl store")
}

/// Installs the gate once setup traffic is done; the store must still be uniquely owned.
fn attach_test_gate(store: &mut Arc<JsonlSessionStore>, gate: &Arc<TransactionGate>) {
    Arc::get_mut(store)
        .expect("test store must be uniquely owned when installing its gate")
        .install_test_gate(Arc::clone(gate));
}

/// Installs the listing seam while the store is still uniquely owned.
fn attach_test_list_gate(store: &mut Arc<JsonlSessionStore>, gate: &Arc<ListingGate>) {
    Arc::get_mut(store)
        .expect("test store must be uniquely owned when installing its listing gate")
        .install_test_list_gate(Arc::clone(gate));
}

/// Session-root gate key used by the explicit-`data_dir` JSONL layout.
fn session_gate_key(data_dir: &Path, session: &SessionId) -> PathBuf {
    data_dir.join("sessions").join(&session.0)
}

/// Synchronously proves the process-local session gate is still retained by the lease hold.
fn assert_session_gate_held(path: &Path) {
    assert!(
        shared_session_gate(path.to_path_buf()).try_lock().is_err(),
        "session gate must stay held while the blocking transaction is in flight"
    );
}

/// Synchronously proves the process-local session gate was released before return.
fn assert_session_gate_released(path: &Path) {
    let gate = shared_session_gate(path.to_path_buf());
    let guard = gate.try_lock().expect("session gate must be free before release returns");
    drop(guard);
}

/// Polls a future exactly once and requires the synchronous released-lease rejection, so a
/// racing operation cannot hide behind a release that still owns the lease state lock.
async fn assert_immediate_session_error<F>(future: &mut Pin<Box<F>>, operation: &str)
where
    F: Future<Output = CoreResult<()>>,
{
    tokio::select! {
        biased;
        result = &mut *future => assert_external_session_error(result, operation),
        _ = std::future::ready(()) => {
            panic!("{operation}: operation remained blocked instead of being rejected")
        }
    }
}

/// Cancelling the caller future of an append must not release the
/// process-local gate while the blocking write transaction is still in flight
/// (`STR-ACC-09`). The second store can acquire only after the OS work truly finishes, and
/// the held record is complete when it does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_cancelled_append_holds_lease_until_blocking_write_finishes() {
    let temp = tempfile::tempdir().expect("temp dir");
    let session = SessionId::new("cancelled-append");
    let agent = AgentId::new("main");

    let mut first = Arc::new(direct_jsonl_store(temp.path()).await);
    first.create_session(rich_meta(&session, 1)).await.expect("create");
    let gate = Arc::new(TransactionGate::new());
    attach_test_gate(&mut first, &gate);
    let second = Arc::new(direct_jsonl_store(temp.path()).await);

    let lease = first.lease_session(&session).await.expect("lease");
    let append_lease = Arc::clone(&lease);
    let append_agent = agent.clone();
    let append = tokio::spawn(async move {
        append_lease
            .append_message(&append_agent, DialogMessage::user("held-write", 2))
            .await
    });
    must_complete(gate.wait_entered()).await;
    append.abort();
    assert!(
        append.await.expect_err("append future must be cancelled").is_cancelled(),
        "append task was not cancelled"
    );
    drop(lease);

    let mut second_lease = Box::pin(second.lease_session(&session));
    assert_pending(&mut second_lease, "lease after cancelled append").await;

    gate.release();
    let second_lease = must_complete(second_lease)
        .await
        .expect("lease after the blocking append completes");
    let history = second_lease.load_messages(&agent).await.expect("history");
    assert_eq!(
        history.iter().map(|message| message.content.as_str()).collect::<Vec<_>>(),
        vec!["held-write"],
        "the cancelled append must have completed exactly once"
    );
    must_complete(second_lease.release()).await.expect("release second lease");
}

/// An explicit release must wait for the blocking transaction's operation guard, and
/// dropping the release future while it waits must not unlock early (`STR-ACC-09`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_release_waits_for_in_flight_blocking_write() {
    let temp = tempfile::tempdir().expect("temp dir");
    let session = SessionId::new("release-waits");
    let agent = AgentId::new("main");

    let mut first = Arc::new(direct_jsonl_store(temp.path()).await);
    first.create_session(rich_meta(&session, 1)).await.expect("create");
    let gate = Arc::new(TransactionGate::new());
    attach_test_gate(&mut first, &gate);
    let second = Arc::new(direct_jsonl_store(temp.path()).await);

    let lease = first.lease_session(&session).await.expect("lease");
    let append_lease = Arc::clone(&lease);
    let append_agent = agent.clone();
    let append = tokio::spawn(async move {
        append_lease
            .append_message(&append_agent, DialogMessage::user("release-waits", 2))
            .await
    });
    must_complete(gate.wait_entered()).await;

    let mut release = Box::pin(lease.release());
    assert_pending(&mut release, "explicit release while the write is in flight").await;
    gate.release();
    must_complete(release).await.expect("release after the blocking write");
    must_complete(append).await.expect("append task").expect("append result");

    let acquired = must_complete(second.lease_session(&session))
        .await
        .expect("lease after explicit release completed");
    let history = acquired.load_messages(&agent).await.expect("history");
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].content, "release-waits");
    must_complete(acquired.release()).await.expect("release acquired");
}

/// Dropping a release future that is waiting for an in-flight operation leaves the lock
/// held until that operation finishes; a queued second store must stay pending throughout
/// (`STR-ACC-09`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_dropped_waiting_release_never_unlocks_early() {
    let temp = tempfile::tempdir().expect("temp dir");
    let session = SessionId::new("dropped-release");
    let agent = AgentId::new("main");

    let mut first = Arc::new(direct_jsonl_store(temp.path()).await);
    first.create_session(rich_meta(&session, 1)).await.expect("create");
    let gate = Arc::new(TransactionGate::new());
    attach_test_gate(&mut first, &gate);
    let second = Arc::new(direct_jsonl_store(temp.path()).await);

    let lease = first.lease_session(&session).await.expect("lease");
    let append_lease = Arc::clone(&lease);
    let append_agent = agent.clone();
    let append = tokio::spawn(async move {
        append_lease
            .append_message(&append_agent, DialogMessage::user("dropped-release", 2))
            .await
    });
    must_complete(gate.wait_entered()).await;
    {
        let mut release = Box::pin(lease.release());
        assert_pending(&mut release, "release waiting for the blocking write").await;
        drop(release);
    }

    let mut second_lease = Box::pin(second.lease_session(&session));
    assert_pending(&mut second_lease, "lease after the release future was dropped").await;

    gate.release();
    must_complete(append).await.expect("append task").expect("append result");
    // The canceled release left the hold in the lease state; dropping the closed lease
    // after the OS work finished releases it.
    drop(lease);
    let second_lease = must_complete(second_lease)
        .await
        .expect("lease after the canceled holder is dropped");
    let history = second_lease.load_messages(&agent).await.expect("history");
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].content, "dropped-release");
    must_complete(second_lease.release()).await.expect("release second lease");
}

/// A canceled release must not strand a half-released lease: a second idempotent `release`
/// must wait for the still-running blocking OS work before it can succeed (`STR-ACC-09`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_second_release_waits_after_cancelled_release() {
    let temp = tempfile::tempdir().expect("temp dir");
    let session = SessionId::new("resumed-release");
    let agent = AgentId::new("main");

    let mut first = Arc::new(direct_jsonl_store(temp.path()).await);
    first.create_session(rich_meta(&session, 1)).await.expect("create");
    let gate = Arc::new(TransactionGate::new());
    attach_test_gate(&mut first, &gate);
    let second = Arc::new(direct_jsonl_store(temp.path()).await);

    let lease = first.lease_session(&session).await.expect("lease");
    let append_lease = Arc::clone(&lease);
    let append_agent = agent.clone();
    let append = tokio::spawn(async move {
        append_lease
            .append_message(&append_agent, DialogMessage::user("resumed-release", 2))
            .await
    });
    must_complete(gate.wait_entered()).await;

    {
        let mut cancelled = Box::pin(lease.release());
        assert_pending(&mut cancelled, "first release while the write is in flight").await;
        drop(cancelled);
    }
    let mut resumed = Box::pin(lease.release());
    assert_pending(
        &mut resumed,
        "idempotent release after a canceled release with the write still in flight",
    )
    .await;

    gate.release();
    must_complete(resumed).await.expect("resumed release after the blocking write");
    must_complete(append).await.expect("append task").expect("append result");

    let acquired = must_complete(second.lease_session(&session))
        .await
        .expect("lease after the resumed release unlocked");
    let history = acquired.load_messages(&agent).await.expect("history");
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].content, "resumed-release");
    must_complete(acquired.release()).await.expect("release acquired");
}

/// A completed explicit release must have dropped the sole lease-hold before returning: on
/// the same poll, with no yield or sleep, the process-local gate is free even though the
/// blocking write has only just finished (`STR-ACC-09`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_release_drops_gate_before_returning() {
    let temp = tempfile::tempdir().expect("temp dir");
    let session = SessionId::new("release-drops-gate");
    let agent = AgentId::new("main");

    let mut first = Arc::new(direct_jsonl_store(temp.path()).await);
    first.create_session(rich_meta(&session, 1)).await.expect("create");
    let gate = Arc::new(TransactionGate::new());
    attach_test_gate(&mut first, &gate);

    let lease = first.lease_session(&session).await.expect("lease");
    let append_lease = Arc::clone(&lease);
    let append_agent = agent.clone();
    let append = tokio::spawn(async move {
        append_lease
            .append_message(&append_agent, DialogMessage::user("release-drops", 2))
            .await
    });
    must_complete(gate.wait_entered()).await;

    let mut release = Box::pin(lease.release());
    assert_pending(&mut release, "release while the blocking write is in flight").await;
    gate.release();
    must_complete(release).await.expect("release after the blocking write");

    let gate_key = session_gate_key(temp.path(), &session);
    assert_session_gate_released(&gate_key);

    must_complete(append).await.expect("append task").expect("append result");
    let history = {
        let acquired = must_complete(first.lease_session(&session))
            .await
            .expect("lease after release returned");
        let history = acquired.load_messages(&agent).await.expect("history");
        must_complete(acquired.release()).await.expect("release acquired");
        history
    };
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].content, "release-drops");
}

/// Concurrent releases wait on the same tracker. A racing operation must fail on its first
/// poll while they wait, proving the released state is visible without the write lock being
/// held across `wait_idle`; both releases then remain idempotent (`STR-ACC-09`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_concurrent_release_waits_for_unlock_and_rejects_racing_ops_immediately() {
    let temp = tempfile::tempdir().expect("temp dir");
    let session = SessionId::new("concurrent-release");
    let agent = AgentId::new("main");

    let mut first = Arc::new(direct_jsonl_store(temp.path()).await);
    first.create_session(rich_meta(&session, 1)).await.expect("create");
    let gate = Arc::new(TransactionGate::new());
    attach_test_gate(&mut first, &gate);

    let lease = first.lease_session(&session).await.expect("lease");
    let append_lease = Arc::clone(&lease);
    let append_agent = agent.clone();
    let append = tokio::spawn(async move {
        append_lease
            .append_message(&append_agent, DialogMessage::user("concurrent-release", 2))
            .await
    });
    must_complete(gate.wait_entered()).await;

    let mut release_one = Box::pin(lease.release());
    let mut release_two = Box::pin(lease.release());
    assert_pending(&mut release_one, "first concurrent release").await;
    assert_pending(&mut release_two, "second concurrent release").await;

    let mut racing =
        Box::pin(lease.append_message(&agent, DialogMessage::user("rejected", 3)));
    assert_immediate_session_error(&mut racing, "racing append on a released lease").await;

    gate.release();
    must_complete(release_one).await.expect("first concurrent release completed");
    must_complete(release_two).await.expect("second concurrent release completed");
    must_complete(lease.release()).await.expect("release remains idempotent");

    let gate_key = session_gate_key(temp.path(), &session);
    assert_session_gate_released(&gate_key);
    must_complete(append).await.expect("append task").expect("append result");
}

/// Cancelling `create_session` at the atomic metadata rename keeps the lease until the
/// rename finishes, so a concurrent load never observes a missing or partial metadata file
/// and no temporary file survives (`STR-ACC-09`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_cancelled_create_holds_lease_until_atomic_meta_rename_finishes() {
    let temp = tempfile::tempdir().expect("temp dir");
    let session = SessionId::new("cancelled-create");
    let expected = rich_meta(&session, 1);

    let mut first = Arc::new(direct_jsonl_store(temp.path()).await);
    let gate = Arc::new(TransactionGate::new());
    attach_test_gate(&mut first, &gate);
    let second = Arc::new(direct_jsonl_store(temp.path()).await);

    let create_store = Arc::clone(&first);
    let create_meta = expected.clone();
    let create = tokio::spawn(async move { create_store.create_session(create_meta).await });
    must_complete(gate.wait_entered()).await;

    create.abort();
    let cancelled = must_complete(create)
        .await
        .expect_err("create task must be cancelled while the gate is held");
    assert!(cancelled.is_cancelled(), "create task must report cancellation");

    let gate_key = session_gate_key(temp.path(), &session);
    assert_session_gate_held(&gate_key);

    let mut load = Box::pin(second.load_session(&session));
    assert_pending(&mut load, "load during the cancelled create").await;

    gate.release();
    let meta = must_complete(load).await.expect("load after the cancelled create");
    assert_eq!(meta, expected);

    assert_session_gate_released(&gate_key);

    let session_dir = temp.path().join("sessions").join(session.0.as_str());
    let leftovers: Vec<_> = std::fs::read_dir(&session_dir)
        .expect("session directory")
        .map(|entry| entry.expect("session entry").file_name())
        .filter(|name| name.to_string_lossy().contains(".tmp."))
        .collect();
    assert!(leftovers.is_empty(), "atomic metadata write left temporary files: {leftovers:?}");
    assert!(session_dir.join("meta.json").is_file(), "metadata rename did not commit");
}

/// Cancelling a fork future while its atomic rename is in flight keeps the lease until the
/// rename finishes, then the next holder observes the complete target snapshot
/// (`STR-ACC-09`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_cancelled_fork_holds_lease_until_atomic_rename_finishes() {
    let temp = tempfile::tempdir().expect("temp dir");
    let session = SessionId::new("cancelled-fork");
    let source = AgentId::new("source");
    let target = AgentId::new("target");

    let mut first = Arc::new(direct_jsonl_store(temp.path()).await);
    first.create_session(rich_meta(&session, 1)).await.expect("create");
    {
        let seed = first.lease_session(&session).await.expect("seed lease");
        seed.append_message(&source, DialogMessage::user("fork-1", 2))
            .await
            .expect("append source 1");
        seed.append_message(&source, DialogMessage::user("fork-2", 3))
            .await
            .expect("append source 2");
        must_complete(seed.release()).await.expect("release seed lease");
    }
    let gate = Arc::new(TransactionGate::new());
    attach_test_gate(&mut first, &gate);
    let second = Arc::new(direct_jsonl_store(temp.path()).await);

    let lease = first.lease_session(&session).await.expect("fork lease");
    let fork_lease = Arc::clone(&lease);
    let fork_source = source.clone();
    let fork_target = target.clone();
    let fork = tokio::spawn(async move {
        fork_lease.fork_messages(&fork_source, &fork_target).await
    });
    must_complete(gate.wait_entered()).await;
    fork.abort();
    assert!(
        fork.await.expect_err("fork future must be cancelled").is_cancelled(),
        "fork task was not cancelled"
    );
    drop(lease);

    let mut second_lease = Box::pin(second.lease_session(&session));
    assert_pending(&mut second_lease, "lease after cancelled fork rename").await;

    gate.release();
    let second_lease = must_complete(second_lease)
        .await
        .expect("lease after the atomic rename completes");
    let history = second_lease.load_messages(&target).await.expect("forked history");
    assert_eq!(
        history.iter().map(|message| message.content.as_str()).collect::<Vec<_>>(),
        vec!["fork-1", "fork-2"],
        "the cancelled fork must have completed its atomic replacement"
    );
    must_complete(second_lease.release()).await.expect("release second lease");
}

/// Cancelling a standalone delete while its blocking removal is in flight keeps the lease
/// until the directory removal finishes; a concurrent load stays pending and then sees the
/// deleted session's identity error (`STR-ACC-09`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_cancelled_delete_holds_lease_until_blocking_removal_finishes() {
    let temp = tempfile::tempdir().expect("temp dir");
    let session = SessionId::new("cancelled-delete");
    let agent = AgentId::new("main");
    let session_root = temp.path().join("sessions").join("cancelled-delete");

    let mut first = Arc::new(direct_jsonl_store(temp.path()).await);
    first.create_session(rich_meta(&session, 1)).await.expect("create");
    {
        let seed = first.lease_session(&session).await.expect("seed lease");
        seed.append_message(&agent, DialogMessage::user("before-delete", 2))
            .await
            .expect("append before delete");
        must_complete(seed.release()).await.expect("release seed lease");
    }
    let gate = Arc::new(TransactionGate::new());
    attach_test_gate(&mut first, &gate);
    let second = Arc::new(direct_jsonl_store(temp.path()).await);

    let delete_store = Arc::clone(&first);
    let delete_session = session.clone();
    let delete =
        tokio::spawn(async move { delete_store.delete_session(&delete_session).await });
    must_complete(gate.wait_entered()).await;
    delete.abort();
    assert!(
        delete.await.expect_err("delete future must be cancelled").is_cancelled(),
        "delete task was not cancelled"
    );
    assert!(session_root.exists(), "the blocked delete must not have removed the directory");

    let mut load = Box::pin(second.load_session(&session));
    assert_pending(&mut load, "load after cancelled delete").await;

    gate.release();
    assert_external_identity(
        must_complete(load).await,
        "load after the blocking delete completes",
    );
    assert!(!session_root.exists(), "the cancelled delete must still complete its removal");
    assert!(
        !temp.path().join("sessions").join("cancelled-delete.lock").exists(),
        "delete never creates a sibling lock file"
    );
}

async fn exercise_turn_metrics_page_contract(
    store: &dyn SessionStore,
    session_id: &SessionId,
) {
    store
        .create_session(rich_meta(session_id, 100))
        .await
        .expect("create page test session");

    let empty_session_id = SessionId::new(format!("{}-empty", session_id.0.as_str()));
    store
        .create_session(rich_meta(&empty_session_id, 200))
        .await
        .expect("create empty page test session");
    let empty_lease = store
        .lease_session(&empty_session_id)
        .await
        .expect("lease empty page test session");
    let empty_page = empty_lease
        .load_turn_metrics_page(None, 64)
        .await
        .expect("load supported empty page")
        .expect("official store supports metrics pages");
    assert!(empty_page.records.is_empty());
    assert_eq!(empty_page.next_cursor, None);
    assert!(
        empty_lease
            .load_turn_metrics_page(Some("missing-record"), 1)
            .await
            .is_err(),
        "an unknown cursor is not treated as an empty page"
    );
    empty_lease.release().await.expect("release empty page lease");

    let lease = store.lease_session(session_id).await.expect("lease page test session");
    for invalid_limit in [0, 65] {
        assert!(
            lease
                .load_turn_metrics_page(None, invalid_limit)
                .await
                .is_err(),
            "invalid page limit {invalid_limit} must fail"
        );
    }

    let child_before_root_agent = AgentId::new("page-child");
    let root_agent = AgentId::new("page-root");
    let mut child_before_root =
        turn_metrics_record("child-before-root", Some("root-record"), &child_before_root_agent);
    let mut root = turn_metrics_record("root-record", None, &root_agent);
    root.totals = TurnMetricsTotals::default();
    root.totals.observe_provider_with_request_output(
        TokenMeasurements {
            input_tokens: Some(10),
            output_tokens: Some(4),
            cache_read_input_tokens: Some(2),
            cache_write_input_tokens: Some(3),
        },
        Some(NonZeroU64::new(1_000_000_000).expect("positive request output duration")),
    );
    root.totals.tool_successes = 1;
    child_before_root.totals.stream_output = Some(TurnStreamOutputMetrics {
        output_tokens: 4,
        duration_ns: 1_000,
        reported_responses: 1,
        overflowed: false,
    });
    child_before_root.turn_id = TurnId::new("repeated-turn");
    root.turn_id = TurnId::new("repeated-turn");
    assert!(lease
        .record_turn_metrics(&child_before_root)
        .await
        .expect("append child before root"));
    assert!(lease.record_turn_metrics(&root).await.expect("append root"));

    let first_page = lease
        .load_turn_metrics_page(None, 1)
        .await
        .expect("load first page")
        .expect("official store supports metrics pages");
    assert_eq!(first_page.records.len(), 1);
    assert_eq!(first_page.records[0].record.record_id, "child-before-root");
    assert_eq!(first_page.records[0].record.turn_id, TurnId::new("repeated-turn"));
    assert_eq!(first_page.records[0].total_tokens, Some(14));
    assert_eq!(first_page.next_cursor.as_deref(), Some("child-before-root"));

    let mut child_after_root =
        turn_metrics_record("child-after-root", Some("root-record"), &child_before_root_agent);
    child_after_root.turn_id = TurnId::new("repeated-turn");
    child_after_root.totals = TurnMetricsTotals::default();
    child_after_root.totals.observe_provider_with_request_output(
        TokenMeasurements {
            input_tokens: Some(10),
            output_tokens: Some(4),
            cache_read_input_tokens: Some(2),
            cache_write_input_tokens: Some(3),
        },
        Some(NonZeroU64::new(2_000_000_000).expect("positive request output duration")),
    );
    child_after_root.totals.tool_successes = 1;
    assert!(lease
        .record_turn_metrics(&child_after_root)
        .await
        .expect("append between pages"));

    let second_page = lease
        .load_turn_metrics_page(Some("child-before-root"), 2)
        .await
        .expect("load next page after append")
        .expect("official store supports metrics pages");
    assert_eq!(
        second_page
            .records
            .iter()
            .map(|view| view.record.record_id.as_str())
            .collect::<Vec<_>>(),
        vec!["root-record", "child-after-root"],
        "cursor matching is exact and each page observes records appended before its lease read"
    );
    assert!(
        second_page
            .records
            .iter()
            .all(|view| view.record.turn_id == TurnId::new("repeated-turn")),
        "records sharing a turn ID remain distinct and in append order"
    );
    assert_eq!(second_page.next_cursor, None);

    let max_page = lease
        .load_turn_metrics_page(None, 64)
        .await
        .expect("load maximum-sized page")
        .expect("official store supports metrics pages");
    assert_eq!(max_page.records.len(), 3);
    assert_eq!(max_page.next_cursor, None);
    assert!(
        lease
            .load_turn_metrics_page(Some("CHILD-BEFORE-ROOT"), 1)
            .await
            .is_err(),
        "record IDs are matched exactly, without case folding"
    );
    lease.release().await.expect("release page test lease");

    let mut case_variant = session_id.0.clone();
    case_variant.make_ascii_uppercase();
    assert_ne!(case_variant, session_id.0);
    let case_variant = SessionId::new(case_variant);
    if let Ok(alias_lease) = store.lease_session(&case_variant).await {
        assert_external_identity(
            alias_lease.load_turn_metrics_page(None, 1).await,
            "a case-variant lease must not expose this session's page",
        );
        alias_lease.release().await.expect("release case-variant lease");
    }
}

#[tokio::test]
async fn memory_turn_metrics_page_contract() {
    let harness = setup(memory_config()).await;
    exercise_turn_metrics_page_contract(
        &*harness.store,
        &SessionId::new("memory-turn-metrics-page"),
    )
    .await;
}

#[tokio::test]
async fn jsonl_turn_metrics_page_reopens_and_validates_full_journal() {
    let temp = tempfile::tempdir().expect("temp dir");
    let config = jsonl_config(temp.path());
    let harness = setup(config.clone()).await;
    let session_id = SessionId::new("jsonl-turn-metrics-page");
    exercise_turn_metrics_page_contract(&*harness.store, &session_id).await;

    let session_dir = temp.path().join("sessions").join(session_id.0.as_str());
    let journal_path = session_dir.join("turns.jsonl");
    let meta_path = session_dir.join("meta.json");
    let valid_journal = std::fs::read(&journal_path).expect("read valid page journal");
    let persisted_legacy: Value = serde_json::from_slice(
        valid_journal.split(|byte| *byte == b'\n').next().expect("legacy journal row"),
    )
    .expect("decode persisted legacy journal row");
    assert_eq!(
        persisted_legacy["totals"]["stream_output"]["duration_ns"],
        json!(1_000),
        "the legacy receive span remains in the JSONL journal"
    );
    assert!(
        persisted_legacy["totals"].get("request_output").is_none(),
        "legacy receive spans are not backfilled into request-output metrics"
    );
    drop(harness);

    let reopened = setup(config).await;
    let lease = reopened.store.lease_session(&session_id).await.expect("reopen page lease");
    let reopened_page = lease
        .load_turn_metrics_page(None, 64)
        .await
        .expect("read page after reopen")
        .expect("official store supports metrics pages");
    assert_eq!(
        reopened_page
            .records
            .iter()
            .map(|view| view.record.record_id.as_str())
            .collect::<Vec<_>>(),
        vec!["child-before-root", "root-record", "child-after-root"]
    );
    let legacy_totals = &reopened_page.records[0].record.totals;
    let legacy_stream_output =
        legacy_totals.stream_output.as_ref().expect("persisted legacy stream output");
    assert_eq!(legacy_stream_output.output_tokens, 4);
    assert_eq!(legacy_stream_output.duration_ns, 1_000);
    assert_eq!(legacy_stream_output.reported_responses, 1);
    assert!(!legacy_stream_output.overflowed);
    assert_eq!(legacy_totals.request_output, None);
    assert_eq!(
        project_turn_status_value(
            &reopened_page.records[0],
            "turn_estimated_output_tokens_per_second"
        ),
        None,
        "legacy stream output does not produce an estimated rate"
    );

    let root_view = &reopened_page.records[1];
    let persisted_totals = &root_view.record.totals;
    assert_eq!(persisted_totals.input_tokens.known_sum, 10);
    assert_eq!(persisted_totals.input_tokens.reported_responses, 1);
    assert_eq!(persisted_totals.cache_read_input_tokens.known_sum, 2);
    assert_eq!(persisted_totals.cache_read_input_tokens.reported_responses, 1);
    assert_eq!(persisted_totals.cache_write_input_tokens.known_sum, 3);
    assert_eq!(persisted_totals.uncached_input_tokens.known_sum, 8);
    assert_eq!(persisted_totals.uncached_input_tokens.reported_responses, 1);
    let root_request_output =
        persisted_totals.request_output.as_ref().expect("persisted request-output pair");
    assert_eq!(root_request_output.output_tokens, 4);
    assert_eq!(root_request_output.duration_ns, 1_000_000_000);
    assert_eq!(root_request_output.reported_responses, 1);
    assert!(!root_request_output.overflowed);
    assert_eq!(
        project_turn_status_value(root_view, "turn_estimated_output_tokens_per_second"),
        Some("4.0".to_string())
    );

    let reopened_summary = lease
        .summarize_turn_metrics()
        .await
        .expect("summarize reopened metrics")
        .expect("official store supports turn metrics");
    let summary_stream_output =
        reopened_summary.totals.stream_output.as_ref().expect("summarized legacy stream output");
    assert_eq!(summary_stream_output.output_tokens, 4);
    assert_eq!(summary_stream_output.duration_ns, 1_000);
    assert_eq!(summary_stream_output.reported_responses, 1);
    assert!(!summary_stream_output.overflowed);
    let summary_request_output =
        reopened_summary.totals.request_output.as_ref().expect("summarized request output");
    assert_eq!(summary_request_output.output_tokens, 8);
    assert_eq!(summary_request_output.duration_ns, 3_000_000_000);
    assert_eq!(summary_request_output.reported_responses, 2);
    assert!(!summary_request_output.overflowed);
    assert_eq!(reopened_summary.totals.completed_responses, 3);
    assert_eq!(
        project_turn_status_value(
            &reopened_page.records[2],
            "turn_estimated_output_tokens_per_second"
        ),
        Some("2.0".to_string())
    );
    lease.release().await.expect("release reopened page lease");

    let mut corrupt = valid_journal.clone();
    corrupt.extend_from_slice(b"{invalid}\n");
    std::fs::write(&journal_path, &corrupt).expect("append corrupt row after full page");
    let lease = reopened.store.lease_session(&session_id).await.expect("lease corrupt journal");
    assert_external_identity(
        lease.load_turn_metrics_page(None, 1).await,
        "page read must scan corruption after the page is full",
    );
    lease.release().await.expect("release corrupt journal lease");
    assert_eq!(
        std::fs::read(&journal_path).expect("read corrupt journal after page failure"),
        corrupt,
        "page reads do not repair journal bytes"
    );

    let mut truncated = valid_journal.clone();
    truncated.extend_from_slice(b"{\"record_id\":\"truncated\"");
    std::fs::write(&journal_path, &truncated).expect("append truncated row after full page");
    let lease = reopened.store.lease_session(&session_id).await.expect("lease truncated journal");
    assert_external_identity(
        lease.load_turn_metrics_page(None, 1).await,
        "page read must scan a truncated row after the page is full",
    );
    lease.release().await.expect("release truncated journal lease");
    assert_eq!(
        std::fs::read(&journal_path).expect("read truncated journal after page failure"),
        truncated,
        "page reads leave truncated journal bytes intact"
    );

    std::fs::write(&journal_path, &valid_journal).expect("restore valid page journal");
    let pending_path = session_dir.join(".turns.jsonl.pending");
    std::fs::write(&pending_path, b"pending").expect("create pending journal marker");
    let lease = reopened.store.lease_session(&session_id).await.expect("lease pending journal");
    assert_external_identity(
        lease.load_turn_metrics_page(None, 1).await,
        "pending journal marker must block page reads",
    );
    lease.release().await.expect("release pending journal lease");
    assert_eq!(
        std::fs::read(&journal_path).expect("read journal with pending marker"),
        valid_journal
    );
    assert_eq!(
        std::fs::read(&pending_path).expect("read pending marker after page failure"),
        b"pending"
    );
    std::fs::remove_file(&pending_path).expect("remove pending journal marker");

    let mut case_variant = session_id.0.clone();
    case_variant.make_ascii_uppercase();
    let case_variant = SessionId::new(case_variant);
    let alias_meta = rich_meta(&case_variant, 999);
    std::fs::write(
        &meta_path,
        serde_json::to_vec(&alias_meta).expect("encode case-variant metadata"),
    )
    .expect("write case-variant authoritative metadata");
    assert_external_identity(
        reopened.store.lease_session(&session_id).await,
        "lease acquisition must reject case-variant authoritative metadata",
    );

    let original_meta = rich_meta(&session_id, 100);
    std::fs::write(
        &meta_path,
        serde_json::to_vec(&original_meta).expect("encode original session metadata"),
    )
    .expect("restore exact authoritative metadata");
    assert_external_identity(
        reopened.store.lease_session(&case_variant).await,
        "a case-variant request must not alias the exact session",
    );
}

async fn exercise_optional_replay_reads(
    store: &dyn SessionStore,
    first_session: &SessionId,
    second_session: &SessionId,
) {
    store
        .create_session(rich_meta(first_session, 100))
        .await
        .expect("create first replay read session");
    store
        .create_session(rich_meta(second_session, 200))
        .await
        .expect("create second replay read session");

    let child_lower = ChildConversation {
        child_agent_id: AgentId::new("child-a"),
        parent_agent_id: AgentId::new("parent-a"),
        role: Some("lower".to_string()),
        title: None,
        context_mode: ContextMode::ForkedSnapshot,
        created_at: None,
        resumed_at: None,
    };
    let child_upper = ChildConversation {
        child_agent_id: AgentId::new("Child-a"),
        parent_agent_id: AgentId::new("parent-upper"),
        role: Some("upper".to_string()),
        title: Some("Upper child".to_string()),
        context_mode: ContextMode::SharedWorkspace,
        created_at: None,
        resumed_at: None,
    };
    let child_z = ChildConversation {
        child_agent_id: AgentId::new("child-z"),
        parent_agent_id: AgentId::new("parent-z"),
        role: Some("last".to_string()),
        title: None,
        context_mode: ContextMode::ForkedSnapshot,
        created_at: None,
        resumed_at: None,
    };
    let lease = store.lease_session(first_session).await.expect("lease first replay session");
    assert!(lease.register_child_conversation(&child_z).await.expect("register last child"));
    assert!(lease.register_child_conversation(&child_lower).await.expect("register lower child"));
    assert!(lease.register_child_conversation(&child_upper).await.expect("register upper child"));
    assert_eq!(
        lease
            .list_child_conversations()
            .await
            .expect("list first session children")
            .expect("official store supports child registry listing"),
        vec![child_upper, child_lower, child_z],
        "registry results preserve exact child ID spelling and sort by that spelling"
    );

    let root_agent = AgentId::new("replay-root");
    let child_agent = AgentId::new("replay-child");
    let record_a = turn_metrics_record("record-a", None, &root_agent);
    let record_b = turn_metrics_record("record-b", Some("record-a"), &child_agent);
    assert!(lease.record_turn_metrics(&record_a).await.expect("record first replay metric"));
    assert!(lease.record_turn_metrics(&record_b).await.expect("record second replay metric"));

    let summary_before = lease
        .summarize_turn_metrics()
        .await
        .expect("summarize replay metrics")
        .expect("official store supports metric summaries");
    let page_before = lease
        .load_turn_metrics_page(None, 64)
        .await
        .expect("read replay metrics page")
        .expect("official store supports metric pages");
    let empty = lease
        .load_turn_metrics_by_record_ids(&[])
        .await
        .expect("read empty exact metrics batch")
        .expect("official store supports exact metric batches");
    assert!(empty.is_empty());
    let too_many = vec!["record-a".to_string(); 2_001];
    assert!(
        lease.load_turn_metrics_by_record_ids(&too_many).await.is_err(),
        "more than 2,000 supplied IDs must fail without a partial result"
    );
    let requested = vec![
        "record-b".to_string(),
        "record-a".to_string(),
        "record-b".to_string(),
        "RECORD-A".to_string(),
        "foreign-record".to_string(),
        "missing-record".to_string(),
    ];
    let selected = lease
        .load_turn_metrics_by_record_ids(&requested)
        .await
        .expect("read exact metrics batch")
        .expect("official store supports exact metric batches");
    assert_eq!(
        selected
            .iter()
            .map(|view| view.record.record_id.as_str())
            .collect::<Vec<_>>(),
        vec!["record-a", "record-b"],
        "results use exact IDs, omit missing/cross-session IDs, deduplicate input, and retain journal order"
    );
    assert_eq!(
        lease
            .summarize_turn_metrics()
            .await
            .expect("resummarize replay metrics"),
        Some(summary_before),
        "exact reads do not change summaries"
    );
    assert_eq!(
        lease
            .load_turn_metrics_page(None, 64)
            .await
            .expect("reread replay metrics page"),
        Some(page_before),
        "exact reads do not change page contents"
    );
    lease.release().await.expect("release first replay lease");
    assert!(
        lease.list_child_conversations().await.is_err(),
        "registry reads reject released leases"
    );
    assert!(
        lease.load_turn_metrics_by_record_ids(&[]).await.is_err(),
        "metric reads reject released leases"
    );

    let other_child = ChildConversation {
        child_agent_id: AgentId::new("child-a"),
        parent_agent_id: AgentId::new("other-parent"),
        role: Some("other-session".to_string()),
        context_mode: ContextMode::SharedWorkspace,
        title: None,
        created_at: None,
        resumed_at: None,
    };
    let lease = store.lease_session(second_session).await.expect("lease second replay session");
    assert!(
        lease
            .list_child_conversations()
            .await
            .expect("list second session children")
            .expect("official store supports child registry listing")
            .is_empty(),
        "child registrations are isolated by exact session"
    );
    assert!(lease
        .register_child_conversation(&other_child)
        .await
        .expect("register same child ID in other session"));
    let foreign_record = turn_metrics_record("foreign-record", None, &root_agent);
    assert!(lease.record_turn_metrics(&foreign_record).await.expect("record other-session metric"));
    assert_eq!(
        lease
            .list_child_conversations()
            .await
            .expect("relist second session children")
            .expect("official store supports child registry listing"),
        vec![other_child]
    );
    let second_requested = vec!["record-a".to_string(), "foreign-record".to_string()];
    assert_eq!(
        lease
            .load_turn_metrics_by_record_ids(&second_requested)
            .await
            .expect("read second-session exact metrics")
            .expect("official store supports exact metric batches")
            .iter()
            .map(|view| view.record.record_id.as_str())
            .collect::<Vec<_>>(),
        vec!["foreign-record"],
        "the batch never aliases another session's records"
    );
    lease.release().await.expect("release second replay lease");
}

#[tokio::test]
async fn memory_optional_replay_reads_are_exact_and_supported() {
    let harness = setup(memory_config()).await;
    exercise_optional_replay_reads(
        &*harness.store,
        &SessionId::new("memory-replay-reads"),
        &SessionId::new("memory-replay-reads-other"),
    )
    .await;
}

#[tokio::test]
async fn jsonl_optional_replay_reads_reopen_and_validate_full_journals() {
    let temp = tempfile::tempdir().expect("temp dir");
    let config = jsonl_config(temp.path());
    let harness = setup(config.clone()).await;
    let session_id = SessionId::new("jsonl-replay-reads");
    let other_session_id = SessionId::new("jsonl-replay-reads-other");
    exercise_optional_replay_reads(&*harness.store, &session_id, &other_session_id).await;

    let session_dir = temp.path().join("sessions").join(session_id.0.as_str());
    let meta_path = session_dir.join("meta.json");
    let registry_path = session_dir.join("children.jsonl");
    let metrics_path = session_dir.join("turns.jsonl");
    let valid_registry = std::fs::read(&registry_path).expect("read valid child registry");
    let valid_metrics = std::fs::read(&metrics_path).expect("read valid metrics journal");
    drop(harness);

    let reopened = setup(config).await;
    let lease = reopened.store.lease_session(&session_id).await.expect("reopen replay lease");
    assert_eq!(
        lease
            .list_child_conversations()
            .await
            .expect("list reopened child registry")
            .expect("official store supports child registry listing")
            .iter()
            .map(|conversation| conversation.child_agent_id.0.as_str())
            .collect::<Vec<_>>(),
        vec!["Child-a", "child-a", "child-z"],
        "the registry reopens in exact sorted identity order"
    );
    let empty = lease
        .load_turn_metrics_by_record_ids(&[])
        .await
        .expect("read reopened empty metric batch")
        .expect("official store supports exact metric batches");
    assert!(empty.is_empty());
    assert_eq!(
        std::fs::read(&registry_path).expect("verify registry remains unchanged"),
        valid_registry
    );
    assert_eq!(
        std::fs::read(&metrics_path).expect("verify metrics remain unchanged"),
        valid_metrics,
        "successful registry and exact metric reads never rewrite journal bytes"
    );
    lease.release().await.expect("release reopened replay lease");

    let mut corrupt_registry = valid_registry.clone();
    corrupt_registry.extend_from_slice(b"{invalid}\n");
    std::fs::write(&registry_path, &corrupt_registry).expect("append corrupt registry tail");
    let lease = reopened.store.lease_session(&session_id).await.expect("lease corrupt registry");
    assert_external_identity(
        lease.list_child_conversations().await,
        "registry listing must validate corruption after its last registration",
    );
    assert_external_identity(
        lease.load_child_conversation(&AgentId::new("child-a")).await,
        "existing per-child lookup must retain full-registry validation",
    );
    lease.release().await.expect("release corrupt registry lease");
    assert_eq!(
        std::fs::read(&registry_path).expect("read corrupt registry after failure"),
        corrupt_registry,
        "registry reads leave corrupt journal bytes intact"
    );
    std::fs::write(&registry_path, &valid_registry).expect("restore valid child registry");

    let pending_registry = session_dir.join(".children.jsonl.pending");
    std::fs::write(&pending_registry, b"pending").expect("create registry pending marker");
    let lease = reopened.store.lease_session(&session_id).await.expect("lease pending registry");
    assert_external_identity(
        lease.list_child_conversations().await,
        "child listing must reject a pending append marker",
    );
    lease.release().await.expect("release pending registry lease");
    assert_eq!(
        std::fs::read(&registry_path).expect("read registry with pending marker"),
        valid_registry
    );
    std::fs::remove_file(&pending_registry).expect("remove registry pending marker");

    let mut corrupt_metrics = valid_metrics.clone();
    corrupt_metrics.extend_from_slice(b"{invalid}\n");
    std::fs::write(&metrics_path, &corrupt_metrics).expect("append corrupt metrics tail");
    let lease = reopened.store.lease_session(&session_id).await.expect("lease corrupt metrics");
    let selected_ids = vec!["record-a".to_string()];
    assert_external_identity(
        lease.load_turn_metrics_by_record_ids(&selected_ids).await,
        "exact metrics lookup must validate corruption after its last selected record",
    );
    assert_external_identity(
        lease.load_turn_metrics_by_record_ids(&[]).await,
        "empty metrics lookup still validates the full journal",
    );
    lease.release().await.expect("release corrupt metrics lease");
    assert_eq!(
        std::fs::read(&metrics_path).expect("read corrupt metrics after failure"),
        corrupt_metrics,
        "exact reads leave corrupt journal bytes intact"
    );
    std::fs::write(&metrics_path, &valid_metrics).expect("restore valid metrics journal");

    let pending_metrics = session_dir.join(".turns.jsonl.pending");
    std::fs::write(&pending_metrics, b"pending").expect("create metrics pending marker");
    let lease = reopened.store.lease_session(&session_id).await.expect("lease pending metrics");
    assert_external_identity(
        lease.load_turn_metrics_by_record_ids(&selected_ids).await,
        "exact metrics lookup must reject a pending append marker",
    );
    lease.release().await.expect("release pending metrics lease");
    assert_eq!(
        std::fs::read(&metrics_path).expect("read metrics with pending marker"),
        valid_metrics
    );
    std::fs::remove_file(&pending_metrics).expect("remove metrics pending marker");

    let mut case_variant = session_id.0.clone();
    case_variant.make_ascii_uppercase();
    assert_ne!(case_variant, session_id.0);
    let case_variant = SessionId::new(case_variant);
    std::fs::write(
        &meta_path,
        serde_json::to_vec(&rich_meta(&case_variant, 999)).expect("encode case-variant metadata"),
    )
    .expect("replace authoritative metadata with case variant");
    assert_external_identity(
        reopened.store.lease_session(&session_id).await,
        "lease admission must reject case-variant authoritative session metadata",
    );
    std::fs::write(
        &meta_path,
        serde_json::to_vec(&rich_meta(&session_id, 100)).expect("encode original metadata"),
    )
    .expect("restore exact authoritative metadata");
}

struct LegacyReplayLease {
    session_id: SessionId,
}

#[async_trait::async_trait]
impl SessionLease for LegacyReplayLease {
    fn session_id(&self) -> &SessionId {
        &self.session_id
    }

    async fn append_message(&self, _agent_id: &AgentId, _message: DialogMessage) -> CoreResult<()> {
        Ok(())
    }

    async fn load_messages(&self, _agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
        Ok(Vec::new())
    }

    async fn fork_messages(
        &self,
        _source_agent: &AgentId,
        _target_agent: &AgentId,
    ) -> CoreResult<()> {
        Ok(())
    }

    async fn fork_child_messages(
        &self,
        _source_agent: &AgentId,
        _target_agent: &AgentId,
        _active_call_ids: Option<Arc<[String]>>,
    ) -> CoreResult<()> {
        Ok(())
    }

    async fn record_turn_metrics(&self, _record: &TurnMetricsRecord) -> CoreResult<bool> {
        Ok(false)
    }

    async fn summarize_turn_metrics(&self) -> CoreResult<Option<TurnMetricsSummary>> {
        Ok(None)
    }

    async fn register_child_conversation(
        &self,
        _conversation: &ChildConversation,
    ) -> CoreResult<bool> {
        Ok(false)
    }

    async fn load_child_conversation(
        &self,
        _child_agent_id: &AgentId,
    ) -> CoreResult<Option<ChildConversation>> {
        Ok(None)
    }

    async fn release(&self) -> CoreResult<()> {
        Ok(())
    }
}

#[tokio::test]
async fn legacy_session_leases_keep_optional_replay_reads_unsupported() {
    let lease = LegacyReplayLease {
        session_id: SessionId::new("legacy-replay"),
    };
    assert_eq!(
        lease.list_child_conversations().await.expect("legacy registry listing default"),
        None,
        "unsupported registry listing is not reported as supported-empty"
    );
    assert_eq!(
        lease
            .load_turn_metrics_by_record_ids(&["record".to_string()])
            .await
            .expect("legacy exact metrics default"),
        None,
        "legacy implementations keep exact metric lookup unsupported"
    );
}

fn assert_requested_session_identity_error<T>(
    result: CoreResult<T>,
    requested: &SessionId,
    operation: &str,
) {
    match result {
        Err(CoreError::External { extension, message }) => {
            assert_eq!(extension, "session_store", "{operation}: extension identity");
            assert_eq!(
                message,
                format!("unknown session '{}'", requested.0),
                "{operation}: error must identify only the requested session"
            );
        }
        Err(other) => panic!("{operation}: expected CoreError::External, got {other:?}"),
        Ok(_) => panic!("{operation}: expected CoreError::External, got Ok"),
    }
}

async fn assert_mismatched_jsonl_session_rejected(
    store: &Arc<JsonlSessionStore>,
    requested: &SessionId,
) {
    assert_requested_session_identity_error(
        store.lease_session(requested).await,
        requested,
        "public lease_session",
    );
    assert_requested_session_identity_error(
        store.existing_lease(requested).await,
        requested,
        "internal existing_lease",
    );
    assert_requested_session_identity_error(
        store.load_session(requested).await,
        requested,
        "public load_session",
    );
    assert_requested_session_identity_error(
        store
            .update_session_metadata(requested, BTreeMap::new())
            .await,
        requested,
        "public update_session_metadata",
    );
    assert_requested_session_identity_error(
        store.create_session(rich_meta(requested, 999)).await,
        requested,
        "public create_session",
    );
    assert_requested_session_identity_error(
        store.delete_session(requested).await,
        requested,
        "public delete_session",
    );
}

async fn assert_unavailable_jsonl_session_rejected(
    store: &Arc<JsonlSessionStore>,
    requested: &SessionId,
) {
    assert!(store.lease_session(requested).await.is_err(), "lease_session must reject bad metadata");
    assert!(store.existing_lease(requested).await.is_err(), "existing_lease must reject bad metadata");
    assert!(store.load_session(requested).await.is_err(), "load_session must reject bad metadata");
    assert!(
        store
            .update_session_metadata(requested, BTreeMap::new())
            .await
            .is_err(),
        "update_session_metadata must reject bad metadata"
    );
    assert!(
        store.create_session(rich_meta(requested, 999)).await.is_err(),
        "create_session must not replace bad metadata"
    );
    assert!(store.delete_session(requested).await.is_err(), "delete_session must reject bad metadata");
}

#[tokio::test]
async fn jsonl_session_identity_fences_all_lease_entry_paths() {
    let temp = tempfile::tempdir().expect("temp dir");
    let session = SessionId::new("jsonl-identity-fence");
    let case_variant = SessionId::new(session.0.to_ascii_uppercase());
    let store = Arc::new(direct_jsonl_store(temp.path()).await);
    store.create_session(rich_meta(&session, 1)).await.expect("create exact session");

    let root_agent = AgentId::new("identity-root");
    let child_agent = AgentId::new("identity-child");
    let lease = store.lease_session(&session).await.expect("lease exact session");
    lease
        .append_message(&root_agent, DialogMessage::user("root history", 1))
        .await
        .expect("append root history");
    lease
        .append_message(&child_agent, DialogMessage::user("child history", 2))
        .await
        .expect("append child history");
    assert!(lease
        .record_turn_metrics(&turn_metrics_record("identity-record", None, &root_agent))
        .await
        .expect("record exact session metrics"));
    assert!(lease
        .register_child_conversation(&ChildConversation {
            child_agent_id: child_agent.clone(),
            parent_agent_id: root_agent.clone(),
            role: Some("worker".to_string()),
            context_mode: ContextMode::ForkedSnapshot,
            title: Some("Identity child".to_string()),
            created_at: None,
            resumed_at: None,
        })
        .await
        .expect("register exact session child"));
    lease
        .store_prompt_cache(&root_agent, std::slice::from_ref(&prompt_cache_record(1)))
        .await
        .expect("store exact session cache");
    lease.release().await.expect("release exact session lease");

    match store.create_session(rich_meta(&session, 2)).await {
        Err(CoreError::External { extension, message }) => {
            assert_eq!(extension, "session_store");
            assert_eq!(message, format!("session '{}' already exists", session.0));
        }
        Err(other) => panic!("exact duplicate create returned unexpected error: {other:?}"),
        Ok(()) => panic!("exact duplicate create unexpectedly succeeded"),
    }

    let session_dir = temp.path().join("sessions").join(session.0.as_str());
    let meta_path = session_dir.join("meta.json");
    let original_meta = std::fs::read(&meta_path).expect("read original metadata");
    let durable_paths = vec![
        session_dir.join("agents").join(format!("{}.jsonl", root_agent.0)),
        session_dir.join("agents").join(format!("{}.jsonl", child_agent.0)),
        session_dir.join("turns.jsonl"),
        session_dir.join("children.jsonl"),
        session_dir.join("prompt-cache.json"),
    ];
    let durable_bytes = durable_paths
        .iter()
        .map(|path| (path.clone(), std::fs::read(path).expect("read existing session data")))
        .collect::<Vec<_>>();
    let alias_meta = serde_json::to_vec_pretty(&rich_meta(&case_variant, 999))
        .expect("encode valid aliased metadata");
    std::fs::write(&meta_path, &alias_meta).expect("install valid metadata with case-variant ID");

    assert_mismatched_jsonl_session_rejected(&store, &session).await;
    assert_eq!(
        std::fs::read(&meta_path).expect("verify mismatched metadata is unchanged"),
        alias_meta
    );
    for (path, bytes) in &durable_bytes {
        assert_eq!(
            std::fs::read(path).expect("verify session data is unchanged"),
            *bytes,
            "{}",
            path.display()
        );
    }
    assert!(session_dir.is_dir(), "failed entry paths must not remove the session");

    std::fs::remove_file(&meta_path).expect("remove metadata from existing session directory");
    assert_unavailable_jsonl_session_rejected(&store, &session).await;
    assert!(!meta_path.exists(), "create_session must not synthesize missing metadata");
    for (path, bytes) in &durable_bytes {
        assert_eq!(
            std::fs::read(path).expect("verify data after missing metadata"),
            *bytes,
            "{}",
            path.display()
        );
    }

    let corrupt_meta = b"{invalid".to_vec();
    std::fs::write(&meta_path, &corrupt_meta).expect("install corrupt metadata");
    assert_unavailable_jsonl_session_rejected(&store, &session).await;
    assert_eq!(
        std::fs::read(&meta_path).expect("verify corrupt metadata is unchanged"),
        corrupt_meta
    );
    for (path, bytes) in &durable_bytes {
        assert_eq!(
            std::fs::read(path).expect("verify data after corrupt metadata"),
            *bytes,
            "{}",
            path.display()
        );
    }

    std::fs::write(&meta_path, &original_meta).expect("restore original authoritative metadata");
    assert_requested_session_identity_error(
        store.lease_session(&case_variant).await,
        &case_variant,
        "case-variant lease request",
    );
    for (path, bytes) in &durable_bytes {
        assert_eq!(
            std::fs::read(path).expect("verify data after case-variant request"),
            *bytes,
            "{}",
            path.display()
        );
    }

    let case_variant_dir = temp.path().join("sessions").join(case_variant.0.as_str());
    if !case_variant_dir.exists() {
        store
            .create_session(rich_meta(&case_variant, 3))
            .await
            .expect("fresh case-distinct session is not blocked by another session");
        assert_eq!(
            store
                .load_session(&case_variant)
                .await
                .expect("load distinct case session")
                .session_id,
            case_variant
        );
        assert_eq!(
            store.delete_session(&case_variant).await.expect("delete distinct case session"),
            StoreDeleteOutcome::Deleted
        );
        for (path, bytes) in &durable_bytes {
            assert_eq!(
                std::fs::read(path).expect("verify original data after distinct-case session"),
                *bytes,
                "{}",
                path.display()
            );
        }
        assert_eq!(
            std::fs::read(&meta_path).expect("verify original metadata"),
            original_meta
        );
    }
}
fn test_model(raw: &str) -> ModelSpec {
    ModelSpec::parse(raw).expect("valid test model")
}

async fn exercise_session_model_patch_contract(
    store: &dyn SessionStore,
    session: SessionId,
    directory: Option<PathBuf>,
) -> SessionMeta {
    let initial_primary = test_model("initial/primary:default");
    let initial_fallbacks = vec![test_model("initial/fallback:default")];
    let mut initial_meta = rich_meta(&session, 700);
    initial_meta.directory = directory;
    SessionModelConfig {
        primary: Some(initial_primary),
        fallbacks: initial_fallbacks,
    }
    .apply_to_metadata(&mut initial_meta.metadata);
    store.create_session(initial_meta.clone()).await.expect("create model-patch session");

    let updated_metadata = BTreeMap::from([(
        "metadata_update".to_string(),
        Some("preserved".to_string()),
    )]);
    initial_meta
        .metadata
        .insert("metadata_update".to_string(), "preserved".to_string());
    let updated = store
        .update_session_metadata(&session, updated_metadata)
        .await
        .expect("update model-patch metadata");
    assert_eq!(updated, initial_meta, "metadata patch preserves omitted keys and the directory");

    let updated_primary = test_model("updated/primary:vendor-deliberate-v2");
    let first = store
        .patch_session_model(
            &session,
            SessionModelPatch {
                primary: ModelFieldPatch::Set(updated_primary.clone()),
                fallbacks: ModelFieldPatch::Preserve,
            },
        )
        .await
        .expect("patch primary model");
    assert!(first.changed);
    let mut expected_meta = initial_meta.clone();
    let mut expected_models =
        SessionModelConfig::from_metadata(&expected_meta.metadata).expect("read initial models");
    expected_models.primary = Some(updated_primary.clone());
    expected_models.apply_to_metadata(&mut expected_meta.metadata);
    assert_eq!(first.meta, expected_meta, "primary patch preserves all omitted data");

    let updated_fallbacks = vec![
        test_model("updated/fallback:default"),
        test_model("backup/fallback:vendor-fast-v2"),
    ];
    let second = store
        .patch_session_model(
            &session,
            SessionModelPatch {
                primary: ModelFieldPatch::Preserve,
                fallbacks: ModelFieldPatch::Set(updated_fallbacks.clone()),
            },
        )
        .await
        .expect("patch fallback models");
    assert!(second.changed);
    expected_models =
        SessionModelConfig::from_metadata(&expected_meta.metadata).expect("read updated primary");
    expected_models.fallbacks = updated_fallbacks.clone();
    expected_models.apply_to_metadata(&mut expected_meta.metadata);
    assert_eq!(second.meta, expected_meta, "fallback patch preserves primary and other data");

    let identical = store
        .patch_session_model(
            &session,
            SessionModelPatch {
                primary: ModelFieldPatch::Set(updated_primary.clone()),
                fallbacks: ModelFieldPatch::Set(updated_fallbacks.clone()),
            },
        )
        .await
        .expect("repeat identical model patch");
    assert!(!identical.changed, "identical values are a no-op");
    assert_eq!(identical.meta, expected_meta);
    let preserved = store
        .patch_session_model(
            &session,
            SessionModelPatch {
                primary: ModelFieldPatch::Preserve,
                fallbacks: ModelFieldPatch::Preserve,
            },
        )
        .await
        .expect("preserve both model fields");
    assert!(!preserved.changed, "preserving both fields is a no-op");
    assert_eq!(preserved.meta, expected_meta);

    let missing = SessionId::new(format!("{}-missing-target", session.0));
    assert_external_identity(
        store
            .patch_session_model(
                &missing,
                SessionModelPatch {
                    primary: ModelFieldPatch::Set(test_model("missing/target:default")),
                    fallbacks: ModelFieldPatch::Preserve,
                },
            )
            .await,
        "patch model for missing session",
    );
    assert_eq!(
        store.list_sessions().await.expect("list after missing-target patch"),
        vec![expected_meta.clone()],
        "patching a missing target never creates it"
    );
    expected_meta
}

// Spec: PROTO-API-06, STR-API-05
async fn exercise_atomic_metadata_model_prepend(store: &dyn SessionStore, session: SessionId) {
    let primary = test_model("provider/primary:default");
    let old = test_model("provider/old:default");
    let added = test_model("provider/added:default");
    let mut initial = rich_meta(&session, 701);
    SessionModelConfig {
        primary: Some(primary.clone()),
        fallbacks: vec![old.clone(), primary.clone(), old.clone()],
    }
    .apply_to_metadata(&mut initial.metadata);
    store.create_session(initial.clone()).await.expect("create session");
    let patch = SessionModelPatch {
        primary: ModelFieldPatch::Preserve,
        fallbacks: ModelFieldPatch::Prepend(vec![added.clone(), old.clone(), added.clone()]),
    };
    let metadata = BTreeMap::from([("custom".to_string(), Some("value".to_string()))]);
    let outcome = store.patch_session_metadata_and_model(&session, metadata.clone(), patch.clone())
        .await.expect("atomic combined patch");
    assert!(outcome.changed);
    assert_eq!(outcome.meta.metadata.get("custom").map(String::as_str), Some("value"));
    assert_eq!(
        SessionModelConfig::from_metadata(&outcome.meta.metadata).unwrap().fallbacks,
        vec![added.clone(), old.clone()]
    );
    let noop = store.patch_session_metadata_and_model(&session, metadata, patch).await.unwrap();
    assert!(!noop.changed);
    assert_eq!(noop.meta, outcome.meta);

    let invalid = SessionModelPatch {
        primary: ModelFieldPatch::Prepend(primary.clone()),
        fallbacks: ModelFieldPatch::Preserve,
    };
    assert!(store.patch_session_metadata_and_model(
        &session, BTreeMap::from([("custom".into(), Some("bad".into()))]), invalid,
    ).await.is_err());
    assert!(store.patch_session_metadata_and_model(
        &session,
        BTreeMap::from([("model".into(), Some("provider/bad:default".into()))]),
        SessionModelPatch { primary: ModelFieldPatch::Preserve, fallbacks: ModelFieldPatch::Preserve },
    ).await.is_err());
    assert!(store.patch_session_model(&session, SessionModelPatch {
        primary: ModelFieldPatch::Preserve,
        fallbacks: ModelFieldPatch::PrependReset(vec![added.clone()]),
    }).await.is_err());
    assert_eq!(store.load_session(&session).await.unwrap(), outcome.meta);

    let first = test_model("provider/first:default");
    let second = test_model("provider/second:default");
    let make_patch = |model| SessionModelPatch {
        primary: ModelFieldPatch::Preserve,
        fallbacks: ModelFieldPatch::Prepend(vec![model]),
    };
    let (a, b) = tokio::join!(
        store.patch_session_model(&session, make_patch(first.clone())),
        store.patch_session_model(&session, make_patch(second.clone())),
    );
    a.unwrap();
    b.unwrap();
    let final_meta = store.load_session(&session).await.unwrap();
    let fallbacks = SessionModelConfig::from_metadata(&final_meta.metadata).unwrap().fallbacks;
    assert!(
        fallbacks == vec![first.clone(), second.clone(), added.clone(), old.clone()]
            || fallbacks == vec![second, first, added, old]
    );
    assert_eq!(final_meta.metadata.get("custom").map(String::as_str), Some("value"));

    let replacement = test_model("provider/replacement:default");
    let raw = vec![replacement.clone(), replacement.clone(), primary.clone()];
    let explicit = store.patch_session_model(&session, SessionModelPatch {
        primary: ModelFieldPatch::Set(replacement.clone()),
        fallbacks: ModelFieldPatch::Set(raw.clone()),
    }).await.unwrap();
    assert_eq!(SessionModelConfig::from_metadata(&explicit.meta.metadata).unwrap().fallbacks, raw);
    let prepended = store.patch_session_model(&session, SessionModelPatch {
        primary: ModelFieldPatch::Preserve,
        fallbacks: ModelFieldPatch::Prepend(vec![replacement.clone(), primary.clone()]),
    }).await.unwrap();
    assert_eq!(
        SessionModelConfig::from_metadata(&prepended.meta.metadata).unwrap().fallbacks,
        vec![primary.clone()]
    );
    let switched = store.patch_session_model(&session, SessionModelPatch {
        primary: ModelFieldPatch::Set(primary.clone()),
        fallbacks: ModelFieldPatch::Prepend(vec![primary.clone(), replacement.clone()]),
    }).await.unwrap();
    assert_eq!(
        SessionModelConfig::from_metadata(&switched.meta.metadata).unwrap().fallbacks,
        vec![replacement]
    );
    let resolved = store.patch_session_model(&session, SessionModelPatch {
        primary: ModelFieldPatch::Preserve,
        fallbacks: ModelFieldPatch::SetResolved(vec![primary.clone(), test_model("provider/new:default"), primary.clone(), test_model("provider/new:default")]),
    }).await.unwrap();
    assert_eq!(
        SessionModelConfig::from_metadata(&resolved.meta.metadata).unwrap().fallbacks,
        vec![test_model("provider/new:default")]
    );
}

#[tokio::test]
async fn memory_atomic_metadata_model_prepend() {
    let harness = setup(memory_config()).await;
    exercise_atomic_metadata_model_prepend(&*harness.store, SessionId::new("memory-prepend")).await;
}

#[tokio::test]
async fn jsonl_atomic_metadata_model_prepend() {
    let temp = tempfile::tempdir().unwrap();
    let harness = setup(jsonl_config(temp.path())).await;
    exercise_atomic_metadata_model_prepend(&*harness.store, SessionId::new("jsonl-prepend")).await;
}

// Spec: PROTO-API-05, STR-API-03
async fn exercise_route_preference_cas(store: &dyn SessionStore, id: SessionId) {
    let original = rich_meta(&id, 123);
    store.create_session(original.clone()).await.unwrap();
    let lease = store.lease_session(&id).await.unwrap();
    let first = rcode_protocol::RoutePreference { group: "pool".into(), model: None, member: "one".into() };
    let second = rcode_protocol::RoutePreference { member: "two".into(), ..first.clone() };
    let exception = rcode_protocol::RoutePreference { group: "pool".into(), model: Some("model".into()), member: "three".into() };
    let (_, matched) = lease.patch_route_preference(None, first.clone()).await.unwrap();
    assert!(matched);
    let (_, matched) = lease.patch_route_preference(None, second.clone()).await.unwrap();
    assert!(!matched);
    let (_, matched) = lease.patch_route_preference(None, exception.clone()).await.unwrap();
    assert!(matched);
    let (meta, matched) = lease.patch_route_preference(Some(first), second.clone()).await.unwrap();
    assert!(matched);
    assert_eq!(rcode_protocol::route_preferences(&meta).unwrap(), vec![second.clone(), exception.clone()]);
    assert_eq!(meta.metadata, original.metadata);
    let (meta, restored) = lease.restore_route_preference(second, None).await.unwrap();
    assert!(restored);
    assert_eq!(rcode_protocol::route_preferences(&meta).unwrap(), vec![exception]);
    lease.release().await.unwrap();
    assert!(lease.route_metadata().await.is_err());
    assert_eq!(store.load_session(&id).await.unwrap(), meta);
}

#[tokio::test]
async fn memory_route_preference_cas_preserves_metadata() {
    let harness = setup(memory_config()).await;
    exercise_route_preference_cas(&*harness.store, SessionId::new("memory-route-cas")).await;
}

#[tokio::test]
async fn jsonl_route_preference_cas_preserves_metadata() {
    let temp = tempfile::tempdir().unwrap();
    let harness = setup(jsonl_config(temp.path())).await;
    exercise_route_preference_cas(&*harness.store, SessionId::new("jsonl-route-cas")).await;
}

#[tokio::test]
async fn memory_session_model_patches_preserve_disjoint_fields_and_noops() {
    let harness = setup(memory_config()).await;
    let session = SessionId::new("memory-model-patch");
    let expected =
        exercise_session_model_patch_contract(&*harness.store, session.clone(), None).await;
    assert_eq!(
        harness.store.load_session(&session).await.expect("load patched metadata"),
        expected
    );
}

#[tokio::test]
async fn jsonl_session_model_patches_preserve_disjoint_fields_and_noops() {
    let temp = tempfile::tempdir().expect("temp dir");
    let session = SessionId::new("jsonl-model-patch");
    let harness = setup(jsonl_config(temp.path())).await;
    let expected =
        exercise_session_model_patch_contract(&*harness.store, session.clone(), None).await;

    let metadata_path = temp
        .path()
        .join("sessions")
        .join(session.0.as_str())
        .join("meta.json");
    let stored_meta: Value = serde_json::from_slice(
        &std::fs::read(&metadata_path).expect("read legacy metadata"),
    )
    .expect("decode legacy metadata");
    assert_eq!(
        stored_meta["metadata"]["model"].as_str(),
        Some("updated/primary:vendor-deliberate-v2")
    );
    assert_eq!(
        stored_meta["metadata"]["model_fallbacks"].as_str(),
        Some("updated/fallback:default,backup/fallback:vendor-fast-v2")
    );
    assert!(
        stored_meta.get("directory").is_none(),
        "legacy metadata remains without a directory field"
    );
    let before_noop = std::fs::read(&metadata_path).expect("read metadata before no-op");
    let noop = harness
        .store
        .patch_session_model(
            &session,
            SessionModelPatch {
                primary: ModelFieldPatch::Preserve,
                fallbacks: ModelFieldPatch::Preserve,
            },
        )
        .await
        .expect("no-op patch");
    assert!(!noop.changed);
    assert_eq!(noop.meta, expected);
    assert_eq!(
        std::fs::read(&metadata_path).expect("read metadata after no-op"),
        before_noop,
        "a no-op patch leaves committed metadata bytes unchanged"
    );

    drop(harness);
    let reopened = setup(jsonl_config(temp.path())).await;
    assert_eq!(
        reopened.store.load_session(&session).await.expect("load reopened metadata"),
        expected
    );
}

async fn exercise_conditional_session_model_patch_contract(
    store: &dyn SessionStore,
    session: SessionId,
) {
    let initial_meta = rich_meta(&session, 800);
    store
        .create_session(initial_meta.clone())
        .await
        .expect("create conditional model session");
    assert!(!initial_meta
        .metadata
        .contains_key(session_metadata_keys::MODEL));
    assert!(!initial_meta
        .metadata
        .contains_key(session_metadata_keys::MODEL_FALLBACKS));

    let primary = test_model("conditional/primary:vendor-v1");
    let initialized = store
        .patch_session_model(
            &session,
            SessionModelPatch {
                primary: ModelFieldPatch::SetIfAbsent(primary.clone()),
                fallbacks: ModelFieldPatch::SetIfAbsent(Vec::new()),
            },
        )
        .await
        .expect("fill absent model keys");
    assert!(initialized.changed);
    assert_eq!(
        initialized.meta.metadata.get(session_metadata_keys::MODEL),
        Some(&primary.to_string())
    );
    assert_eq!(
        initialized
            .meta
            .metadata
            .get(session_metadata_keys::MODEL_FALLBACKS)
            .map(String::as_str),
        Some(""),
        "an empty fallback list is stored as a present empty string"
    );
    let reloaded = store
        .load_session(&session)
        .await
        .expect("reload conditional model metadata");
    assert_eq!(reloaded, initialized.meta);

    let repeated = store
        .patch_session_model(
            &session,
            SessionModelPatch {
                primary: ModelFieldPatch::SetIfAbsent(test_model("ignored/primary:default")),
                fallbacks: ModelFieldPatch::SetIfAbsent(vec![test_model(
                    "ignored/fallback:default",
                )]),
            },
        )
        .await
        .expect("set-if-absent keeps present values");
    assert!(!repeated.changed);
    assert_eq!(repeated.meta, initialized.meta);

    let fallbacks = vec![
        test_model("conditional/fallback-a:default"),
        test_model("conditional/fallback-b:vendor-v2"),
    ];
    let set_fallbacks = store
        .patch_session_model(
            &session,
            SessionModelPatch {
                primary: ModelFieldPatch::Preserve,
                fallbacks: ModelFieldPatch::Set(fallbacks.clone()),
            },
        )
        .await
        .expect("set fallback list");
    assert!(set_fallbacks.changed);
    assert_eq!(
        set_fallbacks
            .meta
            .metadata
            .get(session_metadata_keys::MODEL_FALLBACKS),
        Some(&ModelSpec::format_list(&fallbacks))
    );
    assert_eq!(
        set_fallbacks.meta.metadata.get(session_metadata_keys::MODEL),
        Some(&primary.to_string())
    );

    let cleared = store
        .patch_session_model(
            &session,
            SessionModelPatch {
                primary: ModelFieldPatch::Preserve,
                fallbacks: ModelFieldPatch::Clear,
            },
        )
        .await
        .expect("clear fallback key");
    assert!(cleared.changed);
    assert!(!cleared
        .meta
        .metadata
        .contains_key(session_metadata_keys::MODEL_FALLBACKS));
    assert_eq!(
        cleared.meta.metadata.get(session_metadata_keys::MODEL),
        Some(&primary.to_string())
    );

    let refilled = store
        .patch_session_model(
            &session,
            SessionModelPatch {
                primary: ModelFieldPatch::Preserve,
                fallbacks: ModelFieldPatch::SetIfAbsent(fallbacks.clone()),
            },
        )
        .await
        .expect("conditional init fills cleared fallback key");
    assert!(refilled.changed);
    assert_eq!(
        refilled
            .meta
            .metadata
            .get(session_metadata_keys::MODEL_FALLBACKS),
        Some(&ModelSpec::format_list(&fallbacks))
    );

    let cleared_primary = store
        .patch_session_model(
            &session,
            SessionModelPatch {
                primary: ModelFieldPatch::Clear,
                fallbacks: ModelFieldPatch::Preserve,
            },
        )
        .await
        .expect("clear primary key");
    assert!(cleared_primary.changed);
    assert!(!cleared_primary
        .meta
        .metadata
        .contains_key(session_metadata_keys::MODEL));
    assert_eq!(
        cleared_primary
            .meta
            .metadata
            .get(session_metadata_keys::MODEL_FALLBACKS),
        Some(&ModelSpec::format_list(&fallbacks))
    );

    let refilled_primary = store
        .patch_session_model(
            &session,
            SessionModelPatch {
                primary: ModelFieldPatch::SetIfAbsent(primary.clone()),
                fallbacks: ModelFieldPatch::Preserve,
            },
        )
        .await
        .expect("conditional init fills cleared primary key");
    assert!(refilled_primary.changed);
    assert_eq!(
        refilled_primary
            .meta
            .metadata
            .get(session_metadata_keys::MODEL),
        Some(&primary.to_string())
    );

    let invalid_session = SessionId::new(format!("{}-invalid-models", session.0));
    let mut invalid_meta = rich_meta(&invalid_session, 801);
    invalid_meta
        .metadata
        .insert(session_metadata_keys::MODEL.to_string(), "legacy/suffixless".to_string());
    store
        .create_session(invalid_meta.clone())
        .await
        .expect("create invalid legacy session");
    let error = store
        .patch_session_model(
            &invalid_session,
            SessionModelPatch {
                primary: ModelFieldPatch::SetIfAbsent(primary.clone()),
                fallbacks: ModelFieldPatch::SetIfAbsent(vec![fallbacks[0].clone()]),
            },
        )
        .await
        .expect_err("invalid present model metadata rejects conditional init");
    assert!(matches!(error, CoreError::External { .. }));
    let stored = store
        .list_sessions()
        .await
        .expect("list after rejected conditional patch")
        .into_iter()
        .find(|meta| meta.session_id == invalid_session)
        .expect("invalid session remains after rejection");
    assert_eq!(stored, invalid_meta, "rejected conditional patch leaves metadata unchanged");
}

#[tokio::test]
async fn memory_session_model_patches_support_set_if_absent_and_present_empty_fallbacks() {
    let harness = setup(memory_config()).await;
    let session = SessionId::new("memory-conditional-model-patch");
    exercise_conditional_session_model_patch_contract(&*harness.store, session).await;
}

#[tokio::test]
async fn jsonl_session_model_patches_support_set_if_absent_and_present_empty_fallbacks() {
    let temp = tempfile::tempdir().expect("temp dir");
    let harness = setup(jsonl_config(temp.path())).await;
    let session = SessionId::new("jsonl-conditional-model-patch");
    exercise_conditional_session_model_patch_contract(&*harness.store, session).await;
}

#[tokio::test]
async fn memory_initialize_session_settings_preserves_existing_and_skips_noops() {
    let harness = setup(memory_config()).await;
    let session = SessionId::new("memory-initialize-settings");
    exercise_initialize_session_settings_contract(&*harness.store, session, None).await;
}

#[tokio::test]
async fn jsonl_initialize_session_settings_preserves_existing_and_skips_noops() {
    let temp = tempfile::tempdir().expect("temp dir");
    let session = SessionId::new("jsonl-initialize-settings");
    let existing_metadata_path = temp
        .path()
        .join("sessions")
        .join(format!("{}-existing", session.0))
        .join("meta.json");
    let harness = setup(jsonl_config(temp.path())).await;
    exercise_initialize_session_settings_contract(
        &*harness.store,
        session,
        Some(&existing_metadata_path),
    )
    .await;
}

#[tokio::test]
async fn memory_initialize_session_settings_serializes_concurrent_initializers() {
    let harness = setup(memory_config()).await;
    let session = SessionId::new("memory-concurrent-settings");
    exercise_concurrent_session_settings_initialization(&*harness.store, session).await;
}

#[tokio::test]
async fn jsonl_initialize_session_settings_serializes_concurrent_initializers() {
    let temp = tempfile::tempdir().expect("temp dir");
    let harness = setup(jsonl_config(temp.path())).await;
    let session = SessionId::new("jsonl-concurrent-settings");
    exercise_concurrent_session_settings_initialization(&*harness.store, session.clone()).await;
    drop(harness);
    let reopened = setup(jsonl_config(temp.path())).await;
    let final_meta = reopened
        .store
        .load_session(&session)
        .await
        .expect("load reopened concurrent settings");
    assert_eq!(
        final_meta
            .metadata
            .get(session_metadata_keys::MODEL)
            .map(String::as_str)
            .map(|value| value.ends_with(":default")),
        Some(true),
        "concurrent initialization persists through reopen"
    );
}

#[tokio::test]
async fn memory_session_directory_survives_metadata_and_model_updates() {
    let harness = setup(memory_config()).await;
    let session = SessionId::new("memory-recorded-directory");
    let directory = PathBuf::from("/session-workspaces/memory-recorded-directory");
    let expected = exercise_session_model_patch_contract(
        &*harness.store,
        session.clone(),
        Some(directory.clone()),
    )
    .await;
    assert_eq!(expected.directory, Some(directory));
    assert_eq!(
        harness.store.load_session(&session).await.expect("load metadata"),
        expected
    );
}

#[tokio::test]
async fn jsonl_session_directory_survives_metadata_and_model_updates() {
    let temp = tempfile::tempdir().expect("temp dir");
    let session = SessionId::new("jsonl-recorded-directory");
    let directory = PathBuf::from("/session-workspaces/jsonl-recorded-directory");
    let harness = setup(jsonl_config(temp.path())).await;
    let expected = exercise_session_model_patch_contract(
        &*harness.store,
        session.clone(),
        Some(directory.clone()),
    )
    .await;
    assert_eq!(expected.directory, Some(directory));

    drop(harness);
    let reopened = setup(jsonl_config(temp.path())).await;
    assert_eq!(
        reopened.store.load_session(&session).await.expect("load reopened metadata"),
        expected
    );
}

fn recovery_history_digest(messages: &[DialogMessage]) -> String {
    let bytes = agent_history_binding_bytes(messages).expect("history binding preimage");
    let digest = Sha256::digest(&bytes);
    let mut hex = String::with_capacity(64);
    for byte in digest.iter().copied() {
        use std::fmt::Write;
        write!(&mut hex, "{byte:02x}").expect("format digest");
    }
    hex
}

fn recovery_history() -> Vec<DialogMessage> {
    vec![DialogMessage::user("recovered input", 1)]
}

fn recovery_anchor(session_id: &SessionId, agent_id: &AgentId) -> TurnDisplayAnchor {
    TurnDisplayAnchor {
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        turn_id: TurnId::new("recovery-turn"),
        record_id: "recovery-record".to_string(),
        root_record_id: "recovery-record".to_string(),
        parent_record_id: None,
        parent_agent_id: None,
        kind: TurnDisplayAnchorKind::ExecutionInput,
        root_reply_ordinal: None,
        interval_index: None,
    }
}

fn sample_recovery(
    session_id: &SessionId,
    agent_id: &AgentId,
    retry_eligible: bool,
) -> AgentRecovery {
    let history = recovery_history();
    AgentRecovery {
        version: AGENT_RECOVERY_VERSION,
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        launch_kind: AgentLaunchKind::Root,
        parent_agent_id: None,
        depth: 0,
        context_mode: ContextMode::Isolated,
        role: None,
        settings: AgentRecoverySettings {
            system_prompt: Some("resume this conversation".to_string()),
            models: AgentModelSettings {
                candidates: vec![
                    test_model("recovery/primary:default"),
                    test_model("recovery/fallback:default"),
                ],
            },
            temperature: Some(FiniteTemperature::from_f32(0.75).expect("finite temperature")),
            max_tokens: Some(1024),
            request_timeout_ms: 45_000,
            streaming_timeout_ms: None,
            max_retries: 2,
            tool_batch_timeout_ms: 30_000,
        },
        explicit_model_snapshot: None,
        ceiling: AgentRecoveryCeiling {
            allowed_tools: Some(vec!["read_file".to_string()]),
            max_iterations: 4,
            timeout_ms: Some(1_000),
            workspace_policy: None,
        },
        mailbox: AgentMailboxSnapshot { capacity: 4, unread: Vec::new() },
        shared_artifacts: AgentArtifactSnapshot {
            revision: 2,
            entries: vec![ArtifactEntry {
                key: "shared-notes".to_string(),
                author: agent_id.clone(),
                content: "durable shared content".to_string(),
                created_at_ms: 10,
            }],
        },
        latest_request_anchor: retry_eligible
            .then(|| recovery_anchor(session_id, agent_id)),
        history_binding: AgentHistoryBinding::new(
            history.len() as u64,
            recovery_history_digest(&history),
        )
        .expect("valid history binding"),
        phase: if retry_eligible {
            AgentRecoveryPhase::Prepared
        } else {
            AgentRecoveryPhase::Idle
        },
        retry: AgentRetryState {
            remaining_budget: if retry_eligible { 1 } else { 0 },
            remaining_iterations: 4,
            eligible: retry_eligible,
            block_reason: if retry_eligible {
                None
            } else {
                Some(AgentRetryBlockReason::BudgetExhausted)
            },
            provenance: None,
        },
        retry_links: Vec::new(),
        terminal_outcome: None,
    }
}


#[tokio::test]
async fn memory_recovery_records_are_validated_replaced_and_session_isolated() {
    let harness = setup(memory_config()).await;
    let session = SessionId::new("memory-recovery-session");
    harness
        .store
        .create_session(rich_meta(&session, 100))
        .await
        .expect("create recovery session");
    let agent = AgentId::new("memory-recovery-agent");
    let sibling = AgentId::new("memory-recovery-sibling");
    let target = AgentId::new("memory-recovery-target");
    let lease = harness.store.lease_session(&session).await.expect("recovery lease");

    assert_eq!(
        lease.load_agent_recovery(&agent).await.expect("missing recovery"),
        None
    );
    assert!(matches!(
        lease.load_agent_recovery(&AgentId::new("../escape")).await,
        Err(CoreError::Config(_))
    ));
    assert!(matches!(
        lease
            .store_agent_recovery(&AgentId::new("../escape"), &sample_recovery(&session, &agent, false))
            .await,
        Err(CoreError::Config(_))
    ));

    let record = sample_recovery(&session, &agent, true);
    assert!(lease
        .store_agent_recovery(&agent, &record)
        .await
        .expect("store recovery"));
    assert_eq!(
        lease.load_agent_recovery(&agent).await.expect("load recovery"),
        Some(record.clone())
    );

    let wrong_session = sample_recovery(&SessionId::new("other-session"), &agent, true);
    assert!(
        lease.store_agent_recovery(&agent, &wrong_session).await.is_err(),
        "wrong session identity must be rejected"
    );
    let wrong_agent = sample_recovery(&session, &target, true);
    assert!(
        lease.store_agent_recovery(&agent, &wrong_agent).await.is_err(),
        "wrong agent identity must be rejected"
    );
    let mut invalid = record.clone();
    invalid.version = AGENT_RECOVERY_VERSION + 1;
    assert!(lease.store_agent_recovery(&agent, &invalid).await.is_err());
    assert_eq!(
        lease.load_agent_recovery(&agent).await.expect("unchanged after rejected stores"),
        Some(record.clone())
    );

    let sibling_record = sample_recovery(&session, &sibling, false);
    let (first, second) = tokio::join!(
        lease.store_agent_recovery(&agent, &record),
        lease.store_agent_recovery(&sibling, &sibling_record),
    );
    assert!(first.expect("concurrent agent recovery store"));
    assert!(second.expect("concurrent sibling recovery store"));
    assert_eq!(
        lease.load_agent_recovery(&sibling).await.expect("load sibling recovery"),
        Some(sibling_record.clone())
    );

    let mut replaced = record.clone();
    replaced.settings.system_prompt = Some("updated recovery settings".to_string());
    replaced.shared_artifacts.revision = 3;
    replaced.shared_artifacts.entries.push(ArtifactEntry {
        key: "shared-notes".to_string(),
        author: agent.clone(),
        content: "newer shared content".to_string(),
        created_at_ms: 20,
    });
    assert!(lease
        .store_agent_recovery(&agent, &replaced)
        .await
        .expect("replace recovery"));
    assert_eq!(
        lease.load_agent_recovery(&agent).await.expect("load replaced recovery"),
        Some(replaced.clone())
    );

    lease
        .fork_messages(&agent, &target)
        .await
        .expect("fork messages");
    assert_eq!(
        lease.load_agent_recovery(&target).await.expect("target recovery"),
        None,
        "forking never copies recovery records"
    );

    lease.release().await.expect("release recovery lease");
    assert!(lease.load_agent_recovery(&agent).await.is_err());
    assert!(lease.store_agent_recovery(&agent, &record).await.is_err());

    assert_eq!(
        harness.store.delete_session(&session).await.expect("delete recovery session"),
        StoreDeleteOutcome::Deleted
    );
    harness
        .store
        .create_session(rich_meta(&session, 200))
        .await
        .expect("recreate recovery session");
    let recreated = harness.store.lease_session(&session).await.expect("recreated lease");
    assert_eq!(
        recreated.load_agent_recovery(&agent).await.expect("deleted recovery"),
        None,
        "deletion removes recovery records with the session"
    );
    recreated.release().await.expect("release recreated lease");
}

#[tokio::test]
async fn jsonl_recovery_records_are_atomic_validated_and_survive_reopen() {
    let temp = tempfile::tempdir().expect("temp dir");
    let config = SessionStoreConfig { fsync_on_append: true, ..jsonl_config(temp.path()) };
    let harness = setup(config.clone()).await;
    let session = SessionId::new("jsonl-recovery-session");
    harness
        .store
        .create_session(rich_meta(&session, 100))
        .await
        .expect("create recovery session");
    let agent = AgentId::new("jsonl-recovery-agent");
    let sibling = AgentId::new("jsonl-recovery-sibling");
    let target = AgentId::new("jsonl-recovery-target");
    let recovery_path = temp
        .path()
        .join("sessions")
        .join(&session.0)
        .join("agents")
        .join(format!("{}.recovery.json", agent.0));
    let history_pending_path = temp
        .path()
        .join("sessions")
        .join(&session.0)
        .join("agents")
        .join(format!("{}.jsonl.pending", agent.0));
    let lease = harness.store.lease_session(&session).await.expect("recovery lease");

    assert_eq!(lease.load_agent_recovery(&agent).await.expect("missing recovery"), None);
    assert!(matches!(
        lease.load_agent_recovery(&AgentId::new("../escape")).await,
        Err(CoreError::Config(_))
    ));
    assert!(matches!(
        lease
            .store_agent_recovery(&AgentId::new("../escape"), &sample_recovery(&session, &agent, false))
            .await,
        Err(CoreError::Config(_))
    ));

    let record = sample_recovery(&session, &agent, true);
    assert!(lease
        .store_agent_recovery(&agent, &record)
        .await
        .expect("store JSONL recovery"));
    let stored_bytes = std::fs::read(&recovery_path).expect("read recovery sidecar");
    assert_eq!(
        crate::jsonl::decode_agent_recovery_record(&stored_bytes)
            .expect("decode recovery sidecar"),
        record
    );
    let stored_sidecar: Value =
        serde_json::from_slice(&stored_bytes).expect("decode typed recovery sidecar");
    assert_eq!(stored_sidecar["durability"], serde_json::json!("verified"));
    assert!(
        !recovery_path
            .parent()
            .expect("agents directory")
            .read_dir()
            .expect("list agents directory")
            .filter_map(Result::ok)
            .any(|entry| entry.file_name().to_string_lossy().contains(".tmp.")),
        "atomic recovery replacement leaves no staging file"
    );
    assert_eq!(
        lease.load_agent_recovery(&agent).await.expect("load JSONL recovery"),
        Some(record.clone())
    );

    assert!(lease
        .store_agent_recovery(&agent, &sample_recovery(&session, &target, true))
        .await
        .is_err());
    assert_eq!(
        std::fs::read(&recovery_path).expect("read unchanged sidecar after rejected identity"),
        stored_bytes
    );

    std::fs::write(&recovery_path, b"{\"not\":\"valid\"").expect("write corrupt recovery");
    assert!(lease.load_agent_recovery(&agent).await.is_err());
    assert!(lease
        .store_agent_recovery(&agent, &record)
        .await
        .expect("replace corrupt recovery"));
    assert_eq!(
        std::fs::read(&recovery_path).expect("read replaced sidecar"),
        stored_bytes
    );

    std::fs::write(
        &recovery_path,
        serde_json::to_vec(&sample_recovery(&session, &sibling, true)).expect("encode wrong identity"),
    )
    .expect("write wrong identity recovery");
    assert!(lease.load_agent_recovery(&agent).await.is_err());
    assert!(lease
        .store_agent_recovery(&agent, &record)
        .await
        .expect("replace wrong-identity recovery"));

    std::fs::write(&history_pending_path, b"").expect("create pending marker");
    assert!(lease.load_agent_recovery(&agent).await.is_err());
    assert!(lease
        .store_agent_recovery(&agent, &sample_recovery(&session, &agent, false))
        .await
        .is_err());
    assert_eq!(
        std::fs::read(&recovery_path).expect("read sidecar blocked by pending marker"),
        stored_bytes
    );
    std::fs::remove_file(&history_pending_path).expect("remove pending marker");
    assert_eq!(
        lease.load_agent_recovery(&agent).await.expect("load after marker cleanup"),
        Some(record.clone())
    );

    let sibling_record = sample_recovery(&session, &sibling, false);
    let (first, second) = tokio::join!(
        lease.store_agent_recovery(&agent, &record),
        lease.store_agent_recovery(&sibling, &sibling_record),
    );
    assert!(first.expect("concurrent JSONL agent recovery store"));
    assert!(second.expect("concurrent JSONL sibling recovery store"));
    assert_eq!(
        lease.load_agent_recovery(&sibling).await.expect("load JSONL sibling recovery"),
        Some(sibling_record)
    );

    lease
        .fork_messages(&agent, &target)
        .await
        .expect("fork messages");
    assert_eq!(
        lease.load_agent_recovery(&target).await.expect("target recovery"),
        None,
        "forking never copies recovery records"
    );

    lease.release().await.expect("release recovery lease");
    assert!(lease.load_agent_recovery(&agent).await.is_err());
    assert!(lease.store_agent_recovery(&agent, &record).await.is_err());
    drop(harness);

    let reopened = setup(config).await;
    let lease = reopened.store.lease_session(&session).await.expect("reopened recovery lease");
    let reopened_record = lease
        .load_agent_recovery(&agent)
        .await
        .expect("load reopened recovery")
        .expect("recovery record is preserved");
    if cfg!(unix) {
        assert_eq!(reopened_record, record);
    } else {
        let mut expected = record;
        expected.invalidate_retry_freshness();
        assert_eq!(
            reopened_record, expected,
            "platforms without durable replacement ordering disable cross-process crash retry"
        );
    }
    lease.release().await.expect("release reopened lease");

    assert_eq!(
        reopened.store.delete_session(&session).await.expect("delete recovery session"),
        StoreDeleteOutcome::Deleted
    );
    assert!(!recovery_path.exists(), "deletion removes recovery sidecars");
    reopened
        .store
        .create_session(rich_meta(&session, 200))
        .await
        .expect("recreate recovery session");
    let recreated = reopened.store.lease_session(&session).await.expect("recreated lease");
    assert_eq!(
        recreated.load_agent_recovery(&agent).await.expect("deleted recovery"),
        None,
        "deletion removes recovery records with the session"
    );
    recreated.release().await.expect("release recreated lease");
}

async fn assert_recovery_explicit_model_snapshot_roundtrip(
    store: &dyn SessionStore,
    session: &SessionId,
    agent: &AgentId,
) {
    let fork_target = AgentId::new(format!("{}-fork", agent.0));
    let lease = store.lease_session(session).await.expect("snapshot recovery lease");

    let cfg = SessionModelConfig {
        primary: Some(test_model("snapshot/primary:default")),
        fallbacks: vec![test_model("snapshot/fallback:default")],
    };
    let mut record = sample_recovery(session, agent, true);
    record.explicit_model_snapshot = Some(cfg.clone());
    assert!(lease.store_agent_recovery(agent, &record).await.expect("store snapshot record"));
    let loaded = lease.load_agent_recovery(agent).await.expect("load snapshot record").expect("present");
    assert_eq!(loaded.version, 1);
    assert_eq!(loaded, record);

    let cfg_without_primary = SessionModelConfig {
        primary: None,
        fallbacks: vec![test_model("snapshot/fallback:default")],
    };
    record.explicit_model_snapshot = Some(cfg_without_primary.clone());
    assert!(lease.store_agent_recovery(agent, &record).await.expect("store primary-less snapshot"));
    let loaded = lease.load_agent_recovery(agent).await.expect("load primary-less snapshot").expect("present");
    assert_eq!(loaded.explicit_model_snapshot, Some(cfg_without_primary.clone()));
    assert_ne!(loaded.explicit_model_snapshot, None);

    // Each concurrent operation acquires and releases its own session lease.
    lease.release().await.expect("release before interleaved operations");
    let (patch_outcome, stored_flag) = tokio::join!(
        store.patch_session_model(session, SessionModelPatch {
            primary: ModelFieldPatch::Set(test_model("patched/primary:default")),
            fallbacks: ModelFieldPatch::Preserve,
        }),
        async {
            let lease = store.lease_session(session).await.expect("interleaved recovery lease");
            let stored = lease.store_agent_recovery(agent, &record).await;
            lease.release().await.expect("release interleaved recovery lease");
            stored
        },
    );
    assert!(patch_outcome.expect("interleaved model patch").changed);
    assert!(stored_flag.expect("interleaved recovery store"));
    let lease = store.lease_session(session).await.expect("post-patch recovery lease");
    let after_patch = lease.load_agent_recovery(agent).await.expect("load after model patch").expect("present");
    assert_eq!(after_patch, record);
    lease.release().await.expect("release before combined patch");
    store
        .patch_session_metadata_and_model(
            session,
            BTreeMap::from([("note".to_string(), Some("kept".to_string()))]),
            SessionModelPatch { primary: ModelFieldPatch::Preserve, fallbacks: ModelFieldPatch::Preserve },
        )
        .await
        .expect("metadata and model patch");
    let lease = store.lease_session(session).await.expect("post-combined-patch lease");
    assert_eq!(lease.load_agent_recovery(agent).await.expect("load after combined patch"), Some(record.clone()));

    // A legacy-`None` snapshot stays `None` and never adopts current session model metadata.
    record.explicit_model_snapshot = None;
    assert!(lease.store_agent_recovery(agent, &record).await.expect("store absent snapshot"));
    assert_eq!(
        lease.load_agent_recovery(agent).await.expect("load absent snapshot").and_then(|r| r.explicit_model_snapshot),
        None
    );

    lease.fork_messages(agent, &fork_target).await.expect("fork messages");
    assert_eq!(lease.load_agent_recovery(&fork_target).await.expect("forked recovery"), None);
    lease.release().await.expect("release snapshot lease");
}

async fn assert_recovery_retarget_replacement(
    store: &dyn SessionStore,
    session: &SessionId,
    agent: &AgentId,
    sidecar_path: Option<&Path>,
) -> AgentRecovery {
    let lease = store.lease_session(session).await.expect("retarget lease");
    let mut original = sample_recovery(session, agent, true);
    original.explicit_model_snapshot = Some(SessionModelConfig {
        primary: Some(test_model("old/primary:default")),
        fallbacks: Vec::new(),
    });
    assert!(lease.store_agent_recovery(agent, &original).await.expect("store original"));

    // Exact PROTO-API-06 root model-retarget transition fields.
    let mut retargeted = original.clone();
    retargeted.settings.models = AgentModelSettings {
        candidates: vec![test_model("new/primary:default"), test_model("new/fallback:default")],
    };
    retargeted.explicit_model_snapshot = Some(SessionModelConfig {
        primary: Some(test_model("new/primary:default")),
        fallbacks: vec![test_model("new/fallback:default")],
    });
    retargeted.retry.remaining_budget = retargeted.settings.max_retries - 1;
    retargeted.retry.eligible = false;
    retargeted.retry.block_reason = None;
    retargeted.phase = AgentRecoveryPhase::Idle;
    retargeted.terminal_outcome = None;

    assert!(lease.store_agent_recovery(agent, &retargeted).await.expect("commit retarget"));
    assert_eq!(lease.load_agent_recovery(agent).await.expect("load retarget"), Some(retargeted.clone()));
    let committed_bytes = sidecar_path.map(|path| {
        let bytes = std::fs::read(path).expect("read retarget bytes");
        assert_eq!(
            crate::jsonl::decode_agent_recovery_record(&bytes).expect("decode retarget sidecar"),
            retargeted
        );
        bytes
    });

    let mut invalid = retargeted.clone();
    invalid.retry.eligible = true;
    invalid.retry.remaining_budget = 0;
    assert!(lease.store_agent_recovery(agent, &invalid).await.is_err());
    assert_eq!(
        lease.load_agent_recovery(agent).await.expect("load after invalid retarget"),
        Some(retargeted.clone())
    );
    if let (Some(path), Some(committed)) = (sidecar_path, committed_bytes) {
        assert_eq!(std::fs::read(path).expect("read sidecar after rejection"), committed);
    }
    lease.release().await.expect("release retarget lease");
    retargeted
}

// Spec: STR-ACC-31, PROTO-API-06
#[tokio::test]
async fn memory_recovery_explicit_model_snapshot_roundtrips_and_retargets() {
    tokio::time::timeout(Duration::from_secs(15), async {
    assert_eq!(AGENT_RECOVERY_VERSION, 1);
    let harness = setup(memory_config()).await;
    let session = SessionId::new("memory-snapshot-recovery");
    harness.store.create_session(rich_meta(&session, 100)).await.expect("create session");
    let agent = AgentId::new("memory-snapshot-agent");
    assert_recovery_explicit_model_snapshot_roundtrip(harness.store.as_ref(), &session, &agent).await;
    assert_recovery_retarget_replacement(harness.store.as_ref(), &session, &agent, None).await;
    }).await.expect("memory recovery scenario timed out");
}

// Spec: STR-ACC-31, PROTO-API-06
#[tokio::test]
async fn jsonl_recovery_explicit_model_snapshot_roundtrips_retargets_and_preserves_legacy_bytes() {
    tokio::time::timeout(Duration::from_secs(15), async {
    assert_eq!(AGENT_RECOVERY_VERSION, 1);
    let temp = tempfile::tempdir().expect("temp dir");
    let config = SessionStoreConfig { fsync_on_append: true, ..jsonl_config(temp.path()) };
    let harness = setup(config.clone()).await;
    let session = SessionId::new("jsonl-snapshot-recovery");
    harness.store.create_session(rich_meta(&session, 100)).await.expect("create session");
    let agent = AgentId::new("jsonl-snapshot-agent");
    let recovery_path = temp
        .path()
        .join("sessions")
        .join(&session.0)
        .join("agents")
        .join(format!("{}.recovery.json", agent.0));

    assert_recovery_explicit_model_snapshot_roundtrip(harness.store.as_ref(), &session, &agent).await;
    let retargeted = assert_recovery_retarget_replacement(
        harness.store.as_ref(),
        &session,
        &agent,
        Some(&recovery_path),
    )
    .await;
    drop(harness);

    let reopened = setup(config.clone()).await;
    {
        let lease = reopened.store.lease_session(&session).await.expect("reopened retarget lease");
        let loaded = lease.load_agent_recovery(&agent).await.expect("reopened retarget load").expect("present");
        if cfg!(unix) {
            assert_eq!(loaded, retargeted);
        } else {
            assert_eq!(loaded.explicit_model_snapshot, retargeted.explicit_model_snapshot);
        }
        lease.release().await.expect("release reopened retarget lease");
    }
    let seed_bytes = std::fs::read(&recovery_path).expect("read retarget envelope");
    drop(reopened);

    // Legacy sidecar envelope and bare legacy JSON object omitting `explicit_model_snapshot`
    // load as `None` and are never rewritten or backfilled on read or reopen.
    let mut envelope: Value = serde_json::from_slice(&seed_bytes).expect("parse envelope");
    assert!(envelope["recovery"]
        .as_object_mut()
        .expect("recovery object")
        .remove("explicit_model_snapshot")
        .is_some());
    let envelope_legacy_bytes = serde_json::to_vec(&envelope).expect("encode legacy envelope");

    let mut bare_container: Value = serde_json::from_slice(&seed_bytes).expect("parse envelope again");
    let mut bare_object = bare_container["recovery"].take();
    assert!(bare_object
        .as_object_mut()
        .expect("bare object")
        .remove("explicit_model_snapshot")
        .is_some());
    assert!(bare_object.get("explicit_model_snapshot").is_none());
    let bare_legacy_bytes = serde_json::to_vec(&bare_object).expect("encode bare legacy bytes");

    for legacy_bytes in [envelope_legacy_bytes, bare_legacy_bytes] {
        std::fs::write(&recovery_path, &legacy_bytes).expect("write legacy recovery");
        let store_harness = setup(config.clone()).await;
        {
            let lease = store_harness.store.lease_session(&session).await.expect("legacy read lease");
            let loaded = lease.load_agent_recovery(&agent).await.expect("load legacy").expect("legacy present");
            assert_eq!(loaded.explicit_model_snapshot, None);
            assert_eq!(loaded.version, 1);
            lease.release().await.expect("release before legacy model patch");
            store_harness
                .store
                .patch_session_model(&session, SessionModelPatch {
                    primary: ModelFieldPatch::Set(test_model("legacy/primary:default")),
                    fallbacks: ModelFieldPatch::Preserve,
                })
                .await
                .expect("patch model on legacy session");
            let lease = store_harness.store.lease_session(&session).await.expect("legacy reload lease");
            assert_eq!(
                lease.load_agent_recovery(&agent).await.expect("reload legacy").and_then(|r| r.explicit_model_snapshot),
                None
            );
            lease.release().await.expect("release legacy lease");
        }
        assert_eq!(std::fs::read(&recovery_path).expect("read after legacy load"), legacy_bytes);
        drop(store_harness);

        let reopened_legacy = setup(config.clone()).await;
        {
            let lease = reopened_legacy.store.lease_session(&session).await.expect("reopened legacy lease");
            assert_eq!(
                lease.load_agent_recovery(&agent).await.expect("reopened legacy load").and_then(|r| r.explicit_model_snapshot),
                None
            );
            lease.release().await.expect("release reopened legacy lease");
        }
        assert_eq!(std::fs::read(&recovery_path).expect("read after reopen"), legacy_bytes);
    }
    }).await.expect("JSONL recovery scenario timed out");
}

// Spec: STR-API-03, CTR-INV-13
#[tokio::test]
async fn jsonl_byte_only_ceiling_rejects_recovery_without_changing_history() {
    let temp = tempfile::tempdir().expect("temp dir");
    let harness = setup(jsonl_config(temp.path())).await;
    let session = SessionId::new("legacy-byte-ceiling");
    let agent = AgentId::new(format!("{}.agent-0", session.0));
    harness.store.create_session(rich_meta(&session, 100)).await.expect("create session");
    let lease = harness.store.lease_session(&session).await.expect("lease");
    let message = DialogMessage::user("retained history", 1);
    lease.append_message(&agent, message.clone()).await.expect("append history");
    let mut record = sample_recovery(&session, &agent, false);
    record.ceiling.workspace_policy = Some(WorkspaceCeiling {
        ancestor_roots: Arc::from(Vec::<PathBuf>::new()),
        base_directory: None,
        workspace_root: PathBuf::from("/workspace"),
        default_timeout_ms: 30_000,
        max_output_chars: 65_536,
        allowed_commands: vec![],
    });
    let mut value = serde_json::to_value(record).expect("serialize recovery");
    let policy = value["ceiling"]["workspace_policy"].as_object_mut().expect("policy");
    let limit = policy.remove("max_output_chars").expect("character limit");
    policy.insert("max_output_bytes".into(), limit);
    let bytes = serde_json::to_vec(&json!({"durability": "verified", "recovery": value})).expect("serialize sidecar");
    let path = temp.path().join("sessions").join(&session.0).join("agents")
        .join(format!("{}.recovery.json", agent.0));
    std::fs::write(&path, &bytes).expect("write legacy sidecar");
    assert!(lease.load_agent_recovery(&agent).await.is_err());
    assert_eq!(std::fs::read(&path).expect("read sidecar"), bytes);
    assert_eq!(lease.load_messages(&agent).await.expect("read history"), vec![message.clone()]);
    lease.release().await.expect("release lease");
    assert!(harness.store.load_session(&session).await.is_ok());
    let reopened = harness.store.lease_session(&session).await.expect("reopen lease");
    assert!(reopened.load_agent_recovery(&agent).await.is_err());
    assert_eq!(reopened.load_messages(&agent).await.expect("read reopened history"), vec![message]);
    assert_eq!(std::fs::read(&path).expect("read unchanged sidecar"), bytes);
    reopened.release().await.expect("release reopened lease");
}

#[tokio::test]
async fn jsonl_legacy_recovery_workspace_ceiling_loads_without_rewriting_sidecar() {
    let temp = tempfile::tempdir().expect("temp dir");
    let harness = setup(jsonl_config(temp.path())).await;
    let session = SessionId::new("jsonl-legacy-ceiling-session");
    harness
        .store
        .create_session(rich_meta(&session, 100))
        .await
        .expect("create legacy ceiling session");
    let agent = AgentId::new("jsonl-legacy-ceiling-agent");
    let recovery_path = temp
        .path()
        .join("sessions")
        .join(&session.0)
        .join("agents")
        .join(format!("{}.recovery.json", agent.0));
    std::fs::create_dir_all(recovery_path.parent().expect("agents directory"))
        .expect("create agents directory");
    let mut legacy_record = sample_recovery(&session, &agent, false);
    legacy_record.ceiling.workspace_policy = Some(WorkspaceCeiling {
        ancestor_roots: Arc::from(vec![PathBuf::from("/"), PathBuf::from("/workspace")]),
        base_directory: Some(PathBuf::from("/workspace/session")),
        workspace_root: PathBuf::from("/workspace/project"),
        default_timeout_ms: 30_000,
        max_output_chars: 65_536,
        allowed_commands: vec!["git".to_string(), "cargo".to_string()],
    });
    let legacy_json = serde_json::to_value(&legacy_record).expect("serialize legacy record");
    let workspace_policy = &legacy_json["ceiling"]["workspace_policy"];
    assert_eq!(
        workspace_policy["allowed_commands"],
        json!(["git", "cargo"]),
        "legacy allowlist evidence is preserved"
    );
    assert!(
        workspace_policy.get("shell").is_none(),
        "persisted workspace ceilings carry no live shell state"
    );

    let lease = harness
        .store
        .lease_session(&session)
        .await
        .expect("legacy ceiling lease");
    let typed_bytes = serde_json::to_vec(&json!({
        "durability": "verified",
        "recovery": legacy_json,
    }))
    .expect("encode typed legacy sidecar");
    std::fs::write(&recovery_path, &typed_bytes).expect("write typed legacy sidecar");
    let loaded = lease
        .load_agent_recovery(&agent)
        .await
        .expect("load typed legacy sidecar")
        .expect("legacy record exists");
    assert_eq!(loaded.ceiling, legacy_record.ceiling);
    assert_eq!(
        std::fs::read(&recovery_path).expect("read typed legacy sidecar"),
        typed_bytes,
        "reading a legacy sidecar must not rewrite the persisted bytes"
    );

    let raw_bytes = serde_json::to_vec(&legacy_json).expect("encode raw legacy sidecar");
    std::fs::write(&recovery_path, &raw_bytes).expect("write raw legacy sidecar");
    let loaded = lease
        .load_agent_recovery(&agent)
        .await
        .expect("load raw legacy sidecar")
        .expect("legacy raw record exists");
    assert_eq!(loaded.ceiling, legacy_record.ceiling);
    assert_eq!(
        std::fs::read(&recovery_path).expect("read raw legacy sidecar"),
        raw_bytes,
        "reading a raw legacy sidecar must not rewrite the persisted bytes"
    );
    lease.release().await.expect("release legacy ceiling lease");
}

#[tokio::test]
async fn jsonl_weak_durability_recovery_blocks_preexisting_crash_retry() {
    let temp = tempfile::tempdir().expect("temp dir");
    let config = jsonl_config(temp.path());
    let harness = setup(config.clone()).await;
    let session = SessionId::new("jsonl-weak-recovery-session");
    harness
        .store
        .create_session(rich_meta(&session, 100))
        .await
        .expect("create recovery session");
    let agent = AgentId::new("jsonl-weak-recovery-agent");
    let record = sample_recovery(&session, &agent, true);
    assert!(record.retry.eligible);
    let lease = harness.store.lease_session(&session).await.expect("weak recovery lease");
    assert!(lease
        .store_agent_recovery(&agent, &record)
        .await
        .expect("store weak recovery"));
    assert_eq!(
        lease.load_agent_recovery(&agent).await.expect("in-process weak recovery"),
        Some(record.clone()),
        "a record written by this store instance remains an in-process barrier"
    );
    let stored_sidecar: Value = serde_json::from_slice(
        &std::fs::read(
            temp.path()
                .join("sessions")
                .join(&session.0)
                .join("agents")
                .join(format!("{}.recovery.json", agent.0)),
        )
        .expect("read weak recovery sidecar"),
    )
    .expect("decode weak recovery sidecar");
    assert_eq!(stored_sidecar["durability"], serde_json::json!("unverified"));
    lease.release().await.expect("release weak recovery lease");
    drop(harness);

    let reopened = setup(config.clone()).await;
    let lease = reopened.store.lease_session(&session).await.expect("reopened weak recovery lease");
    let loaded = lease
        .load_agent_recovery(&agent)
        .await
        .expect("load weak pre-existing recovery")
        .expect("record is preserved");
    assert!(!loaded.retry.eligible, "weak pre-existing freshness must be invalidated");
    assert_eq!(loaded.retry.block_reason, Some(AgentRetryBlockReason::UnverifiedFreshness));
    assert_eq!(loaded.settings, record.settings);
    assert_eq!(loaded.mailbox, record.mailbox);
    assert_eq!(loaded.shared_artifacts, record.shared_artifacts);
    assert_eq!(loaded.history_binding, record.history_binding);
    lease.release().await.expect("release reopened weak recovery lease");
    drop(reopened);

    let strong = SessionStoreConfig { fsync_on_append: true, ..config };
    let switched = setup(strong).await;
    let lease = switched
        .store
        .lease_session(&session)
        .await
        .expect("switched strong recovery lease");
    let loaded = lease
        .load_agent_recovery(&agent)
        .await
        .expect("load weak record after strong switch")
        .expect("record is preserved");
    assert!(
        !loaded.retry.eligible,
        "switching to strong durability must not re-authorize a weak record"
    );
    assert_eq!(loaded.retry.block_reason, Some(AgentRetryBlockReason::UnverifiedFreshness));
    assert_eq!(loaded.settings, record.settings);
    assert_eq!(loaded.history_binding, record.history_binding);
    lease.release().await.expect("release switched strong recovery lease");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_weak_config_syncs_required_history_before_recovery_barrier() {
    let temp = tempfile::tempdir().expect("temp dir");
    let session = SessionId::new("jsonl-weak-history-sync");
    let agent = AgentId::new("jsonl-weak-history-sync-agent");
    let mut store = Arc::new(direct_jsonl_store(temp.path()).await);
    store
        .create_session(rich_meta(&session, 100))
        .await
        .expect("create history sync session");
    let lease = store.lease_session(&session).await.expect("history lease");
    let message = recovery_history()
        .into_iter()
        .next()
        .expect("recovery history message");
    lease
        .append_message(&agent, message)
        .await
        .expect("append weak history");
    lease.release().await.expect("release history lease");
    drop(lease);

    let gate = Arc::new(TransactionGate::new());
    gate.fail_next_directory_sync();
    attach_test_gate(&mut store, &gate);
    let lease = store.lease_session(&session).await.expect("barrier lease");
    let record = sample_recovery(&session, &agent, true);
    assert!(
        lease.store_agent_recovery(&agent, &record).await.is_err(),
        "weak config must still synchronize the required history directory"
    );
    let recovery_path = temp
        .path()
        .join("sessions")
        .join(&session.0)
        .join("agents")
        .join(format!("{}.recovery.json", agent.0));
    assert!(
        !recovery_path.exists(),
        "failed required-history sync must not publish a recovery barrier"
    );
    lease.release().await.expect("release barrier lease");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_weak_config_syncs_recovery_barrier_without_history() {
    let temp = tempfile::tempdir().expect("temp dir");
    let session = SessionId::new("jsonl-weak-barrier-sync");
    let agent = AgentId::new("jsonl-weak-barrier-sync-agent");
    let mut store = Arc::new(direct_jsonl_store(temp.path()).await);
    store
        .create_session(rich_meta(&session, 100))
        .await
        .expect("create barrier sync session");
    let gate = Arc::new(TransactionGate::new());
    gate.fail_next_directory_sync();
    attach_test_gate(&mut store, &gate);
    let lease = store.lease_session(&session).await.expect("barrier lease");
    let record = sample_recovery(&session, &agent, true);
    assert!(
        lease.store_agent_recovery(&agent, &record).await.is_err(),
        "weak config must still synchronize recovery replacement directory metadata"
    );
    lease.release().await.expect("release barrier lease");
}

#[cfg(unix)]
#[tokio::test]
async fn jsonl_recovery_sidecar_metadata_is_explicit_and_fail_closed() {
    let temp = tempfile::tempdir().expect("temp dir");
    let session = SessionId::new("jsonl-recovery-metadata");
    let agent = AgentId::new("jsonl-recovery-metadata-agent");
    let record = sample_recovery(&session, &agent, true);
    let recovery_path = temp
        .path()
        .join("sessions")
        .join(&session.0)
        .join("agents")
        .join(format!("{}.recovery.json", agent.0));

    {
        let store = Arc::new(direct_jsonl_store_with_fsync(temp.path()).await);
        store
            .create_session(rich_meta(&session, 100))
            .await
            .expect("create metadata session");
        let lease = store.lease_session(&session).await.expect("metadata lease");
        let message = recovery_history()
            .into_iter()
            .next()
            .expect("recovery history message");
        lease
            .append_message(&agent, message)
            .await
            .expect("append metadata history");
        assert!(lease
            .store_agent_recovery(&agent, &record)
            .await
            .expect("store verified recovery metadata"));
        lease.release().await.expect("release metadata lease");
    }

    let stored = std::fs::read(&recovery_path).expect("read verified sidecar");
    let stored_value: Value = serde_json::from_slice(&stored).expect("decode verified sidecar");
    assert_eq!(stored_value["durability"], serde_json::json!("verified"));
    assert_eq!(
        crate::jsonl::decode_agent_recovery_record(&stored).expect("decode verified record"),
        record
    );

    let reopened = Arc::new(direct_jsonl_store_with_fsync(temp.path()).await);
    let load = || {
        let reopened = Arc::clone(&reopened);
        let session = session.clone();
        let agent = agent.clone();
        async move {
            let lease = reopened
                .lease_session(&session)
                .await
                .expect("metadata reload lease");
            let loaded = lease.load_agent_recovery(&agent).await;
            lease.release().await.expect("release metadata reload lease");
            loaded
        }
    };

    let mut with_newline = stored.clone();
    with_newline.push(b'\n');
    std::fs::write(&recovery_path, &with_newline).expect("write newline sidecar");
    assert_eq!(
        load().await.expect("load newline sidecar"),
        Some(record.clone()),
        "trailing whitespace cannot change retry eligibility"
    );

    let legacy = serde_json::to_vec(&record).expect("encode legacy record");
    std::fs::write(&recovery_path, &legacy).expect("write legacy sidecar");
    let mut legacy_with_newline = legacy;
    legacy_with_newline.push(b'\n');
    std::fs::write(&recovery_path, &legacy_with_newline).expect("write newline legacy sidecar");
    let loaded = load()
        .await
        .expect("legacy record decodes")
        .expect("legacy record is preserved");
    assert!(!loaded.retry.eligible, "legacy sidecars must fail closed");
    assert_eq!(loaded.retry.block_reason, Some(AgentRetryBlockReason::UnverifiedFreshness));

    let mut missing_durability = stored_value.clone();
    missing_durability
        .as_object_mut()
        .expect("typed sidecar object")
        .remove("durability");
    std::fs::write(
        &recovery_path,
        serde_json::to_vec(&missing_durability).expect("encode missing durability sidecar"),
    )
    .expect("write missing durability sidecar");
    let loaded = load()
        .await
        .expect("missing durability decodes")
        .expect("missing durability record is preserved");
    assert!(
        !loaded.retry.eligible,
        "typed sidecars without durability metadata must fail closed"
    );
    assert_eq!(loaded.retry.block_reason, Some(AgentRetryBlockReason::UnverifiedFreshness));

    let mut unverified = stored_value.clone();
    unverified["durability"] = serde_json::json!("unverified");
    let mut unverified_with_newline =
        serde_json::to_vec(&unverified).expect("encode unverified durability sidecar");
    unverified_with_newline.push(b'\n');
    std::fs::write(&recovery_path, &unverified_with_newline)
        .expect("write newline unverified durability sidecar");
    let loaded = load()
        .await
        .expect("unverified durability decodes")
        .expect("unverified durability record is preserved");
    assert!(
        !loaded.retry.eligible,
        "trailing whitespace cannot upgrade unverified durability metadata"
    );
    assert_eq!(loaded.retry.block_reason, Some(AgentRetryBlockReason::UnverifiedFreshness));

    let mut unknown_durability = stored_value;
    unknown_durability["durability"] = serde_json::json!("unknown");
    std::fs::write(
        &recovery_path,
        serde_json::to_vec(&unknown_durability).expect("encode unknown durability sidecar"),
    )
    .expect("write unknown durability sidecar");
    assert!(
        load().await.is_err(),
        "unknown durability metadata must fail closed as malformed"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn jsonl_unverified_replacement_disables_cross_process_retry_but_keeps_in_process_retry() {
    let temp = tempfile::tempdir().expect("temp dir");
    let session = SessionId::new("jsonl-unverified-replacement");
    let agent = AgentId::new("jsonl-unverified-replacement-agent");
    let record = sample_recovery(&session, &agent, true);
    {
        let store = Arc::new(direct_jsonl_store_with_fsync(temp.path()).await);
        store
            .create_session(rich_meta(&session, 100))
            .await
            .expect("create unverified replacement session");
        let lease = store
            .lease_session(&session)
            .await
            .expect("initial unverified replacement lease");
        let message = recovery_history()
            .into_iter()
            .next()
            .expect("recovery history message");
        lease
            .append_message(&agent, message)
            .await
            .expect("append strongly synced history");
        assert!(lease
            .store_agent_recovery(&agent, &record)
            .await
            .expect("store strongly synced recovery"));
        lease.release().await.expect("release initial unverified replacement lease");
    }

    let mut reopened = direct_jsonl_store_with_fsync(temp.path()).await;
    reopened.set_recovery_replacement_durable_for_test(false);
    let reopened = Arc::new(reopened);
    let lease = reopened
        .lease_session(&session)
        .await
        .expect("reopened unverified replacement lease");
    let loaded = lease
        .load_agent_recovery(&agent)
        .await
        .expect("load unverified replacement record")
        .expect("record is preserved");
    assert!(
        !loaded.retry.eligible,
        "unverified replacement ordering must disable cross-process crash retry"
    );
    assert_eq!(loaded.retry.block_reason, Some(AgentRetryBlockReason::UnverifiedFreshness));
    assert_eq!(loaded.settings, record.settings);
    assert_eq!(loaded.history_binding, record.history_binding);

    let next = sample_recovery(&session, &agent, true);
    assert!(lease
        .store_agent_recovery(&agent, &next)
        .await
        .expect("store in-process recovery"));
    assert_eq!(
        lease.load_agent_recovery(&agent).await.expect("load in-process recovery"),
        Some(next),
        "same-process safe retry remains available"
    );
    lease.release().await.expect("release reopened unverified replacement lease");
}
#[tokio::test]
async fn jsonl_backend_opens_only_after_validation_and_post_init() {
    let temp = tempfile::tempdir().expect("temp dir");
    let scope = Scope::new_root(document(&jsonl_config(temp.path())));
    let extension = SessionStoreExtension::new();
    extension.init(&scope).await.expect("extension init");
    let service = scope.require_service::<dyn SessionStore>().expect("early service facade");
    let sessions_dir = temp.path().join("sessions");
    assert!(!sessions_dir.exists(), "init must not create the JSONL store");
    assert!(extension.runtime_handle().is_none());
    assert!(matches!(
        service.list_sessions().await,
        Err(CoreError::InvalidLifecycleState { .. })
    ));

    validate_startup(&scope).await.expect("startup validation");
    assert!(!sessions_dir.exists(), "validation must not create the JSONL store");
    scope.config_store().freeze_startup().expect("freeze config store");
    extension.post_init(&scope).await.expect("activate effective backend");
    assert!(sessions_dir.is_dir(), "post_init opens the JSONL backend");
    assert!(extension.runtime_handle().is_some());

    let same_service = scope.require_service::<dyn SessionStore>().expect("same service facade");
    assert!(Arc::ptr_eq(&service, &same_service));
    assert!(service.list_sessions().await.expect("active store").is_empty());
    extension.shutdown(&scope).await.expect("shutdown");
    assert!(extension.runtime_handle().is_none());
    assert!(matches!(
        service.list_sessions().await,
        Err(CoreError::InvalidLifecycleState { .. })
    ));
    assert!(matches!(
        extension.post_init(&scope).await,
        Err(CoreError::InvalidLifecycleState { .. })
    ));
}
#[tokio::test]
async fn load_session_rejects_legacy_model_metadata_without_mutation() {
    let session = SessionId::new("legacy-model-attach");
    let mut meta = rich_meta(&session, 100);
    meta.metadata.insert("model".to_string(), "legacy-provider/legacy-model".to_string());

    let memory = setup(memory_config()).await;
    memory.store.create_session(meta.clone()).await.expect("create legacy Memory session");
    assert_external_identity(
        memory.store.load_session(&session).await,
        "attach read of legacy Memory model metadata",
    );
    assert_eq!(
        memory.store.list_sessions().await.expect("list legacy Memory session"),
        vec![meta.clone()],
        "failed attach reads leave Memory metadata unchanged"
    );

    let temp = tempfile::tempdir().expect("temp JSONL directory");
    let jsonl = setup(jsonl_config(temp.path())).await;
    jsonl.store.create_session(meta.clone()).await.expect("create legacy JSONL session");
    let metadata_path = temp.path().join("sessions").join(&session.0).join("meta.json");
    let metadata_before = std::fs::read(&metadata_path).expect("read legacy JSONL metadata");
    assert_external_identity(
        jsonl.store.load_session(&session).await,
        "attach read of legacy JSONL model metadata",
    );
    assert_eq!(
        std::fs::read(&metadata_path).expect("read JSONL metadata after rejected attach"),
        metadata_before,
        "failed attach reads never rewrite persisted metadata"
    );
    assert_eq!(
        jsonl.store.list_sessions().await.expect("list legacy JSONL session"),
        vec![meta]
    );
}
