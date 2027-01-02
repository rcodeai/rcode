//! Multi-session and multi-context conversation persistence (`rcode-session-store`).
//!
//! Implements `rcode_protocol::SessionStore` (`PROTO-API-06`) with a zero-I/O in-memory backend
//! and a pure-Rust append-only JSONL backend (`STR-API-01..03`, `STR-DEC-01..02`,
//! `DIR-INV-03`). Per-`(SessionId, AgentId)` synchronization keeps concurrent sessions and
//! parallel subagents isolated, while `fork_messages` takes point-in-time snapshots that
//! diverge from the parent afterwards (`STR-API-03`, `STR-EXC-04`).
//!
//! Every session operation is lease-bound (`STR-API-05`): both JSONL and memory backends use
//! process-local exclusive handles without session lock files or OS file locks, and JSONL
//! keeps no writer across a lease boundary. Standalone `create_session`, `load_session`,
//! `update_session_metadata`, and `delete_session` acquire and release the same lease
//! internally; `list_sessions` is the only passive lease-free read.
//!
//! `SessionMeta` (`tags`, `metadata`, `extra`) and `DialogMessage::extra` round-trip losslessly
//! through both backends (`PROTO-API-01`, `DIR-INV-04`). Terminal turn metrics are kept in an
//! independent per-session journal, not copied or pruned with agent histories (`STR-API-03`).
//!
//! Spec: STR-API-01..06, STR-EXC-01..07

#![forbid(unsafe_code)]

mod config_bindings;
mod common;
mod home;
mod id;
mod jsonl;
mod locks;
mod memory;
mod runtime;
mod session_data;
#[cfg(test)]
mod tests;

use crate::config_bindings::OwnerBindings;
use crate::home::HomeReader;
use crate::jsonl::JsonlSessionStore;
use crate::locks::lock_or_recover;
use crate::memory::MemorySessionStore;
use crate::runtime::{validate_config, validate_config_diagnostic, StoreRuntime};
use async_trait::async_trait;
use rcode_config_contract::CONFIG_CONTRACT_PRESENTATION;
use rcode_core::{
    ConfigDiagnostic, ConfigDocument, ConfigPath, ConfigReloadedEvent,
    ConfigResolutionContext, ConfigValidationPayload, CoreError, CoreResult, EventEnvelope,
    EventReceiver, Extension, HookOutcome, QuiescePhase, Scope, ScopeFilter,
    HOOK_CONFIG_VALIDATE, TOPIC_CONFIG_RELOADED,
};
use rcode_protocol::{
    MoveOutcome, SessionId, SessionLease, SessionMeta, SessionModelPatch,
    SessionSettingsInitializer, SessionStore, StoreDeleteOutcome, StoreModelPatchOutcome,
    WorkspaceStorage, WorkspaceStorageEntry,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;

/// Configuration namespace owned by this extension (`STR-API-02`).
const CONFIG_NAMESPACE: &str = "session_store";
const EXTENSION_NAME: &str = "session_store";

/// Stable restart-required comparator IDs (`STR-API-04`, `CORE-API-07`).
const BACKEND_COMPARATOR_ID: &str = "session_store.backend";
const DATA_DIR_COMPARATOR_ID: &str = "session_store.data_dir";


/// Storage backend selector (`STR-API-02`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StoreBackend {
    /// Zero filesystem I/O; histories are retained in process memory.
    Memory,
    /// Durable append-only JSONL files under `<data_dir>/sessions/` or the
    /// workspace-backed default (`STR-API-07`).
    Jsonl,
}

/// `"session_store"` configuration (`STR-API-02`).
///
/// The required section is rejected by startup validation before backend activation. `backend`
/// and `fsync_on_append` are required fields; `data_dir` may be omitted.
///
/// `backend` and `data_dir` are declared restart-required during `init`: a valid changed
/// value is validated and reported as pending, never rejected. Only `fsync_on_append` is
/// applied live (`STR-API-04`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionStoreConfig {
    /// Required field (no serde default): selected persistence backend.
    pub backend: StoreBackend,
    /// Optional base directory for JSONL files. When omitted for JSONL, sessions use
    /// workspace-backed storage (`STR-API-07`); ignored by `Memory`.
    #[serde(default)]
    pub data_dir: Option<PathBuf>,
    /// Required field (no serde default): flush the file descriptor on every append for crash
    /// safety.
    pub fsync_on_append: bool,
}

/// Official `rcode-session-store` extension (`STR-API-01`).
pub struct SessionStoreExtension {
    inner: Arc<ExtensionInner>,
}

struct ExtensionInner {
    home: HomeReader,
    resolution_context: Mutex<Option<Arc<ConfigResolutionContext>>>,
    owner_bindings: Mutex<Option<OwnerBindings>>,
    config_reloaded_events: Mutex<Option<EventReceiver<ConfigReloadedEvent>>>,
    sealed: AtomicBool,
    active: Mutex<Option<ActiveStore>>,
}

#[derive(Clone)]
struct ActiveStore {
    runtime: Arc<StoreRuntime>,
    backend: Arc<BackendStore>,
}

impl SessionStoreExtension {
    pub fn new() -> Self {
        let home: HomeReader = Arc::new(home::system_home);
        Self::with_home(home)
    }

    fn with_home(home: HomeReader) -> Self {
        Self {
            inner: Arc::new(ExtensionInner {
                home,
                resolution_context: Mutex::new(None),
                owner_bindings: Mutex::new(None),
                config_reloaded_events: Mutex::new(None),
                sealed: AtomicBool::new(false),
                active: Mutex::new(None),
            }),
        }
    }

    /// Test-only constructor injecting the home lookup for explicit paths.
    #[cfg(test)]
    pub(crate) fn with_home_reader(home: HomeReader) -> Self {
        Self::with_home(home)
    }

    #[cfg(test)]
    pub(crate) fn runtime_handle(&self) -> Option<Arc<StoreRuntime>> {
        lock_or_recover(&self.inner.active)
            .as_ref()
            .map(|active| Arc::clone(&active.runtime))
    }
}


impl Default for SessionStoreExtension {
    fn default() -> Self {
        Self::new()
    }
}

/// Factory declared in `[package.metadata.rcode]` (`BLD-API-01`, `STR-API-01`).
pub fn create_extension() -> CoreResult<Arc<dyn Extension>> {
    let extension: Arc<dyn Extension> = Arc::new(SessionStoreExtension::new());
    Ok(extension)
}

#[async_trait]
impl Extension for SessionStoreExtension {
    fn name(&self) -> &str {
        EXTENSION_NAME
    }

    fn depends_on(&self) -> &[&str] {
        &[]
    }

    fn after(&self) -> &[&str] {
        &["config_loader", "data_store"]
    }


    /// Registers validation/restart declarations, the reload receiver, and a stable service
    /// facade before startup validation. Backend activation is deferred to `post_init`
    /// (`STR-API-01`, `STR-API-04`).
    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        let context = Arc::new(ConfigResolutionContext::new((self.inner.home)()));

        let bindings = OwnerBindings::register(scope, &context)?;
        let validation_bindings = bindings.clone();
        let hook_context = Arc::clone(&context);
        scope.hooks().register(&HOOK_CONFIG_VALIDATE, 0, move |_scope, payload| {
            let bindings = validation_bindings.clone();
            let context = Arc::clone(&hook_context);
            Box::pin(async move {
                Ok::<HookOutcome, CoreError>(validate_candidate(payload, &bindings, &context))
            })
        })?;
        let presentation_bindings = bindings.clone();
        scope.hooks().register(
            &CONFIG_CONTRACT_PRESENTATION,
            0,
            move |_scope, payload| {
                let bindings = presentation_bindings.clone();
                Box::pin(async move { bindings.project(payload) })
            },
        )?;
        // These paths must be declared before the Engine freezes restart metadata
        // (`STR-API-04`, CORE-API-07).
        let backend_path = ConfigPath::new([CONFIG_NAMESPACE, "backend"])?;
        let data_dir_path = ConfigPath::new([CONFIG_NAMESPACE, "data_dir"])?;
        scope.config_store().declare_restart_required_with_comparator(
            backend_path,
            BACKEND_COMPARATOR_ID,
            backend_comparator,
        )?;
        scope.config_store().declare_restart_required_with_comparator(
            data_dir_path,
            DATA_DIR_COMPARATOR_ID,
            data_dir_comparator,
        )?;

        // Subscribe during init so committed hot reloads between startup freeze and `run`
        // remain observable (`STR-API-01`).
        let events = scope
            .event_bus()
            .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)?;
        let service: Arc<dyn SessionStore> =
            Arc::new(SessionStoreFacade { inner: Arc::clone(&self.inner) });
        scope.register_service::<dyn SessionStore>(service)?;
        *lock_or_recover(&self.inner.resolution_context) = Some(context);
        *lock_or_recover(&self.inner.owner_bindings) = Some(bindings);
        *lock_or_recover(&self.inner.config_reloaded_events) = Some(events);
        Ok(())
    }

    /// Opens the validated effective backend after startup validation and restart freeze.
    async fn post_init(&self, scope: &Scope) -> CoreResult<()> {
        if self.inner.sealed.load(Ordering::Acquire) {
            return Err(sealed_service_error());
        }
        if lock_or_recover(&self.inner.active).is_some() {
            return Err(CoreError::InvalidLifecycleState {
                expected: "unactivated session_store backend",
                actual: "activated session_store backend",
            });
        }
        let context = lock_or_recover(&self.inner.resolution_context).clone().ok_or_else(|| {
            CoreError::InvalidLifecycleState {
                expected: "initialized session_store extension",
                actual: "uninitialized session_store extension",
            }
        })?;
        let bindings = lock_or_recover(&self.inner.owner_bindings).clone().ok_or_else(|| {
            CoreError::InvalidLifecycleState {
                expected: "initialized session_store extension",
                actual: "uninitialized session_store extension",
            }
        })?;
        let config = bindings
            .config_for_snapshot(scope.config())?
            .ok_or_else(missing_section_error)?;
        let workspace_storage = scope.service::<dyn WorkspaceStorage>();
        let runtime = Arc::new(StoreRuntime::new(&config, context, workspace_storage)?);
        let backend = Arc::new(BackendStore::open(Arc::clone(&runtime)).await?);
        let activation = {
            let mut active = lock_or_recover(&self.inner.active);
            if self.inner.sealed.load(Ordering::Acquire) {
                Err((sealed_service_error(), backend))
            } else if active.is_some() {
                Err((
                    CoreError::InvalidLifecycleState {
                        expected: "unactivated session_store backend",
                        actual: "activated session_store backend",
                    },
                    backend,
                ))
            } else {
                *active = Some(ActiveStore { runtime, backend });
                Ok(())
            }
        };
        match activation {
            Ok(()) => Ok(()),
            Err((error, backend)) => {
                backend.flush().await?;
                Err(error)
            }
        }
    }

    /// Consumes the reload receiver established during `init`, applies hot settings without
    /// replacing the active backend/layout, and exits cleanly on root cancellation
    /// (`STR-API-01`, `STR-API-04`).
    async fn run(&self, scope: Scope) -> CoreResult<()> {
        let active = lock_or_recover(&self.inner.active).clone().ok_or_else(|| {
            CoreError::InvalidLifecycleState {
                expected: "initialized session_store runtime",
                actual: "uninitialized session_store runtime",
            }
        })?;
        let runtime = active.runtime;
        let bindings = lock_or_recover(&self.inner.owner_bindings).clone().ok_or_else(|| {
            CoreError::InvalidLifecycleState {
                expected: "initialized session_store extension",
                actual: "uninitialized session_store extension",
            }
        })?;
        let mut events = lock_or_recover(&self.inner.config_reloaded_events)
            .take()
            .ok_or_else(|| CoreError::InvalidLifecycleState {
                expected: "session_store reload receiver",
                actual: "missing session_store reload receiver",
            })?;
        // The init-time subscription closes the freeze-to-run gap. Refresh the latest effective
        // snapshot as well, so a reload committed before this task starts is applied immediately.
        refresh_hot_settings(&runtime, &scope, runtime.context(), &bindings);

        let cancellation = scope.cancellation().cancelled();
        let mut cancellation = Box::pin(cancellation);
        loop {
            // Race the config subscription against root cancellation without arbitrary
            // polling: both futures are cancel-safe, so rebuilding the receive future each
            // iteration never loses a broadcast notification.
            let wake = {
                let mut next_event = Box::pin(events.recv());
                std::future::poll_fn(|context| {
                    if cancellation.as_mut().poll(context).is_ready() {
                        return Poll::Ready(Wake::Cancelled);
                    }
                    match next_event.as_mut().poll(context) {
                        Poll::Ready(event) => Poll::Ready(Wake::Event(event)),
                        Poll::Pending => Poll::Pending,
                    }
                })
                .await
            };
            match wake {
                Wake::Cancelled => break,
                Wake::Event(Some(_)) => refresh_hot_settings(&runtime, &scope, runtime.context(), &bindings),
                Wake::Event(None) => break,
            }
        }
        Ok(())
    }

    /// Seals the stable service facade before flushing and dropping the active backend.
    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        let active = {
            let mut active = lock_or_recover(&self.inner.active);
            self.inner.sealed.store(true, Ordering::Release);
            active.take()
        };
        lock_or_recover(&self.inner.config_reloaded_events).take();
        match active {
            Some(active) => active.backend.flush().await,
            None => Ok(()),
        }
    }

    /// Flushes residual writer state during producer drain.
    async fn quiesce(&self, _scope: &Scope, phase: QuiescePhase) -> CoreResult<()> {
        match phase {
            QuiescePhase::StopIngress | QuiescePhase::DrainObservers => Ok(()),
            QuiescePhase::DrainProducers => {
                let backend = lock_or_recover(&self.inner.active)
                    .as_ref()
                    .map(|active| Arc::clone(&active.backend));
                match backend {
                    Some(backend) => backend.flush().await,
                    None => Ok(()),
                }
            }
        }
    }
}

enum Wake {
    Cancelled,
    Event(Option<EventEnvelope<ConfigReloadedEvent>>),
}

fn refresh_hot_settings(
    runtime: &StoreRuntime,
    scope: &Scope,
    context: &ConfigResolutionContext,
    bindings: &OwnerBindings,
) {
    let config = match bindings.config_for_snapshot(scope.config()) {
        Ok(Some(config)) => config,
        Ok(None) => {
            tracing::warn!(
                "required session_store configuration section is missing; keeping active settings"
            );
            return;
        }
        Err(error) => {
            tracing::warn!(
                error = %error.diagnostic(),
                "ignoring invalid session_store configuration snapshot"
            );
            return;
        }
    };
    if let Err(error) = validate_config(&config, context) {
        tracing::warn!(
            error = %error.diagnostic(),
            "ignoring invalid session_store configuration snapshot"
        );
        return;
    }
    runtime.apply(&config);
}

/// `config.validate` gatekeeper for every desired and effective candidate: validates only the
/// required `"session_store"` section schema (required fields, enum tag, and `data_dir` path
/// type). It never compares against the active backend/data-dir, so valid topology changes are
/// accepted and left to core to report as pending restart-required paths (`STR-API-04`,
/// `STR-ACC-05`, `STR-ACC-06`). It performs no filesystem or backend side effects.
fn validate_candidate(
    payload: &mut ConfigValidationPayload,
    bindings: &OwnerBindings,
    context: &ConfigResolutionContext,
) -> HookOutcome {
    let graph = match bindings.verify() {
        Ok(graph) => graph,
        Err(error) => {
            payload.rejection_reason = Some(error.diagnostic(EXTENSION_NAME));
            return HookOutcome::ShortCircuit;
        }
    };
    if let Err(diagnostic) = validate_candidate_section(payload.candidate.document()) {
        payload.rejection_reason = Some(diagnostic);
        return HookOutcome::ShortCircuit;
    }
    let candidate = match bindings.evaluate(&graph, Arc::clone(&payload.candidate)) {
        Ok(candidate) => candidate,
        Err(_) => {
            payload.rejection_reason = Some(evaluation_diagnostic());
            return HookOutcome::ShortCircuit;
        }
    };
    if let Err(diagnostic) = validate_config_diagnostic(&candidate, context) {
        payload.rejection_reason = Some(diagnostic);
        return HookOutcome::ShortCircuit;
    }
    HookOutcome::Continue
}

fn diagnostic(field: &'static str, code: &'static str, guidance: &'static str) -> ConfigDiagnostic {
    ConfigDiagnostic::new(EXTENSION_NAME, field, code, guidance)
}

fn evaluation_diagnostic() -> ConfigDiagnostic {
    diagnostic(
        "bindings",
        "evaluation",
        "check the session_store binding registration for invalid field declarations",
    )
}

fn validate_candidate_section(document: &ConfigDocument) -> Result<(), ConfigDiagnostic> {
    let Some(section) = document.get(CONFIG_NAMESPACE) else {
        return Err(diagnostic(
            "section",
            "missing",
            "add the required [session_store] table with backend and fsync_on_append",
        ));
    };
    let Some(object) = section.as_object() else {
        return Err(diagnostic(
            "section",
            "type",
            "use a [session_store] table with backend, fsync_on_append, and optional data_dir",
        ));
    };
    match object.get("backend") {
        None => {
            return Err(diagnostic(
                "backend",
                "missing",
                "set backend to \"memory\" or \"jsonl\"",
            ));
        }
        Some(serde_json::Value::String(value))
            if matches!(value.as_str(), "memory" | "jsonl") => {}
        Some(serde_json::Value::String(_)) => {
            return Err(diagnostic(
                "backend",
                "invalid_value",
                "use \"memory\" or \"jsonl\"",
            ));
        }
        Some(_) => {
            return Err(diagnostic(
                "backend",
                "type",
                "use a string: \"memory\" or \"jsonl\"",
            ));
        }
    }
    match object.get("data_dir") {
        None | Some(serde_json::Value::Null) => {}
        Some(serde_json::Value::String(_)) => {}
        Some(_) => {
            return Err(diagnostic(
                "data_dir",
                "type",
                "use a path string or null",
            ));
        }
    }
    match object.get("fsync_on_append") {
        None => {
            return Err(diagnostic(
                "fsync_on_append",
                "missing",
                "set fsync_on_append to true or false",
            ));
        }
        Some(serde_json::Value::Bool(_)) => {}
        Some(_) => {
            return Err(diagnostic(
                "fsync_on_append",
                "type",
                "use a boolean: true or false",
            ));
        }
    }
    Ok(())
}

fn missing_section_message() -> String {
    format!("required configuration section '{CONFIG_NAMESPACE}' is missing")
}
fn invalid_section_message() -> String {
    format!("invalid configuration section '{CONFIG_NAMESPACE}'")
}

fn missing_section_error() -> CoreError {
    CoreError::Config(missing_section_message())
}

/// Borrows the raw value at `path` from `document` without cloning or I/O (`CORE-API-07`).
fn config_value_at<'a>(
    document: &'a ConfigDocument,
    path: &ConfigPath,
) -> Option<&'a serde_json::Value> {
    let (namespace, rest) = path.segments().split_first()?;
    let mut value = document.get(namespace.as_str())?;
    for segment in rest {
        value = value.as_object()?.get(segment.as_str())?;
    }
    Some(value)
}

/// Parses the required `backend` tag under the `SessionStoreConfig` schema. An absent or
/// unparsable value returns a value-free error (`STR-API-04`, `STR-DEC-04`).
fn normalized_backend(document: &ConfigDocument, path: &ConfigPath) -> CoreResult<StoreBackend> {
    let value = config_value_at(document, path).ok_or_else(|| {
        CoreError::Config(
            "required configuration value 'session_store.backend' is missing".to_string(),
        )
    })?;
    StoreBackend::deserialize(value).map_err(|_| {
        CoreError::Config(
            "configuration value 'session_store.backend' is not a valid backend".to_string(),
        )
    })
}

/// Normalizes `data_dir` under the `SessionStoreConfig` schema: an omitted value and explicit
/// `null` are both `None`, and a present string borrows its lexical path (`STR-API-04`).
fn normalized_data_dir<'a>(
    document: &'a ConfigDocument,
    path: &ConfigPath,
) -> CoreResult<Option<&'a Path>> {
    match config_value_at(document, path) {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::String(directory)) => Ok(Some(Path::new(directory))),
        Some(_) => Err(CoreError::Config(
            "configuration value 'session_store.data_dir' is not a path".to_string(),
        )),
    }
}

/// Restart equivalence for `["session_store", "backend"]`: the parsed required enum on both
/// sides (`STR-API-04`, `STR-DEC-04`).
fn backend_comparator(
    active: &ConfigDocument,
    desired: &ConfigDocument,
    path: &ConfigPath,
) -> CoreResult<bool> {
    Ok(normalized_backend(active, path)? == normalized_backend(desired, path)?)
}

/// Restart equivalence for `["session_store", "data_dir"]`: omitted/`null` normalize to `None`
/// and explicit values compare as lexical paths without filesystem I/O (`STR-API-04`,
/// `STR-DEC-04`).
fn data_dir_comparator(
    active: &ConfigDocument,
    desired: &ConfigDocument,
    path: &ConfigPath,
) -> CoreResult<bool> {
    Ok(normalized_data_dir(active, path)? == normalized_data_dir(desired, path)?)
}

/// Stable service identity with no backend access before `post_init` (`STR-API-01`).
struct SessionStoreFacade {
    inner: Arc<ExtensionInner>,
}

impl SessionStoreFacade {
    fn backend(&self) -> CoreResult<Arc<BackendStore>> {
        if self.inner.sealed.load(Ordering::Acquire) {
            return Err(inactive_store_error());
        }
        let active = lock_or_recover(&self.inner.active);
        if self.inner.sealed.load(Ordering::Acquire) {
            return Err(inactive_store_error());
        }
        active
            .as_ref()
            .map(|active| Arc::clone(&active.backend))
            .ok_or_else(inactive_store_error)
    }
}

fn inactive_store_error() -> CoreError {
    CoreError::InvalidLifecycleState {
        expected: "activated session_store backend",
        actual: "unactivated session_store backend",
    }
}
fn sealed_service_error() -> CoreError {
    CoreError::InvalidLifecycleState {
        expected: "unsealed session_store service",
        actual: "sealed session_store service",
    }
}

// Spec: STR-API-01
#[async_trait]
impl SessionStore for SessionStoreFacade {
    async fn create_session(&self, meta: SessionMeta) -> CoreResult<()> {
        self.backend()?.create_session(meta).await
    }

    async fn list_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        self.backend()?.list_sessions().await
    }

    async fn load_session(&self, session_id: &SessionId) -> CoreResult<SessionMeta> {
        self.backend()?.load_session(session_id).await
    }

    async fn update_session_metadata(
        &self,
        session_id: &SessionId,
        metadata: BTreeMap<String, Option<String>>,
    ) -> CoreResult<SessionMeta> {
        self.backend()?.update_session_metadata(session_id, metadata).await
    }

    async fn patch_session_model(
        &self,
        session_id: &SessionId,
        patch: SessionModelPatch,
    ) -> CoreResult<StoreModelPatchOutcome> {
        self.backend()?.patch_session_model(session_id, patch).await
    }

    async fn patch_session_metadata_and_model(
        &self,
        session_id: &SessionId,
        metadata: BTreeMap<String, Option<String>>,
        patch: SessionModelPatch,
    ) -> CoreResult<StoreModelPatchOutcome> {
        self.backend()?.patch_session_metadata_and_model(session_id, metadata, patch).await
    }

    async fn initialize_session_settings(
        &self,
        session_id: &SessionId,
        initializer: &dyn SessionSettingsInitializer,
    ) -> CoreResult<StoreModelPatchOutcome> {
        self.backend()?
            .initialize_session_settings(session_id, initializer)
            .await
    }

    async fn delete_session(&self, session_id: &SessionId) -> CoreResult<StoreDeleteOutcome> {
        self.backend()?.delete_session(session_id).await
    }

    async fn move_session(
        &self,
        session_id: &SessionId,
        to: &Path,
    ) -> CoreResult<MoveOutcome<SessionMeta>> {
        self.backend()?.move_session(session_id, to).await
    }

    async fn relocate_workspace(
        &self,
        from: &Path,
        to: &Path,
    ) -> CoreResult<MoveOutcome<WorkspaceStorageEntry>> {
        self.backend()?.relocate_workspace(from, to).await
    }

    async fn lease_session(&self, session_id: &SessionId) -> CoreResult<Arc<dyn SessionLease>> {
        self.backend()?.lease_session(session_id).await
    }

    async fn try_lease_session(&self, session_id: &SessionId) -> CoreResult<Arc<dyn SessionLease>> {
        self.backend()?.try_lease_session(session_id).await
    }
}
/// Backend dispatch that validates identifiers once so both backends expose identical
/// contract behavior (`STR-API-03`, `STR-ACC-04`).
enum BackendStore {
    Memory(Arc<MemorySessionStore>),
    Jsonl(Arc<JsonlSessionStore>),
}

impl BackendStore {
    async fn open(runtime: Arc<StoreRuntime>) -> CoreResult<Self> {
        match runtime.backend().clone() {
            StoreBackend::Memory => {
                Ok(Self::Memory(Arc::new(MemorySessionStore::new())))
            }
            StoreBackend::Jsonl => {
                Ok(Self::Jsonl(Arc::new(JsonlSessionStore::open(runtime).await?)))
            }
        }
    }

    async fn flush(&self) -> CoreResult<()> {
        match self {
            Self::Memory(_) => Ok(()),
            Self::Jsonl(store) => store.flush().await,
        }
    }
}

#[async_trait]
impl SessionStore for BackendStore {
    async fn create_session(&self, meta: SessionMeta) -> CoreResult<()> {
        id::validate_session_id(&meta.session_id)?;
        match self {
            Self::Memory(store) => store.create_session(meta).await,
            Self::Jsonl(store) => store.create_session(meta).await,
        }
    }

    async fn list_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        match self {
            Self::Memory(store) => Ok(store.list_sessions()),
            Self::Jsonl(store) => store.list_sessions().await,
        }
    }

    async fn load_session(&self, session_id: &SessionId) -> CoreResult<SessionMeta> {
        id::validate_session_id(session_id)?;
        match self {
            Self::Memory(store) => store.load_session(session_id).await,
            Self::Jsonl(store) => store.load_session(session_id).await,
        }
    }

    // Spec: STR-API-03, STR-API-05, STR-ACC-17
    async fn update_session_metadata(
        &self,
        session_id: &SessionId,
        metadata: BTreeMap<String, Option<String>>,
    ) -> CoreResult<SessionMeta> {
        id::validate_session_id(session_id)?;
        match self {
            Self::Memory(store) => store.update_session_metadata(session_id, metadata).await,
            Self::Jsonl(store) => store.update_session_metadata(session_id, metadata).await,
        }
    }

    // Spec: PROTO-API-06, STR-API-05
    async fn patch_session_model(
        &self,
        session_id: &SessionId,
        patch: SessionModelPatch,
    ) -> CoreResult<StoreModelPatchOutcome> {
        id::validate_session_id(session_id)?;
        match self {
            Self::Memory(store) => store.patch_session_model(session_id, patch).await,
            Self::Jsonl(store) => store.patch_session_model(session_id, patch).await,
        }
    }

    // Spec: PROTO-API-06, STR-API-05
    async fn patch_session_metadata_and_model(
        &self,
        session_id: &SessionId,
        metadata: BTreeMap<String, Option<String>>,
        patch: SessionModelPatch,
    ) -> CoreResult<StoreModelPatchOutcome> {
        id::validate_session_id(session_id)?;
        match self {
            Self::Memory(store) => store.patch_session_metadata_and_model(session_id, metadata, patch).await,
            Self::Jsonl(store) => store.patch_session_metadata_and_model(session_id, metadata, patch).await,
        }
    }

    // Spec: PROTO-API-06, STR-API-05
    async fn delete_session(&self, session_id: &SessionId) -> CoreResult<StoreDeleteOutcome> {
        id::validate_session_id(session_id)?;
        match self {
            Self::Memory(store) => store.delete_session(session_id).await,
            Self::Jsonl(store) => store.delete_session(session_id).await,
        }
    }

    async fn move_session(
        &self,
        session_id: &SessionId,
        to: &Path,
    ) -> CoreResult<MoveOutcome<SessionMeta>> {
        match self {
            Self::Jsonl(store) => store.move_session_workspace(session_id, to).await,
            Self::Memory(_) => Err(CoreError::External {
                extension: "rcode-protocol".to_string(),
                message: "move_session is not supported by this session store".to_string(),
            }),
        }
    }

    async fn relocate_workspace(
        &self,
        from: &Path,
        to: &Path,
    ) -> CoreResult<MoveOutcome<WorkspaceStorageEntry>> {
        match self {
            Self::Jsonl(store) => store.relocate_workspace_storage(from, to).await,
            Self::Memory(_) => Err(CoreError::External {
                extension: "rcode-protocol".to_string(),
                message: "relocate_workspace is not supported by this session store".to_string(),
            }),
        }
    }

    // Spec: PROTO-API-06, STR-API-03
    async fn initialize_session_settings(
        &self,
        session_id: &SessionId,
        initializer: &dyn SessionSettingsInitializer,
    ) -> CoreResult<StoreModelPatchOutcome> {
        id::validate_session_id(session_id)?;
        match self {
            Self::Memory(store) => store.initialize_session_settings(session_id, initializer).await,
            Self::Jsonl(store) => store.initialize_session_settings(session_id, initializer).await,
        }
    }

    async fn lease_session(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<Arc<dyn SessionLease>> {
        id::validate_session_id(session_id)?;
        match self {
            Self::Memory(store) => store.lease_session(session_id).await,
            Self::Jsonl(store) => store.lease_session(session_id).await,
        }
    }

    async fn try_lease_session(&self, session_id: &SessionId) -> CoreResult<Arc<dyn SessionLease>> {
        id::validate_session_id(session_id)?;
        match self {
            Self::Memory(store) => store.try_lease_session(session_id).await,
            Self::Jsonl(store) => store.try_lease_session(session_id).await,
        }
    }
}
