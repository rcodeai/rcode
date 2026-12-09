//! Multi-session and multi-context conversation persistence (`rcode-session-store`).
//!
//! Implements `rcode_protocol::SessionStore` (`PROTO-API-06`) with a zero-I/O in-memory backend
//! and a pure-Rust append-only JSONL backend (`STR-API-01..03`, `STR-DEC-01..02`,
//! `DIR-INV-03`). Per-`(SessionId, AgentId)` synchronization keeps concurrent sessions and
//! parallel subagents isolated, while `fork_messages` takes point-in-time snapshots that
//! diverge from the parent afterwards (`STR-API-03`, `STR-EXC-04`).
//!
//! Every session operation is lease-bound (`STR-API-05`): the JSONL backend serializes
//! cooperating processes with a kernel advisory lock on a stable never-unlinked sibling
//! `<session_id>.lock` file and keeps no writer across a lease boundary, while the memory
//! backend uses an equivalent process-local exclusive handle. Standalone `create_session`,
//! `load_session`, `update_session_metadata`, and `delete_session` acquire and release the same
//! lease internally; `list_sessions` is the only passive lease-free read.
//!
//! `SessionMeta` (`tags`, `metadata`, `extra`) and `DialogMessage::extra` round-trip losslessly
//! through both backends (`PROTO-API-01`, `DIR-INV-04`). Terminal turn metrics are kept in an
//! independent per-session journal, not copied or pruned with agent histories (`STR-API-03`).
//!
//! Spec: STR-API-01..06, STR-EXC-01..07

#![forbid(unsafe_code)]

mod checkpoint;
mod common;
mod home;
mod id;
mod jsonl;
mod locks;
mod memory;
mod runtime;
#[cfg(test)]
mod tests;

use crate::home::HomeReader;
use crate::jsonl::JsonlSessionStore;
use crate::locks::lock_or_recover;
use crate::memory::MemorySessionStore;
use crate::runtime::{validate_config, StoreRuntime};
use async_trait::async_trait;
use rcode_core::{
    CheckpointParticipation, ConfigDocument, ConfigPath, ConfigReloadedEvent,
    ConfigResolutionContext, ConfigValidationPayload, CoreError, CoreResult, EventEnvelope,
    Extension, HookOutcome, QuiescePhase, Scope, ScopeFilter, HOOK_CONFIG_VALIDATE,
    TOPIC_CONFIG_RELOADED,
};
use rcode_protocol::{SessionId, SessionLease, SessionMeta, SessionStore};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::task::Poll;

/// Configuration namespace owned by this extension (`STR-API-02`).
const CONFIG_NAMESPACE: &str = "session_store";
const EXTENSION_NAME: &str = "session_store";

/// Stable restart-required comparator IDs (`STR-API-04`, `CORE-API-07`).
const BACKEND_COMPARATOR_ID: &str = "session_store.backend";
const DATA_DIR_COMPARATOR_ID: &str = "session_store.data_dir";

/// Structural checkpoint payload schema version (`STR-API-06`).
///
/// Version `2` adds the session turn journal while restore explicitly accepts legacy v1 data.
// Spec: STR-API-06
pub const SESSION_STORE_CHECKPOINT_SCHEMA_VERSION: u32 = 2;

/// Storage backend selector (`STR-API-02`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StoreBackend {
    /// Zero filesystem I/O; histories are retained in process memory.
    Memory,
    /// Durable append-only JSONL files under `<data_dir>/sessions/` (`STR-DEC-02`).
    Jsonl,
}

/// `"session_store"` configuration (`STR-API-02`).
///
/// The section itself is required (`STR-API-01`, `CFG-API-02`): a missing section fails with
/// `CoreError::Config` in `init` and is rejected by `config.validate`. `backend` and
/// `fsync_on_append` are required fields; the remaining options may be omitted.
///
/// `backend` and `data_dir` are declared restart-required during `init`: a valid changed
/// value is validated and reported as pending, never rejected. Only
/// `max_messages_per_context` and `fsync_on_append` are applied live (`STR-API-04`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionStoreConfig {
    /// Required field (no serde default): selected persistence backend.
    pub backend: StoreBackend,
    /// Optional base directory for JSONL files. When omitted for JSONL, each session resolves
    /// to `~/.rcode/local/sessions/{id}/data/` (`STR-API-02`); ignored by `Memory`.
    #[serde(default)]
    pub data_dir: Option<PathBuf>,
    /// Maximum messages retained per agent context before oldest non-system pruning
    /// (None = unlimited).
    #[serde(default)]
    pub max_messages_per_context: Option<usize>,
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
    runtime: Mutex<Option<Arc<StoreRuntime>>>,
    backend: Mutex<Option<Arc<BackendStore>>>,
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
                runtime: Mutex::new(None),
                backend: Mutex::new(None),
            }),
        }
    }

    /// Test-only constructor injecting the home lookup used by the JSONL default layout
    /// (`STR-API-02`, `STR-ACC-04`).
    #[cfg(test)]
    pub(crate) fn with_home_reader(home: HomeReader) -> Self {
        Self::with_home(home)
    }

    #[cfg(test)]
    pub(crate) fn runtime_handle(&self) -> Option<Arc<StoreRuntime>> {
        lock_or_recover(&self.inner.runtime).clone()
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
        &["config_loader"]
    }

    /// Structural checkpoint participation (`STR-API-06`, `CORE-API-09`): the participant
    /// always exists and emits exactly one snapshot, including the empty live set.
    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Participant(Arc::new(
            checkpoint::SessionStoreCheckpointParticipant::new(Arc::clone(&self.inner)),
        ))
    }

    /// Loads the required `"session_store"` section, registers the `config.validate` hook,
    /// declares `backend`/`data_dir` restart-required while startup is open, initializes the
    /// backend, and registers `Arc<dyn SessionStore>` in root `Services` (`STR-API-01`,
    /// `STR-API-04`, `CFG-API-02`, `CTR-API-02`).
    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        let config = scope
            .config()
            .section::<SessionStoreConfig>(CONFIG_NAMESPACE)?
            .ok_or_else(missing_section_error)?;
        let context = Arc::new(ConfigResolutionContext::new((self.inner.home)()));
        validate_config(&config, &context)?;

        let hook_context = Arc::clone(&context);
        scope.hooks().register(&HOOK_CONFIG_VALIDATE, 0, move |_scope, payload| {
            let context = Arc::clone(&hook_context);
            Box::pin(async move {
                Ok::<HookOutcome, CoreError>(validate_candidate(payload, &context))
            })
        })?;
        // Declared while startup is still open, before the Engine freezes the registry
        // (`STR-API-04`, CORE-API-07). The active backend/layout are frozen below.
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

        let runtime = Arc::new(StoreRuntime::new(
            &config,
            &self.inner.home,
            context,
        )?);
        let backend = Arc::new(BackendStore::open(Arc::clone(&runtime)).await?);

        let service: Arc<BackendStore> = Arc::clone(&backend);
        let service: Arc<dyn SessionStore> = service;
        scope.register_service::<dyn SessionStore>(service)?;
        *lock_or_recover(&self.inner.runtime) = Some(runtime);
        *lock_or_recover(&self.inner.backend) = Some(backend);
        Ok(())
    }

    /// Subscribes to `config.reloaded` to apply hot-reloadable retention/fsync settings while
    /// preserving the active backend and layout, and returns cleanly on root cancellation
    /// (`STR-API-01`, `STR-API-04`).
    async fn run(&self, scope: Scope) -> CoreResult<()> {
        let runtime = match lock_or_recover(&self.inner.runtime).clone() {
            Some(runtime) => runtime,
            None => {
                return Err(CoreError::InvalidLifecycleState {
                    expected: "initialized session_store runtime",
                    actual: "uninitialized session_store runtime",
                })
            }
        };
        // Subscribe before reading the active snapshot: a reload committed before `run` started
        // is picked up by the refresh, and one committed afterwards is delivered to this
        // receiver, so no committed change can fall between the two (`STR-API-01`).
        let mut events = scope
            .event_bus()
            .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)?;
        refresh_hot_settings(&runtime, &scope, runtime.context());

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
                Wake::Event(Some(_)) => refresh_hot_settings(&runtime, &scope, runtime.context()),
                Wake::Event(None) => break,
            }
        }
        Ok(())
    }

    /// Flushes any buffered JSONL writer handles (`STR-API-01`).
    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        let backend = lock_or_recover(&self.inner.backend).clone();
        match backend {
            Some(backend) => backend.flush().await,
            None => Ok(()),
        }
    }

    /// Graceful checkpoint quiescence (`STR-API-06`): the store has no external ingress and no
    /// derived observer state, so only `DrainProducers` acts by flushing residual writer state.
    /// It never cancels turns, destroys restorable state, or emits close events.
    // Spec: STR-API-06
    async fn quiesce(&self, _scope: &Scope, phase: QuiescePhase) -> CoreResult<()> {
        match phase {
            QuiescePhase::StopIngress | QuiescePhase::DrainObservers => Ok(()),
            QuiescePhase::DrainProducers => {
                let backend = lock_or_recover(&self.inner.backend).clone();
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
) {
    let config = match scope.config().section::<SessionStoreConfig>(CONFIG_NAMESPACE) {
        Ok(Some(config)) => config,
        Ok(None) => {
            tracing::warn!(
                "required session_store configuration section is missing; keeping active settings"
            );
            return;
        }
        Err(error) => {
            tracing::warn!(%error, "ignoring invalid session_store configuration snapshot");
            return;
        }
    };
    if let Err(error) = validate_config(&config, context) {
        tracing::warn!(%error, "ignoring invalid session_store configuration snapshot");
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
    context: &ConfigResolutionContext,
) -> HookOutcome {
    let candidate = match payload.candidate.section::<SessionStoreConfig>(CONFIG_NAMESPACE) {
        Ok(Some(config)) => config,
        Ok(None) => {
            payload.rejection_reason = Some(missing_section_message());
            return HookOutcome::ShortCircuit;
        }
        Err(error) => {
            payload.rejection_reason = Some(error.to_string());
            return HookOutcome::ShortCircuit;
        }
    };
    if let Err(error) = validate_config(&candidate, context) {
        payload.rejection_reason = Some(error.to_string());
        return HookOutcome::ShortCircuit;
    }
    HookOutcome::Continue
}

fn missing_section_message() -> String {
    format!("required configuration section '{CONFIG_NAMESPACE}' is missing")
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
                Ok(Self::Memory(Arc::new(MemorySessionStore::new(runtime))))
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
        metadata: BTreeMap<String, String>,
    ) -> CoreResult<SessionMeta> {
        id::validate_session_id(session_id)?;
        match self {
            Self::Memory(store) => store.update_session_metadata(session_id, metadata).await,
            Self::Jsonl(store) => store.update_session_metadata(session_id, metadata).await,
        }
    }

    async fn delete_session(&self, session_id: &SessionId) -> CoreResult<()> {
        id::validate_session_id(session_id)?;
        match self {
            Self::Memory(store) => store.delete_session(session_id).await,
            Self::Jsonl(store) => store.delete_session(session_id).await,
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
}
