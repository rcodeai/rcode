//! Versioned configuration store with a startup-frozen comparator-aware restart-required
//! registry, dual desired/effective validation, atomic partial reload, startup-frozen
//! synchronous commit observers behind a commit gate with gated admission, terminal
//! observer-panic handling, plus core-owned `config.validate` / `signal.interrupt` hooks and
//! `config.*` topics.
//!
//! Spec: CORE-API-07, CORE-API-08, CTR-EVT-02, CTR-HOOK-02, CORE-INV-05, CORE-INV-06,
//! CORE-INV-07, CORE-INV-08
use crate::error::{CoreError, CoreResult};
use crate::keys::{DeliveryMode, EventTopic, HookErrorPolicy, HookKey, HookOutcome};
use crate::scope::Scope;
use crate::util::{lock_or_recover, now_ms};
use serde::de::DeserializeOwned;
use std::collections::{btree_map::Entry, BTreeMap};
use std::fmt;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex as StdMutex, RwLock as StdRwLock};
use tokio::sync::{watch, Mutex};
/// Schema-agnostic root configuration document (`CORE-DEC-04`).
pub type ConfigValue = serde_json::Value;
pub type ConfigDocument = serde_json::Map<String, serde_json::Value>;
/// A non-empty array of object-key segments identifying one configuration value path.
///
/// Array indices are not segments; a path may name a scalar, object subtree, or array, in
/// which case the whole value is compared/reverted as one unit (`CORE-API-07`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize)]
#[serde(transparent)]
pub struct ConfigPath(Vec<String>);
impl ConfigPath {
    /// Rejects an empty path or any empty segment with `CoreError::Config`.
    pub fn new<I, S>(segments: I) -> CoreResult<Self>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let segments: Vec<String> =
            segments.into_iter().map(|segment| segment.as_ref().to_string()).collect();
        if segments.is_empty() {
            return Err(CoreError::Config("config path must not be empty".to_string()));
        }
        if segments.iter().any(|segment| segment.is_empty()) {
            return Err(CoreError::Config("config path segments must not be empty".to_string()));
        }
        Ok(Self(segments))
    }
    pub fn segments(&self) -> &[String] {
        &self.0
    }
}
/// Pure, non-capturing semantic comparator attached to one restart-required path.
///
/// The first document is the active/base document; the second is the proposed/desired
/// document. `Ok(true)` means the values at `path` are equivalent for restart purposes, so a
/// raw representation difference is applied instead of becoming pending. Implementations must
/// be deterministic, path-local, capture no state, perform no I/O, and return value-free errors
/// (`CORE-API-07`, `CORE-INV-07`).
pub type ConfigComparator =
    fn(&ConfigDocument, &ConfigDocument, &ConfigPath) -> CoreResult<bool>;
const CONFIG_SOURCE: &str = "rcode-core";
/// Immutable configuration snapshot; the initial snapshot is version 1 and commits bump it.
#[derive(Clone)]
pub struct ConfigSnapshot {
    pub version: u64,
    pub updated_at_ms: u64,
    document: ConfigDocument,
}
/// `Debug` renders only `version`/`updated_at_ms` and never the raw document (`CTR-INV-06`).
impl fmt::Debug for ConfigSnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConfigSnapshot")
            .field("version", &self.version)
            .field("updated_at_ms", &self.updated_at_ms)
            .finish()
    }
}
impl ConfigSnapshot {
    fn new(version: u64, document: ConfigDocument) -> Self {
        Self { version, updated_at_ms: now_ms(), document }
    }
    pub fn version(&self) -> u64 { self.version }
    pub fn document(&self) -> &ConfigDocument { &self.document }
    /// Deserializes a named section, returning `Ok(None)` when the namespace is absent.
    pub fn section<T: DeserializeOwned>(&self, namespace: &str) -> CoreResult<Option<T>> {
        match self.document.get(namespace) {
            None => Ok(None),
            Some(value) => serde_json::from_value(value.clone()).map(Some).map_err(|error| {
                CoreError::Config(format!("invalid configuration section '{namespace}': {error}"))
            }),
        }
    }
    pub fn section_or_default<T: DeserializeOwned + Default>(&self, namespace: &str) -> CoreResult<T> {
        Ok(self.section(namespace)?.unwrap_or_default())
    }
    pub fn raw_section(&self, namespace: &str) -> Option<&serde_json::Value> {
        self.document.get(namespace)
    }
}
/// Payload of the atomic-reload validation pass (`CORE-API-07`).
/// `Debug` inherits the safe `ConfigSnapshot` rendering for `current`/`candidate` (`CTR-INV-06`).
#[derive(Debug, Clone)]
pub struct ConfigValidationPayload {
    pub current: Arc<ConfigSnapshot>,
    pub candidate: Arc<ConfigSnapshot>,
    pub changed_sections: Vec<String>,
    pub rejection_reason: Option<String>,
}
#[derive(Debug, Clone)]
pub struct ConfigReloadedEvent {
    pub previous_version: u64,
    pub new_version: u64,
    pub changed_sections: Vec<String>,
}
#[derive(Debug, Clone)]
pub struct ConfigReloadFailedEvent {
    pub active_version: u64,
    pub reason: String,
}
/// Value-free notification that the complete pending restart-required path set changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigRestartRequiredEvent {
    /// Active snapshot version the pending paths are relative to.
    pub version: u64,
    /// Complete sorted set of registered paths whose desired values are comparator-non-equivalent
    /// to the active snapshot.
    pub pending_paths: Vec<ConfigPath>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ConfigReloadStatus {
    /// The effective document changed and no restart-required path is pending.
    Applied,
    /// At least one restart-required path is pending, whether or not the effective document changed.
    Partial,
    /// The effective document did not change and no restart-required path is pending.
    Unchanged,
}
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ConfigReloadOutcome {
    pub status: ConfigReloadStatus,
    pub version: u64,
    pub pending_paths: Vec<ConfigPath>,
}
/// Cooperative interactive-interrupt payload (`CORE-API-08`).
#[derive(Debug, Clone)]
pub struct InterruptSignalPayload {
    pub count: u64,
    pub handled_by: Option<String>,
}
/// Gatekeeper hook run at the end of `Engine::init` and before every hot-reload commit.
pub const HOOK_CONFIG_VALIDATE: HookKey<ConfigValidationPayload> =
    HookKey::new("config.validate", HookErrorPolicy::FailFast);
/// Broadcast notification of a committed configuration snapshot.
pub const TOPIC_CONFIG_RELOADED: EventTopic<ConfigReloadedEvent> =
    EventTopic::new("config.reloaded", DeliveryMode::Broadcast);
/// Broadcast notification of a rejected configuration candidate.
pub const TOPIC_CONFIG_RELOAD_FAILED: EventTopic<ConfigReloadFailedEvent> =
    EventTopic::new("config.reload.failed", DeliveryMode::Broadcast);
/// Broadcast, value-free notification that the pending restart-required path set changed.
pub const TOPIC_CONFIG_RESTART_REQUIRED: EventTopic<ConfigRestartRequiredEvent> =
    EventTopic::new("config.restart_required", DeliveryMode::Broadcast);
/// Cooperative `SIGINT` / `Ctrl+C` delegation hook; `ShortCircuit` suppresses root shutdown.
pub const HOOK_SIGNAL_INTERRUPT: HookKey<InterruptSignalPayload> =
    HookKey::new("signal.interrupt", HookErrorPolicy::FailFast);
/// Service contract for extensions that reload configuration from their own source.
#[async_trait::async_trait]
pub trait ConfigReloader: Send + Sync {
    async fn reload_now(&self) -> CoreResult<ConfigReloadOutcome>;
}
/// Stable comparator ID of raw JSON deep equality with absence distinct from `null`.
const EXACT_COMPARATOR_ID: &str = "core.exact";
#[derive(Clone, Copy)]
struct RegisteredComparator {
    id: &'static str,
    compare: ConfigComparator,
}
#[derive(Clone)]
struct RegisteredObserver {
    id: &'static str,
    callback: Arc<dyn Fn(&ConfigSnapshot, &ConfigSnapshot) + Send + Sync>,
}
#[derive(Default)]
struct StartupRegistry {
    frozen: bool,
    paths: BTreeMap<ConfigPath, RegisteredComparator>,
    observers: Vec<RegisteredObserver>,
}
fn exact_comparator(
    active: &ConfigDocument,
    desired: &ConfigDocument,
    path: &ConfigPath,
) -> CoreResult<bool> {
    Ok(value_at(active, path.segments()) == value_at(desired, path.segments()))
}
struct ConfigStoreInner {
    active: watch::Sender<Arc<ConfigSnapshot>>,
    reload: Mutex<()>,
    registry: StdMutex<StartupRegistry>,
    pending: StdMutex<Vec<ConfigPath>>,
    gate: StdRwLock<()>,
    terminal: StdMutex<Option<(&'static str, u64)>>,
}
async fn validate_candidate(
    scope: &Scope,
    current: &Arc<ConfigSnapshot>,
    candidate: &Arc<ConfigSnapshot>,
) -> Result<Vec<String>, String> {
    let changed_sections = changed_sections(current.document(), candidate.document());
    let mut payload = ConfigValidationPayload {
        current: Arc::clone(current),
        candidate: Arc::clone(candidate),
        changed_sections: changed_sections.clone(),
        rejection_reason: None,
    };
    match scope.hooks().trigger(&HOOK_CONFIG_VALIDATE, scope, &mut payload).await {
        Ok(HookOutcome::Continue) => Ok(changed_sections),
        Ok(HookOutcome::ShortCircuit) => Err(payload
            .rejection_reason
            .unwrap_or_else(|| "configuration validation short-circuited".to_string())),
        Err(error) => Err(error.to_string()),
    }
}
#[derive(Clone)]
pub struct ConfigStore {
    inner: Arc<ConfigStoreInner>,
}
impl ConfigStore {
    /// Creates a startup-open store at version `1` (`CORE-API-07`).
    pub fn new(initial: ConfigDocument) -> Self {
        let (active, _) = watch::channel(Arc::new(ConfigSnapshot::new(1, initial)));
        Self {
            inner: Arc::new(ConfigStoreInner {
                active,
                reload: Mutex::new(()),
                registry: StdMutex::new(StartupRegistry::default()),
                pending: StdMutex::new(Vec::new()),
                gate: StdRwLock::new(()),
                terminal: StdMutex::new(None),
            }),
        }
    }
    pub fn current(&self) -> Arc<ConfigSnapshot> {
        Arc::clone(&self.inner.active.borrow())
    }
    pub fn subscribe(&self) -> watch::Receiver<Arc<ConfigSnapshot>> {
        self.inner.active.subscribe()
    }
    /// Declares a restart-required value path with the built-in `core.exact` raw-JSON comparator
    /// while startup is open; exact duplicates are idempotent (`CORE-API-07`).
    pub fn declare_restart_required(&self, path: ConfigPath) -> CoreResult<()> {
        self.declare(path, EXACT_COMPARATOR_ID, exact_comparator, "declare_restart_required")
    }
    /// Declares a restart-required value path with a pure semantic comparator and its stable,
    /// non-empty ID. Duplicate `(path, ID)` pairs retain the first comparator; a different ID for
    /// the same path, or an empty ID, is rejected without changing the registry (`CORE-INV-07`).
    pub fn declare_restart_required_with_comparator(
        &self,
        path: ConfigPath,
        comparator_id: &'static str,
        comparator: ConfigComparator,
    ) -> CoreResult<()> {
        self.declare(
            path,
            comparator_id,
            comparator,
            "declare_restart_required_with_comparator",
        )
    }
    fn declare(
        &self,
        path: ConfigPath,
        comparator_id: &'static str,
        comparator: ConfigComparator,
        operation: &'static str,
    ) -> CoreResult<()> {
        let mut registry = lock_or_recover(&self.inner.registry);
        if registry.frozen {
            return Err(CoreError::ConfigStoreStartupClosed { operation });
        }
        if comparator_id.is_empty() {
            return Err(CoreError::Config(
                "restart-required comparator ID must not be empty".to_string(),
            ));
        }
        match registry.paths.entry(path) {
            Entry::Occupied(entry) if entry.get().id == comparator_id => Ok(()),
            Entry::Occupied(entry) => Err(CoreError::Config(format!(
                "restart-required path '{}' already uses comparator '{}'",
                entry.key().segments().join("."),
                entry.get().id
            ))),
            Entry::Vacant(entry) => {
                entry.insert(RegisteredComparator { id: comparator_id, compare: comparator });
                Ok(())
            }
        }
    }
    /// Freezes the restart registry and marks the store reload-ready. Idempotent and irreversible.
    pub fn freeze_startup(&self) -> CoreResult<()> {
        lock_or_recover(&self.inner.registry).frozen = true;
        Ok(())
    }
    /// Whether startup has been frozen and reload is available.
    pub fn is_startup_frozen(&self) -> bool {
        lock_or_recover(&self.inner.registry).frozen
    }
    /// Complete registered restart-required path set, sorted and deduplicated.
    pub fn restart_required_paths(&self) -> Vec<ConfigPath> {
        lock_or_recover(&self.inner.registry).paths.keys().cloned().collect()
    }
    /// Complete pending restart-required path set, sorted; empty before freeze and after reverts.
    pub fn pending_restart_paths(&self) -> Vec<ConfigPath> {
        lock_or_recover(&self.inner.pending).clone()
    }
    /// Registers a synchronous post-commit observer while startup is open (`CORE-INV-08`).
    pub fn register_observer<F>(&self, observer_id: &'static str, observer: F) -> CoreResult<()>
    where
        F: Fn(&ConfigSnapshot, &ConfigSnapshot) + Send + Sync + 'static,
    {
        let mut registry = lock_or_recover(&self.inner.registry);
        if registry.frozen {
            return Err(CoreError::ConfigStoreStartupClosed { operation: "register_observer" });
        }
        if observer_id.trim().is_empty() {
            return Err(CoreError::Config("config observer ID must not be empty".to_string()));
        }
        if registry.observers.iter().any(|registered| registered.id == observer_id) {
            return Err(CoreError::Config(format!("duplicate config observer ID: {observer_id}")));
        }
        registry
            .observers
            .push(RegisteredObserver { id: observer_id, callback: Arc::new(observer) });
        Ok(())
    }
    /// Runs a short synchronous closure while excluding an effective commit (`CORE-INV-08`).
    pub fn admit<T>(&self, admission: impl FnOnce(&ConfigSnapshot) -> T) -> CoreResult<T> {
        let _gate = self.inner.gate.read().unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(error) = self.terminal_error() {
            return Err(error);
        }
        let snapshot = self.current();
        Ok(admission(&snapshot))
    }
    /// Terminal latch set by a panicking commit observer (`CORE-INV-08`).
    pub fn terminal_error(&self) -> Option<CoreError> {
        let latch = *lock_or_recover(&self.inner.terminal);
        latch
            .map(|(observer_id, version)| CoreError::ConfigObserverPanicked { observer_id, version })
    }
    /// Startup-only replacement of the initial document; keeps the version and emits no event.
    pub fn replace_initial(&self, merged: ConfigDocument) -> CoreResult<()> {
        let registry = lock_or_recover(&self.inner.registry);
        if registry.frozen {
            return Err(CoreError::ConfigStoreStartupClosed { operation: "replace_initial" });
        }
        let version = self.current().version;
        self.inner.active.send_replace(Arc::new(ConfigSnapshot::new(version, merged)));
        drop(registry);
        Ok(())
    }
    /// Atomically reloads desired configuration under the reload mutex (`CORE-INV-05`, `CORE-INV-06`).
    pub async fn propose_reload(
        &self,
        scope: &Scope,
        desired: ConfigDocument,
    ) -> CoreResult<ConfigReloadOutcome> {
        self.propose_reload_with_snapshot(scope, desired)
            .await
            .map(|(outcome, _)| outcome)
    }
    /// Same transaction as `propose_reload`; on success, returns the exact active snapshot
    /// selected inside it, including when the effective document does not change.
    pub async fn propose_reload_with_snapshot(
        &self,
        scope: &Scope,
        desired: ConfigDocument,
    ) -> CoreResult<(ConfigReloadOutcome, Arc<ConfigSnapshot>)> {
        let _serialized = self.inner.reload.lock().await;
        if let Some(error) = self.terminal_error() {
            return Err(error);
        }
        let registered = {
            let registry = lock_or_recover(&self.inner.registry);
            if !registry.frozen {
                return Err(CoreError::ConfigStoreNotReady);
            }
            registry.paths.clone()
        };
        let current = self.current();
        let desired = Arc::new(ConfigSnapshot::new(current.version + 1, desired));
        // `CORE-INV-05`: validate the full desired candidate before evaluating any comparator.
        let desired_sections = match validate_candidate(scope, &current, &desired).await {
            Ok(sections) => sections,
            Err(reason) => return self.reject(scope, current.version, reason).await,
        };
        let revert = match evaluate_comparators(current.document(), desired.document(), &registered) {
            Ok(paths) => paths,
            Err(reason) => return self.reject(scope, current.version, reason).await,
        };
        let (effective, changed_sections) = if revert.is_empty() {
            (Arc::clone(&desired), desired_sections)
        } else {
            let document = revert_pending(desired.document(), current.document(), &revert);
            if &document == desired.document() {
                (Arc::clone(&desired), desired_sections)
            } else {
                let candidate = Arc::new(ConfigSnapshot::new(desired.version, document));
                match validate_candidate(scope, &current, &candidate).await {
                    Ok(sections) => (candidate, sections),
                    Err(reason) => return self.reject(scope, current.version, reason).await,
                }
            }
        };
        // Recompute pending paths against the prospective new active document (`CORE-INV-05`).
        let pending =
            match evaluate_comparators(effective.document(), desired.document(), &registered) {
                Ok(paths) => paths,
                Err(reason) => return self.reject(scope, current.version, reason).await,
            };
        let previous_pending = self.pending_restart_paths();
        let pending_changed = previous_pending != pending;
        let effective_changed = effective.document() != current.document();
        let version = if effective_changed { desired.version } else { current.version };
        let snapshot =
            if effective_changed { Arc::clone(&effective) } else { Arc::clone(&current) };
        let mut panicked = None;
        if effective_changed {
            let observers = lock_or_recover(&self.inner.registry).observers.clone();
            let gate =
                self.inner.gate.write().unwrap_or_else(|poisoned| poisoned.into_inner());
            self.inner.active.send_replace(Arc::clone(&effective));
            *lock_or_recover(&self.inner.pending) = pending.clone();
            for observer in &observers {
                let call = AssertUnwindSafe(|| (observer.callback.as_ref())(&current, &effective));
                if std::panic::catch_unwind(call).is_err() {
                    // Deliberately drop the panic payload: never format, log, or return it.
                    *lock_or_recover(&self.inner.terminal) = Some((observer.id, version));
                    // Never a graceful request: a terminal panic must skip checkpointing.
                    scope.request_forced_shutdown();
                    panicked = Some((observer.id, version));
                    break;
                }
            }
            drop(gate);
            self.publish(
                scope,
                &TOPIC_CONFIG_RELOADED,
                ConfigReloadedEvent {
                    previous_version: current.version,
                    new_version: version,
                    changed_sections,
                },
            )
            .await;
        } else {
            *lock_or_recover(&self.inner.pending) = pending.clone();
        }
        if pending_changed {
            self.publish(
                scope,
                &TOPIC_CONFIG_RESTART_REQUIRED,
                ConfigRestartRequiredEvent { version, pending_paths: pending.clone() },
            )
            .await;
        }
        if let Some((observer_id, version)) = panicked {
            return Err(CoreError::ConfigObserverPanicked { observer_id, version });
        }
        let status = match (effective_changed, pending.is_empty()) {
            (_, false) => ConfigReloadStatus::Partial,
            (true, true) => ConfigReloadStatus::Applied,
            (false, true) => ConfigReloadStatus::Unchanged,
        };
        Ok((ConfigReloadOutcome { status, version, pending_paths: pending }, snapshot))
    }
    async fn reject<T>(
        &self,
        scope: &Scope,
        active_version: u64,
        reason: String,
    ) -> CoreResult<T> {
        self.publish(
            scope,
            &TOPIC_CONFIG_RELOAD_FAILED,
            ConfigReloadFailedEvent { active_version, reason: reason.clone() },
        )
        .await;
        Err(CoreError::ConfigReloadRejected { reason })
    }
    async fn publish<T: Send + Sync + 'static>(
        &self,
        scope: &Scope,
        topic: &EventTopic<T>,
        payload: T,
    ) {
        if let Err(error) = scope.event_bus().publish(topic, scope, CONFIG_SOURCE, None, payload).await
        {
            tracing::warn!(topic = topic.name(), %error, "failed to publish configuration event");
        }
    }
}
/// Returns the sorted registered paths whose values are comparator-non-equivalent, or a
/// value-free invocation error naming only the path and comparator ID (`CORE-INV-05`,
/// `CORE-INV-07`).
fn evaluate_comparators(
    active: &ConfigDocument,
    desired: &ConfigDocument,
    registered: &BTreeMap<ConfigPath, RegisteredComparator>,
) -> Result<Vec<ConfigPath>, String> {
    let mut pending = Vec::new();
    for (path, entry) in registered {
        match (entry.compare)(active, desired, path) {
            Ok(true) => {}
            Ok(false) => pending.push(path.clone()),
            Err(error) => {
                return Err(format!(
                    "restart-required comparator '{}' failed for path '{}': {error}",
                    entry.id,
                    path.segments().join(".")
                ));
            }
        }
    }
    Ok(pending)
}
fn value_at<'a>(
    document: &'a ConfigDocument,
    segments: &[String],
) -> Option<&'a serde_json::Value> {
    let mut value = document.get(segments.first()?.as_str())?;
    for segment in &segments[1..] {
        value = value.as_object()?.get(segment.as_str())?;
    }
    Some(value)
}
fn revert_pending(
    desired: &ConfigDocument,
    active: &ConfigDocument,
    pending: &[ConfigPath],
) -> ConfigDocument {
    let mut effective = desired.clone();
    for path in pending {
        match value_at(active, path.segments()) {
            Some(value) => set_value(&mut effective, path.segments(), value.clone()),
            None => remove_value(&mut effective, path.segments(), active),
        }
    }
    effective
}
fn set_value(document: &mut ConfigDocument, segments: &[String], value: serde_json::Value) {
    let (segment, rest) = segments.split_first().expect("ConfigPath is never empty");
    if rest.is_empty() {
        document.insert(segment.clone(), value);
        return;
    }
    if !document.get(segment.as_str()).is_some_and(serde_json::Value::is_object) {
        document.insert(segment.clone(), serde_json::Value::Object(ConfigDocument::new()));
    }
    let child = document
        .get_mut(segment.as_str())
        .and_then(serde_json::Value::as_object_mut)
        .expect("intermediate config path segment is an object");
    set_value(child, rest, value);
}
fn remove_value(document: &mut ConfigDocument, segments: &[String], active: &ConfigDocument) {
    remove_in_map(document, segments, 0, active);
}
/// Removes the value at `segments[..]` and prunes emptied ancestors that are absent in `active`.
/// Returns whether `map` itself became empty.
fn remove_in_map(
    map: &mut ConfigDocument,
    segments: &[String],
    index: usize,
    active: &ConfigDocument,
) -> bool {
    let segment = &segments[index];
    if index + 1 == segments.len() {
        map.remove(segment.as_str());
        return map.is_empty();
    }
    let child_empty = map
        .get_mut(segment.as_str())
        .and_then(serde_json::Value::as_object_mut)
        .is_some_and(|child| remove_in_map(child, segments, index + 1, active));
    if child_empty && value_at(active, &segments[..=index]).is_none() {
        map.remove(segment.as_str());
    }
    map.is_empty()
}
fn changed_sections(current: &ConfigDocument, candidate: &ConfigDocument) -> Vec<String> {
    let mut changed = Vec::new();
    for (key, value) in current {
        if candidate.get(key.as_str()) != Some(value) {
            changed.push(key.clone());
        }
    }
    for key in candidate.keys() {
        if !current.contains_key(key.as_str()) {
            changed.push(key.clone());
        }
    }
    changed.sort();
    changed.dedup();
    changed
}
